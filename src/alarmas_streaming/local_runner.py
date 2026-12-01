"""Runner local sin Java ni Flink, para máquinas donde no se puede usar Docker.

No reemplaza al pipeline oficial (``pipeline.py`` con KafkaIO sobre Flink):
sirve para ejecutar el mismo grafo de transformaciones contra un Kafka real
cuando el expansion service de KafkaIO (un JAR de Maven) no está disponible.

Funciona en dos pasos:

1. Consume en vivo el tópico de entrada mientras el productor emite, anotando
   para cada registro su partición y su timestamp (event_time).
2. Reproduce esos registros en un ``TestStream`` en el mismo orden de llegada y
   avanza el watermark con la regla de KafkaIO ``CreateTime``: por partición, el
   máximo timestamp visto; global, el mínimo entre particiones. Luego ejecuta
   ``build_analytics`` en DirectRunner y publica resultados y DLQ en Kafka.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from dataclasses import dataclass

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_stream import TestStream
from apache_beam.transforms.window import TimestampedValue
from apache_beam.utils.timestamp import Duration
from confluent_kafka import Consumer, KafkaError

from alarmas_streaming.config import Settings
from alarmas_streaming.transforms import (
    ParseAndValidate,
    build_analytics,
    invalid_to_kafka_record,
    stats_to_kafka_record,
)

log = logging.getLogger("runner-local")


@dataclass(frozen=True)
class ConsumedRecord:
    key: bytes | None
    value: bytes
    timestamp_ms: int
    partition: int
    wall_s: float


def consume_live(
    settings: Settings,
    *,
    group_id: str,
    partitions: int,
    idle_exit_seconds: float,
    max_wait_seconds: float,
) -> list[ConsumedRecord]:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.raw_topic])
    records: list[ConsumedRecord] = []
    started = time.monotonic()
    last = None
    try:
        while time.monotonic() - started < max_wait_seconds:
            message = consumer.poll(0.2)
            now = time.monotonic()
            if message is None:
                if last is not None and now - last > idle_exit_seconds:
                    break
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    log.error("error de Kafka: %s", message.error())
                continue
            last = now
            _, ts = message.timestamp()
            records.append(
                ConsumedRecord(message.key(), message.value(), ts, message.partition(), now)
            )
            if len(records) % 500 == 0:
                log.info("consumidos %d registros", len(records))
        consumer.commit(asynchronous=False) if records else None
    finally:
        consumer.close()
    log.info("consumo terminado: %d registros", len(records))
    return records


def kafkaio_create_time_stream(
    records: list[ConsumedRecord], *, partitions: int, min_advance_seconds: float = 2.0
) -> TestStream:
    """TestStream con el orden de llegada y el watermark de KafkaIO CreateTime."""
    stream = TestStream()
    per_partition: dict[int, float] = {}
    watermark = float("-inf")
    last_wall = records[0].wall_s if records else 0.0
    for record in records:
        ts = record.timestamp_ms / 1000
        if record.wall_s - last_wall >= 1.0:
            # TestStream solo acepta avances en milisegundos enteros.
            stream.advance_processing_time(
                Duration(micros=int((record.wall_s - last_wall) * 1000) * 1000)
            )
            last_wall = record.wall_s
        stream.add_elements([TimestampedValue((record.key, record.value), ts)])
        per_partition[record.partition] = max(per_partition.get(record.partition, ts), ts)
        if len(per_partition) == partitions:
            candidate = min(per_partition.values())
            if candidate - watermark >= min_advance_seconds:
                watermark = candidate
                stream.advance_watermark_to(watermark)
    return stream.advance_watermark_to_infinity()


class WriteToKafkaDoFn(beam.DoFn):
    """Escritura con confluent-kafka (en el runner oficial se usa WriteToKafka)."""

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

    def setup(self):
        # Import local: el DoFn se serializa y el cliente nativo no es picklable.
        from confluent_kafka import Producer

        self.producer = Producer(
            {"bootstrap.servers": self.bootstrap_servers, "enable.idempotence": True, "acks": "all"}
        )

    def process(self, element):
        key, value = element
        self.producer.produce(self.topic, key=key, value=value)
        self.producer.poll(0)

    def finish_bundle(self):
        self.producer.flush(30)

    def teardown(self):
        self.producer.flush(30)


def run_local(settings: Settings, records: list[ConsumedRecord], *, partitions: int) -> None:
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    with beam.Pipeline(options=options) as pipeline:
        raw = pipeline | "Registros en orden de llegada" >> kafkaio_create_time_stream(
            records, partitions=partitions
        )
        parsed = raw | "Validar contrato" >> beam.ParDo(ParseAndValidate()).with_outputs(
            ParseAndValidate.INVALID, main="valid"
        )
        (
            parsed.invalid
            | "Codificar DLQ" >> beam.Map(invalid_to_kafka_record)
            | "Escribir DLQ"
            >> beam.ParDo(WriteToKafkaDoFn(settings.kafka_bootstrap_servers, settings.dlq_topic))
        )
        (
            build_analytics(parsed.valid, settings)
            | "Codificar resultados" >> beam.Map(stats_to_kafka_record)
            | "Escribir resultados"
            >> beam.ParDo(WriteToKafkaDoFn(settings.kafka_bootstrap_servers, settings.stats_topic))
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("apache_beam").setLevel(logging.WARNING)
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group-id", default="runner-local-v1")
    parser.add_argument("--partitions", type=int, default=6)
    parser.add_argument("--idle-exit", type=float, default=15.0)
    parser.add_argument("--max-wait", type=float, default=900.0)
    args = parser.parse_args()
    records = consume_live(
        settings,
        group_id=args.group_id,
        partitions=args.partitions,
        idle_exit_seconds=args.idle_exit,
        max_wait_seconds=args.max_wait,
    )
    if not records:
        raise SystemExit("no llegaron registros al tópico de entrada")
    started = time.monotonic()
    run_local(settings, records, partitions=args.partitions)
    print(
        json.dumps(
            {"records": len(records), "beam_seconds": round(time.monotonic() - started, 1)},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
