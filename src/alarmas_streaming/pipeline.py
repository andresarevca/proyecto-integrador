"""Pipeline Kafka -> Beam -> Kafka ejecutado en Flink (runner portable).

Grafo:

    ReadFromKafka (KafkaIO, CreateTime)
      -> ParseAndValidate --inválidos--> WriteToKafka (DLQ)
      -> tiempo de evento -> ventana fija 5 min (early/on-time/late, ACCUMULATING)
      -> deduplicación por event_id (estado + timer)
      -> CombinePerKey por panel y por zona
      -> WriteToKafka (tópico compactado, clave = aggregate_id)

KafkaIO es un conector Java: el expansion service lo incorpora al pipeline
Python y Flink lo ejecuta dentro de los TaskManagers.
"""

from __future__ import annotations

import argparse
import json
import logging
import os

import apache_beam as beam
from apache_beam.io.kafka import ReadFromKafka, WriteToKafka, default_io_expansion_service
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.typehints import KV

from alarmas_streaming.config import Settings
from alarmas_streaming.transforms import (
    ParseAndValidate,
    build_analytics,
    invalid_to_kafka_record,
    stats_to_kafka_record,
)

log = logging.getLogger("pipeline")


def java_kafka_expansion_service():
    """Los stages Java de KafkaIO corren como proceso dentro de Flink."""
    return default_io_expansion_service(
        append_args=[
            "--defaultEnvironmentType=PROCESS",
            '--defaultEnvironmentConfig={"command":"/opt/apache/beam/boot"}',
        ]
    )


class FlinkCheckpointOptions(PipelineOptions):
    """Opción del FlinkRunner (Java) que el SDK Python no declara.

    PortableRunner descarta las opciones no declaradas, así que sin esta clase
    `--checkpointing_interval` nunca llega al job server. Con checkpoints, el
    estado de ventanas, dedup y offsets de KafkaIO sobrevive a un reinicio.
    """

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--checkpointing_interval", type=int, default=None)


def pipeline_options(settings: Settings, *, job_name: str) -> PipelineOptions:
    return PipelineOptions(
        [
            "--runner=PortableRunner",
            f"--job_endpoint={settings.job_endpoint}",
            "--environment_type=PROCESS",
            '--environment_config={"command":"/opt/alarmas/python-sdk/boot"}',
            "--streaming",
            f"--parallelism={settings.parallelism}",
            f"--job_name={job_name}",
            "--experiments=use_sdf_read",
            # Checkpoints de Flink cada 30 s: el estado de ventanas y dedup
            # sobrevive a un reinicio del TaskManager. El resto de la
            # configuración (modo, timeout, pausa) está en
            # docker/flink/flink-conf.yaml.
            "--checkpointing_interval=30000",
        ]
    )


def producer_config(settings: Settings) -> dict[str, str]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "enable.idempotence": "true",
        "acks": "all",
    }


def build_pipeline(
    pipeline: beam.Pipeline,
    settings: Settings,
    *,
    group_id: str,
    max_num_records: int | None = None,
    max_read_time: int | None = None,
):
    expansion_service = java_kafka_expansion_service()
    read_kwargs = {}
    if max_num_records is not None:
        read_kwargs["max_num_records"] = max_num_records
    if max_read_time is not None:
        read_kwargs["max_read_time"] = max_read_time

    raw = pipeline | "Leer señales de Kafka" >> ReadFromKafka(
        consumer_config={
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            # Los offsets viven en el estado de Flink (checkpoints cada 30 s):
            # ante una falla se relee desde el último checkpoint
            # (at-least-once de entrada). No se usa commit_offset_in_finalize:
            # agrega un paso @RequiresStableInput que en el runner portable de
            # Flink rompe el job al completar cada checkpoint.
            "enable.auto.commit": "false",
        },
        topics=[settings.raw_topic],
        # El productor pone event_time como timestamp del registro: el
        # watermark de KafkaIO avanza por tiempo de evento, no de llegada.
        timestamp_policy=ReadFromKafka.create_time_policy,
        expansion_service=expansion_service,
        **read_kwargs,
    )
    parsed = raw | "Validar contrato" >> beam.ParDo(ParseAndValidate()).with_outputs(
        ParseAndValidate.INVALID, main="valid"
    )
    (
        parsed.invalid
        | "Codificar DLQ" >> beam.Map(invalid_to_kafka_record).with_output_types(KV[bytes, bytes])
        # Separa el escritor del stage de lectura de Kafka (que tiene timers).
        | "Separar escritura DLQ" >> beam.Reshuffle()
        | "Escribir DLQ"
        >> WriteToKafka(
            producer_config=producer_config(settings),
            topic=settings.dlq_topic,
            expansion_service=expansion_service,
        )
    )
    stats = build_analytics(parsed.valid, settings)
    (
        stats
        | "Codificar resultados"
        >> beam.Map(stats_to_kafka_record).with_output_types(KV[bytes, bytes])
        | "Escribir resultados"
        >> WriteToKafka(
            producer_config=producer_config(settings),
            topic=settings.stats_topic,
            expansion_service=expansion_service,
        )
    )
    return stats, parsed.invalid


def run(
    *,
    group_id: str = "beam-alarmas-v1",
    max_num_records: int | None = None,
    max_read_time: int | None = None,
    wait: bool = True,
):
    settings = Settings.from_env()
    job_name = os.getenv("BEAM_JOB_NAME", "alarmas-ventanas")
    options = pipeline_options(settings, job_name=job_name)
    pipeline = beam.Pipeline(options=options)
    build_pipeline(
        pipeline,
        settings,
        group_id=group_id,
        max_num_records=max_num_records,
        max_read_time=max_read_time,
    )
    log.info("enviando job %s a %s", job_name, settings.job_endpoint)
    result = pipeline.run()
    if wait:
        result.wait_until_finish()
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group-id", default="beam-alarmas-v1")
    parser.add_argument("--max-num-records", type=int)
    parser.add_argument("--max-read-time", type=int)
    args = parser.parse_args()
    result = run(
        group_id=args.group_id,
        max_num_records=args.max_num_records,
        max_read_time=args.max_read_time,
    )
    print(json.dumps({"state": str(result.state)}))


if __name__ == "__main__":
    main()
