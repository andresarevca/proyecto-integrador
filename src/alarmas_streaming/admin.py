"""Administración y observabilidad de Kafka.

python -m alarmas_streaming.admin create     # crea los tópicos (idempotente)
python -m alarmas_streaming.admin inspect    # offsets por partición y lag por grupo
python -m alarmas_streaming.admin peek --topic alarmas.senales.dlq.v1 --limit 10
"""

from __future__ import annotations

import argparse
import json

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from alarmas_streaming.config import (
    DLQ_PARTITIONS,
    RAW_PARTITIONS,
    STATS_PARTITIONS,
    Settings,
)

DAY_MS = 24 * 3600 * 1000


def topic_specs(settings: Settings) -> list[NewTopic]:
    return [
        # Entrada: fuente de verdad para replay; 7 días de retención.
        NewTopic(
            settings.raw_topic,
            RAW_PARTITIONS,
            1,
            config={
                "retention.ms": str(7 * DAY_MS),
                "message.timestamp.type": "CreateTime",
                # El replay acelera el tiempo de evento: se admite hasta 1 día
                # de adelanto respecto del reloj del broker.
                "message.timestamp.after.max.ms": str(DAY_MS),
            },
        ),
        # Resultados: compactado por aggregate_id -> el tópico converge a la
        # última revisión de cada ventana, como una tabla.
        NewTopic(
            settings.stats_topic,
            STATS_PARTITIONS,
            1,
            config={"cleanup.policy": "compact", "min.compaction.lag.ms": "60000"},
        ),
        # DLQ: una partición basta (volumen bajo), 14 días para revisión manual.
        NewTopic(settings.dlq_topic, DLQ_PARTITIONS, 1, config={"retention.ms": str(14 * DAY_MS)}),
    ]


def create_topics(settings: Settings) -> dict[str, str]:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    results = {}
    for topic, future in admin.create_topics(topic_specs(settings)).items():
        try:
            future.result(timeout=20)
            results[topic] = "creado"
        except KafkaException as error:
            if "TOPIC_ALREADY_EXISTS" in str(error) or "already exists" in str(error):
                results[topic] = "ya existía"
            else:
                raise
    return results


def inspect(settings: Settings, groups: list[str]) -> dict:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    probe = Consumer(
        {"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": "inspector"}
    )
    report: dict = {"topics": {}, "groups": {}}
    for topic in (settings.raw_topic, settings.stats_topic, settings.dlq_topic):
        if topic not in metadata.topics:
            report["topics"][topic] = "no existe"
            continue
        partitions = {}
        for partition in sorted(metadata.topics[topic].partitions):
            low, high = probe.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            partitions[partition] = high - low
        report["topics"][topic] = {
            "mensajes_por_particion": partitions,
            "total": sum(partitions.values()),
        }
    probe.close()
    for group in groups:
        consumer = Consumer(
            {"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": group}
        )
        lags = {}
        for topic in (settings.raw_topic, settings.stats_topic):
            if topic not in metadata.topics:
                continue
            tps = [TopicPartition(topic, p) for p in metadata.topics[topic].partitions]
            try:
                committed = consumer.committed(tps, timeout=10)
            except KafkaException:
                continue
            total = 0
            has_commit = False
            for tp in committed:
                _, high = consumer.get_watermark_offsets(tp, timeout=10)
                if tp.offset >= 0:
                    has_commit = True
                    total += high - tp.offset
            if has_commit:
                lags[topic] = total
        consumer.close()
        report["groups"][group] = lags or "sin offsets confirmados"
    return report


def peek(settings: Settings, topic: str, limit: int, grep: str | None = None) -> list[dict]:
    """Lee mensajes desde el principio sin confirmar offsets (solo observación)."""
    import time
    import uuid

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"peek-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    found: list[dict] = []
    idle_since = time.monotonic()
    while len(found) < limit and time.monotonic() - idle_since < 6:
        message = consumer.poll(0.5)
        if message is None or message.error():
            continue
        idle_since = time.monotonic()
        value = message.value().decode(errors="replace")
        if grep and grep not in value and grep not in (message.key() or b"").decode():
            continue
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            pass
        found.append(
            {
                "partition": message.partition(),
                "offset": message.offset(),
                "key": (message.key() or b"").decode(errors="replace"),
                "value": value,
            }
        )
    consumer.close()
    return found


def main() -> None:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("create", "inspect", "peek"))
    parser.add_argument("--topic", help="peek: tópico a leer (por defecto el de resultados)")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--grep", help="peek: solo mensajes que contengan este texto")
    parser.add_argument(
        "--group",
        action="append",
        default=None,
        help="grupo de consumidores a inspeccionar (repetible)",
    )
    args = parser.parse_args()
    if args.command == "create":
        print(json.dumps(create_topics(settings), indent=2, ensure_ascii=False))
    elif args.command == "peek":
        topic = args.topic or settings.stats_topic
        for row in peek(settings, topic, args.limit, args.grep):
            print(json.dumps(row, ensure_ascii=False))
    else:
        groups = args.group or ["beam-alarmas-v1", "materializador-sqlite-v1"]
        print(json.dumps(inspect(settings, groups), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
