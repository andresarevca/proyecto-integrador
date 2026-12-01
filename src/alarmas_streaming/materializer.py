"""Consumidor del tópico de resultados que materializa en SQLite.

Semántica: lee, aplica el upsert idempotente y recién después confirma el
offset en Kafka. Si el proceso cae entre el upsert y el commit, al reiniciar
vuelve a leer esos mensajes y el upsert los absorbe sin cambiar la tabla:
at-least-once de entrega con resultado efectivamente único.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from threading import Event

from confluent_kafka import Consumer, KafkaError

from alarmas_streaming.config import Settings
from alarmas_streaming.sink import WindowStatsSink

log = logging.getLogger("materializador")


def build_consumer(settings: Settings, group_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )


def materialize(
    consumer: Consumer,
    sink: WindowStatsSink,
    *,
    topic: str,
    stop: Event,
    idle_exit_seconds: float | None = None,
) -> dict[str, int]:
    consumer.subscribe([topic])
    applied = errors = 0
    last_message = time.monotonic()
    while not stop.is_set():
        messages = consumer.consume(num_messages=500, timeout=1.0)
        if not messages:
            if (
                idle_exit_seconds is not None
                and time.monotonic() - last_message > idle_exit_seconds
            ):
                break
            continue
        last_message = time.monotonic()
        for message in messages:
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    errors += 1
                    log.error("error de Kafka: %s", message.error())
                continue
            try:
                record = json.loads(message.value())
                ok = sink.upsert(record)
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                errors += 1
                log.error("resultado ilegible en offset %s: %s", message.offset(), error)
                continue
            applied += int(ok)
            log.info(
                "%s %s pane=%s(%s) señales=%s alarmas=%s%s",
                "UPSERT " if ok else "IGNORADO",
                record["aggregate_id"],
                record["pane_index"],
                record["pane_timing"],
                record["signals"],
                record["alarms"],
                "  <- RÁFAGA" if record.get("burst") else "",
            )
        consumer.commit(asynchronous=False)
    return {
        "messages_seen": sink.messages_seen,
        "applied": applied,
        "stale_ignored": sink.stale_ignored,
        "errors": errors,
        "logical_rows": len(sink.rows()),
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group-id", default="materializador-sqlite-v1")
    parser.add_argument("--db", default=settings.serving_db)
    parser.add_argument(
        "--idle-exit", type=float, help="terminar tras N segundos sin mensajes (modo lote)"
    )
    args = parser.parse_args()
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    sink = WindowStatsSink(args.db)
    consumer = build_consumer(settings, args.group_id)
    log.info("materializando %s -> %s", settings.stats_topic, args.db)
    try:
        stats = materialize(
            consumer, sink, topic=settings.stats_topic, stop=stop, idle_exit_seconds=args.idle_exit
        )
    finally:
        consumer.close()
        sink.close()
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
