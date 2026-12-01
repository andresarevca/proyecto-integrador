"""Evidencia de idempotencia del sink ante reentrega y desorden.

1. Toma una foto del estado lógico de la tabla materializada.
2. Relee TODO el tópico de resultados con un grupo nuevo y lo aplica otra vez
   sobre la misma tabla (simula que el consumidor cayó antes de confirmar
   offsets y reprocesa: at-least-once).
3. Aplica los mismos mensajes en orden inverso sobre una tabla vacía (simula
   panes que llegan desordenados).
4. Las tres fotos deben ser idénticas.

    python scripts/replay_idempotency.py
"""

from __future__ import annotations

import json
import sys
import time
import uuid

from confluent_kafka import Consumer

from alarmas_streaming.config import Settings
from alarmas_streaming.sink import WindowStatsSink


def read_all(settings: Settings) -> list[dict]:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"replay-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.stats_topic])
    messages, idle_since = [], time.monotonic()
    while time.monotonic() - idle_since < 8:
        batch = consumer.consume(500, timeout=1.0)
        batch = [m for m in batch if not m.error()]
        if batch:
            idle_since = time.monotonic()
            messages += [json.loads(m.value()) for m in batch]
    consumer.close()
    return messages


def main() -> None:
    settings = Settings.from_env()
    sink = WindowStatsSink(settings.serving_db)
    before = sink.snapshot()
    messages = read_all(settings)

    applied_again = sum(sink.upsert(m) for m in messages)
    after_redelivery = sink.snapshot()
    sink.close()

    reversed_sink = WindowStatsSink(":memory:")
    for message in reversed(messages):
        reversed_sink.upsert(message)
    after_reverse = reversed_sink.snapshot()

    report = {
        "mensajes_releidos": len(messages),
        "filas_logicas_antes": len(before),
        "filas_logicas_tras_reentrega": len(after_redelivery),
        "revisiones_reaplicadas": applied_again,
        "panes_viejos_ignorados_en_orden_inverso": reversed_sink.stale_ignored,
        "estado_identico_tras_reentrega": before == after_redelivery,
        "estado_identico_en_orden_inverso": before == after_reverse,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    ok = report["estado_identico_tras_reentrega"] and report["estado_identico_en_orden_inverso"]
    print("IDEMPOTENCIA OK" if ok else "IDEMPOTENCIA FALLIDA")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
