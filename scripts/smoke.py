"""Smoke test end-to-end: productor -> Kafka -> Beam/Flink -> Kafka -> SQLite.

Usa tópicos nuevos con sufijo aleatorio para no depender de corridas
anteriores, envía un escenario corto con duplicados, desorden, tardíos e
inválidos, y termina con código 0 solo si la tabla materializada coincide con
el oráculo en todas las ventanas asentadas.

    docker compose --profile smoke up --build --abort-on-container-exit \
        --exit-code-from smoke smoke
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

SUFFIX = uuid.uuid4().hex[:8]
os.environ["KAFKA_RAW_TOPIC"] = f"smoke.senales.{SUFFIX}"
os.environ["KAFKA_STATS_TOPIC"] = f"smoke.ventanas.{SUFFIX}"
os.environ["KAFKA_DLQ_TOPIC"] = f"smoke.dlq.{SUFFIX}"
os.environ["BEAM_JOB_NAME"] = f"alarmas-smoke-{SUFFIX}"

from alarmas_streaming.admin import create_topics  # noqa: E402
from alarmas_streaming.config import Settings, data_dir  # noqa: E402
from alarmas_streaming.generator import ScenarioConfig, build_scenario, scenario_start  # noqa: E402
from alarmas_streaming.materializer import build_consumer, materialize  # noqa: E402
from alarmas_streaming.oracle import expected_results  # noqa: E402
from alarmas_streaming.pipeline import run  # noqa: E402
from alarmas_streaming.producer import SignalReplay, build_producer, write_manifest  # noqa: E402
from alarmas_streaming.sink import WindowStatsSink  # noqa: E402
from alarmas_streaming.verify import compare  # noqa: E402


def log(message: str) -> None:
    print(f"[smoke {time.strftime('%H:%M:%S')}] {message}", flush=True)


def main() -> None:
    settings = Settings.from_env()
    log(f"tópicos: {create_topics(settings)}")

    result = run(group_id=f"smoke-beam-{SUFFIX}", wait=False)
    deadline = time.monotonic() + 180
    while str(result.state) not in ("RUNNING", "PipelineState.RUNNING"):
        if time.monotonic() > deadline:
            raise SystemExit(f"el job no llegó a RUNNING: {result.state}")
        time.sleep(2)
    log("job Beam en RUNNING; espero 20 s a que KafkaIO asigne particiones")
    time.sleep(20)

    db_path = data_dir() / f"smoke-{SUFFIX}.db"
    sink = WindowStatsSink(db_path)
    stop = threading.Event()
    consumer = build_consumer(settings, f"smoke-sink-{SUFFIX}")
    worker = threading.Thread(
        target=materialize,
        args=(consumer, sink),
        kwargs={"topic": settings.stats_topic, "stop": stop},
        daemon=True,
    )
    worker.start()

    config = ScenarioConfig(
        panels=12,
        minutes=20,
        tail_minutes=8,
        window_seconds=settings.window_seconds,
        allowed_lateness_seconds=settings.allowed_lateness_seconds,
    )
    scenario = build_scenario(scenario_start(datetime.now(UTC)), config)
    manifest_path = data_dir() / f"smoke-{SUFFIX}-manifest.json"
    replay = SignalReplay(
        build_producer(settings.kafka_bootstrap_servers), topic=settings.raw_topic, speedup=40
    )
    log(f"enviando {len(scenario.emissions)} registros (~{scenario.last_arrival_s() / 40:.0f} s)")
    stats = replay.replay(scenario)
    write_manifest(manifest_path, scenario, stats)
    log(f"productor: {json.dumps(stats)}")

    expectation = expected_results(
        [e.as_json() for e in scenario.emissions],
        window_seconds=config.window_seconds,
        allowed_lateness_seconds=config.allowed_lateness_seconds,
        burst_threshold=settings.burst_threshold,
    )
    comparison: dict = {}
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        time.sleep(5)
        reader = WindowStatsSink(db_path)
        comparison = compare(expectation, reader.rows())
        reader.close()
        log(
            f"ventanas asentadas: {comparison['matched']}/{comparison['settled_expected']} "
            f"coinciden, {len(comparison['mismatches'])} pendientes/diferentes"
        )
        if not comparison["mismatches"] and not comparison["unexpected_rows"]:
            break

    stop.set()
    worker.join(timeout=10)
    try:
        result.cancel()
    except Exception as error:  # noqa: BLE001
        log(f"no se pudo cancelar el job: {error}")

    report = {
        "suffix": SUFFIX,
        "outcomes": expectation.outcomes,
        "settled_expected": comparison.get("settled_expected"),
        "matched": comparison.get("matched"),
        "mismatches": comparison.get("mismatches", [])[:10],
    }
    Path("evidencia").mkdir(exist_ok=True)
    Path(f"evidencia/smoke-{SUFFIX}.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    ok = comparison and not comparison["mismatches"] and comparison["settled_expected"] > 0
    log("SMOKE OK" if ok else "SMOKE FALLIDO")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
