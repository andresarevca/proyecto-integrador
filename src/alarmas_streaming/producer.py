"""Productor: envía el guion sintético (o un replay de archivo) a Kafka.

Modos:

* sintético (por defecto): arma el escenario con una semilla y lo reproduce
  en tiempo real acelerado (``--speedup``), respetando el orden de llegada.
* ``--from-file``: replay histórico de un JSONL exportado. Los tiempos de evento
  se trasladan al presente conservando las distancias entre ellos.
* ``--export``: escribe el guion a un JSONL sin tocar Kafka.

En ambos casos el timestamp del registro Kafka es el ``event_time`` del
dominio, y se escribe un manifiesto con lo enviado para que ``verify`` pueda
calcular el resultado esperado.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event

from confluent_kafka import Producer

from alarmas_streaming.config import Settings, data_dir
from alarmas_streaming.contracts import parse_event_time, to_iso
from alarmas_streaming.generator import (
    Emission,
    Scenario,
    ScenarioConfig,
    build_scenario,
    scenario_start,
)

log = logging.getLogger("productor")

# Ancla fija para los archivos exportados: el replay la traslada al presente.
FILE_ANCHOR = datetime(2026, 1, 1, tzinfo=UTC)


def build_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "receptora-alarmas",
            # Idempotencia del productor: un reintento de red no duplica el
            # registro dentro de la sesión. No evita los duplicados "de negocio"
            # (el panel reenvía la señal): esos los resuelve Beam por event_id.
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "compression.type": "lz4",
            # Mismo particionador que los clientes Java: la partición de un
            # panel es estable aunque cambie el lenguaje del productor.
            "partitioner": "murmur2_random",
        }
    )


def emission_timestamp_ms(emission: Emission, start: datetime) -> int:
    if emission.event is not None:
        return int(parse_event_time(emission.event["event_time"]).timestamp() * 1000)
    return int((start + timedelta(seconds=emission.arrival_s)).timestamp() * 1000)


class SignalReplay:
    """Reproduce emisiones respetando los tiempos lógicos de llegada."""

    def __init__(self, producer: Producer, *, topic: str, speedup: float = 30.0) -> None:
        if speedup <= 0:
            raise ValueError("speedup must be positive")
        self.producer = producer
        self.topic = topic
        self.speedup = speedup
        self.stop_event = Event()
        self.partitions: Counter[int] = Counter()
        self.kinds: Counter[str] = Counter()
        self.errors = 0

    def stop(self) -> None:
        self.stop_event.set()

    def _on_delivery(self, error, message) -> None:
        if error is not None:
            self.errors += 1
            log.error("entrega fallida: %s", error)
        else:
            self.partitions[message.partition()] += 1

    def replay(self, scenario: Scenario, *, realtime: bool = True) -> dict:
        wall_start = time.monotonic()
        total = len(scenario.emissions)
        for index, emission in enumerate(scenario.emissions, start=1):
            if self.stop_event.is_set():
                break
            if realtime:
                due = wall_start + emission.arrival_s / self.speedup
                while not self.stop_event.is_set() and (remaining := due - time.monotonic()) > 0:
                    time.sleep(min(remaining, 0.1))
            self.producer.produce(
                self.topic,
                key=emission.key.encode() if emission.key else None,
                value=emission.value,
                timestamp=emission_timestamp_ms(emission, scenario.start),
                headers={"kinds": ",".join(emission.kinds)},
                on_delivery=self._on_delivery,
            )
            self.producer.poll(0)
            self.kinds.update(emission.kinds)
            if index % 250 == 0 or index == total:
                log.info("enviados %d/%d registros", index, total)
        self.producer.flush(30)
        return {
            "sent": sum(self.partitions.values()),
            "delivery_errors": self.errors,
            "by_kind": dict(sorted(self.kinds.items())),
            "by_partition": dict(sorted(self.partitions.items())),
        }


def write_manifest(path: Path, scenario: Scenario, stats: dict | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    manifest = {
        "start": to_iso(scenario.start),
        "config": scenario.config.__dict__,
        "summary": scenario.summary(),
        "producer": stats,
        "emissions": [emission.as_json() for emission in scenario.emissions],
    }
    path.write_text(json.dumps(manifest, indent=1, ensure_ascii=False))


def load_manifest(path: Path) -> dict:
    return json.loads(path.read_text())


def _shift_value(value: bytes, delta: timedelta) -> bytes:
    """Traslada event_time dentro del JSON; los registros ilegibles quedan igual."""
    try:
        record = json.loads(value)
        shifted = parse_event_time(record["event_time"]) + delta
        record["event_time"] = to_iso(shifted)
        return json.dumps(
            record, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
    except Exception:  # noqa: BLE001 - un registro inválido se reenvía tal cual
        return value


def export_scenario(path: Path, config: ScenarioConfig) -> Scenario:
    scenario = build_scenario(FILE_ANCHOR, config)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as handle:
        for emission in scenario.emissions:
            handle.write(json.dumps(emission.as_json(), ensure_ascii=False) + "\n")
    return scenario


def scenario_from_file(path: Path, start: datetime, config: ScenarioConfig) -> Scenario:
    """Replay histórico: carga el JSONL y lo traslada a ``start``."""
    from alarmas_streaming.contracts import InvalidEvent, decode_event

    delta = start - FILE_ANCHOR
    emissions: list[Emission] = []
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        value = _shift_value(row["value"].encode(), delta)
        try:
            event = decode_event(value, kafka_key=row["key"])
        except InvalidEvent:
            event = None
        emissions.append(
            Emission(
                arrival_s=float(row["arrival_s"]),
                key=row["key"],
                value=value,
                kinds=tuple(row["kinds"]),
                event=event,
            )
        )
    emissions.sort(key=lambda emission: emission.arrival_s)
    return Scenario(start=start, config=config, emissions=emissions)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--panels", type=int, default=36)
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--speedup", type=float, default=30.0)
    parser.add_argument("--no-realtime", action="store_true", help="enviar todo sin esperar")
    parser.add_argument("--from-file", type=Path, help="replay de un JSONL exportado")
    parser.add_argument("--export", type=Path, help="solo exportar el guion a JSONL")
    parser.add_argument("--manifest", type=Path, default=data_dir() / "manifest.json")
    args = parser.parse_args()

    config = ScenarioConfig(
        seed=args.seed,
        panels=args.panels,
        minutes=args.minutes,
        window_seconds=settings.window_seconds,
        allowed_lateness_seconds=settings.allowed_lateness_seconds,
    )
    if args.export:
        scenario = export_scenario(args.export, config)
        print(json.dumps({"exported": str(args.export), **scenario.summary()}, indent=2))
        return

    start = scenario_start(datetime.now(UTC), settings.window_seconds)
    if args.from_file:
        scenario = scenario_from_file(args.from_file, start, config)
    else:
        scenario = build_scenario(start, config)
    log.info(
        "escenario: inicio=%s, %d registros, %.0f s lógicos -> %.0f s de reloj (x%.0f)",
        to_iso(start),
        len(scenario.emissions),
        scenario.last_arrival_s(),
        scenario.last_arrival_s() / args.speedup,
        args.speedup,
    )
    write_manifest(args.manifest, scenario)
    replay = SignalReplay(
        build_producer(settings.kafka_bootstrap_servers),
        topic=settings.raw_topic,
        speedup=args.speedup,
    )
    signal.signal(signal.SIGTERM, lambda *_: replay.stop())
    signal.signal(signal.SIGINT, lambda *_: replay.stop())
    stats = replay.replay(scenario, realtime=not args.no_realtime)
    write_manifest(args.manifest, scenario, stats)
    print(json.dumps({"start": to_iso(start), **stats}, indent=2))


if __name__ == "__main__":
    main()
