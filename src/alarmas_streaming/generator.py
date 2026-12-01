"""Generador sintético y reproducible de señales de alarma.

El generador produce un *guion* de emisiones: qué registro se envía a Kafka y
en qué momento lógico llega a la receptora. Todo es relativo a un instante
``start`` y está controlado por una semilla, así que dos corridas con la misma
semilla generan exactamente los mismos eventos, ids y anomalías.

Además del tráfico normal, el guion inyecta anomalías con un propósito
verificable:

* ``duplicate``   reintento del panel: mismo event_id y mismos bytes.
* ``out_of_order`` llega después que eventos posteriores, dentro de la ventana.
* ``late``        llega después del cierre de su ventana pero dentro del
                  allowed lateness: debe producir un pane tardío.
* ``too_late``    llega después de fin de ventana + lateness: Beam lo descarta.
* ``invalid``     viola el contrato: debe terminar en la DLQ.
* ``legacy_v1``   panel con firmware viejo que emite el esquema v1.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from alarmas_streaming.contracts import build_event, downgrade_to_v1, encode_event

ZONES = ("Centro", "Villa Morra", "Recoleta", "Sajonia", "Trinidad", "San Vicente")
LEGACY_PANELS = frozenset({"PNL-0005", "PNL-0017", "PNL-0029"})
DEFECTIVE_PANEL = "PNL-0013"


@dataclass(frozen=True)
class ScenarioConfig:
    seed: int = 7
    panels: int = 36
    minutes: int = 30  # duración del tráfico con anomalías
    tail_minutes: int = 10  # latidos finales para que el watermark cierre ventanas
    heartbeat_seconds: int = 60  # TEST_PERIODICO de cada panel
    alarm_rate_per_minute: float = 0.02
    duplicate_rate: float = 0.03
    jitter_seconds: float = 6.0  # retardo de red normal
    out_of_order_rate: float = 0.03
    window_seconds: int = 300
    allowed_lateness_seconds: int = 120


@dataclass
class Emission:
    """Un registro que el productor envía a Kafka."""

    arrival_s: float  # segundos lógicos desde start en que llega a la receptora
    key: str | None
    value: bytes
    kinds: tuple[str, ...] = ()
    event: dict[str, Any] | None = None  # None para registros inválidos
    event_offset_s: float | None = None

    def as_json(self) -> dict[str, Any]:
        return {
            "arrival_s": round(self.arrival_s, 3),
            "key": self.key,
            "value": self.value.decode(errors="replace"),
            "kinds": list(self.kinds),
        }


@dataclass
class Scenario:
    start: datetime
    config: ScenarioConfig
    emissions: list[Emission] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        counts: dict[str, int] = {"total_records": len(self.emissions)}
        for emission in self.emissions:
            for kind in emission.kinds:
                counts[kind] = counts.get(kind, 0) + 1
        counts["distinct_valid_events"] = len(
            {e.event["event_id"] for e in self.emissions if e.event is not None}
        )
        return counts

    def last_arrival_s(self) -> float:
        return max(e.arrival_s for e in self.emissions)


def panel_ids(count: int) -> list[str]:
    return [f"PNL-{i:04d}" for i in range(1, count + 1)]


def panel_zone(panel_id: str) -> str:
    return ZONES[int(panel_id.split("-")[1]) % len(ZONES)]


class _Builder:
    def __init__(self, config: ScenarioConfig, start: datetime) -> None:
        self.config = config
        self.start = start
        self.random = random.Random(config.seed)
        self.sequence = 0
        self.emissions: list[Emission] = []

    def event(self, panel_id: str, event_type: str, offset_s: float) -> dict[str, Any]:
        self.sequence += 1
        number = int(panel_id.split("-")[1])
        return build_event(
            panel_id=panel_id,
            event_type=event_type,
            event_time=self.start + timedelta(seconds=round(offset_s, 3)),
            sequence=self.sequence,
            zone=panel_zone(panel_id),
            account_id=f"CTA-{1000 + number}",
            sensor_zone=1 + (self.sequence % 8),
            signal_dbm=-self.random.randint(55, 95),
        )

    def emit(self, event: dict[str, Any], offset_s: float, delay_s: float, *kinds: str) -> Emission:
        kinds_list = list(kinds) or ["normal"]
        if event["key"] in LEGACY_PANELS:
            value = encode_event(downgrade_to_v1(event))
            kinds_list.append("legacy_v1")
        else:
            value = encode_event(event)
        emission = Emission(
            arrival_s=offset_s + delay_s,
            key=event["key"],
            value=value,
            kinds=tuple(kinds_list),
            event=event,
            event_offset_s=offset_s,
        )
        self.emissions.append(emission)
        return emission

    def duplicate(self, original: Emission, extra_delay_s: float, *kinds: str) -> None:
        self.emissions.append(
            Emission(
                arrival_s=original.arrival_s + extra_delay_s,
                key=original.key,
                value=original.value,
                kinds=("duplicate", *kinds),
                event=original.event,
                event_offset_s=original.event_offset_s,
            )
        )

    def invalid(self, arrival_s: float, key: str | None, value: bytes, reason: str) -> None:
        self.emissions.append(
            Emission(arrival_s=arrival_s, key=key, value=value, kinds=("invalid", reason))
        )

    def jitter(self) -> float:
        return self.random.uniform(0.2, self.config.jitter_seconds)


def build_scenario(start: datetime, config: ScenarioConfig | None = None) -> Scenario:
    """Arma el guion completo, ordenado por llegada."""
    config = config or ScenarioConfig()
    b = _Builder(config, start)
    panels = panel_ids(config.panels)
    horizon = (config.minutes + config.tail_minutes) * 60
    window = config.window_seconds
    lateness = config.allowed_lateness_seconds

    # 1. Tráfico normal: latido periódico, armado/desarmado y alarmas aleatorias.
    for panel in panels:
        phase = b.random.uniform(0, config.heartbeat_seconds)
        t = phase
        while t < horizon:
            b.emit(b.event(panel, "TEST_PERIODICO", t), t, b.jitter())
            t += config.heartbeat_seconds
        for _ in range(2):
            t = b.random.uniform(0, config.minutes * 60)
            b.emit(b.event(panel, b.random.choice(("ARMADO", "DESARMADO")), t), t, b.jitter())
        for minute in range(config.minutes):
            if panel == DEFECTIVE_PANEL:
                continue
            if b.random.random() < config.alarm_rate_per_minute:
                t = minute * 60 + b.random.uniform(0, 59)
                kind = b.random.choice(("ALARMA_INTRUSION", "ALARMA_INTRUSION", "FALLA_ENERGIA"))
                b.emit(b.event(panel, kind, t), t, b.jitter())

    # 2. Ráfaga: sensor defectuoso que dispara 6 intrusiones en la ventana 2.
    burst_start = 2 * window + 60
    for i in range(6):
        t = burst_start + i * 25
        b.emit(b.event(DEFECTIVE_PANEL, "ALARMA_INTRUSION", t), t, b.jitter(), "burst")

    # 3. Pánico real en Sajonia, con dos reintentos del panel (duplicados).
    panic_t = 3 * window + 95
    panic = b.emit(b.event("PNL-0003", "PANICO", panic_t), panic_t, 1.0, "scripted")
    b.duplicate(panic, 4.0, "scripted")
    # El segundo reintento llega después del cierre de la ventana, dentro del
    # lateness: la deduplicación todavía tiene el id en su estado.
    b.duplicate(panic, (4 * window - panic_t) + 45, "scripted_after_close")

    # 4. Evento tardío dentro del lateness (corte de GPRS de ~1 minuto).
    late_t = 1 * window + 150
    late_delay = (2 * window - late_t) + 60  # llega 60 s después del fin de ventana
    b.emit(b.event("PNL-0021", "ALARMA_INCENDIO", late_t), late_t, late_delay, "late")

    # 5. Evento demasiado tardío: llega 3 minutos después de fin + lateness.
    too_late_t = 3 * window + 200
    too_late_delay = (4 * window + lateness - too_late_t) + 180
    b.emit(
        b.event("PNL-0030", "ALARMA_INTRUSION", too_late_t), too_late_t, too_late_delay, "too_late"
    )

    # 6. Registros inválidos: deben terminar en la DLQ.
    base = 4 * window + 30
    b.invalid(base, "PNL-0002", b'{"schema_version": 2, "event_id": ', "malformed_json")
    good = b.event("PNL-0004", "ALARMA_INTRUSION", base)
    bad_type = {**good, "event_type": "ALARMA_DESCONOCIDA", "event_id": good["event_id"] + "x"}
    b.invalid(base + 2, "PNL-0004", encode_event(bad_type), "unknown_event_type")
    no_zone = json.loads(encode_event(b.event("PNL-0006", "ARMADO", base + 3)))
    no_zone["payload"].pop("zone")
    b.invalid(base + 4, "PNL-0006", encode_event(no_zone), "missing_zone")
    naive = b.event("PNL-0008", "DESARMADO", base + 5)
    naive["event_time"] = naive["event_time"].replace("Z", "")
    b.invalid(base + 6, "PNL-0008", encode_event(naive), "timestamp_without_tz")
    future = {**b.event("PNL-0010", "ARMADO", base + 7), "schema_version": 9}
    b.invalid(base + 8, "PNL-0010", encode_event(future), "unknown_schema_version")
    mismatch = b.event("PNL-0012", "ARMADO", base + 9)
    b.invalid(base + 10, "PNL-0099", encode_event(mismatch), "key_mismatch")

    # 7. Duplicados aleatorios (reintentos del productor) y desorden acotado.
    normals = [
        e for e in b.emissions if e.kinds == ("normal",) or e.kinds == ("normal", "legacy_v1")
    ]
    for emission in list(normals):
        if emission.event_offset_s is not None and emission.event_offset_s > config.minutes * 60:
            continue
        roll = b.random.random()
        if roll < config.duplicate_rate:
            b.duplicate(emission, b.random.uniform(0.5, 20.0))
        elif roll < config.duplicate_rate + config.out_of_order_rate:
            # Llega 25-45 s tarde: después de eventos posteriores del mismo
            # panel/partición, pero lejos del límite de lateness.
            emission.arrival_s += b.random.uniform(25.0, 45.0)
            emission.kinds = ("out_of_order", *emission.kinds[1:])

    b.emissions.sort(key=lambda e: e.arrival_s)
    return Scenario(start=start, config=config, emissions=b.emissions)


def scenario_start(now: datetime, window_seconds: int = 300) -> datetime:
    """Alinea el inicio con el próximo borde de ventana.

    Así la ventana ``k`` del guion coincide con una ventana fija de Beam y el
    tiempo de evento nunca queda por detrás del reloj de pared, algo que la
    política ``CreateTime`` de KafkaIO interpretaría como datos atrasados.
    """
    epoch = int(now.timestamp())
    aligned = epoch - epoch % window_seconds + window_seconds
    return datetime.fromtimestamp(aligned, tz=now.tzinfo)
