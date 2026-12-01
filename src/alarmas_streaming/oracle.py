"""Oráculo: calcula el resultado final esperado a partir del manifiesto.

Procesa las emisiones en orden de llegada con las mismas reglas que el
pipeline, pero sin Beam, para tener una referencia independiente:

* el watermark se aproxima con el máximo tiempo de evento ya recibido
  (es lo que hace la política CreateTime de KafkaIO en cada partición);
* un evento cuya ventana ya pasó fin + allowed lateness se descarta;
* un event_id repetido dentro de la misma ventana se descarta;
* un registro que no cumple el contrato va a la DLQ.

Solo las ventanas "asentadas" (fin + lateness <= watermark final) tienen un
resultado definitivo; las demás pueden seguir recibiendo panes.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from alarmas_streaming.contracts import ALARM_TYPES, InvalidEvent, decode_event, event_timestamp
from alarmas_streaming.transforms import PANEL_METRIC, ZONE_METRIC


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).isoformat().replace("+00:00", "Z")


@dataclass
class Expectation:
    window_seconds: int
    allowed_lateness_seconds: int
    burst_threshold: int
    final_watermark: float = float("-inf")
    stats: dict[str, dict[str, Any]] = field(default_factory=dict)
    outcomes: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    dropped_too_late: list[dict[str, Any]] = field(default_factory=list)
    duplicates: list[str] = field(default_factory=list)
    late_accepted: list[dict[str, Any]] = field(default_factory=list)

    def is_settled(self, window_end_iso: str) -> bool:
        end = datetime.fromisoformat(window_end_iso.replace("Z", "+00:00")).timestamp()
        return end + self.allowed_lateness_seconds <= self.final_watermark

    def settled(self) -> dict[str, dict[str, Any]]:
        return {k: v for k, v in self.stats.items() if self.is_settled(v["window_end"])}


def expected_results(
    emissions: list[dict[str, Any]],
    *,
    window_seconds: int,
    allowed_lateness_seconds: int,
    burst_threshold: int = 3,
) -> Expectation:
    result = Expectation(window_seconds, allowed_lateness_seconds, burst_threshold)
    seen: set[tuple[str, float]] = set()
    panels_with_alarm: dict[str, set[str]] = defaultdict(set)
    watermark = float("-inf")

    for emission in sorted(emissions, key=lambda e: e["arrival_s"]):
        try:
            event = decode_event(emission["value"].encode(), kafka_key=emission["key"])
        except InvalidEvent:
            result.outcomes["dlq"] += 1
            continue
        ts = event_timestamp(event)
        window_start = ts - ts % window_seconds
        window_end = window_start + window_seconds
        if watermark >= window_end + allowed_lateness_seconds:
            result.outcomes["too_late_dropped"] += 1
            result.dropped_too_late.append(event)
            watermark = max(watermark, ts)
            continue
        if (event["event_id"], window_start) in seen:
            result.outcomes["duplicate_dropped"] += 1
            result.duplicates.append(event["event_id"])
            continue
        seen.add((event["event_id"], window_start))
        if watermark >= window_end:
            result.outcomes["late_accepted"] += 1
            result.late_accepted.append(event)
        result.outcomes["counted"] += 1
        if event.get("source_schema_version") == 1:
            result.outcomes["upcasted_v1"] += 1

        for metric, dimension in (
            (PANEL_METRIC, event["key"]),
            (ZONE_METRIC, event["payload"]["zone"]),
        ):
            aggregate_id = f"{metric}|{dimension}|{_iso(window_start)}"
            row = result.stats.setdefault(
                aggregate_id,
                {
                    "aggregate_id": aggregate_id,
                    "metric_type": metric,
                    "dimension": dimension,
                    "window_start": _iso(window_start),
                    "window_end": _iso(window_end),
                    "signals": 0,
                    "alarms": 0,
                    "by_type": {},
                    "panels_with_alarm": 0,
                },
            )
            row["signals"] += 1
            row["by_type"][event["event_type"]] = row["by_type"].get(event["event_type"], 0) + 1
            if event["event_type"] in ALARM_TYPES:
                row["alarms"] += 1
                panels_with_alarm[aggregate_id].add(event["key"])
                row["panels_with_alarm"] = len(panels_with_alarm[aggregate_id])
            if metric == PANEL_METRIC:
                row["burst"] = row["alarms"] >= burst_threshold
        watermark = max(watermark, ts)

    result.final_watermark = watermark
    result.outcomes = dict(result.outcomes)
    return result
