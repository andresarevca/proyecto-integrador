"""Transformaciones Beam reutilizables: validación, tiempo de evento, ventanas,
deduplicación y agregación incremental.

Se usan igual desde el pipeline sobre Flink (``pipeline.py``), desde el runner
local sin Java (``local_runner.py``) y desde las pruebas con ``TestStream``.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.coders import BooleanCoder
from apache_beam.metrics import Metrics
from apache_beam.transforms import trigger, window
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec, TimerSpec, on_timer
from apache_beam.transforms.window import TimestampedValue
from apache_beam.utils.timestamp import Duration

from alarmas_streaming.config import Settings
from alarmas_streaming.contracts import ALARM_TYPES, InvalidEvent, decode_event, event_timestamp

log = logging.getLogger("alarmas.beam")
NAMESPACE = "alarmas"

PANEL_METRIC = "panel_5m"
ZONE_METRIC = "zona_5m"
OUTPUT_SCHEMA_VERSION = 1


class ParseAndValidate(beam.DoFn):
    """Decodifica, valida el contrato y separa los inválidos en una salida lateral."""

    INVALID = "invalid"

    def __init__(self) -> None:
        self.valid = Metrics.counter(NAMESPACE, "eventos_validos")
        self.invalid = Metrics.counter(NAMESPACE, "eventos_invalidos")
        self.upcasted = Metrics.counter(NAMESPACE, "eventos_v1_actualizados")

    def process(self, element: tuple[bytes | None, bytes]):
        key, value = element
        try:
            event = decode_event(value, kafka_key=key)
        except InvalidEvent as error:
            self.invalid.inc()
            log.warning("evento inválido -> DLQ: %s", error)
            yield pvalue.TaggedOutput(
                self.INVALID,
                {
                    "error": str(error),
                    "kafka_key": key.decode(errors="replace") if key else None,
                    "raw": value.decode(errors="replace") if isinstance(value, bytes) else value,
                },
            )
            return
        self.valid.inc()
        if event.get("source_schema_version") == 1:
            self.upcasted.inc()
        yield event


def with_event_time(event: dict[str, Any]) -> TimestampedValue:
    """El timestamp de Beam es el event_time del dominio, no el de llegada."""
    return TimestampedValue(event, event_timestamp(event))


def windowing(settings: Settings, *, early_firings: bool = True) -> beam.WindowInto:
    """Ventana fija por tiempo de evento con panes temprano, a tiempo y tardíos.

    * early: cada ``early_firing_seconds`` de procesamiento, para el tablero.
    * on-time: cuando el watermark pasa el fin de la ventana.
    * late: un pane por cada evento tardío aceptado (hasta allowed lateness).
    * ACCUMULATING: cada pane trae el total completo de la ventana, así el sink
      puede reemplazar (upsert) el valor anterior sin sumar dos veces.
    """
    late = trigger.AfterCount(1)
    if early_firings:
        wm_trigger = trigger.AfterWatermark(
            early=trigger.AfterProcessingTime(settings.early_firing_seconds), late=late
        )
    else:
        wm_trigger = trigger.AfterWatermark(late=late)
    return beam.WindowInto(
        window.FixedWindows(settings.window_seconds),
        trigger=wm_trigger,
        accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
        allowed_lateness=Duration(seconds=settings.allowed_lateness_seconds),
    )


class DeduplicateByEventId(beam.DoFn):
    """Deja pasar la primera copia de cada event_id dentro de su ventana.

    El estado vive por (event_id, ventana). Un temporizador de tiempo de evento
    lo libera cuando el watermark pasa fin de ventana + allowed lateness: desde
    ese momento Beam ya no acepta eventos para esa ventana, así que borrar el
    estado no pierde garantías y el estado no crece sin límite.

    Horizonte de deduplicación: desde la primera copia hasta fin de ventana +
    lateness. Una copia que llega después ya sería descartada por tardía.
    """

    SEEN = ReadModifyWriteStateSpec("seen", BooleanCoder())
    EXPIRY = TimerSpec("expiry", TimeDomain.WATERMARK)

    def __init__(self, allowed_lateness_seconds: int) -> None:
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.duplicates = Metrics.counter(NAMESPACE, "duplicados_descartados")

    def process(
        self,
        element: tuple[str, dict[str, Any]],
        window_param=beam.DoFn.WindowParam,
        seen=beam.DoFn.StateParam(SEEN),
        expiry=beam.DoFn.TimerParam(EXPIRY),
    ):
        event_id, event = element
        if seen.read():
            self.duplicates.inc()
            log.info("duplicado descartado: %s (%s)", event_id, event["key"])
            return
        seen.write(True)
        expiry.set(window_param.max_timestamp() + Duration(seconds=self.allowed_lateness_seconds))
        yield event

    @on_timer(EXPIRY)
    def expire(self, seen=beam.DoFn.StateParam(SEEN)):
        seen.clear()


class SignalStatsFn(beam.CombineFn):
    """Agregación incremental de señales por clave (panel o zona).

    El acumulador es pequeño y asociativo: conteo por tipo de evento y el
    conjunto de paneles que tuvieron alarma. Se puede combinar parcialmente
    en cada worker antes del shuffle.
    """

    def create_accumulator(self) -> tuple[dict[str, int], set[str]]:
        return {}, set()

    def add_input(self, accumulator, event):
        counts, panels = accumulator
        counts[event["event_type"]] = counts.get(event["event_type"], 0) + 1
        if event["event_type"] in ALARM_TYPES:
            panels.add(event["key"])
        return counts, panels

    def merge_accumulators(self, accumulators):
        merged_counts: dict[str, int] = {}
        merged_panels: set[str] = set()
        for counts, panels in accumulators:
            for event_type, count in counts.items():
                merged_counts[event_type] = merged_counts.get(event_type, 0) + count
            merged_panels |= panels
        return merged_counts, merged_panels

    def extract_output(self, accumulator) -> dict[str, Any]:
        counts, panels = accumulator
        return {
            "signals": sum(counts.values()),
            "alarms": sum(n for t, n in counts.items() if t in ALARM_TYPES),
            "by_type": dict(sorted(counts.items())),
            "panels_with_alarm": len(panels),
        }


class FormatWindowStats(beam.DoFn):
    """Agrega metadatos de ventana y pane, y la clave de idempotencia."""

    def __init__(self, metric_type: str, burst_threshold: int) -> None:
        self.metric_type = metric_type
        self.burst_threshold = burst_threshold
        self.panes = Metrics.counter(NAMESPACE, f"panes_{metric_type}")

    def process(
        self,
        element,
        window_param=beam.DoFn.WindowParam,
        pane_info=beam.DoFn.PaneInfoParam,
    ):
        dimension, stats = element
        start = window_param.start.to_utc_datetime(has_tz=True).isoformat().replace("+00:00", "Z")
        end = window_param.end.to_utc_datetime(has_tz=True).isoformat().replace("+00:00", "Z")
        self.panes.inc()
        record = {
            "schema_version": OUTPUT_SCHEMA_VERSION,
            # Identifica el resultado lógico, no el intento: todas las
            # revisiones (panes) de la misma ventana comparten esta clave.
            "aggregate_id": f"{self.metric_type}|{dimension}|{start}",
            "metric_type": self.metric_type,
            "dimension": dimension,
            "window_start": start,
            "window_end": end,
            "pane_index": pane_info.index,
            "pane_timing": _timing_name(pane_info.timing),
            **stats,
        }
        if self.metric_type == PANEL_METRIC:
            record["burst"] = stats["alarms"] >= self.burst_threshold
        yield record


def _timing_name(timing) -> str:
    names = {0: "EARLY", 1: "ON_TIME", 2: "LATE", 3: "UNKNOWN"}
    return names.get(int(timing), str(timing))


def build_analytics(valid_events, settings: Settings, *, early_firings: bool = True):
    """Eventos válidos -> estadísticas por panel y por zona, deduplicadas."""
    deduplicated = (
        valid_events
        | "Asignar tiempo de evento" >> beam.Map(with_event_time)
        | "Ventana fija 5 min" >> windowing(settings, early_firings=early_firings)
        | "Clave por event_id" >> beam.Map(lambda event: (event["event_id"], event))
        | "Deduplicar por event_id"
        >> beam.ParDo(DeduplicateByEventId(settings.allowed_lateness_seconds))
    )
    per_panel = (
        deduplicated
        | "Clave por panel" >> beam.Map(lambda event: (event["key"], event))
        | "Combinar por panel" >> beam.CombinePerKey(SignalStatsFn())
        | "Formatear panel" >> beam.ParDo(FormatWindowStats(PANEL_METRIC, settings.burst_threshold))
    )
    per_zone = (
        deduplicated
        | "Clave por zona" >> beam.Map(lambda event: (event["payload"]["zone"], event))
        | "Combinar por zona" >> beam.CombinePerKey(SignalStatsFn())
        | "Formatear zona" >> beam.ParDo(FormatWindowStats(ZONE_METRIC, settings.burst_threshold))
    )
    return (per_panel, per_zone) | "Unir resultados" >> beam.Flatten()


def stats_to_kafka_record(record: dict[str, Any]) -> tuple[bytes, bytes]:
    return (
        record["aggregate_id"].encode(),
        json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(),
    )


def invalid_to_kafka_record(record: dict[str, Any]) -> tuple[bytes, bytes]:
    key = (record.get("kafka_key") or "sin-clave").encode()
    return key, json.dumps(record, sort_keys=True, ensure_ascii=False).encode()
