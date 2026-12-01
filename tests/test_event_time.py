"""Tiempo de evento, ventanas, duplicados y tardíos con TestStream.

Los escenarios reproducen con watermark explícito lo que pasa en Flink:

    ventana w0 = [00:00, 05:00)   allowed lateness = 2 min -> se descarta desde 07:00

    llegada   evento            event_time  watermark   resultado esperado
    1         e1 intrusión      00:10       00:00       cuenta
    2         e2 intrusión      00:50       00:00       cuenta
    3         e1 (reintento)    00:10       01:00       duplicado: no cuenta
    4         e4 test (w1)      05:20       04:50       cuenta en w1
    5         e3 armado         04:40       04:50       fuera de orden, a tiempo
    --        watermark -> 06:00: pane ON_TIME de w0 con 3 señales
    6         e5 incendio       03:20       06:00       tardío aceptado: pane LATE con 4
    7         e1 (2º reintento) 00:10       06:10       duplicado tardío: sin pane nuevo
    --        watermark -> 07:30
    8         e6 intrusión      01:40       07:30       demasiado tardío: descartado
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import apache_beam as beam
import pytest
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.transforms.window import TimestampedValue

from alarmas_streaming.config import Settings
from alarmas_streaming.contracts import build_event, encode_event, event_timestamp
from alarmas_streaming.transforms import (
    PANEL_METRIC,
    ZONE_METRIC,
    ParseAndValidate,
    build_analytics,
)

BASE = datetime(2026, 9, 29, 12, 0, tzinfo=UTC)  # borde exacto de ventana de 5 min
SETTINGS = Settings(window_seconds=300, allowed_lateness_seconds=120, burst_threshold=3)


def at(seconds: float) -> float:
    return (BASE + timedelta(seconds=seconds)).timestamp()


def signal(seq: int, event_type: str, offset: float, panel: str = "PNL-0001", zone: str = "Centro"):
    return build_event(
        panel_id=panel,
        event_type=event_type,
        event_time=BASE + timedelta(seconds=offset),
        sequence=seq,
        zone=zone,
        account_id="CTA-1",
        sensor_zone=1,
        signal_dbm=-70,
    )


def element(event):
    """El elemento entra al stream con su tiempo de evento."""
    return TimestampedValue(event, event_timestamp(event))


def streaming_options():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    return options


def run_stream(stream: TestStream, check):
    with TestPipeline(options=streaming_options()) as pipeline:
        events = pipeline | stream
        results = build_analytics(events, SETTINGS, early_firings=False)
        assert_that(results, check)


def panes(records, metric=PANEL_METRIC, dimension="PNL-0001", window_start=None):
    selected = [
        r
        for r in records
        if r["metric_type"] == metric
        and r["dimension"] == dimension
        and (window_start is None or r["window_start"] == window_start)
    ]
    return sorted(selected, key=lambda r: r["pane_index"])


W0 = "2026-09-29T12:00:00Z"
W1 = "2026-09-29T12:05:00Z"

e1 = signal(1, "ALARMA_INTRUSION", 10)
e2 = signal(2, "ALARMA_INTRUSION", 50)
e3 = signal(3, "ARMADO", 280)
e4 = signal(4, "TEST_PERIODICO", 320)
e5 = signal(5, "ALARMA_INCENDIO", 200)
e6 = signal(6, "ALARMA_INTRUSION", 100)


def full_scenario() -> TestStream:
    return (
        TestStream()
        .advance_watermark_to(at(0))
        .add_elements([element(e1), element(e2)])
        .advance_watermark_to(at(60))
        .add_elements([element(e1)])  # reintento del panel
        .advance_watermark_to(at(290))
        .add_elements([element(e4), element(e3)])  # e3 llega después que e4
        .advance_watermark_to(at(360))  # cierra w0: pane ON_TIME
        .add_elements([element(e5)])  # tardío dentro del lateness
        .advance_watermark_to(at(370))
        .add_elements([element(e1)])  # duplicado que llega tarde
        .advance_watermark_to(at(450))  # w0 ya expiró (300 + 120)
        .add_elements([element(e6)])  # demasiado tardío
        .advance_watermark_to_infinity()
    )


def test_on_time_pane_counts_out_of_order_event_and_ignores_duplicate():
    def check(records):
        w0 = panes(records, window_start=W0)
        assert w0[0]["pane_timing"] == "ON_TIME"
        assert w0[0]["signals"] == 3  # e1, e2, e3 (e1 una sola vez)
        assert w0[0]["by_type"] == {"ALARMA_INTRUSION": 2, "ARMADO": 1}
        assert w0[0]["burst"] is False

    run_stream(full_scenario(), check)


def test_late_event_within_lateness_emits_accumulated_late_pane():
    def check(records):
        w0 = panes(records, window_start=W0)
        assert [p["pane_timing"] for p in w0] == ["ON_TIME", "LATE"]
        assert [p["pane_index"] for p in w0] == [0, 1]
        late = w0[-1]
        # ACCUMULATING: el pane tardío trae el total completo, no el delta.
        assert late["signals"] == 4
        assert late["alarms"] == 3
        assert late["burst"] is True  # 3 alarmas en la ventana

    run_stream(full_scenario(), check)


def test_late_duplicate_and_too_late_event_do_not_change_result():
    def check(records):
        w0 = panes(records, window_start=W0)
        # Solo dos panes: ni el duplicado tardío ni e6 (fuera del lateness)
        # generan una revisión.
        assert len(w0) == 2
        assert all(p["by_type"].get("ALARMA_INTRUSION") == 2 for p in w0)
        assert e6["event_id"] not in str(records)

    run_stream(full_scenario(), check)


def test_other_window_and_zone_aggregates():
    def check(records):
        w1 = panes(records, window_start=W1)
        assert len(w1) == 1 and w1[0]["signals"] == 1
        zone_w0 = panes(records, metric=ZONE_METRIC, dimension="Centro", window_start=W0)
        assert zone_w0[-1]["signals"] == 4
        assert zone_w0[-1]["panels_with_alarm"] == 1
        ids = {r["aggregate_id"] for r in records}
        assert f"{PANEL_METRIC}|PNL-0001|{W0}" in ids
        assert f"{ZONE_METRIC}|Centro|{W0}" in ids

    run_stream(full_scenario(), check)


def test_duplicates_are_scoped_per_window_and_per_event_id():
    # Mismo panel, dos eventos distintos con igual contenido pero distinto
    # event_id: ambos cuentan. Dedup no confunde "parecido" con "igual".
    a = signal(10, "ALARMA_INTRUSION", 30)
    b = signal(11, "ALARMA_INTRUSION", 30)
    stream = (
        TestStream()
        .advance_watermark_to(at(0))
        .add_elements([element(a), element(b), element(a), element(b)])
        .advance_watermark_to_infinity()
    )

    def check(records):
        w0 = panes(records, window_start=W0)
        assert w0[-1]["alarms"] == 2

    run_stream(stream, check)


def test_early_panes_with_processing_time_are_accumulating():
    stream = (
        TestStream()
        .advance_watermark_to(at(0))
        .add_elements([element(e1)])
        .advance_processing_time(11)
        .add_elements([element(e2)])
        .advance_processing_time(11)
        .advance_watermark_to_infinity()
    )

    def check(records):
        w0 = panes(records, window_start=W0)
        timings = [p["pane_timing"] for p in w0]
        assert "EARLY" in timings and timings[-1] == "ON_TIME"
        signals = [p["signals"] for p in w0]
        assert signals == sorted(signals)  # nunca retrocede
        assert signals[-1] == 2

    with TestPipeline(options=streaming_options()) as pipeline:
        results = build_analytics(pipeline | stream, SETTINGS, early_firings=True)
        assert_that(results, check)


@pytest.mark.parametrize(
    "raw,key",
    [
        (b"{not json", b"PNL-0001"),
        (encode_event({**e1, "schema_version": 9}), b"PNL-0001"),
        (encode_event(e1), b"PNL-0002"),
    ],
)
def test_invalid_records_go_to_side_output(raw, key):
    with TestPipeline() as pipeline:
        parsed = (
            pipeline
            | beam.Create([(key, raw), (b"PNL-0001", encode_event(e2))])
            | beam.ParDo(ParseAndValidate()).with_outputs(ParseAndValidate.INVALID, main="valid")
        )
        assert_that(
            parsed.valid | "ids" >> beam.Map(lambda e: e["event_id"]),
            lambda ids: ids == [e2["event_id"]] or pytest.fail(ids),
            label="valid",
        )
        assert_that(
            parsed.invalid | "count" >> beam.combiners.Count.Globally(),
            lambda counts: counts == [1] or pytest.fail(counts),
            label="invalid",
        )
