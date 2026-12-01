"""Lógica de agregación incremental y sink idempotente."""

from __future__ import annotations

import random

from alarmas_streaming.sink import WindowStatsSink
from alarmas_streaming.transforms import SignalStatsFn


def ev(panel, event_type):
    return {"key": panel, "event_type": event_type}


def test_combine_fn_counts_by_type_and_alarm_panels():
    fn = SignalStatsFn()
    acc = fn.create_accumulator()
    for e in [
        ev("P1", "ALARMA_INTRUSION"),
        ev("P1", "ALARMA_INTRUSION"),
        ev("P2", "PANICO"),
        ev("P2", "TEST_PERIODICO"),
    ]:
        acc = fn.add_input(acc, e)
    out = fn.extract_output(acc)
    assert out == {
        "signals": 4,
        "alarms": 3,
        "by_type": {"ALARMA_INTRUSION": 2, "PANICO": 1, "TEST_PERIODICO": 1},
        "panels_with_alarm": 2,
    }


def test_combine_fn_merge_equals_single_pass():
    """Combinar parciales (como hacen los workers) da lo mismo que un solo paso."""
    fn = SignalStatsFn()
    rng = random.Random(3)
    types = ["ALARMA_INTRUSION", "TEST_PERIODICO", "ARMADO", "PANICO", "FALLA_ENERGIA"]
    events = [ev(f"P{rng.randint(1, 5)}", rng.choice(types)) for _ in range(200)]

    single = fn.create_accumulator()
    for e in events:
        single = fn.add_input(single, e)

    parts = []
    for chunk in (events[:37], events[37:120], events[120:]):
        acc = fn.create_accumulator()
        for e in chunk:
            acc = fn.add_input(acc, e)
        parts.append(acc)
    merged = fn.merge_accumulators(parts)
    assert fn.extract_output(merged) == fn.extract_output(single)


def pane(index, signals, timing="EARLY", aggregate_id="panel_5m|P1|2026-09-29T12:00:00Z"):
    return {
        "aggregate_id": aggregate_id,
        "metric_type": "panel_5m",
        "dimension": "P1",
        "window_start": "2026-09-29T12:00:00Z",
        "window_end": "2026-09-29T12:05:00Z",
        "pane_index": index,
        "pane_timing": timing,
        "signals": signals,
        "alarms": signals,
        "panels_with_alarm": 1,
        "burst": signals >= 3,
        "by_type": {"ALARMA_INTRUSION": signals},
    }


def test_sink_upsert_replaces_with_newer_pane():
    sink = WindowStatsSink(":memory:")
    assert sink.upsert(pane(0, 1))
    assert sink.upsert(pane(1, 3, "ON_TIME"))
    rows = sink.rows()
    assert len(rows) == 1
    assert rows[0]["signals"] == 3 and rows[0]["pane_timing"] == "ON_TIME"
    assert rows[0]["burst"] == 1


def test_sink_ignores_stale_pane_arriving_late():
    sink = WindowStatsSink(":memory:")
    sink.upsert(pane(2, 4, "LATE"))
    assert sink.upsert(pane(0, 1)) is False  # llegó desordenado: no pisa
    assert sink.rows()[0]["signals"] == 4
    assert sink.stale_ignored == 1


def test_sink_is_idempotent_under_redelivery_and_reordering():
    """Reprocesar el tópico (duplicado y desordenado) deja la misma tabla."""
    messages = [
        pane(i, i + 1, aggregate_id=f"panel_5m|P{k}|2026-09-29T12:00:00Z")
        for k in range(5)
        for i in range(3)
    ]
    once = WindowStatsSink(":memory:")
    for m in messages:
        once.upsert(m)

    replayed = WindowStatsSink(":memory:")
    noisy = messages + messages[::-1] + random.Random(1).sample(messages, len(messages))
    for m in noisy:
        replayed.upsert(m)
    assert replayed.snapshot() == once.snapshot()
    assert len(replayed.rows()) == 5
