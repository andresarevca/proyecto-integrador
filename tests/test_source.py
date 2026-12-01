"""Fuente de eventos: reproducibilidad del guion y replay desde archivo."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime

from alarmas_streaming.contracts import decode_event, event_timestamp
from alarmas_streaming.generator import ScenarioConfig, build_scenario, scenario_start
from alarmas_streaming.producer import FILE_ANCHOR, export_scenario, scenario_from_file

START = datetime(2026, 9, 30, 0, 0, tzinfo=UTC)
CONFIG = ScenarioConfig(panels=12, minutes=20, tail_minutes=8)


def test_same_seed_generates_identical_scenario():
    a = build_scenario(START, CONFIG)
    b = build_scenario(START, CONFIG)
    assert [(e.arrival_s, e.key, e.value) for e in a.emissions] == [
        (e.arrival_s, e.key, e.value) for e in b.emissions
    ]


def test_different_seed_changes_traffic():
    a = build_scenario(START, CONFIG)
    b = build_scenario(START, ScenarioConfig(**{**CONFIG.__dict__, "seed": 8}))
    assert [e.value for e in a.emissions] != [e.value for e in b.emissions]


def test_scenario_contains_every_adverse_case():
    kinds = Counter(k for e in build_scenario(START, CONFIG).emissions for k in e.kinds)
    for kind in ("duplicate", "late", "too_late", "invalid", "legacy_v1", "burst", "out_of_order"):
        assert kinds[kind] > 0, kind


def test_emissions_are_in_arrival_order_and_duplicates_share_bytes():
    scenario = build_scenario(START, CONFIG)
    arrivals = [e.arrival_s for e in scenario.emissions]
    assert arrivals == sorted(arrivals)
    by_id: dict[str, set[bytes]] = {}
    for e in scenario.emissions:
        if e.event is not None:
            by_id.setdefault(e.event["event_id"], set()).add(e.value)
    assert all(len(values) == 1 for values in by_id.values())


def test_late_event_arrives_after_its_window_but_within_lateness():
    scenario = build_scenario(START, CONFIG)
    late = next(e for e in scenario.emissions if "late" in e.kinds)
    too_late = next(e for e in scenario.emissions if "too_late" in e.kinds)
    w = CONFIG.window_seconds
    for emission, lower, upper in (
        (late, 0, CONFIG.allowed_lateness_seconds),
        (too_late, CONFIG.allowed_lateness_seconds, 10_000),
    ):
        window_end = (emission.event_offset_s // w + 1) * w
        assert lower < emission.arrival_s - window_end < upper


def test_scenario_start_is_aligned_and_never_in_the_past():
    now = datetime(2026, 9, 30, 1, 2, 3, tzinfo=UTC)
    start = scenario_start(now, 300)
    assert start > now and start.timestamp() % 300 == 0


def test_export_and_replay_from_file_shift_event_time(tmp_path):
    path = tmp_path / "senales.jsonl"
    exported = export_scenario(path, CONFIG)
    replayed = scenario_from_file(path, START, CONFIG)
    assert len(replayed.emissions) == len(exported.emissions)
    shift = START.timestamp() - FILE_ANCHOR.timestamp()
    for original, again in zip(exported.emissions, replayed.emissions, strict=True):
        if original.event is None:
            continue
        decoded = decode_event(again.value, kafka_key=again.key)
        assert decoded["event_id"] == original.event["event_id"]
        assert event_timestamp(decoded) - event_timestamp(original.event) == shift
