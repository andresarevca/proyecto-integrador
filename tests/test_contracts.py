"""Contrato de eventos: validación, versionado y claves."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from alarmas_streaming.contracts import (
    InvalidEvent,
    build_event,
    decode_event,
    downgrade_to_v1,
    encode_event,
    make_event_id,
)


def sample(**overrides):
    event = build_event(
        panel_id="PNL-0007",
        event_type="ALARMA_INTRUSION",
        event_time=datetime(2026, 9, 29, 22, 0, 5, tzinfo=UTC),
        sequence=1,
        zone="Villa Morra",
        account_id="CTA-1007",
        sensor_zone=3,
        signal_dbm=-71,
    )
    event.update(overrides)
    return event


def test_v2_event_roundtrip_keeps_contract_fields():
    event = sample()
    decoded = decode_event(encode_event(event), kafka_key=b"PNL-0007")
    for field in ("event_id", "key", "event_time", "event_type", "payload"):
        assert decoded[field] == event[field]
    assert decoded["schema_version"] == 2
    assert decoded["source_schema_version"] == 2


def test_event_id_is_deterministic_and_distinguishes_sequence():
    a = make_event_id("PNL-1", "PANICO", "2026-01-01T00:00:00Z", 1)
    assert a == make_event_id("PNL-1", "PANICO", "2026-01-01T00:00:00Z", 1)
    assert a != make_event_id("PNL-1", "PANICO", "2026-01-01T00:00:00Z", 2)


def test_v1_legacy_event_is_upcast_to_v2():
    legacy = downgrade_to_v1(sample())
    assert "payload" not in legacy and legacy["schema_version"] == 1
    decoded = decode_event(encode_event(legacy), kafka_key="PNL-0007")
    assert decoded["schema_version"] == 2
    assert decoded["source_schema_version"] == 1
    assert decoded["key"] == "PNL-0007"
    assert decoded["payload"]["zone"] == "Villa Morra"
    assert decoded["payload"]["account_id"] is None


def test_event_time_is_normalized_to_utc():
    event = sample(event_time="2026-09-29T19:00:05-03:00")
    assert decode_event(encode_event(event))["event_time"] == "2026-09-29T22:00:05Z"


@pytest.mark.parametrize(
    "mutate,message",
    [
        (lambda e: e.update(schema_version=9), "unsupported schema_version"),
        (lambda e: e.update(event_type="ALARMA_X"), "unknown event_type"),
        (lambda e: e.pop("event_id"), "missing required fields"),
        (lambda e: e["payload"].pop("zone"), "payload.zone"),
        (lambda e: e.update(event_time="2026-09-29T22:00:05"), "no timezone"),
        (lambda e: e.update(event_time="ayer"), "not ISO-8601"),
        (lambda e: e.update(payload="texto"), "payload must be an object"),
    ],
)
def test_contract_violations_raise_invalid_event(mutate, message):
    event = json.loads(encode_event(sample()))
    mutate(event)
    with pytest.raises(InvalidEvent, match=message):
        decode_event(encode_event(event))


def test_malformed_json_is_invalid():
    with pytest.raises(InvalidEvent, match="not valid JSON"):
        decode_event(b'{"schema_version": 2,')


def test_kafka_key_must_match_business_key():
    with pytest.raises(InvalidEvent, match="does not match"):
        decode_event(encode_event(sample()), kafka_key=b"PNL-9999")
