"""Contrato de eventos de la central de monitoreo de alarmas.

Cada señal que un panel envía a la receptora se publica en Kafka como un sobre
JSON (versión 2 del esquema):

    {
      "schema_version": 2,
      "event_id":   "3f0c...",            # único y estable: sirve para deduplicar
      "key":        "PNL-0007",           # panel_id: clave de negocio y de partición
      "event_time": "2026-09-29T22:00:05Z",  # cuándo ocurrió en el panel (UTC)
      "event_type": "ALARMA_INTRUSION",
      "payload": {"account_id": "CTA-1007", "zone": "Villa Morra",
                  "sensor_zone": 3, "signal_dbm": -71}
    }

Evolución del esquema: los paneles con firmware viejo (receptora legada) siguen
emitiendo la versión 1, un JSON plano sin sobre. El decodificador la
"sube" (upcast) a la versión 2 completando con ``None`` los campos que la v1 no
tenía. Una versión desconocida no se adivina: va a la DLQ.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

CURRENT_SCHEMA_VERSION = 2
SUPPORTED_SCHEMA_VERSIONS = frozenset({1, 2})

ALARM_TYPES = frozenset({"ALARMA_INTRUSION", "ALARMA_INCENDIO", "PANICO"})
EVENT_TYPES = frozenset(ALARM_TYPES | {"FALLA_ENERGIA", "TEST_PERIODICO", "ARMADO", "DESARMADO"})


class InvalidEvent(ValueError):
    """El registro no cumple el contrato y debe ir a la DLQ."""


def to_iso(value: datetime) -> str:
    if value.tzinfo is None:
        raise InvalidEvent("timestamp without timezone")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def parse_event_time(value: Any) -> datetime:
    """ISO-8601 con zona horaria. Nunca se asume una zona en silencio."""
    if not isinstance(value, str) or not value:
        raise InvalidEvent("event_time must be a non-empty ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise InvalidEvent(f"event_time is not ISO-8601: {value!r}") from error
    if parsed.tzinfo is None:
        raise InvalidEvent(f"event_time has no timezone: {value!r}")
    return parsed.astimezone(UTC)


def make_event_id(panel_id: str, event_type: str, event_time: str, sequence: int) -> str:
    """Identificador determinista: el mismo hecho produce siempre el mismo id.

    Un reintento del panel o del productor reenvía el mismo id, por eso Beam
    puede reconocerlo como duplicado.
    """
    raw = f"{panel_id}|{event_type}|{event_time}|{sequence}"
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


def build_event(
    *,
    panel_id: str,
    event_type: str,
    event_time: datetime,
    sequence: int,
    zone: str,
    account_id: str,
    sensor_zone: int,
    signal_dbm: int,
) -> dict[str, Any]:
    iso = to_iso(event_time)
    return {
        "schema_version": CURRENT_SCHEMA_VERSION,
        "event_id": make_event_id(panel_id, event_type, iso, sequence),
        "key": panel_id,
        "event_time": iso,
        "event_type": event_type,
        "payload": {
            "account_id": account_id,
            "zone": zone,
            "sensor_zone": sensor_zone,
            "signal_dbm": signal_dbm,
        },
    }


def downgrade_to_v1(event: dict[str, Any]) -> dict[str, Any]:
    """Forma plana que emiten los paneles con firmware viejo (esquema v1)."""
    return {
        "schema_version": 1,
        "event_id": event["event_id"],
        "panel_id": event["key"],
        "event_type": event["event_type"],
        "event_time": event["event_time"],
        "zona": event["payload"]["zone"],
        "zona_sensor": event["payload"]["sensor_zone"],
    }


def encode_event(event: dict[str, Any]) -> bytes:
    return json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def _require(mapping: dict[str, Any], fields: tuple[str, ...]) -> None:
    missing = [field for field in fields if mapping.get(field) in (None, "")]
    if missing:
        raise InvalidEvent(f"missing required fields: {missing}")


def _upcast_v1(raw: dict[str, Any]) -> dict[str, Any]:
    _require(raw, ("event_id", "panel_id", "event_type", "event_time", "zona"))
    return {
        "schema_version": CURRENT_SCHEMA_VERSION,
        "source_schema_version": 1,
        "event_id": raw["event_id"],
        "key": raw["panel_id"],
        "event_time": raw["event_time"],
        "event_type": raw["event_type"],
        "payload": {
            "account_id": None,
            "zone": raw["zona"],
            "sensor_zone": raw.get("zona_sensor"),
            "signal_dbm": None,
        },
    }


def decode_event(value: bytes | str, *, kafka_key: bytes | str | None = None) -> dict[str, Any]:
    """Valida el contrato y devuelve el evento normalizado a la versión 2.

    Lanza :class:`InvalidEvent` ante cualquier violación; el pipeline la
    convierte en un registro de la DLQ en lugar de detenerse o descartarlo.
    """
    try:
        text = value.decode() if isinstance(value, bytes) else value
        raw = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidEvent(f"payload is not valid JSON: {error}") from error
    if not isinstance(raw, dict):
        raise InvalidEvent("payload must be a JSON object")

    version = raw.get("schema_version")
    if version not in SUPPORTED_SCHEMA_VERSIONS:
        raise InvalidEvent(f"unsupported schema_version: {version!r}")

    if version == 1:
        event = _upcast_v1(raw)
    else:
        _require(raw, ("event_id", "key", "event_time", "event_type", "payload"))
        if not isinstance(raw["payload"], dict):
            raise InvalidEvent("payload must be an object")
        event = {**raw, "source_schema_version": 2}

    if event["event_type"] not in EVENT_TYPES:
        raise InvalidEvent(f"unknown event_type: {event['event_type']!r}")
    zone = event["payload"].get("zone")
    if not isinstance(zone, str) or not zone:
        raise InvalidEvent("payload.zone is required")
    event["event_time"] = to_iso(parse_event_time(event["event_time"]))

    if kafka_key is not None:
        key = kafka_key.decode(errors="replace") if isinstance(kafka_key, bytes) else kafka_key
        if key != event["key"]:
            # Si la clave del registro no coincide con el panel, el evento cayó
            # en una partición equivocada y se rompe el orden por panel.
            raise InvalidEvent(f"kafka key {key!r} does not match event key {event['key']!r}")
    return event


def event_timestamp(event: dict[str, Any]) -> float:
    return parse_event_time(event["event_time"]).timestamp()


def is_alarm(event: dict[str, Any]) -> bool:
    return event["event_type"] in ALARM_TYPES
