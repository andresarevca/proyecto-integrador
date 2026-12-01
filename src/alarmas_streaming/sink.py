"""Materialización idempotente de los resultados en SQLite.

Cada registro del tópico de resultados es una *revisión* (pane) de un
resultado lógico identificado por ``aggregate_id``. El sink hace upsert por esa
clave y solo reemplaza la fila si la revisión es igual o más nueva
(``pane_index`` mayor o igual). Consecuencias:

* reprocesar el tópico desde el principio deja la misma tabla;
* un mensaje repetido (reintento del productor de Beam o relectura tras una
  falla del consumidor) no duplica filas;
* un pane viejo que llega después de uno nuevo no pisa el valor más completo.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS window_stats (
    aggregate_id      TEXT PRIMARY KEY,
    metric_type       TEXT NOT NULL,
    dimension         TEXT NOT NULL,
    window_start      TEXT NOT NULL,
    window_end        TEXT NOT NULL,
    pane_index        INTEGER NOT NULL,
    pane_timing       TEXT NOT NULL,
    signals           INTEGER NOT NULL,
    alarms            INTEGER NOT NULL,
    panels_with_alarm INTEGER NOT NULL,
    burst             INTEGER,
    by_type           TEXT NOT NULL,
    revisions_applied    INTEGER NOT NULL DEFAULT 1,
    updated_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_window ON window_stats (metric_type, window_start);
"""

UPSERT = """
INSERT INTO window_stats (
    aggregate_id, metric_type, dimension, window_start, window_end, pane_index,
    pane_timing, signals, alarms, panels_with_alarm, burst, by_type
) VALUES (
    :aggregate_id, :metric_type, :dimension, :window_start, :window_end, :pane_index,
    :pane_timing, :signals, :alarms, :panels_with_alarm, :burst, :by_type
)
ON CONFLICT (aggregate_id) DO UPDATE SET
    pane_index        = excluded.pane_index,
    pane_timing       = excluded.pane_timing,
    signals           = excluded.signals,
    alarms            = excluded.alarms,
    panels_with_alarm = excluded.panels_with_alarm,
    burst             = excluded.burst,
    by_type           = excluded.by_type,
    revisions_applied    = window_stats.revisions_applied + 1,
    updated_at        = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
WHERE excluded.pane_index >= window_stats.pane_index
"""


class WindowStatsSink:
    def __init__(self, path: str | Path) -> None:
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(path))
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(SCHEMA)
        self.messages_seen = 0
        self.stale_ignored = 0

    def upsert(self, record: dict[str, Any]) -> bool:
        """Devuelve True si la revisión se aplicó, False si era más vieja."""
        self.messages_seen += 1
        params = {
            **{k: record[k] for k in ("aggregate_id", "metric_type", "dimension")},
            "window_start": record["window_start"],
            "window_end": record["window_end"],
            "pane_index": int(record["pane_index"]),
            "pane_timing": record["pane_timing"],
            "signals": int(record["signals"]),
            "alarms": int(record["alarms"]),
            "panels_with_alarm": int(record["panels_with_alarm"]),
            "burst": None if record.get("burst") is None else int(bool(record["burst"])),
            "by_type": json.dumps(record["by_type"], sort_keys=True),
        }
        cursor = self.connection.execute(UPSERT, params)
        self.connection.commit()
        applied = cursor.rowcount > 0
        if not applied:
            self.stale_ignored += 1
        return applied

    def rows(self, metric_type: str | None = None) -> list[dict[str, Any]]:
        query = "SELECT * FROM window_stats"
        args: tuple = ()
        if metric_type:
            query += " WHERE metric_type = ?"
            args = (metric_type,)
        query += " ORDER BY metric_type, window_start, dimension"
        result = []
        for row in self.connection.execute(query, args):
            item = dict(row)
            item["by_type"] = json.loads(item["by_type"])
            result.append(item)
        return result

    def snapshot(self) -> dict[str, tuple]:
        """Estado lógico comparable (sin marcas de tiempo ni contadores)."""
        return {
            row["aggregate_id"]: (
                row["pane_index"],
                row["signals"],
                row["alarms"],
                row["panels_with_alarm"],
                row["burst"],
                json.dumps(row["by_type"], sort_keys=True),
            )
            for row in self.rows()
        }

    def close(self) -> None:
        self.connection.close()
