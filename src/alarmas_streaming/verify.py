"""Verificación end-to-end: compara la tabla materializada con el oráculo.

Uso típico, después de una demo:

    python -m alarmas_streaming.verify --report evidencia/verificacion.md

Sale con código 1 si alguna ventana asentada difiere del resultado esperado,
para que el smoke test falle de forma visible.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from alarmas_streaming.config import Settings, data_dir
from alarmas_streaming.oracle import Expectation, expected_results
from alarmas_streaming.sink import WindowStatsSink
from alarmas_streaming.transforms import PANEL_METRIC, ZONE_METRIC

FIELDS = ("signals", "alarms", "panels_with_alarm", "by_type")


def compare(expectation: Expectation, rows: list[dict[str, Any]]) -> dict[str, Any]:
    actual = {row["aggregate_id"]: row for row in rows}
    settled = expectation.settled()
    mismatches = []
    for aggregate_id, expected in sorted(settled.items()):
        got = actual.get(aggregate_id)
        if got is None:
            mismatches.append({"aggregate_id": aggregate_id, "problem": "falta en el sink"})
            continue
        diffs = {f: (expected[f], got[f]) for f in FIELDS if expected[f] != got[f]}
        if expected["metric_type"] == PANEL_METRIC and bool(got["burst"]) != expected["burst"]:
            diffs["burst"] = (expected["burst"], bool(got["burst"]))
        if diffs:
            mismatches.append({"aggregate_id": aggregate_id, "diffs": diffs})
    # Solo se consideran filas del rango temporal del escenario: una tabla
    # compartida con corridas anteriores no invalida la verificación.
    first_window = min((row["window_start"] for row in settled.values()), default="")
    unexpected = [
        aggregate_id
        for aggregate_id, row in actual.items()
        if row["window_start"] >= first_window
        and expectation.is_settled(row["window_end"])
        and aggregate_id not in settled
    ]
    return {
        "settled_expected": len(settled),
        "rows_in_sink": len(actual),
        "first_window": first_window,
        "matched": len(settled) - len(mismatches),
        "mismatches": mismatches,
        "unexpected_rows": unexpected,
    }


def _row_line(row: dict[str, Any]) -> str:
    types = ", ".join(f"{k}={v}" for k, v in row["by_type"].items())
    burst = " **RÁFAGA**" if row.get("burst") else ""
    return (
        f"| {row['dimension']} | {row['window_start'][11:16]}–{row['window_end'][11:16]} "
        f"| {row['pane_index']} ({row['pane_timing']}) | {row['signals']} | {row['alarms']} "
        f"| {types}{burst} |"
    )


def render_report(manifest: dict, expectation: Expectation, rows, comparison) -> str:
    by_id = {row["aggregate_id"]: row for row in rows}
    lines = [
        "# Verificación end-to-end",
        "",
        f"Escenario iniciado en `{manifest['start']}`; "
        f"{manifest['summary']['total_records']} registros enviados a Kafka.",
        "",
        "## Qué se envió (manifiesto del productor)",
        "",
        "```json",
        json.dumps(manifest["summary"], indent=2, ensure_ascii=False),
        "```",
        "",
        "## Qué debía pasar (oráculo)",
        "",
        "```json",
        json.dumps(expectation.outcomes, indent=2),
        "```",
        "",
        "## Comparación sink vs oráculo (ventanas asentadas)",
        "",
        f"- Resultados lógicos esperados: **{comparison['settled_expected']}**",
        f"- Coinciden exactamente: **{comparison['matched']}**",
        f"- Diferencias: **{len(comparison['mismatches'])}**",
        f"- Filas inesperadas: **{len(comparison['unexpected_rows'])}**",
        "",
    ]
    if comparison["mismatches"]:
        lines += ["```json", json.dumps(comparison["mismatches"][:20], indent=2), "```", ""]

    lines += ["## Anomalías inyectadas y resultado observado", ""]
    for event in expectation.late_accepted:
        if event["key"] != "PNL-0021":
            continue
        window = _window_of(event, expectation)
        row = by_id.get(f"{PANEL_METRIC}|{event['key']}|{window}")
        lines.append(
            f"- **Tardío aceptado** `{event['key']}` {event['event_type']} "
            f"(evento {event['event_time']}): fila final "
            + (
                f"pane {row['pane_index']} `{row['pane_timing']}`, {row['alarms']} alarma(s)."
                if row
                else "NO encontrada."
            )
        )
    for event in expectation.dropped_too_late:
        window = _window_of(event, expectation)
        row = by_id.get(f"{PANEL_METRIC}|{event['key']}|{window}")
        counted = row is not None and row["by_type"].get(event["event_type"], 0) > 0
        lines.append(
            f"- **Demasiado tardío** `{event['key']}` {event['event_type']} "
            f"(evento {event['event_time']}): "
            + ("NO se contó, como se esperaba." if not counted else "se contó (inesperado).")
        )
    lines.append(
        f"- **Duplicados**: {len(expectation.duplicates)} copias descartadas por event_id; "
        "ninguna ventana cuenta dos veces el mismo evento (ver comparación)."
    )
    bursts = [r for r in rows if r.get("burst")]
    for row in bursts:
        lines.append(
            f"- **Ráfaga** `{row['dimension']}` en {row['window_start']}: {row['alarms']} alarmas."
        )
    lines += [
        f"- **DLQ**: {expectation.outcomes.get('dlq', 0)} registros inválidos esperados.",
        f"- **Esquema v1**: {expectation.outcomes.get('upcasted_v1', 0)} eventos "
        "actualizados a v2.",
        "",
        "## Tabla materializada por zona (SQLite)",
        "",
        "| Zona | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |",
        "|---|---|---|---|---|---|",
    ]
    lines += [_row_line(r) for r in rows if r["metric_type"] == ZONE_METRIC]
    lines += [
        "",
        "## Paneles con alarmas (SQLite)",
        "",
        "| Panel | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |",
        "|---|---|---|---|---|---|",
    ]
    lines += [_row_line(r) for r in rows if r["metric_type"] == PANEL_METRIC and r["alarms"] > 0]
    return "\n".join(lines) + "\n"


def _window_of(event, expectation: Expectation) -> str:
    from alarmas_streaming.contracts import event_timestamp
    from alarmas_streaming.oracle import _iso

    ts = event_timestamp(event)
    return _iso(ts - ts % expectation.window_seconds)


def main() -> None:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=data_dir() / "manifest.json")
    parser.add_argument("--db", default=settings.serving_db)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()

    manifest = json.loads(args.manifest.read_text())
    config = manifest["config"]
    expectation = expected_results(
        manifest["emissions"],
        window_seconds=config["window_seconds"],
        allowed_lateness_seconds=config["allowed_lateness_seconds"],
        burst_threshold=settings.burst_threshold,
    )
    sink = WindowStatsSink(args.db)
    rows = sink.rows()
    sink.close()
    comparison = compare(expectation, rows)
    report = render_report(manifest, expectation, rows, comparison)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(report)
    summary = {k: v for k, v in comparison.items() if k != "mismatches"}
    summary["mismatches"] = len(comparison["mismatches"])
    summary["outcomes"] = expectation.outcomes
    print(json.dumps(summary, indent=2))
    ok = not comparison["mismatches"] and not comparison["unexpected_rows"]
    ok = ok and comparison["settled_expected"] > 0
    print("VERIFICACIÓN OK" if ok else "VERIFICACIÓN FALLIDA")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
