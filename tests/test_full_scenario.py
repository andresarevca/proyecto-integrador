"""Escenario completo, sin Kafka: guion -> Beam (orden de llegada y watermark de
KafkaIO) -> sink SQLite, comparado ventana por ventana contra el oráculo.

Es la misma verificación que hace ``make verify`` después de la demo real,
pero en proceso, para que corra en CI.
"""

from __future__ import annotations

import json
import zlib
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from alarmas_streaming.config import Settings
from alarmas_streaming.generator import ScenarioConfig, build_scenario
from alarmas_streaming.local_runner import ConsumedRecord, kafkaio_create_time_stream
from alarmas_streaming.oracle import expected_results
from alarmas_streaming.producer import emission_timestamp_ms
from alarmas_streaming.sink import WindowStatsSink
from alarmas_streaming.transforms import ParseAndValidate, build_analytics
from alarmas_streaming.verify import compare

START = datetime(2026, 9, 30, 0, 0, tzinfo=UTC)
CONFIG = ScenarioConfig(panels=12, minutes=25, tail_minutes=8)


class AppendJson(beam.DoFn):
    def __init__(self, path: str) -> None:
        self.path = path

    def process(self, element):
        with open(self.path, "a") as handle:
            handle.write(json.dumps(element) + "\n")


def test_full_scenario_matches_oracle(tmp_path):
    scenario = build_scenario(START, CONFIG)
    records = [
        ConsumedRecord(
            key=e.key.encode() if e.key else None,
            value=e.value,
            timestamp_ms=emission_timestamp_ms(e, START),
            partition=zlib.crc32((e.key or "").encode()) % 6,
            wall_s=e.arrival_s / 30,
        )
        for e in scenario.emissions
    ]
    stats_path = tmp_path / "stats.jsonl"
    invalid_path = tmp_path / "invalid.jsonl"
    stats_path.touch()
    invalid_path.touch()

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    with beam.Pipeline(options=options) as pipeline:
        parsed = (
            pipeline
            | kafkaio_create_time_stream(records, partitions=6)
            | beam.ParDo(ParseAndValidate()).with_outputs(ParseAndValidate.INVALID, main="valid")
        )
        build_analytics(parsed.valid, Settings()) | "stats" >> beam.ParDo(
            AppendJson(str(stats_path))
        )
        parsed.invalid | "dlq" >> beam.ParDo(AppendJson(str(invalid_path)))

    sink = WindowStatsSink(tmp_path / "serving.db")
    for line in stats_path.read_text().splitlines():
        sink.upsert(json.loads(line))

    expectation = expected_results(
        [e.as_json() for e in scenario.emissions],
        window_seconds=CONFIG.window_seconds,
        allowed_lateness_seconds=CONFIG.allowed_lateness_seconds,
    )
    comparison = compare(expectation, sink.rows())
    assert comparison["settled_expected"] > 50
    assert comparison["mismatches"] == []
    assert comparison["unexpected_rows"] == []

    # Los casos adversos efectivamente ocurrieron.
    assert expectation.outcomes["duplicate_dropped"] > 0
    assert expectation.outcomes["too_late_dropped"] == 1
    assert expectation.outcomes["late_accepted"] >= 1
    assert len(invalid_path.read_text().splitlines()) == expectation.outcomes["dlq"] == 6

    # El panel defectuoso quedó marcado como ráfaga y el tardío generó un pane LATE.
    rows = {r["aggregate_id"]: r for r in sink.rows()}
    assert any(r["burst"] and r["dimension"] == "PNL-0013" for r in rows.values())
    late_rows = [
        r for r in rows.values() if r["dimension"] == "PNL-0021" and r["pane_timing"] == "LATE"
    ]
    assert late_rows and late_rows[0]["by_type"].get("ALARMA_INCENDIO") == 1
