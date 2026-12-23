#!/usr/bin/env python3
# Copyright 2023 Greptime Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Regression coverage for the OTLP trace GitHub summary."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SUMMARY = Path(__file__).parents[2] / ".github/scripts/query-regression-summary.py"


class OtlpTraceSummaryTest(unittest.TestCase):
    def test_renders_ingestion_metrics_and_thresholds(self) -> None:
        report = {
            "status": "ok",
            "case": {"name": "otlp_trace_load"},
            "scenario": {"kind": "otlp_trace_load"},
            "targets": [
                {
                    "name": "base",
                    "status": "measured",
                    "metrics": {
                        "accepted_spans": 100,
                        "accepted_spans_per_second": 200.0,
                        "mean_http_latency_ms": 10.0,
                        "failure_count": 0,
                    },
                    "visibility": {"observed_rows": 100},
                },
                {
                    "name": "candidate",
                    "status": "measured",
                    "metrics": {
                        "accepted_spans": 90,
                        "accepted_spans_per_second": 180.0,
                        "mean_http_latency_ms": 11.0,
                        "failure_count": 0,
                    },
                    "visibility": {"observed_rows": 90},
                },
            ],
            "thresholds": [
                {
                    "threshold": "max_candidate_throughput_regression_pct",
                    "actual_pct": 10.0,
                    "limit_pct": 20.0,
                    "status": "passed",
                }
            ],
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "query-regression-report.json"
            report_path.write_text(json.dumps(report))
            result = subprocess.run(
                [sys.executable, str(SUMMARY), "--report", str(report_path)],
                check=True,
                capture_output=True,
                text=True,
            )

        self.assertIn("### OTLP trace comparison", result.stdout)
        self.assertIn("| base | 100 | 100 | 200.00 | 10.00 | 0 |", result.stdout)
        self.assertIn(
            "| max_candidate_throughput_regression_pct | base vs candidate | 10.00% | 20.00% | ✅ passed | N/A |",
            result.stdout,
        )
        self.assertNotIn("### Query comparison", result.stdout)


def render_remote(
    base: dict | None = None,
    candidate: dict | None = None,
    report_data: dict | None = None,
) -> str:
    with tempfile.TemporaryDirectory() as tmpdir:
        work = Path(tmpdir) / "narthex_read_write"
        work.mkdir()
        report = work / "query-regression-report.json"
        report.write_text(json.dumps(report_data or {
            "status": "ok",
            "case": {"name": "narthex_read_write"},
            "scenario": {"kind": "prom_remote_write_then_query"},
            "targets": [{"name": "base", "status": "measured"}, {"name": "candidate", "status": "measured"}],
            "thresholds": [],
        }))
        if base is not None:
            (work / "prepare-remote.json").write_text(json.dumps({
                "scenario": "prom_remote_write_then_query",
                "base": base,
                "candidate": candidate,
                "status": "ok",
            }))
        result = subprocess.run(
            [sys.executable, str(SUMMARY), "--report", str(report)],
            check=True,
            capture_output=True,
            text=True,
        )
    return result.stdout


class RemoteWriteSummaryTest(unittest.TestCase):
    def test_chunked_aggregate(self) -> None:
        def target(elapsed: float, latencies: list[float]) -> dict:
            return {
                "visibility": {"expected_rows": 100, "observed_rows": 100, "row_count_ok": True},
                "remote_write": {
                    "mode": "sample-chunked",
                    "chunks": [
                        {"status": "ok", "elapsed_seconds": 0.6, "summary": {"samples_written": 60, "elapsed_seconds": 0.5}},
                        {"status": "ok", "elapsed_seconds": 0.6, "summary": {"samples_written": 40, "elapsed_seconds": 0.5}},
                    ],
                    "aggregate": {"rows": 100, "samples_written": 100, "batches": 2, "elapsed_seconds": elapsed},
                },
                "flushes": [{"ok": True, "status": 200, "latency_ms": latency} for latency in latencies],
            }

        output = render_remote(target(1.0, [10.0, 5.0]), target(0.5, [4.0, 6.0]))
        self.assertIn("### Remote write ingestion", output)
        self.assertIn("| base | 100 | 100.00 | N/A | 2 | 15.00 |", output)
        self.assertIn("| candidate | 100 | 200.00 | +100.0% | 2 | 10.00 |", output)

    def test_single_summary(self) -> None:
        def target(elapsed: float, latency: float) -> dict:
            return {
                "visibility": {"expected_rows": 50, "observed_rows": 50, "row_count_ok": True},
                "remote_write": {
                    "status": "ok",
                    "elapsed_seconds": 99.0,
                    "summary": {"samples_written": 50, "elapsed_seconds": elapsed},
                },
                "flushes": [{"ok": True, "status": 200, "latency_ms": latency}],
            }

        output = render_remote(target(2.0, 5.5), target(1.0, 4.5))
        self.assertIn("| base | 50 | 25.00 | N/A | 1 | 5.50 |", output)
        self.assertIn("| candidate | 50 | 50.00 | +100.0% | 1 | 4.50 |", output)

    def test_missing_zero_and_partial_failure(self) -> None:
        self.assertNotIn("### Remote write ingestion", render_remote())

        zero = render_remote(
            {
                "remote_write": {"summary": {"samples_written": 100, "elapsed_seconds": 0}},
                "flushes": [{"latency_ms": 4.0}],
            },
            {
                "visibility": {"expected_rows": 100},
                "remote_write": {
                    "chunks": [{"summary_parse_error": "not-json"}],
                    "aggregate": {"samples_written": 100, "elapsed_seconds": 1.0},
                },
                "flushes": [{"latency_ms": 2.0}],
            },
        )
        self.assertIn("| base | 100 | N/A | N/A | 1 | 4.00 |", zero)
        self.assertIn("| candidate | N/A | N/A | N/A | 1 | 2.00 |", zero)

        mismatch = render_remote(
            {"flushes": [{"latency_ms": 7.5}]},
            {
                "visibility": {"expected_rows": 200},
                "remote_write": {"summary": {"samples_written": 100, "elapsed_seconds": 1.0}},
            },
        )
        self.assertIn("| base | N/A | N/A | N/A | 1 | 7.50 |", mismatch)
        self.assertIn("| candidate | N/A | N/A | N/A | N/A | N/A |", mismatch)

    def test_sst_files_table(self) -> None:
        self.assertNotIn("### SST files", render_remote())
        report = {
            "status": "ok",
            "case": {"name": "narthex_read_write"},
            "targets": [
                {
                    "name": "base",
                    "status": "measured",
                    "sst_files": {
                        "expected_format": "narthex",
                        "status": "ok",
                        "samples_bytes": 100,
                        "series_bytes": 200,
                        "parquet_bytes": 300,
                        "puffin_bytes": 40,
                        "total_bytes": 640,
                    },
                },
                {
                    "name": "candidate",
                    "status": "measured",
                    "sst_files": {
                        "expected_format": "flat",
                        "status": "failed",
                        "samples_bytes": 101,
                    },
                },
            ],
            "thresholds": [],
        }
        output = render_remote(report_data=report)
        self.assertIn("### SST files", output)
        self.assertIn("| base | narthex | ok | 100 | 200 | 300 | 40 | 640 |", output)
        self.assertIn("| candidate | flat | failed | 101 | N/A | N/A | N/A | N/A |", output)

        single = render_remote(report_data={
            "status": "failed",
            "case": {"name": "narthex_read_write"},
            "targets": [report["targets"][1]],
            "thresholds": [],
        })
        self.assertIn("| base | N/A | N/A | N/A | N/A | N/A | N/A | N/A |", single)
        self.assertIn("| candidate | flat | failed | 101 | N/A | N/A | N/A | N/A |", single)

        failed = render_remote(report_data={
            "status": "failed",
            "case": {"name": "narthex_read_write"},
            "targets": [{
                "name": "candidate",
                "status": "failed",
                "sst_files": {
                    "status": "failed",
                    "expected_format": "narthex",
                    "reason": "I/O error | read failed",
                },
            }],
            "thresholds": [],
        })
        self.assertIn("| candidate | narthex | failed | N/A | N/A | N/A | N/A | N/A |", failed)
        self.assertIn("- `candidate`: I/O error \\| read failed", failed)


if __name__ == "__main__":
    unittest.main()
