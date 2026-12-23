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

"""Format tests/perf query regression JSON reports as GitHub Markdown."""

from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path
from typing import Any


def fmt_ms(value: Any) -> str:
    if value is None:
        return "N/A"
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):
        return "N/A"


def fmt_pct(value: Any) -> str:
    formatted = fmt_ms(value)
    return formatted if formatted == "N/A" else f"{formatted}%"


def esc(value: Any) -> str:
    text = "N/A" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def status_emoji(status: str | None) -> str:
    return {
        "ok": "✅",
        "passed": "✅",
        "measured": "✅",
        "failed": "❌",
        "planned": "📝",
        "fixture-ready": "🧪",
    }.get(status or "", "⚠️")


def measurement_map(target: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m.get("name") or f"query-{i}": m for i, m in enumerate(target.get("measurements", []))}


def regression_pct(base: Any, candidate: Any) -> str:
    try:
        b = float(base)
        c = float(candidate)
    except (TypeError, ValueError):
        return "N/A"
    if b == 0:
        return "N/A"
    return f"{(c - b) / b * 100:+.1f}%"


def nonneg_number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0 else None


def nonneg_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value < 0 or not float(value).is_integer():
        return None
    return int(value)


def load_prepare_remote(report_path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads((report_path.parent / "prepare-remote.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def remote_target_metrics(target: Any) -> dict[str, Any]:
    metrics: dict[str, Any] = {
        "samples": None,
        "samples_per_second": None,
        "flush_count": None,
        "flush_latency_ms": None,
    }
    if not isinstance(target, dict):
        return metrics

    flushes = target.get("flushes")
    if isinstance(flushes, list):
        metrics["flush_count"] = len(flushes)
        latencies = [
            nonneg_number(flush.get("latency_ms")) if isinstance(flush, dict) else None
            for flush in flushes
        ]
        if all(latency is not None for latency in latencies):
            metrics["flush_latency_ms"] = sum(latencies)

    remote_write = target.get("remote_write")
    if not isinstance(remote_write, dict):
        return metrics
    summary = remote_write.get("aggregate")
    if not isinstance(summary, dict):
        summary = remote_write.get("summary")
    if not isinstance(summary, dict):
        return metrics

    samples = nonneg_int(summary.get("samples_written"))
    if samples is None:
        samples = nonneg_int(summary.get("rows"))
    elapsed = nonneg_number(summary.get("elapsed_seconds"))

    chunks = remote_write.get("chunks")
    parse_failed = "summary_parse_error" in remote_write or (
        isinstance(chunks, list)
        and any(isinstance(chunk, dict) and "summary_parse_error" in chunk for chunk in chunks)
    )
    visibility = target.get("visibility")
    expected_rows = (
        nonneg_int(visibility.get("expected_rows")) if isinstance(visibility, dict) else None
    )
    rows_match = expected_rows is None or samples == expected_rows
    if parse_failed or not rows_match:
        samples = None
    metrics["samples"] = samples
    if samples is not None and samples > 0 and elapsed is not None and elapsed > 0:
        metrics["samples_per_second"] = samples / elapsed
    return metrics


def remote_write_table(prepare_remote: dict[str, Any]) -> str:
    base = remote_target_metrics(prepare_remote.get("base"))
    candidate = remote_target_metrics(prepare_remote.get("candidate"))
    rows = [
        "| Target | Samples written | Samples/s | Throughput change | Flushes | Total flush latency ms |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for name, metrics in (("base", base), ("candidate", candidate)):
        change = "N/A"
        if name == "candidate":
            change = regression_pct(base["samples_per_second"], candidate["samples_per_second"])
        rows.append(
            "| {name} | {samples} | {rate} | {change} | {flushes} | {latency} |".format(
                name=name,
                samples=esc(metrics["samples"]),
                rate=fmt_ms(metrics["samples_per_second"]),
                change=change,
                flushes=esc(metrics["flush_count"]),
                latency=fmt_ms(metrics["flush_latency_ms"]),
            )
        )
    return "\n".join(rows)


def concurrent_reads_table(prepare_remote: dict[str, Any]) -> str | None:
    rows = [
        "| Target | Requests | Median latency ms | Min overlap ms | Min rows |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    found = False
    for name in ("base", "candidate"):
        target = prepare_remote.get(name)
        remote_write = target.get("remote_write") if isinstance(target, dict) else None
        chunks = remote_write.get("chunks") if isinstance(remote_write, dict) else []
        reads = [
            read
            for chunk in (chunks if isinstance(chunks, list) else [])
            if isinstance(chunk, dict)
            for read in (chunk.get("concurrent_reads") or [])
            if isinstance(read, dict)
        ]
        found = found or bool(reads)
        latencies = [nonneg_number(read.get("latency_ms")) for read in reads]
        overlaps = [nonneg_number(read.get("overlap_ms")) for read in reads]
        total_rows = [nonneg_int(read.get("total_rows")) for read in reads]
        median = statistics.median(latencies) if reads and all(v is not None for v in latencies) else None
        min_overlap = min(overlaps) if reads and all(v is not None for v in overlaps) else None
        min_rows = min(total_rows) if reads and all(v is not None for v in total_rows) else None
        requests = len(reads) if reads else "N/A"
        rows.append(f"| {name} | {requests} | {fmt_ms(median)} | {fmt_ms(min_overlap)} | {esc(min_rows)} |")
    return "\n".join(rows) if found else None


def compaction_table(prepare_remote: dict[str, Any]) -> str | None:
    targets = [(name, prepare_remote.get(name)) for name in ("base", "candidate")]
    if not any(isinstance(t, dict) and isinstance(t.get("compaction"), dict) for _, t in targets):
        return None
    rows = [
        "| Target | Files before | Files after | Bytes before | Bytes after | Sample rows before | Sample rows after | Latency ms |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for name, target in targets:
        compaction = target.get("compaction") if isinstance(target, dict) else None
        compaction = compaction if isinstance(compaction, dict) else {}
        before = compaction.get("before")
        after = compaction.get("after")
        before = before if isinstance(before, dict) else {}
        after = after if isinstance(after, dict) else {}
        rows.append(
            f"| {name} | {esc(before.get('files'))} | {esc(after.get('files'))} | "
            f"{esc(before.get('bytes'))} | {esc(after.get('bytes'))} | "
            f"{esc(before.get('sample_rows'))} | {esc(after.get('sample_rows'))} | "
            f"{fmt_ms(compaction.get('latency_ms'))} |"
        )
    return "\n".join(rows)


def restart_first_query_table(report: dict[str, Any]) -> str | None:
    scenario = report.get("scenario")
    remote_write = scenario.get("remote_write") if isinstance(scenario, dict) else None
    if not isinstance(remote_write, dict) or remote_write.get("restart_datanode_before_measure") is not True:
        return None
    query = next((q for q in report.get("queries") or [] if isinstance(q, dict)), None)
    sql = query.get("query") if isinstance(query, dict) else None
    name = query.get("name") if isinstance(query, dict) else None
    label = f"First query ms ({esc(name)})" if name else "First query ms"
    targets = {t.get("name"): t for t in report.get("targets") or [] if isinstance(t, dict)}
    rows = [
        f"| Target | {label} | Measurement median ms |",
        "| --- | ---: | ---: |",
    ]
    for target_name in ("base", "candidate"):
        target = targets.get(target_name)
        sample = None
        median = None
        if isinstance(target, dict):
            validation = target.get("validation")
            if isinstance(sql, str) and isinstance(validation, list):
                sample = next(
                    (s for s in validation if isinstance(s, dict) and s.get("sql") == sql),
                    None,
                )
            measurement = measurement_map(target).get(name) if name else None
            if isinstance(measurement, dict):
                median = nonneg_number(measurement.get("latency_ms_median"))
        first = nonneg_number(sample.get("latency_ms")) if isinstance(sample, dict) and sample.get("ok") is True else None
        rows.append(f"| {target_name} | {fmt_ms(first)} | {fmt_ms(median)} |")
    return "\n".join(rows)


def sst_files_table(targets: list[dict[str, Any]]) -> str:
    fields = [
        "expected_format",
        "status",
        "samples_bytes",
        "series_bytes",
        "parquet_bytes",
        "puffin_bytes",
        "total_bytes",
    ]
    rows = [
        "| Target | " + " | ".join(fields) + " |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    by_name = {
        target.get("name"): target for target in targets if isinstance(target, dict)
    }
    for name in ("base", "candidate"):
        target = by_name.get(name)
        sst_files = target.get("sst_files") if isinstance(target, dict) else None
        if not isinstance(sst_files, dict):
            sst_files = {}
        values = " | ".join(esc(sst_files.get(field)) for field in fields)
        rows.append(f"| {name} | {values} |")
    return "\n".join(rows)


def threshold_status(thresholds: list[dict[str, Any]], query: str) -> str:
    hits = [t for t in thresholds if t.get("query") == query]
    if not hits:
        return "N/A"
    return ", ".join(f"{t.get('threshold')}: {t.get('status')}" for t in hits)


def target_table(targets: list[dict[str, Any]]) -> str:
    rows = ["| Target | Status | Validation errors | Region | Datanode data home |", "| --- | --- | ---: | --- | --- |"]
    for target in targets:
        errors = len(target.get("validation_errors") or [])
        discovered = target.get("discovered") or {}
        if isinstance(discovered, list):
            region = ", ".join(str(item.get("region_id")) for item in discovered)
        else:
            region = discovered.get("region_id")
        rows.append(
            "| {name} | {status} {raw} | {errors} | {region} | `{data}` |".format(
                name=esc(target.get("name")),
                status=status_emoji(target.get("status")),
                raw=esc(target.get("status")),
                errors=errors,
                region=esc(region),
                data=esc(target.get("datanode_data_home") or target.get("data_dir")),
            )
        )
    return "\n".join(rows)


def comparison_table(targets: list[dict[str, Any]], thresholds: list[dict[str, Any]]) -> str:
    if len(targets) < 2:
        return "No base/candidate measurements found."
    base = measurement_map(targets[0])
    candidate = measurement_map(targets[1])
    names = sorted(set(base) | set(candidate))
    rows = [
        "| Query | Base median ms | Base p95 ms | Candidate median ms | Candidate p95 ms | Regression | Threshold |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for name in names:
        bm = base.get(name, {})
        cm = candidate.get(name, {})
        rows.append(
            "| {q} | {bm} | {bp} | {cm} | {cp} | {reg} | {th} |".format(
                q=esc(name),
                bm=fmt_ms(bm.get("latency_ms_median")),
                bp=fmt_ms(bm.get("latency_ms_p95")),
                cm=fmt_ms(cm.get("latency_ms_median")),
                cp=fmt_ms(cm.get("latency_ms_p95")),
                reg=regression_pct(bm.get("latency_ms_median"), cm.get("latency_ms_median")),
                th=esc(threshold_status(thresholds, name)),
            )
        )
    return "\n".join(rows)


def otlp_comparison_table(targets: list[dict[str, Any]], thresholds: list[dict[str, Any]]) -> str:
    rows = [
        "| Target | Accepted spans | Table rows | Spans/s | Mean HTTP latency ms | Failures |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for target in targets:
        metrics = target.get("metrics") or {}
        visibility = target.get("visibility") or {}
        rows.append(
            "| {target} | {accepted} | {stored} | {rate} | {latency} | {failures} |".format(
                target=esc(target.get("name")),
                accepted=esc(metrics.get("accepted_spans")),
                stored=esc(visibility.get("observed_rows")),
                rate=fmt_ms(metrics.get("accepted_spans_per_second")),
                latency=fmt_ms(metrics.get("mean_http_latency_ms")),
                failures=esc(metrics.get("failure_count")),
            )
        )

    rows.extend(
        [
            "",
            "| Threshold | Scope | Actual | Limit | Status | Reason |",
            "| --- | --- | ---: | ---: | --- | --- |",
        ]
    )
    for threshold in thresholds:
        is_pct = "actual_pct" in threshold or "limit_pct" in threshold
        actual = fmt_pct(threshold.get("actual_pct")) if is_pct else esc(threshold.get("actual"))
        limit = fmt_pct(threshold.get("limit_pct")) if is_pct else esc(threshold.get("limit"))
        rows.append(
            "| {threshold} | {scope} | {actual} | {limit} | {status} {raw} | {reason} |".format(
                threshold=esc(threshold.get("threshold")),
                scope=esc(threshold.get("target") or "base vs candidate"),
                actual=actual,
                limit=limit,
                status=status_emoji(threshold.get("status")),
                raw=esc(threshold.get("status")),
                reason=esc(threshold.get("reason")),
            )
        )
    return "\n".join(rows)


def build_markdown(
    report: dict[str, Any],
    report_path: Path,
    run_url: str | None,
    case_name: str | None,
    base_ref: str | None,
    candidate_ref: str | None,
) -> str:
    status = report.get("status", "missing")
    case = report.get("case") or {}
    title_case = case_name or case.get("name") or report_path.name
    lines = [f"## {status_emoji(status)} Query regression report: `{esc(title_case)}`", ""]
    lines.append(f"- **Status:** `{esc(status)}`")
    lines.append(f"- **Case path:** `{esc(report.get('case_path'))}`")
    lines.append(f"- **Query mode:** `{esc(report.get('query_mode'))}`")
    if base_ref:
        lines.append(f"- **Base ref:** `{esc(base_ref)}`")
    if candidate_ref:
        lines.append(f"- **Candidate ref:** `{esc(candidate_ref)}`")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    if report.get("error"):
        lines.append(f"- **Error:** `{esc(report.get('error'))}`")
    lines.append("- **Artifacts:** query-regression-work logs, fixture metadata, and JSON report are uploaded with this run.")

    targets = report.get("targets") or []
    lines.extend(["", "### Targets", "", target_table(targets)])
    if (report.get("scenario") or {}).get("kind") == "otlp_trace_load":
        lines.extend(
            ["", "### OTLP trace comparison", "", otlp_comparison_table(targets, report.get("thresholds") or [])]
        )
    else:
        lines.extend(["", "### Query comparison", "", comparison_table(targets, report.get("thresholds") or [])])

    if any(isinstance(target, dict) and "sst_files" in target for target in targets):
        lines.extend(["", "### SST files", "", sst_files_table(targets)])
        reasons = [
            (target.get("name"), target["sst_files"].get("reason"))
            for target in targets
            if isinstance(target, dict)
            and isinstance(target.get("sst_files"), dict)
            and target["sst_files"].get("reason")
        ]
        if reasons:
            lines.append("")
            for name, reason in reasons:
                lines.append(f"- `{esc(name)}`: {esc(reason)}")

    prepare_remote = load_prepare_remote(report_path)
    if prepare_remote is not None and ("base" in prepare_remote or "candidate" in prepare_remote):
        lines.extend(["", "### Remote write ingestion", "", remote_write_table(prepare_remote)])

    compaction = compaction_table(prepare_remote) if prepare_remote is not None else None
    if compaction:
        lines.extend(["", "### Compaction", "", compaction])
    concurrent_reads = concurrent_reads_table(prepare_remote) if prepare_remote is not None else None
    if concurrent_reads:
        lines.extend(["", "### Concurrent reads", "", concurrent_reads])
    restart_first_query = restart_first_query_table(report)
    if restart_first_query:
        lines.extend(["", "### First query after datanode restart", "", restart_first_query])

    not_enforced = [t for t in report.get("thresholds") or [] if t.get("status") == "not_enforced"]
    if not_enforced:
        lines.extend(["", "### Not enforced thresholds", ""])
        for item in not_enforced:
            lines.append(f"- `{esc(item.get('query'))}` / `{esc(item.get('threshold'))}`: {esc(item.get('reason'))}")

    return "\n".join(lines) + "\n"


def build_combined_markdown(
    reports: list[tuple[Path, dict[str, Any]]],
    run_url: str | None,
    case_name: str | None,
    base_ref: str | None,
    candidate_ref: str | None,
) -> str:
    if len(reports) == 1:
        path, report = reports[0]
        return build_markdown(report, path, run_url, case_name, base_ref, candidate_ref)

    overall = "failed" if any(report.get("status") != "ok" for _, report in reports) else "ok"
    lines = [f"## {status_emoji(overall)} Query regression report: `{esc(case_name or 'multiple cases')}`", ""]
    lines.append(f"- **Status:** `{esc(overall)}`")
    if base_ref:
        lines.append(f"- **Base ref:** `{esc(base_ref)}`")
    if candidate_ref:
        lines.append(f"- **Candidate ref:** `{esc(candidate_ref)}`")
    if run_url:
        lines.append(f"- **Workflow run:** {run_url}")
    lines.append("- **Artifacts:** query-regression-work logs, fixture metadata, and JSON reports are uploaded with this run.")

    lines.extend(["", "### Cases", "", "| Case | Status | Report |", "| --- | --- | --- |"])
    for path, report in reports:
        case = report.get("case") or {}
        name = case.get("name") or path.parent.name
        status = report.get("status", "missing")
        lines.append(f"| `{esc(name)}` | {status_emoji(status)} `{esc(status)}` | `{esc(path)}` |")

    for path, report in reports:
        case = report.get("case") or {}
        name = case.get("name") or path.parent.name
        lines.extend(["", "---", ""])
        lines.append(build_markdown(report, path, None, name, None, None).rstrip())
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", required=True, type=Path, action="append")
    parser.add_argument("--run-url")
    parser.add_argument("--case-name")
    parser.add_argument("--base-ref")
    parser.add_argument("--candidate-ref")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    reports = []
    for report_path in args.report:
        if report_path.exists():
            report = json.loads(report_path.read_text())
        else:
            report = {"status": "failed", "error": f"report not found: {report_path}", "targets": []}
        reports.append((report_path, report))
    markdown = build_combined_markdown(
        reports,
        args.run_url,
        args.case_name,
        args.base_ref,
        args.candidate_ref,
    )
    if args.output:
        args.output.write_text(markdown)
    else:
        print(markdown, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
