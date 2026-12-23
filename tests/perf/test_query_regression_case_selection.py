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

"""Coverage for query-regression case group selection."""

import importlib.util
import re
import sys
import tomllib
import unittest
from pathlib import Path


RUNNER_PATH = Path(__file__).parents[2] / ".github/scripts/query-regression-run.py"
SPEC = importlib.util.spec_from_file_location("query_regression_run_under_test", RUNNER_PATH)
assert SPEC is not None and SPEC.loader is not None
runner = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = runner
SPEC.loader.exec_module(runner)


class QueryRegressionCaseSelectionTest(unittest.TestCase):
    def test_all_selects_the_routine_default_cases(self) -> None:
        self.assertEqual(
            runner.split_cases(["all"]),
            [
                "tests/perf/query_cases/smoke_direct_sst/case.toml",
                "tests/perf/query_cases/sst_float_bss/case.toml",
                "tests/perf/query_cases/prom_remote_write_seeded_random/case.toml",
                "tests/perf/query_cases/prom_remote_write_run_heavy/case.toml",
                "tests/perf/query_cases/prom_remote_write_mixed_every/case.toml",
                "tests/perf/query_cases/prom_remote_write_integer_counter/case.toml",
                "tests/perf/query_cases/promql_range_boundary/case.toml",
                "tests/perf/query_cases/promql_instant_last_row_9034/case.toml",
                "tests/perf/query_cases/mito_prefilter_all_match/case.toml",
                "tests/perf/query_cases/sql_in_list_filter/case.toml",
            ],
        )

    def test_implicit_selection_has_ten_routine_cases(self) -> None:
        self.assertEqual(len(runner.DEFAULT_CASES), 10)
        self.assertEqual(runner.split_cases([]), runner.DEFAULT_CASES)

    def test_nightly_extends_routine_cases_without_touching_all(self) -> None:
        narthex = "tests/perf/query_cases/narthex_read_write/case.toml"
        flat = "tests/perf/query_cases/flat_read_write/case.toml"
        self.assertEqual(runner.split_cases(["nightly"]), [*runner.DEFAULT_CASES, narthex, flat])
        self.assertEqual(runner.split_cases(["all"]), runner.DEFAULT_CASES)
        self.assertNotIn(narthex, runner.DEFAULT_CASES)
        self.assertNotIn(flat, runner.DEFAULT_CASES)

    def test_heavy_selects_the_heavy_case_set(self) -> None:
        self.assertEqual(
            runner.split_cases(["heavy"]),
            [
                "tests/perf/query_cases/prom_remote_write_7913/case.toml",
                "tests/perf/query_cases/prom_rollup_cache_warm_range/case.toml",
                "tests/perf/query_cases/promql_constant_tag_concat_ms_10k/case.toml",
                "tests/perf/query_cases/promql_constant_tag_concat_ms_100k/case.toml",
                "tests/perf/query_cases/many_short_series/case.toml",
                "tests/perf/query_cases/narthex_read_write_heavy/case.toml",
            ],
        )

    def test_nightly_workflow_defaults_dispatch_to_all_and_schedule_to_nightly(self) -> None:
        workflow = (Path(__file__).parents[2] / ".github/workflows/query-regression-nightly.yml").read_text()
        dispatch_case = re.search(r"\n      case:\n((?:        .*\n)+)", workflow)
        self.assertIsNotNone(dispatch_case)
        self.assertIn("default: all", dispatch_case.group(1))
        self.assertIn(
            "case: ${{ github.event_name == 'workflow_dispatch' && inputs.case || 'nightly' }}",
            workflow,
        )

    def test_explicit_paths_remain_selectable(self) -> None:
        case = "tests/perf/query_cases/sql_topk_order_by/case.toml"
        self.assertEqual(runner.split_cases([case]), [case])

    def test_sst_float_bss_omits_base_encoding_for_older_binaries(self) -> None:
        case_path = Path(__file__).parent / "query_cases/sst_float_bss/case.toml"
        setup_sql = dict(re.findall(
            r'(base|candidate)_setup_sql = \[\s*"([^"\n]+)"',
            case_path.read_text(),
        ))
        base_setup = setup_sql["base"]
        candidate_setup = setup_sql["candidate"]
        candidate_option = "'experimental_sst_float_field_encoding'='byte_stream_split'"

        self.assertNotIn("experimental_sst_float_field_encoding", base_setup)
        self.assertIn(candidate_option, candidate_setup)
        self.assertEqual(
            base_setup,
            candidate_setup.replace(f", {candidate_option}", ""),
        )


QUERY_CASES = Path(__file__).parent / "query_cases"
READ_WRITE_CASES = {
    "flat_read_write": "flat",
    "narthex_read_write": "narthex",
    "narthex_read_write_heavy": "narthex",
}
REGULAR_READ_WRITE_CASES = ("flat_read_write", "narthex_read_write")
SST_FORMAT_PLACEHOLDER = "'sst_format'='<physical>'"
EXPECTED_SST_FORMAT_PLACEHOLDER = "<expected>"


def load_scenario(case_dir: str) -> dict:
    with (QUERY_CASES / case_dir / "case.toml").open("rb") as case_file:
        return tomllib.load(case_file)["scenario"]


def normalize_read_write_scenario(scenario: dict, sst_format: str) -> dict:
    remote_write = scenario["remote_write"]
    remote_write["expected_sst_format"] = EXPECTED_SST_FORMAT_PLACEHOLDER
    physical = remote_write["physical_table"]
    sst_option = f"'sst_format'='{sst_format}'"
    for key in ("base_setup_sql", "candidate_setup_sql"):
        remote_write[key] = [
            sql.replace(sst_option, SST_FORMAT_PLACEHOLDER)
            if sql.startswith(f"CREATE TABLE {physical} ")
            else sql
            for sql in remote_write[key]
        ]
    return scenario


class ReadWriteCaseTest(unittest.TestCase):
    def test_read_write_cases_use_remote_write_with_matching_setup(self) -> None:
        for case_dir, sst_format in READ_WRITE_CASES.items():
            with self.subTest(case=case_dir):
                scenario = load_scenario(case_dir)
                self.assertEqual(scenario["kind"], "prom_remote_write_then_query")
                remote_write = scenario["remote_write"]
                self.assertIn("prom_store", remote_write)
                self.assertEqual(remote_write["expected_sst_format"], sst_format)
                physical = remote_write["physical_table"]
                base_setup = remote_write["base_setup_sql"]
                self.assertEqual(base_setup, remote_write["candidate_setup_sql"])

                physical_setup = [
                    sql for sql in base_setup if sql.startswith(f"CREATE TABLE {physical} ")
                ]
                self.assertEqual(len(physical_setup), 1)
                self.assertIn("'physical_metric_table'='true'", physical_setup[0])
                self.assertIn(f"'sst_format'='{sst_format}'", physical_setup[0])

                metric_setup = [
                    sql
                    for sql in base_setup
                    if sql.startswith(f"CREATE TABLE {remote_write['metric']} ")
                ]
                self.assertEqual(len(metric_setup), 1)
                self.assertIn(f"'on_physical_table'='{physical}'", metric_setup[0])

                logical_targets = {
                    target
                    for sql in base_setup
                    for target in re.findall(r"'on_physical_table'='([^']+)'", sql)
                }
                self.assertEqual(logical_targets, {physical})

    def test_read_write_cases_force_native_queries(self) -> None:
        for case_dir in READ_WRITE_CASES:
            with self.subTest(case=case_dir):
                queries = load_scenario(case_dir)["queries"]
                self.assertTrue(queries)
                for query in queries:
                    self.assertIs(query.get("require_native"), True)

    def test_regular_read_write_scenarios_differ_only_by_sst_format(self) -> None:
        normalized = []
        for case_dir in REGULAR_READ_WRITE_CASES:
            original = load_scenario(case_dir)
            adjusted = normalize_read_write_scenario(
                load_scenario(case_dir), READ_WRITE_CASES[case_dir]
            )
            self.assertNotEqual(adjusted, original)
            normalized.append(adjusted)
        self.assertEqual(normalized[0], normalized[1])


if __name__ == "__main__":
    unittest.main()
