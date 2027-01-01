#!/usr/bin/env python3
"""Unit tests for ClickBench oracle caches and query comparisons."""

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import run_clickbench as rc  # noqa: E402

SCHEMA = [
    "WatchID",
    "URL",
    "SearchPhrase",
    "EventTime",
    "EventDate",
    "URLHash",
]


class OracleCacheTests(unittest.TestCase):
    def setUp(self):
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.root = Path(temp_dir.name)
        (self.root / "hits_10k.tsv").write_text("dataset", encoding="utf-8")
        queries = self.root / "queries.sql"
        queries.write_text("SELECT 1;\n", encoding="utf-8")
        self.report = self.root / "report.json"
        self.cache = self.root / "cache"
        self.args = [
            "--oracle-only", "--oracle", sys.executable,
            "--data-dir", str(self.root), "--queries-sql", str(queries),
            "--out", str(self.report),
        ]

    def run_oracle(self, *extra, status="ok", version="27.5.1.1"):
        query_result = {"status": status, "ms": 3.2, "stdout": "1\n"}
        stderr = io.StringIO()
        with (
            mock.patch.object(rc, "get_oracle_version", return_value=version),
            mock.patch.object(rc, "load_dataset", return_value={"status": "ok"}) as load,
            mock.patch.object(rc, "execute_query", return_value=query_result) as query,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(stderr),
        ):
            exit_code = rc.main([*self.args, *extra])
        return exit_code, json.loads(self.report.read_text()), stderr.getvalue(), load, query

    def test_version_probe(self):
        with mock.patch.object(rc.subprocess, "check_output", return_value="27.5.1.1\n") as run:
            self.assertEqual(rc.get_oracle_version("/bin/clickhouse", 2), "27.5.1.1")
        run.assert_called_once_with(
            ["/bin/clickhouse", "local", "-q", "SELECT version()"], text=True, timeout=2
        )

    def test_version_probe_rejects_empty_or_failed_command(self):
        with mock.patch.object(rc.subprocess, "check_output", return_value="\n"):
            with self.assertRaisesRegex(ValueError, "empty ClickHouse version"):
                rc.get_oracle_version("/bin/clickhouse", 2)
        with mock.patch.object(
            rc.subprocess, "check_output", side_effect=subprocess.TimeoutExpired("clickhouse", 2)
        ):
            with self.assertRaisesRegex(ValueError, "could not determine ClickHouse version"):
                rc.get_oracle_version("/bin/clickhouse", 2)

    def test_write_and_reuse_matching_cache(self):
        code, report, _, _, _ = self.run_oracle("--write-oracle-cache", str(self.cache))
        self.assertEqual(code, 0)
        answers, metadata, _ = rc.load_oracle_cache(str(self.cache), "10k")
        self.assertEqual(answers[0]["stdout"], "1\n")
        self.assertEqual(answers[0]["timing_ms"], 3.2)
        self.assertEqual(metadata["oracle_version"], report["oracle_version"])
        code, report, stderr, load, query = self.run_oracle("--oracle-cache-dir", str(self.cache))
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertFalse(report["oracle_cache_stale"])
        self.assertTrue(report["results"][0]["oracle_cached"])
        load.assert_not_called()
        query.assert_not_called()

    def test_missing_and_mismatched_versions_use_live_answers(self):
        self.cache.mkdir()
        (self.cache / "q00.tsv").write_text("stale\n", encoding="utf-8")
        for version in (None, "27.1.1.1793"):
            with self.subTest(cached_version=version):
                metadata = {"oracle_version": version} if version else {}
                (self.cache / "oracle_10k_summary.json").write_text(
                    json.dumps(metadata), encoding="utf-8"
                )
                code, report, stderr, load, query = self.run_oracle(
                    "--oracle-cache-dir", str(self.cache)
                )
                self.assertEqual(code, 0)
                self.assertIn("stale ClickHouse answer cache", stderr)
                self.assertTrue(report["oracle_cache_stale"])
                self.assertEqual(report["cached_oracle_version"], version)
                self.assertEqual(report["current_oracle_version"], "27.5.1.1")
                self.assertFalse(report["results"][0]["oracle_cached"])
                self.assertEqual(report["results"][0]["oracle"]["stdout"], "1\n")
                load.assert_called_once()
                query.assert_called_once()

    def test_legacy_oracle_version_controls_cache_reuse(self):
        self.cache.mkdir()
        (self.cache / "q00.tsv").write_text("cached\n", encoding="utf-8")
        summary = self.cache / "oracle_10k_summary.json"
        summary.write_text(
            json.dumps({"oracle": "ClickHouse local version 27.1.1.1793 (official build)."}),
            encoding="utf-8",
        )
        for version, stale in (("27.1.1.1793", False), ("27.1.1.3066", True)):
            with self.subTest(current_version=version):
                code, report, stderr, load, query = self.run_oracle(
                    "--oracle-cache-dir", str(self.cache), version=version
                )
                self.assertEqual(code, 0)
                self.assertEqual(report["cached_oracle_version"], "27.1.1.1793")
                self.assertEqual(report["current_oracle_version"], version)
                self.assertIs(report["oracle_cache_stale"], stale)
                self.assertIs(report["results"][0]["oracle_cached"], not stale)
                if stale:
                    self.assertIn("stale ClickHouse answer cache", stderr)
                    load.assert_called_once()
                    query.assert_called_once()
                else:
                    self.assertEqual(stderr, "")
                    load.assert_not_called()
                    query.assert_not_called()

    def test_unparseable_legacy_oracle_is_unversioned(self):
        for legacy_oracle in ("", "ClickHouse local version unknown", 1793):
            with self.subTest(legacy_oracle=legacy_oracle):
                with contextlib.redirect_stderr(io.StringIO()):
                    info = rc.oracle_cache_version_info(
                        str(self.cache), {"oracle": legacy_oracle}, "27.1.1.1793"
                    )
                self.assertIsNone(info["cached_oracle_version"])
                self.assertTrue(info["oracle_cache_stale"])

    def test_explicit_cache_version_takes_precedence(self):
        info = rc.oracle_cache_version_info(
            str(self.cache),
            {
                "oracle": "ClickHouse server version 27.1.1.1793 (official build).",
                "oracle_version": "27.1.1.3066",
            },
            "27.1.1.3066",
        )
        self.assertEqual(info["cached_oracle_version"], "27.1.1.3066")
        self.assertFalse(info["oracle_cache_stale"])

    def test_failed_queries_do_not_publish_cache(self):
        code, _, _, _, _ = self.run_oracle("--write-oracle-cache", str(self.cache), status="error")
        self.assertEqual(code, 1)
        self.assertFalse(self.cache.exists())


class BoundedOrderWindowPlanTests(unittest.TestCase):
    def test_q24_like_asc_with_where(self):
        sql = (
            "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' "
            "ORDER BY EventTime LIMIT 10;"
        )
        plan = rc.build_bounded_order_window_plan(sql, SCHEMA)
        self.assertIsNotNone(plan)
        self.assertEqual(plan["order_expr"], "EventTime")
        self.assertFalse(plan["desc"])
        self.assertEqual(plan["limit"], 10)
        self.assertEqual(
            plan["boundary_sql"],
            "SELECT EventTime FROM hits WHERE SearchPhrase <> '' "
            "ORDER BY EventTime ASC LIMIT 1 OFFSET 9",
        )
        self.assertEqual(
            rc.build_bounded_window_query(plan, "'2013-07-01 21:00:01'"),
            "SELECT (EventTime), SearchPhrase FROM hits "
            "WHERE (SearchPhrase <> '') AND "
            "(EventTime <= '2013-07-01 21:00:01')",
        )

    def test_desc_without_where_numeric_literal(self):
        sql = "SELECT a FROM t ORDER BY b DESC LIMIT 5"
        plan = rc.build_bounded_order_window_plan(sql, SCHEMA)
        self.assertIsNotNone(plan)
        self.assertEqual(
            plan["boundary_sql"],
            "SELECT b FROM t ORDER BY b DESC LIMIT 1 OFFSET 4",
        )
        self.assertEqual(
            rc.build_bounded_window_query(plan, "42"),
            "SELECT (b), a FROM t WHERE (b >= 42)",
        )

    def test_star_select_supported(self):
        sql = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10;"
        plan = rc.build_bounded_order_window_plan(sql, SCHEMA)
        self.assertIsNotNone(plan)
        self.assertEqual(plan["select_text"], "*")
        self.assertIn("SELECT (EventTime), * FROM hits", rc.build_bounded_window_query(plan, "1"))

    def test_alias_order_resolved_to_expression(self):
        sql = "SELECT EventTime AS t FROM hits ORDER BY t LIMIT 3"
        plan = rc.build_bounded_order_window_plan(sql, SCHEMA)
        self.assertIsNotNone(plan)
        self.assertEqual(plan["order_expr"], "EventTime")
        self.assertIn("WHERE (EventTime <= 7)", rc.build_bounded_window_query(plan, "7"))

    def test_ineligible_queries_rejected(self):
        queries = [
            # GROUP BY
            "SELECT URLHash, COUNT(*) AS PageViews FROM hits "
            "GROUP BY URLHash ORDER BY PageViews DESC LIMIT 10",
            # OFFSET > 0
            "SELECT a FROM t ORDER BY b LIMIT 10 OFFSET 100",
            # multiple ORDER BY keys
            "SELECT SearchPhrase FROM hits ORDER BY EventTime, SearchPhrase LIMIT 10",
            # DISTINCT
            "SELECT DISTINCT a FROM t ORDER BY b LIMIT 10",
            # HAVING
            "SELECT a, COUNT(*) AS c FROM t HAVING c > 1 ORDER BY c LIMIT 10",
            # aggregate without GROUP BY
            "SELECT COUNT(*) AS c FROM t ORDER BY c LIMIT 1",
            # positional ORDER BY
            "SELECT a FROM t ORDER BY 1 LIMIT 5",
            # no LIMIT
            "SELECT a FROM t ORDER BY b",
            # no WHERE-safe FROM
            "SELECT 1 ORDER BY 1 LIMIT 1",
        ]
        for sql in queries:
            with self.subTest(sql=sql):
                self.assertIsNone(rc.build_bounded_order_window_plan(sql, SCHEMA))

    def test_format_order_literal(self):
        self.assertEqual(rc.format_order_literal("2013-07-01 21:00:01"), "'2013-07-01 21:00:01'")
        self.assertEqual(rc.format_order_literal("-12.5"), "-12.5")
        self.assertEqual(rc.format_order_literal("42"), "42")
        self.assertEqual(rc.format_order_literal("O'Brien\\x"), "'O''Brien\\\\x'")
        self.assertIsNone(rc.format_order_literal(""))
        self.assertIsNone(rc.format_order_literal("\\N"))


class BoundedWindowVerificationTests(unittest.TestCase):
    def make_plan(self, query="SELECT a FROM t ORDER BY b LIMIT 3", desc=False):
        sql = query if desc else query
        plan = rc.build_bounded_order_window_plan(sql, SCHEMA)
        self.assertIsNotNone(plan)
        return plan

    def test_asc_tie_window_passes_with_different_tie_selection(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        window = "10\tA\n15\tB\n20\tC\n20\tD\n20\tE\n"
        verdict = rc.verify_bounded_window_outputs(
            plan,
            sut_limited_text="B\nA\nC\n",
            oracle_limited_text="A\nB\nD\n",
            k_val="20",
            sut_window_text=window,
            oracle_window_text=window,
        )
        self.assertEqual(verdict, "bounded_tie_verified")

    def test_desc_tie_window_passes(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b DESC LIMIT 3", SCHEMA
        )
        window = "30\tA\n25\tB\n20\tC\n20\tD\n"
        # k_val is 20: 30 and 25 are strict, 20 rows tie.
        verdict = rc.verify_bounded_window_outputs(
            plan,
            sut_limited_text="A\nB\nD\n",
            oracle_limited_text="B\nA\nC\n",
            k_val="20",
            sut_window_text=window,
            oracle_window_text=window,
        )
        self.assertEqual(verdict, "bounded_tie_verified")

    def test_missing_strict_prefix_row_fails(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        window = "10\tA\n15\tB\n20\tC\n20\tD\n"
        self.assertIsNone(
            rc.verify_bounded_window_outputs(
                plan,
                sut_limited_text="A\nC\nD\n",
                oracle_limited_text="A\nB\nC\n",
                k_val="20",
                sut_window_text=window,
                oracle_window_text=window,
            )
        )

    def test_bogus_limited_value_fails(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        window = "10\tA\n15\tB\n20\tC\n20\tD\n"
        self.assertIsNone(
            rc.verify_bounded_window_outputs(
                plan,
                sut_limited_text="A\nZ\nC\n",
                oracle_limited_text="A\nB\nC\n",
                k_val="20",
                sut_window_text=window,
                oracle_window_text=window,
            )
        )

    def test_window_mismatch_fails(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        sut_window = "10\tA\n15\tB\n20\tC\n20\tD\n"
        orc_window = "10\tA\n15\tB\n20\tC\n20\tZ\n"
        self.assertIsNone(
            rc.verify_bounded_window_outputs(
                plan,
                sut_limited_text="A\nB\nC\n",
                oracle_limited_text="A\nB\nC\n",
                k_val="20",
                sut_window_text=sut_window,
                oracle_window_text=orc_window,
            )
        )

    def test_worse_row_in_window_fails(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        window = "10\tA\n15\tB\n20\tC\n25\tD\n"
        self.assertIsNone(
            rc.verify_bounded_window_outputs(
                plan,
                sut_limited_text="A\nB\nC\n",
                oracle_limited_text="A\nB\nC\n",
                k_val="20",
                sut_window_text=window,
                oracle_window_text=window,
            )
        )

    def test_wrong_limit_count_fails(self):
        plan = rc.build_bounded_order_window_plan(
            "SELECT a FROM t ORDER BY b LIMIT 3", SCHEMA
        )
        window = "10\tA\n15\tB\n20\tC\n20\tD\n"
        self.assertIsNone(
            rc.verify_bounded_window_outputs(
                plan,
                sut_limited_text="A\nB\n",
                oracle_limited_text="A\nB\nC\n",
                k_val="20",
                sut_window_text=window,
                oracle_window_text=window,
            )
        )

    def test_offset_tie_equivalent_is_conservatively_rejected(self):
        query = "SELECT a FROM t ORDER BY b LIMIT 3 OFFSET 2"
        rows = [["1"], ["2"], ["3"]]
        self.assertIsNone(rc.check_tie_equivalent(query, rows, rows, SCHEMA))


class BoundedOrderWindowHarnessTests(unittest.TestCase):
    def test_ineligible_query_does_not_touch_oracle_state(self):
        ensure = mock.Mock()
        with mock.patch.object(rc, "execute_query") as exec_q, mock.patch.object(
            rc, "execute_query_to_file"
        ):
            result = rc.verify_with_bounded_order_window(
                "SELECT COUNT(*) FROM hits GROUP BY URL ORDER BY URL LIMIT 10",
                "a\n",
                "a\n",
                SCHEMA,
                oracle_bin="oracle",
                sut_bin="sut",
                oracle_state="/tmp/o",
                sut_state="/tmp/s",
                ensure_oracle_state=ensure,
                timeout=10,
            )
        self.assertIsNone(result)
        ensure.assert_not_called()
        exec_q.assert_not_called()

    def test_oracle_state_error_falls_back(self):
        ensure = mock.Mock(return_value={"status": "error", "detail": "nope"})
        with mock.patch.object(rc, "execute_query") as exec_q:
            result = rc.verify_with_bounded_order_window(
                "SELECT a FROM t ORDER BY b LIMIT 3",
                "A\nB\nC\n",
                "A\nB\nD\n",
                SCHEMA,
                oracle_bin="oracle",
                sut_bin="sut",
                oracle_state="/tmp/o",
                sut_state="/tmp/s",
                ensure_oracle_state=ensure,
                timeout=10,
            )
        self.assertIsNone(result)
        exec_q.assert_not_called()

    def test_successful_bounded_verification(self):
        ensure = mock.Mock(return_value={"status": "ok"})
        window_text = "10\tA\n15\tB\n20\tC\n20\tD\n"

        def fake_limited(binary, state_dir, sql, timeout, out_path, extra_args=None):
            with open(out_path, "w", encoding="utf-8") as fh:
                fh.write(window_text)
            return {"status": "ok", "ms": 1.0}

        with mock.patch.object(
            rc,
            "execute_query",
            return_value={"status": "ok", "stdout": "20\n"},
        ) as exec_q, mock.patch.object(
            rc, "execute_query_to_file", side_effect=fake_limited
        ):
            result = rc.verify_with_bounded_order_window(
                "SELECT a FROM t ORDER BY b LIMIT 3",
                "A\nB\nC\n",
                "A\nB\nD\n",
                SCHEMA,
                oracle_bin="oracle",
                sut_bin="sut",
                oracle_state="/tmp/o",
                sut_state="/tmp/s",
                ensure_oracle_state=ensure,
                timeout=10,
            )
        self.assertEqual(
            result, {"matched": True, "verdict": "bounded_tie_verified", "diff": None}
        )
        ensure.assert_called_once()
        self.assertEqual(
            exec_q.call_args.args[2],
            "SELECT b FROM t ORDER BY b ASC LIMIT 1 OFFSET 2",
        )

    def test_window_row_cap_falls_back(self):
        ensure = mock.Mock(return_value={"status": "ok"})
        window_text = "10\tA\n15\tB\n20\tC\n20\tD\n"

        def fake_limited(binary, state_dir, sql, timeout, out_path, extra_args=None):
            with open(out_path, "w", encoding="utf-8") as fh:
                fh.write(window_text)
            return {"status": "ok", "ms": 1.0}

        with mock.patch.object(
            rc,
            "execute_query",
            return_value={"status": "ok", "stdout": "20\n"},
        ), mock.patch.object(rc, "execute_query_to_file", side_effect=fake_limited):
            result = rc.verify_with_bounded_order_window(
                "SELECT a FROM t ORDER BY b LIMIT 3",
                "A\nB\nC\n",
                "A\nB\nD\n",
                SCHEMA,
                oracle_bin="oracle",
                sut_bin="sut",
                oracle_state="/tmp/o",
                sut_state="/tmp/s",
                ensure_oracle_state=ensure,
                timeout=10,
                max_window_rows=2,
            )
        self.assertIsNone(result)

    def test_boundary_query_failure_falls_back(self):
        ensure = mock.Mock(return_value={"status": "ok"})
        with mock.patch.object(
            rc,
            "execute_query",
            return_value={"status": "timeout", "stdout": ""},
        ), mock.patch.object(rc, "execute_query_to_file") as exec_file:
            result = rc.verify_with_bounded_order_window(
                "SELECT a FROM t ORDER BY b LIMIT 3",
                "A\nB\nC\n",
                "A\nB\nD\n",
                SCHEMA,
                oracle_bin="oracle",
                sut_bin="sut",
                oracle_state="/tmp/o",
                sut_state="/tmp/s",
                ensure_oracle_state=ensure,
                timeout=10,
            )
        self.assertIsNone(result)
        exec_file.assert_not_called()


if __name__ == "__main__":
    unittest.main()
