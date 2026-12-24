#!/usr/bin/env python3
"""Unit tests for bounded tie-window verification in run_clickbench.py."""

import os
import sys
import unittest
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
