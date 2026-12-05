"""Prepared statements in a foreign dialect through DuckDB's native prepare/bind API.

`connection.execute(sql, parameters)` prepares the statement and binds the values
separately from the SQL text; the values never become part of the SQL.
"""

import unittest

import duckdb

from polyglot_testing import check_environment, polyglot_connection, select_dialect


def setUpModule():
    check_environment()


class PreparedStatements(unittest.TestCase):
    def test_mysql_limit_offset_count(self):
        # MySQL: LIMIT <offset>, <row count>
        con = polyglot_connection("mysql")
        sql = "SELECT n FROM (VALUES (10), (20), (30), (40)) AS t(n) ORDER BY n LIMIT ?, ?"
        self.assertEqual(con.execute(sql, [1, 2]).fetchall(), [(20,), (30,)])
        self.assertEqual(con.execute(sql, [0, 3]).fetchall(), [(10,), (20,), (30,)])

    def test_mysql_quoted_question_mark_is_a_literal(self):
        con = polyglot_connection("mysql")
        self.assertEqual(con.execute("SELECT '?' AS q, ? AS v", [7]).fetchall(), [("?", 7)])
        self.assertEqual(con.execute("SELECT '?' AS q").fetchall(), [("?",)])

    def test_mysql_values_are_bound_not_spliced(self):
        con = polyglot_connection("mysql")
        hostile = "x' OR TRUE; --"
        self.assertEqual(con.execute("SELECT ? AS v", [hostile]).fetchall(), [(hostile,)])
        # MySQL || is logical OR: the bound booleans are operands, not text
        self.assertEqual(con.execute("SELECT ? || ?", [False, True]).fetchall(), [(True,)])

    def test_bigquery_repeated_named_parameter(self):
        con = polyglot_connection("bigquery")
        self.assertEqual(con.execute("SELECT @x + @x AS v", {"x": 21}).fetchall(), [(42,)])
        self.assertEqual(
            con.execute("SELECT @a AS a, @b AS b, @a AS a2", {"a": "one", "b": 2}).fetchall(),
            [("one", 2, "one")],
        )

    def test_postgres_numbered_parameters(self):
        con = polyglot_connection("postgres")
        self.assertEqual(con.execute("SELECT $2 - $1 AS v", [1, 10]).fetchall(), [(9,)])
        self.assertEqual(con.execute("SELECT $2 - $1 AS v, '?' AS q", [10, 1]).fetchall(), [(-9, "?")])

    def test_postgres_typed_division_with_parameters(self):
        con = polyglot_connection("postgres")
        self.assertEqual(con.execute("SELECT $1 / $2 AS v", [5, 2]).fetchall(), [(2,)])
        self.assertEqual(con.execute("SELECT $1 / $2 AS v", [5.0, 2]).fetchall(), [(2.5,)])
        self.assertEqual(con.execute("SELECT 5 / 2 AS v, typeof(5 / 2) AS t").fetchall(), [(2, "INTEGER")])

    def test_tsql_top_parameter(self):
        con = polyglot_connection("tsql")
        sql = "SELECT TOP (?) n FROM (VALUES (3), (1), (2)) AS t(n) WHERE n > ? ORDER BY n"
        self.assertEqual(con.execute(sql, [2, 0]).fetchall(), [(1,), (2,)])
        self.assertEqual(con.execute(sql, [5, 1]).fetchall(), [(2,), (3,)])

    def test_untrackable_parameters_fail_loudly(self):
        con = polyglot_connection("tsql")
        with self.assertRaisesRegex(duckdb.Error, "Unsupported: tsql variable @p1"):
            con.execute("SELECT @p1 + 1", [1])
        # the connection still works, and can go back to DuckDB SQL
        self.assertEqual(con.execute("SELECT TOP 1 1").fetchall(), [(1,)])
        con.execute("RESET polyglot_input_dialect")
        self.assertEqual(con.execute("SELECT ?::INTEGER + 1", [1]).fetchall(), [(2,)])

    def test_default_connection_is_untouched(self):
        con = polyglot_connection()
        self.assertEqual(con.execute("SELECT TRUE || FALSE").fetchall(), [("truefalse",)])
        sql = "SELECT n FROM (VALUES (10), (20), (30), (40)) AS t(n) ORDER BY n LIMIT ? OFFSET ?"
        self.assertEqual(con.execute(sql, [2, 1]).fetchall(), [(20,), (30,)])

    def test_cursors_are_separate_sessions(self):
        con = polyglot_connection()
        mysql = con.cursor()
        select_dialect(mysql, "mysql")
        tsql = con.cursor()
        select_dialect(tsql, "tsql")
        self.assertEqual(mysql.execute("SELECT TRUE || FALSE").fetchall(), [(True,)])
        self.assertEqual(tsql.execute("SELECT TOP 1 ? AS v", [5]).fetchall(), [(5,)])
        self.assertEqual(con.execute("SELECT TRUE || FALSE").fetchall(), [("truefalse",)])


if __name__ == "__main__":
    unittest.main()
