"""Foreign-dialect SQL over DuckDB's Quack protocol, against a real loopback server.

Server: a separate DuckDB process with polyglot loaded, started with quack_serve().
Clients: stock DuckDB connections in this process. They do not load polyglot.
"""

import decimal
import pathlib
import socket
import subprocess
import sys
import unittest

import duckdb

from polyglot_testing import check_environment

TOKEN = "polyglot-test-token"
TSQL_EXAMPLE = "SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n"

server = None
uri = None


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def setUpModule():
    global server, uri
    check_environment()
    uri = f"quack:localhost:{free_port()}"
    script = pathlib.Path(__file__).with_name("quack_server.py")
    server = subprocess.Popen(
        [sys.executable, str(script), uri, TOKEN],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    ready = server.stdout.readline().strip()
    if ready != "READY":
        server.kill()
        raise RuntimeError("the Quack server did not start (is the quack extension installable?)")


def tearDownModule():
    if server is not None:
        server.stdin.close()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()
        server.stdout.close()


def stock_client():
    """An independent stock DuckDB client: polyglot is never loaded here."""
    con = duckdb.connect()
    con.execute("INSTALL quack")
    con.execute("LOAD quack")
    con.execute(f"ATTACH '{uri}' AS remote (TOKEN '{TOKEN}')")
    return con


def select_remote_dialect(con, dialect):
    """After CONNECT every statement is sent to the server, so these configure the remote session."""
    con.execute("SET SESSION allow_parser_override_extension = 'strict'")
    con.execute(f"SET SESSION polyglot_input_dialect = '{dialect}'")


class QuackSessions(unittest.TestCase):
    def test_client_has_no_polyglot(self):
        con = stock_client()
        with self.assertRaises(duckdb.Error):
            con.execute("SELECT polyglot_transpile('SELECT 1', 'mysql')")
        with self.assertRaises(duckdb.Error):
            con.execute(TSQL_EXAMPLE)

    def test_tsql_over_connected_session(self):
        con = stock_client()
        con.execute("CONNECT remote")
        select_remote_dialect(con, "tsql")
        self.assertEqual(con.execute(TSQL_EXAMPLE).fetchall(), [(1,), (2,)])
        self.assertEqual(
            con.execute("SELECT TOP 1 id, amount FROM orders ORDER BY amount DESC").fetchall(),
            [(3, decimal.Decimal("30.5"))],
        )
        self.assertEqual(con.execute("SELECT current_setting('polyglot_input_dialect')").fetchall(), [("tsql",)])
        con.execute("RESET polyglot_input_dialect")
        con.execute("DISCONNECT")

    def test_sessions_use_different_dialects(self):
        tsql = stock_client()
        mysql = stock_client()
        native = stock_client()
        for con in (tsql, mysql, native):
            con.execute("CONNECT remote")
        select_remote_dialect(tsql, "tsql")
        select_remote_dialect(mysql, "mysql")
        # interleave the sessions: each keeps its own dialect on the server
        for _ in range(2):
            self.assertEqual(tsql.execute(TSQL_EXAMPLE).fetchall(), [(1,), (2,)])
            self.assertEqual(mysql.execute("SELECT TRUE || FALSE").fetchall(), [(True,)])
            self.assertEqual(native.execute("SELECT TRUE || FALSE").fetchall(), [("truefalse",)])
        self.assertEqual(
            mysql.execute("SELECT id FROM orders ORDER BY id LIMIT 1, 2").fetchall(), [(2,), (3,)]
        )
        self.assertEqual(tsql.execute("SELECT 7 / 2").fetchall(), [(3,)])
        self.assertEqual(mysql.execute("SELECT 7 / 2").fetchall(), [(3.5,)])
        for con in (tsql, mysql, native):
            con.execute("DISCONNECT")

    def test_disconnect_returns_to_local_duckdb(self):
        con = stock_client()
        con.execute("CONNECT remote")
        select_remote_dialect(con, "mysql")
        self.assertEqual(con.execute("SELECT TRUE || FALSE").fetchall(), [(True,)])
        con.execute("DISCONNECT")
        # local again: DuckDB semantics, no polyglot, no remote settings
        self.assertEqual(con.execute("SELECT TRUE || FALSE").fetchall(), [("truefalse",)])
        with self.assertRaises(duckdb.Error):
            con.execute(TSQL_EXAMPLE)
        with self.assertRaises(duckdb.Error):
            con.execute("SELECT current_setting('polyglot_input_dialect')")
        self.assertEqual(
            con.execute("SELECT current_setting('allow_parser_override_extension')").fetchall(),
            [("DEFAULT",)],
        )

    def test_translation_errors_reach_the_client(self):
        con = stock_client()
        con.execute("CONNECT remote")
        select_remote_dialect(con, "tsql")
        with self.assertRaisesRegex(duckdb.Error, "polyglot"):
            con.execute("SELECT FROM WHERE")
        self.assertEqual(con.execute(TSQL_EXAMPLE).fetchall(), [(1,), (2,)])
        con.execute("DISCONNECT")

    def test_remote_transaction_rollback(self):
        con = stock_client()
        con.execute("CONNECT remote")
        select_remote_dialect(con, "tsql")
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE TABLE quack_rollback (id INT)")
        con.execute("INSERT INTO quack_rollback VALUES (1)")
        self.assertEqual(con.execute("SELECT TOP 1 id FROM quack_rollback").fetchall(), [(1,)])
        con.execute("ROLLBACK")
        with self.assertRaises(duckdb.Error):
            con.execute("SELECT TOP 1 id FROM quack_rollback")
        con.execute("DISCONNECT")

    def test_stateless_quack_query(self):
        # quack_query() opens no session: translate per call with the server-side polyglot_query helper
        con = duckdb.connect()
        con.execute("INSTALL quack")
        con.execute("LOAD quack")
        inner = TSQL_EXAMPLE.replace("'", "''")
        remote_sql = f"SELECT * FROM polyglot_query('{inner}', 'tsql')".replace("'", "''")
        self.assertEqual(
            con.execute(f"SELECT * FROM quack_query('{uri}', '{remote_sql}', token = '{TOKEN}')").fetchall(),
            [(1,), (2,)],
        )
        remote_sql = "SELECT * FROM polyglot_query(''SELECT TOP 1 id FROM orders ORDER BY id DESC'', ''tsql'')"
        self.assertEqual(
            con.execute(f"SELECT * FROM quack_query('{uri}', '{remote_sql}', token = '{TOKEN}')").fetchall(),
            [(3,)],
        )


if __name__ == "__main__":
    unittest.main()
