"""Shared helpers for the client tests.

The tests run against the released DuckDB Python client (a stock DuckDB build)
and load the locally built extension binary, so they also prove that the binary
loads into the DuckDB release it targets.
"""

import os
import pathlib

import duckdb

ROOT = pathlib.Path(__file__).resolve().parents[2]
EXTENSION = pathlib.Path(
    os.environ.get(
        "POLYGLOT_EXTENSION",
        ROOT / "build" / "release" / "extension" / "polyglot" / "polyglot.duckdb_extension",
    )
)
DUCKDB_VERSION = os.environ.get("POLYGLOT_DUCKDB_VERSION", "2.0.1")


def check_environment():
    if duckdb.__version__ != DUCKDB_VERSION:
        raise RuntimeError(f"these tests need duckdb=={DUCKDB_VERSION}, found {duckdb.__version__}")
    if not EXTENSION.exists():
        raise RuntimeError(f"extension binary not found: {EXTENSION} (run `make release` first)")


def connect(database=":memory:"):
    """A DuckDB connection that is allowed to load the locally built (unsigned) extension."""
    return duckdb.connect(database, config={"allow_unsigned_extensions": "true"})


def load_polyglot(con):
    con.execute(f"LOAD '{EXTENSION}'")


def polyglot_connection(dialect=None):
    con = connect()
    load_polyglot(con)
    if dialect is not None:
        select_dialect(con, dialect)
    return con


def select_dialect(con, dialect):
    con.execute("SET SESSION allow_parser_override_extension = 'strict'")
    con.execute(f"SET SESSION polyglot_input_dialect = '{dialect}'")
