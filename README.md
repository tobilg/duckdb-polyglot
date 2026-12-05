# DuckDB Polyglot Extension

A DuckDB extension that provides SQL transpilation and analysis capabilities, powered by the [polyglot-sql](https://crates.io/crates/polyglot-sql) crate. It can transpile SQL between 34 different dialects, validate SQL, parse SQL into AST (JSON), optimize queries, trace column lineage, and diff SQL statements.

A connection can also opt in to an **input dialect**: after that it submits ordinary T-SQL, MySQL, PostgreSQL, ... statements through its existing DuckDB driver, database path or URL, and DuckDB executes them. See [Speaking another dialect to DuckDB](#speaking-another-dialect-to-duckdb), including [remote use over Quack](#remote-use-over-quack).

## Installation
You can install this extension from the community extension repo like this:

```sql
INSTALL polyglot FROM community;
LOAD polyglot;
```

## Speaking another dialect to DuckDB

`LOAD polyglot` only makes the functions below available. A connection keeps parsing DuckDB SQL until it explicitly selects a source dialect. Submit each line as its own statement:

```sql
LOAD polyglot;
SET SESSION allow_parser_override_extension = 'strict';
SET SESSION polyglot_input_dialect = 'tsql';
SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n;   -- 1, 2
RESET polyglot_input_dialect;
```

From then on every statement the connection submits is translated from the selected dialect to DuckDB SQL, parsed with DuckDB's own grammar, and bound, prepared and executed in the same session and transaction as any other statement. This works through the DuckDB CLI, Python, JDBC and every other client, because it happens inside DuckDB's parser. An application or connection pool runs the two `SET` statements once when it opens a connection.

- **`polyglot_input_dialect`** is a connection (session) setting. Any name or alias from `polyglot_dialects()` is accepted (`'mssql'` selects `tsql`, `'postgres'` selects `postgresql`). Inspect it with `SELECT current_setting('polyglot_input_dialect')`, switch by setting another dialect, and return to DuckDB SQL with `RESET polyglot_input_dialect`. Each connection has its own value; `SET GLOBAL` is rejected.
- **`allow_parser_override_extension = 'strict'`** is DuckDB's own switch that lets an extension take over parsing for the connection. Selecting a dialect fails with an explanatory error unless it is `'strict'` on that connection, and it cannot be relaxed again while a dialect is selected. This way a configuration that cannot take effect is an error instead of foreign SQL quietly running as DuckDB SQL.
- **Errors are never papered over.** If a statement cannot be translated, or DuckDB rejects the generated SQL, the caller gets that error. The original text is never retried as DuckDB SQL, because a statement such as `SELECT TRUE || FALSE` is valid in both MySQL (logical `true`) and DuckDB (the string `truefalse`) with different results.
- **Batches.** A submission with several statements is split at the source dialect's statement boundaries (semicolons inside strings and comments are safe), translated as a whole, and executed in order. If any statement fails to translate, none of the batch runs. The dialect that is active when a batch is submitted applies to all of it: a batch that contains `SET`/`RESET polyglot_input_dialect` next to other statements is rejected, so send that statement on its own. (One case cannot be detected: a single batch that enables the override, selects a dialect *and* contains further statements on a connection that had not enabled the override before. Those further statements are still parsed as DuckDB SQL.)

### Prepared statements

Parameters are bound through DuckDB's normal prepare/bind API; values never become part of the SQL text. Parameters keep their identity even when the translation reorders them:

```python
import duckdb

con = duckdb.connect()
con.execute("LOAD polyglot")
con.execute("SET SESSION allow_parser_override_extension = 'strict'")
con.execute("SET SESSION polyglot_input_dialect = 'mysql'")

# MySQL: LIMIT <offset>, <row count>
con.execute(
    "SELECT n FROM (VALUES (10), (20), (30), (40)) AS t(n) ORDER BY n LIMIT ?, ?", [1, 2]
).fetchall()  # [(20,), (30,)]
```

Positional `?`, numbered `$1`/`?1` and named parameters (BigQuery `@name`, bound as `name`) are supported. T-SQL and MySQL `@variables` have no DuckDB equivalent and are rejected with an `Unsupported` error.

### Result semantics

The translation preserves what the statement means in its dialect, not just its text. For example, in PostgreSQL, T-SQL, SQLite, Presto/Trino and Teradata `/` between integers is an integer division:

```sql
SET SESSION polyglot_input_dialect = 'postgresql';
SELECT 5 / 2;      -- 2 (INTEGER); DuckDB's own answer would be 2.5
SELECT 5.0 / 2;    -- 2.5
```

To do this the generated SQL calls `polyglot_typed_division(a, b)`, a helper that is replaced by DuckDB's integer or fractional division once the operand types are known. `polyglot_query` applies the same rules; `polyglot_transpile` remains a plain text translation.

### Remote use over Quack

[Quack](https://duckdb.org/docs/current/quack/overview) is DuckDB's own client/server protocol (the optional `quack` core extension). It owns the listener, authentication, transport and connection lifecycle; polyglot adds nothing to it and embedded use does not need it. Because a connected Quack client forwards its statements as text and the server executes them on a server-side DuckDB session, the same parser hook translates them there.

**Server process** (the only process that loads polyglot):

```sql
LOAD polyglot;
CALL quack_serve('quack:localhost:9494', token = 'super_secret');
```

**Client process** (a stock DuckDB; polyglot is not loaded here). After `CONNECT`, every statement is sent to the server, so the two `SET` statements configure the *remote* session of this client:

```sql
ATTACH 'quack:localhost:9494' AS remote (TOKEN 'super_secret');
CONNECT remote;
SET SESSION allow_parser_override_extension = 'strict';   -- runs on the server session
SET SESSION polyglot_input_dialect = 'tsql';              -- runs on the server session
SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n;   -- 1, 2
DISCONNECT;                                                -- back to local DuckDB SQL
```

Every connected client has its own server session and therefore its own dialect; the server's own connections keep speaking DuckDB SQL. After `DISCONNECT` the client executes locally again, with DuckDB semantics.

`quack_query()` is stateless: each call runs on its own, and settings from an earlier call cannot be assumed to still apply. Translate explicitly per call with the server-side `polyglot_query` helper instead:

```sql
SELECT *
FROM quack_query(
    'quack:localhost:9494',
    'SELECT * FROM polyglot_query(''SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n'', ''tsql'')',
    token = 'super_secret'
);
```

### Limitations

- The extension is built against DuckDB's C++ API and loads only into the exact DuckDB version it was built for (currently v2.0.1). Over Quack this applies to the server; clients only need the `quack` extension.
- Translation coverage is that of [polyglot-sql](https://crates.io/crates/polyglot-sql) (pinned to 0.14.4). Statements it cannot translate fail; DuckDB-only syntax (`ATTACH`, `PRAGMA`, list literals, ...) is generally not valid in a foreign dialect, so `RESET polyglot_input_dialect` before using it, or wrap it in `polyglot_query('...', 'duckdb')`.
- Error positions reported by DuckDB refer to the generated DuckDB SQL, which is included in the message when DuckDB rejects it.
- Quack is the only network protocol. PostgreSQL, MySQL and T-SQL are input *SQL dialects*; their wire protocols are not implemented.

## Functions

### `polyglot_transpile(sql VARCHAR, from_dialect VARCHAR [, to_dialect VARCHAR]) -> VARCHAR`

Transpiles a SQL query from the given dialect to DuckDB SQL (default), or to any other supported dialect when `to_dialect` is specified.

```sql
-- Transpile to DuckDB (default)
SELECT polyglot_transpile('SELECT NOW()', 'postgresql');

-- Transpile between arbitrary dialects
SELECT polyglot_transpile('SELECT DATEDIFF(''day'', ''2020-01-01'', ''2025-10-12'')', 'snowflake', 'postgresql');
```

If the input contains multiple statements, they are joined with `;\n` in the result.

### `polyglot_dialects() -> TABLE(dialect_name VARCHAR)`

Returns a table of all 34 supported dialect names.

```sql
SELECT * FROM polyglot_dialects();
```

```
┌──────────────┐
│ dialect_name │
│   varchar    │
├──────────────┤
│ athena       │
│ bigquery     │
│ clickhouse   │
│ cockroachdb  │
│ databricks   │
│ datafusion   │
│ doris        │
│ dremio       │
│ drill        │
│ druid        │
│ duckdb       │
│ dune         │
│ exasol       │
│ fabric       │
│ generic      │
│ hive         │
│ materialize  │
│ mysql        │
│ oracle       │
│ postgresql   │
│ presto       │
│ redshift     │
│ risingwave   │
│ singlestore  │
│ snowflake    │
│ solr         │
│ spark        │
│ sqlite       │
│ starrocks    │
│ tableau      │
│ teradata     │
│ tidb         │
│ trino        │
│ tsql         │
├──────────────┤
│   34 rows    │
└──────────────┘
```

Some dialects also accept aliases (e.g. `postgres` for `postgresql`, `mssql` or `sqlserver` for `tsql`, `memsql` for `singlestore`).

### `polyglot_validate(sql VARCHAR, dialect VARCHAR) -> STRUCT(valid BOOLEAN, message VARCHAR, line INTEGER, col INTEGER)`

Validates a SQL statement against the given dialect's grammar. Returns a struct indicating whether the SQL is valid, and if not, the first error's details.

```sql
SELECT polyglot_validate('SELECT 1', 'generic');
-- {'valid': true, 'message': '', 'line': 0, 'col': 0}

SELECT polyglot_validate('SLECT 1', 'generic');
-- {'valid': false, 'message': Invalid expression / Unexpected token, 'line': 0, 'col': 0}
```

### `polyglot_parse(sql VARCHAR, dialect VARCHAR) -> JSON`

Parses a SQL statement into an AST and returns it as a JSON string.

```sql
SELECT polyglot_parse('SELECT 1', 'generic');
-- Returns a JSON array of parsed AST expressions
```

### `polyglot_optimize(sql VARCHAR, dialect VARCHAR) -> VARCHAR`

Parses a SQL statement, applies simplification and canonicalization optimization passes, and returns the optimized SQL string.

```sql
SELECT polyglot_optimize('SELECT a FROM t WHERE b = 1', 'generic');
-- SELECT a FROM t WHERE b = 1
```

### `polyglot_query(sql VARCHAR, from_dialect VARCHAR) -> TABLE`

Transpiles a SQL query from the given dialect to DuckDB SQL, then executes it and returns the results. The output schema is dynamic, matching the columns of the executed query.

Queries execute in the caller's session, including access to temporary tables, and retain DuckDB's native result types. The explicit `from_dialect` always applies, also on a connection that has selected a different `polyglot_input_dialect`, and the generated DuckDB SQL is parsed by DuckDB's native grammar exactly once.

```sql
SELECT * FROM polyglot_query('SELECT 1 AS a, 2 AS b', 'postgresql');
```

```
┌───┬───┐
│ a │ b │
├───┼───┤
│ 1 │ 2 │
└───┴───┘
```

### `polyglot_lineage(sql VARCHAR, dialect VARCHAR, column_name VARCHAR) -> TABLE(node_name VARCHAR, source_table VARCHAR)`

Traces the lineage of a column through a SQL statement, returning the dependency graph as a table of nodes.

```sql
SELECT * FROM polyglot_lineage('SELECT a FROM t', 'generic', 'a');
```

```
┌───────────┬──────────────┐
│ node_name │ source_table │
├───────────┼──────────────┤
│ a         │              │
│ t.a       │              │
└───────────┴──────────────┘
```

### `polyglot_diff(source_sql VARCHAR, target_sql VARCHAR, dialect VARCHAR) -> TABLE(edit_type VARCHAR, expression VARCHAR)`

Computes the diff between two SQL statements, returning each edit (insert, remove, move, update) as a row.

```sql
SELECT * FROM polyglot_diff('SELECT a FROM t', 'SELECT b FROM t', 'generic');
```

```
┌───────────┬────────────┐
│ edit_type │ expression │
├───────────┼────────────┤
│ remove    │ a          │
│ insert    │ b          │
└───────────┴────────────┘
```

## Building

The extension has a C++ entry point (`src/polyglot_extension.cpp`), which registers the functions, the setting and the parser override with DuckDB, and a Rust translation core (`src/lib.rs`), which it links statically and calls through a small C ABI (`src/include/polyglot_core.h`). It is built with DuckDB's extension build system against the DuckDB sources in the `duckdb` submodule (v2.0.1).

### Dependencies

- A C++ toolchain, [CMake](https://cmake.org) and [Make](https://www.gnu.org/software/make) (optionally Ninja)
- [Rust toolchain](https://rustup.rs/) (1.96 or newer)
- Git
- Python 3 (only for the client tests)

### Build steps

Clone the repo with submodules:

```shell
git clone --recurse-submodules <repo>
```

Build (the first build compiles DuckDB itself and takes a while):

```shell
GEN=ninja make release
```

This produces:

- `build/release/extension/polyglot/polyglot.duckdb_extension`, the loadable extension for DuckDB v2.0.1
- `build/release/duckdb`, a DuckDB v2.0.1 shell to load it into
- `build/release/test/unittest`, the SQLLogicTest runner

`make debug` builds the same into `build/debug`.

## Running

Start the shell from the build, or any other DuckDB v2.0.1, with the `-unsigned` flag (required for locally built extensions):

```shell
./build/release/duckdb -unsigned
```

```sql
LOAD 'build/release/extension/polyglot/polyglot.duckdb_extension';

SELECT polyglot_transpile('SELECT NOW()', 'postgresql');
SELECT * FROM polyglot_dialects();
SELECT * FROM polyglot_query('SELECT 1 AS a, 2 AS b', 'generic');
SELECT polyglot_validate('SELECT 1', 'generic');
SELECT polyglot_parse('SELECT 1', 'generic');
SELECT polyglot_optimize('SELECT a FROM t WHERE b = 1', 'generic');
SELECT * FROM polyglot_lineage('SELECT a FROM t', 'generic', 'a');
SELECT * FROM polyglot_diff('SELECT a FROM t', 'SELECT b FROM t', 'generic');
```

## Testing

```shell
make test_core       # unit tests of the Rust translation core
make test_release    # SQLLogicTests in test/sql (make test_debug for a debug build)
make test_prepared   # prepared statements through the native prepare/bind API
make test_quack      # real Quack loopback server with independent stock clients
make test_all        # all of the above
```

`test_prepared` and `test_quack` (in `test/python`) run the released DuckDB 2.0.1 Python client against the extension binary from `make release`. They create a virtualenv in `build/client_test_venv` and need network access: PyPI for `duckdb==2.0.1`, and DuckDB's extension repository for `quack`.
