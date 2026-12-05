# DuckDB Polyglot Extension

A DuckDB extension that provides SQL transpilation and analysis capabilities, powered by the [polyglot-sql](https://crates.io/crates/polyglot-sql) crate. It can transpile SQL between 34 different dialects, validate SQL, parse SQL into AST (JSON), optimize queries, trace column lineage, and diff SQL statements.

A connection can also opt in to an **input dialect**: after that it submits ordinary T-SQL, MySQL, PostgreSQL, ... statements through its existing DuckDB driver, database path or URL, and DuckDB executes them. See [Speaking another dialect to DuckDB](#speaking-another-dialect-to-duckdb), [remote use over Quack](#remote-use-over-quack) and the [input dialects guide](docs/input-dialects.md).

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

From then on, every statement that connection submits is translated from the selected dialect to DuckDB SQL inside DuckDB's parser, and DuckDB binds, prepares and executes it in the same session and transaction. Because it happens inside DuckDB, it works through the CLI, Python, JDBC and every other client, with the database path or URL you already use. An application or connection pool runs the two `SET` statements once when it opens a connection.

What to know:

- **Two settings, both per connection.** `allow_parser_override_extension = 'strict'` is DuckDB's switch that lets an extension take over parsing; `polyglot_input_dialect` names the dialect (any name or alias from `polyglot_dialects()`). Selecting a dialect without `'strict'` is an error, so a setup that cannot take effect never goes unnoticed.
- **Inspect, switch, reset.** `SELECT current_setting('polyglot_input_dialect')`, `SET SESSION polyglot_input_dialect = 'mysql'`, `RESET polyglot_input_dialect`.
- **Errors are never papered over.** A statement that cannot be translated fails. It is never retried as DuckDB SQL, because text such as `SELECT TRUE || FALSE` is valid in both MySQL (`true`) and DuckDB (`truefalse`) with different results.
- **Prepared statements work**, with values bound separately from the SQL. Parameters keep their identity when the translation reorders them: MySQL `LIMIT ?, ?` with `[1, 2]` skips one row and returns two.
- **Results follow the source dialect.** PostgreSQL `SELECT 5 / 2` returns integer `2`, not DuckDB's `2.5`.
- **Send `SET`/`RESET polyglot_input_dialect` on its own**, not inside a batch with other statements.

### Remote use over Quack

[Quack](https://duckdb.org/docs/current/quack/overview) is DuckDB's own client/server protocol (the optional `quack` core extension). The **server** process loads polyglot; **clients** are stock DuckDB and do not. After `CONNECT`, a client's statements run on its server session, so that is where the two `SET` statements go:

```sql
-- server process
LOAD polyglot;
CALL quack_serve('quack:localhost:9494', token = 'super_secret');
```

```sql
-- client process (stock DuckDB)
ATTACH 'quack:localhost:9494' AS remote (TOKEN 'super_secret');
CONNECT remote;
SET SESSION allow_parser_override_extension = 'strict';   -- configures the remote session
SET SESSION polyglot_input_dialect = 'tsql';              -- configures the remote session
SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n;   -- 1, 2
DISCONNECT;                                                -- local DuckDB SQL again
```

Each connected client has its own dialect. `quack_query()` is stateless, so translate per call with the server-side `polyglot_query` helper:

```sql
SELECT *
FROM quack_query(
    'quack:localhost:9494',
    'SELECT * FROM polyglot_query(''SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n'', ''tsql'')',
    token = 'super_secret'
);
```

### More

- **[Input dialects guide](docs/input-dialects.md)**: how it works, Python and JDBC examples, parameters, batches, result semantics, Quack in detail, error messages and what to do, limitations.
- **[Architecture and development notes](docs/architecture.md)**: the C++ entry point, the Rust core, build and tests.

The extension loads only into the exact DuckDB version it was built for (currently v2.0.1). Quack is the only network protocol: PostgreSQL, MySQL and T-SQL are input *SQL dialects*, not wire protocols.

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
- [Rust](https://rustup.rs/) via rustup (the toolchain is pinned in `rust-toolchain.toml` and installed on first use)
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

See [docs/architecture.md](docs/architecture.md) for how the pieces fit together.

## Testing

```shell
make test_core       # unit tests of the Rust translation core
make test_release    # SQLLogicTests in test/sql (make test_debug for a debug build)
make test_prepared   # prepared statements through the native prepare/bind API
make test_quack      # real Quack loopback server with independent stock clients
make test_all        # all of the above
```

`test_prepared` and `test_quack` (in `test/python`) run the released DuckDB 2.0.1 Python client against the extension binary from `make release`. They create a virtualenv in `build/client_test_venv` and need network access: PyPI for `duckdb==2.0.1`, and DuckDB's extension repository for `quack`.
