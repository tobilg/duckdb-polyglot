# Input dialects: speaking another SQL dialect to DuckDB

With polyglot loaded, a DuckDB connection can declare the SQL dialect it speaks. From then on the application sends ordinary T-SQL, MySQL, PostgreSQL, BigQuery, ... statements through its existing DuckDB driver, database path or URL, and DuckDB executes them.

This page covers embedded use (CLI, Python, JDBC, any other client) and remote use over DuckDB's Quack protocol.

- [Quick start](#quick-start)
- [How it works](#how-it-works)
- [The two settings](#the-two-settings)
- [Client examples](#client-examples)
- [Prepared statements and parameters](#prepared-statements-and-parameters)
- [Batches of statements](#batches-of-statements)
- [Result semantics](#result-semantics)
- [Remote use over Quack](#remote-use-over-quack)
- [Error messages and what to do](#error-messages-and-what-to-do)
- [Limitations](#limitations)

## Quick start

Submit each line as its own statement:

```sql
LOAD polyglot;
SET SESSION allow_parser_override_extension = 'strict';
SET SESSION polyglot_input_dialect = 'tsql';
SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n;   -- 1, 2
RESET polyglot_input_dialect;                                     -- back to DuckDB SQL
```

`LOAD polyglot` alone changes nothing about how a connection parses SQL. It only makes the [functions](../README.md#functions) and the `polyglot_input_dialect` setting available. Translation starts when a connection selects a dialect, and it applies to that connection only.

## How it works

```
your application                      DuckDB (same process, same connection)
----------------                      ---------------------------------------
"SELECT TOP 2 n FROM t ORDER BY n"
        |
        |  existing driver / URL
        v
                                      1. parser hook: is a dialect selected on
                                         this connection?            no -> DuckDB parser, as always
                                      2. polyglot translates T-SQL -> DuckDB SQL
                                         "SELECT n FROM t ORDER BY n NULLS FIRST LIMIT 2"
                                      3. DuckDB's own parser parses that SQL
                                      4. DuckDB binds, prepares and executes it in
                                         the caller's session and transaction
        ^
        |  rows, native DuckDB types
```

Three consequences are worth knowing:

- **It is the same session.** Temporary tables, transactions, settings and prepared statements behave exactly as if you had written DuckDB SQL. Nothing is executed on a second connection.
- **Every statement goes through the translation**, including ones DuckDB would have accepted as they are. `SELECT TRUE || FALSE` is the string `truefalse` in DuckDB and logical `true` in MySQL; with `mysql` selected you get `true`.
- **Errors are never papered over.** If a statement cannot be translated, or DuckDB rejects the generated SQL, you get that error. The original text is never retried as DuckDB SQL, because that could silently return a different answer.

## The two settings

| Setting | Owner | What it does |
|---|---|---|
| `allow_parser_override_extension` | DuckDB | Lets extensions take over parsing for this connection. Must be `'strict'` before a dialect can be selected. |
| `polyglot_input_dialect` | polyglot | The dialect this connection speaks. Empty (the default) means DuckDB SQL. |

Both are connection (session) settings. An application or connection pool runs the two `SET` statements once, right after opening a connection.

| You want to | Statement |
|---|---|
| Select a dialect | `SET SESSION polyglot_input_dialect = 'mysql';` |
| See the current dialect | `SELECT current_setting('polyglot_input_dialect');` |
| Switch to another dialect | `SET SESSION polyglot_input_dialect = 'postgresql';` |
| Go back to DuckDB SQL | `RESET polyglot_input_dialect;` |
| List the dialect names | `SELECT * FROM polyglot_dialects();` (while speaking DuckDB SQL) |

Names and aliases are accepted in any case: `'mssql'` and `'sqlserver'` select `tsql`, `'postgres'` selects `postgresql`. The setting always reads back the canonical name. `'duckdb'` is the same as no dialect.

The `SET`/`RESET` statements for these two settings are always understood, whichever dialect is selected.

Safeguards, so that a configuration which cannot take effect is an error rather than foreign SQL quietly running as DuckDB SQL:

- Selecting a dialect fails unless `allow_parser_override_extension` is `'strict'` on that connection. (`'fallback'` is refused too: it would let DuckDB run statements that polyglot rejected.)
- While a dialect is selected, `allow_parser_override_extension` cannot be changed away from `'strict'`. Reset the dialect first.
- `SET GLOBAL polyglot_input_dialect` is rejected. Every connection opts in for itself.

## Client examples

### DuckDB CLI

```sql
LOAD polyglot;
SET SESSION allow_parser_override_extension = 'strict';
SET SESSION polyglot_input_dialect = 'postgresql';
SELECT 5 / 2;          -- 2, as in PostgreSQL
RESET polyglot_input_dialect;
```

### Python

```python
import duckdb

con = duckdb.connect("my.db")                 # the path you already use
con.execute("LOAD polyglot")
con.execute("SET SESSION allow_parser_override_extension = 'strict'")
con.execute("SET SESSION polyglot_input_dialect = 'mysql'")

con.execute("SELECT TRUE || FALSE").fetchall()        # [(True,)]
```

Cursors created with `con.cursor()` are separate sessions: each one needs its own two `SET` statements and can use a different dialect.

### JDBC

```java
try (Connection con = DriverManager.getConnection("jdbc:duckdb:/path/to/my.db");   // the URL you already use
     Statement setup = con.createStatement()) {
    setup.execute("LOAD polyglot");
    setup.execute("SET SESSION allow_parser_override_extension = 'strict'");
    setup.execute("SET SESSION polyglot_input_dialect = 'tsql'");

    try (PreparedStatement ps = con.prepareStatement("SELECT TOP (?) * FROM orders WHERE amount > ?")) {
        ps.setInt(1, 10);
        ps.setBigDecimal(2, new BigDecimal("99.50"));
        try (ResultSet rs = ps.executeQuery()) { /* ... */ }
    }
}
```

With a connection pool, put the three setup statements into the pool's connection-initialization hook. (The automated tests cover the CLI test runner and the Python client; the JDBC snippet uses only standard JDBC calls and DuckDB's regular prepare path.)

## Prepared statements and parameters

Parameters go through DuckDB's normal prepare/bind API. Values are bound; they never become part of the SQL text.

Parameters keep their identity even where the translation has to reorder them. MySQL's `LIMIT` takes the offset first and the row count second, DuckDB the other way round:

```python
con.execute("SET SESSION polyglot_input_dialect = 'mysql'")
con.execute(
    "SELECT n FROM (VALUES (10), (20), (30), (40)) AS t(n) ORDER BY n LIMIT ?, ?", [1, 2]
).fetchall()   # [(20,), (30,)]  -- offset 1, two rows
```

| Source syntax | Example | Bind as |
|---|---|---|
| Positional `?` | `WHERE a = ? AND b = ?` | values in source order |
| Numbered | PostgreSQL `$2 - $1`, SQLite `?2 - ?1` | values by number |
| Named | BigQuery `@x + @x` | `{"x": ...}`; a repeated name is one parameter |

A `?` inside a string literal (`'?'`) is a literal, not a parameter.

Not supported, and reported as an `Unsupported` error rather than translated wrongly:

- T-SQL and MySQL `@variables`. Use `?` instead.
- Mixing `?` with numbered parameters in one statement.

## Batches of statements

A submission may contain several statements.

- It is split at the **source dialect's** statement boundaries, so semicolons inside strings and comments are safe.
- The whole batch is translated before its first statement runs. If any statement cannot be translated, none of the batch runs.
- The statements then execute in order.
- The dialect that is active when the batch is submitted applies to all of it. A batch that contains `SET`/`RESET polyglot_input_dialect` next to other statements is rejected: send that statement on its own.

One case cannot be detected. If a connection has *not* yet enabled the parser override and sends a single batch that enables it, selects a dialect and then continues with more statements, those remaining statements are still parsed as DuckDB SQL. Send the setup statements separately, as in the quick start.

## Result semantics

The translation preserves what a statement means in its dialect, not just its text. Example: in PostgreSQL, Redshift, T-SQL, SQLite, Presto/Trino/Athena and Teradata, `/` between two integers is an integer division, while DuckDB's `/` is always fractional.

```sql
SET SESSION polyglot_input_dialect = 'postgresql';
SELECT 5 / 2;       -- 2    (INTEGER)
SELECT 5.0 / 2;     -- 2.5
SELECT a / b FROM t -- decided by the column types
```

The operand types are not known when the text is translated, so the generated SQL calls `polyglot_typed_division(a, b)`. DuckDB replaces that call with its integer division (`//`) or its fractional division (`/`) while binding, once it knows the types. It also works for parameters (`$1 / $2`), whose types are known at execution. You will see this function name in `EXPLAIN` output and in generated SQL; it is not meant to be called directly.

The explicit functions differ on purpose:

- `polyglot_query(sql, dialect)` executes with the same semantics as a session in that dialect.
- `polyglot_transpile(sql, dialect)` stays a plain text-to-text translation and returns `SELECT 5 / 2`.

## Remote use over Quack

[Quack](https://duckdb.org/docs/current/quack/overview) is DuckDB's own client/server protocol, provided by the optional `quack` core extension. Quack owns the listener, authentication, transport and connection lifecycle. polyglot adds nothing to the protocol, and embedded use does not need Quack at all.

A connected Quack client forwards its statements as text; the server executes them on a server-side DuckDB session. That is exactly where the parser hook sits, so the translation happens on the server.

| | Server process | Client process |
|---|---|---|
| Loads polyglot | **yes** | no (a stock DuckDB) |
| Loads quack | yes | yes |
| Receives the two `SET` statements | no | sends them **after `CONNECT`**, so they configure this client's session on the server |

**Server:**

```sql
LOAD polyglot;
CALL quack_serve('quack:localhost:9494', token = 'super_secret');
```

**Client:**

```sql
ATTACH 'quack:localhost:9494' AS remote (TOKEN 'super_secret');
CONNECT remote;
-- from here on every statement runs on the server
SET SESSION allow_parser_override_extension = 'strict';
SET SESSION polyglot_input_dialect = 'tsql';
SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n;   -- 1, 2
DISCONNECT;
-- local DuckDB again, with DuckDB semantics
```

- Each connected client has its own server session, so different clients can use different dialects at the same time.
- The server's own connections keep speaking DuckDB SQL.
- If you run the two `SET` statements *before* `CONNECT`, they go to the local client session. polyglot is not loaded there, so `SET SESSION polyglot_input_dialect` fails with an unrecognized-parameter error.

### Stateless calls: `quack_query()`

`quack_query()` runs one statement per call and keeps no session, so a dialect selected in one call cannot be assumed in the next. Translate explicitly per call with the server-side `polyglot_query` helper:

```sql
SELECT *
FROM quack_query(
    'quack:localhost:9494',
    'SELECT * FROM polyglot_query(''SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n'', ''tsql'')',
    token = 'super_secret'
);
```

## Error messages and what to do

| Message contains | Cause | Fix |
|---|---|---|
| `Cannot select input dialect ...: this connection does not let parser extensions take over` | `allow_parser_override_extension` is not `'strict'` on this connection | Run `SET SESSION allow_parser_override_extension = 'strict'` first |
| `Unknown SQL dialect '...'` | Not a dialect name or alias | See `polyglot_dialects()` |
| `is a connection setting and cannot be set globally` | `SET GLOBAL polyglot_input_dialect` | Use `SET SESSION` on each connection |
| `must stay 'strict' while input dialect ... is selected` | Tried to change or reset `allow_parser_override_extension` with a dialect active | `RESET polyglot_input_dialect` first |
| `cannot change in the middle of a batch` | `SET`/`RESET` of one of the two settings sent together with other statements | Send it as its own statement |
| `polyglot could not translate this <dialect> statement to DuckDB SQL` | The statement is not valid in the selected dialect, or uses something polyglot cannot translate | Fix the statement, or reset the dialect and write DuckDB SQL |
| `DuckDB rejected the SQL that polyglot generated` | The translation produced SQL DuckDB cannot parse; the generated SQL is shown | Rewrite the construct; please report it |
| `Unsupported: ... variable @x has no DuckDB equivalent` | T-SQL/MySQL `@variable` | Use a `?` parameter |
| `Catalog Error: unrecognized configuration parameter "polyglot_input_dialect"` | polyglot is not loaded in the process that received the statement | `LOAD polyglot` there; over Quack, load it on the server and `CONNECT` before `SET` |

Errors raised later, while DuckDB binds or executes the statement (unknown table, type mismatch), are ordinary DuckDB errors. Positions in them refer to the generated DuckDB SQL.

## Limitations

- polyglot is built against DuckDB's C++ API and loads only into the exact DuckDB version it was built for (currently v2.0.1). Over Quack this applies to the server; clients only need `quack`.
- Translation coverage is that of [polyglot-sql](https://crates.io/crates/polyglot-sql) 0.14.4. Its parsers are lenient in places: a statement that is not strictly valid in the selected dialect may still be accepted.
- DuckDB-only syntax (`ATTACH`, `PRAGMA`, `INSTALL`, list literals, ...) is generally not valid in a foreign dialect. Reset the dialect first, or wrap a query in `polyglot_query('...', 'duckdb')`.
- Quack is the only network protocol. PostgreSQL, MySQL and T-SQL are input *SQL dialects*; their wire protocols are not implemented, so their native client drivers cannot connect.
