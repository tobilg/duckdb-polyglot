# Architecture and development notes

## Two languages, one extension

```
DuckDB v2.0.1
   |  LOAD polyglot  (C++ ABI, selected from the extension's metadata)
   v
src/polyglot_extension.cpp          C++ entry point
   - registers the SQL functions
   - registers the polyglot_input_dialect setting
   - registers the parser override
   |
   |  C ABI, src/include/polyglot_core.h
   v
src/lib.rs  (static library)        Rust translation core
   - depends on polyglot-sql (pinned, from crates.io)
   - text-to-text functions: transpile, parse, optimize, validate, lineage, diff
   - translate(): the session translation used by the parser override and polyglot_query
```

DuckDB's parser override (`ParserExtension::parser_override`) exists only in its C++ API, so the entry point is C++ and version-matched to one DuckDB release. The translation engine stays in Rust and is linked statically; there is still one extension and one `LOAD polyglot`.

### The C ABI

Every function in `polyglot_core.h` takes its inputs as pointer/length pairs and reports results through a callback: once per result string on success, once with the error message on failure. No memory ownership crosses the boundary, and a panic in the Rust code is caught and reported as an error.

### The parser override

DuckDB offers each submission to `PolyglotParserOverride` once, as a whole, with the client context of the submitting connection.

1. No dialect selected on that connection: decline, DuckDB parses natively.
2. A lone `SET`/`RESET` of `polyglot_input_dialect` or `allow_parser_override_extension`: parse natively, validate, return.
3. Otherwise call `polyglot_core_translate`, parse each generated statement with DuckDB's grammar and return the native `SQLStatement` objects.

The inner parse uses a copy of the parser options with the override switched off for that one `Parser` instance. No shared database state is toggled, so concurrent connections are unaffected and the generated SQL is never offered to the override again.

Errors are thrown from the override, not returned. A returned error lets DuckDB continue with other extensions or its own parser in some configurations, which would run the original text as DuckDB SQL.

### What `translate()` adds over `transpile()`

- **Parameter identity.** `?` placeholders are numbered in source order before translation, so the output refers to them as `$N` wherever they end up.
- **Typed division.** For dialects that divide integers as integers, `a / b` becomes `polyglot_typed_division(a, b)`. The C++ side registers that function with a bind-time callback that replaces it with `//` or `/` once the operand types are known.
- **Batch rules.** Statement boundaries come from the source dialect's parser; an attempt to change the dialect inside a batch is rejected.
- **Strictness.** In a session, constructs polyglot knows it cannot express in DuckDB are errors.

`polyglot_query` uses the same translation with its explicit dialect and binds the single resulting `SELECT` as a subquery of the calling statement.

## Build

`CMakeLists.txt` runs `cargo build --release` for the core and links the resulting static library into the extension. The DuckDB sources come from the `duckdb` submodule; `extension-ci-tools` provides the Makefile and the CI workflow.

```shell
git clone --recurse-submodules <repo>
GEN=ninja make release
```

The Rust toolchain is pinned in `rust-toolchain.toml`; rustup installs it on first use. The optimized build of the Rust core takes several minutes, and any change to `src/lib.rs` triggers it again.

## Tests

| Command | What it covers |
|---|---|
| `make test_core` | Rust unit tests of the translation core |
| `make test_release` | SQLLogicTests in `test/sql` |
| `make test_prepared` | Prepared statements through the native prepare/bind API, with the released DuckDB Python client |
| `make test_quack` | A real Quack server process with polyglot loaded, and independent stock clients |
| `make test_all` | All of the above |

`test_prepared` and `test_quack` load the built extension binary into the released `duckdb` Python package of the same version, which also proves the binary loads into stock DuckDB. They need network access (PyPI, and DuckDB's extension repository for `quack`).

## Updating versions

- **DuckDB**: check out the new tag in the `duckdb` submodule, update `extension-ci-tools` to the matching branch, and set `duckdb_version` (and the artifact name and `duckdb==` pin of the `client-tests` job) in `.github/workflows/MainDistributionPipeline.yml`. The C++ entry point uses internal DuckDB APIs and may need changes.
- **Polyglot**: change the `polyglot-sql` pin in `Cargo.toml`, run `cargo update -p polyglot-sql`, and rerun all tests. Expected strings in `test/sql/polyglot.test` can change with the generated SQL.
- **Extension version**: `version` in `Cargo.toml` and `EXTENSION_VERSION` in `extension_config.cmake`.
