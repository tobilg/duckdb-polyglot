//! Translation engine of the DuckDB `polyglot` extension.
//!
//! The extension's C++ entry point registers SQL functions and the parser
//! override with DuckDB and calls into this crate through the small C ABI at
//! the bottom of this file (declared in `src/include/polyglot_core.h`).

use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};

use polyglot_sql::expressions::Function;
use polyglot_sql::{Dialect, DialectType, Expression, Token, TokenType, TranspileOptions};

/// Name of the DuckDB scalar function the extension registers for divisions
/// whose result type depends on the operand types in the source dialect.
pub const TYPED_DIVISION_FUNCTION: &str = "polyglot_typed_division";

type Result<T> = std::result::Result<T, String>;

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

pub fn parse_dialect(name: &str) -> Result<DialectType> {
    name.trim().parse::<DialectType>().map_err(err)
}

pub const DIALECT_TYPES: &[DialectType] = &[
    DialectType::Athena,
    DialectType::BigQuery,
    DialectType::ClickHouse,
    DialectType::CockroachDB,
    DialectType::Databricks,
    DialectType::DataFusion,
    DialectType::Doris,
    DialectType::Dremio,
    DialectType::Drill,
    DialectType::Druid,
    DialectType::DuckDB,
    DialectType::Dune,
    DialectType::Exasol,
    DialectType::Fabric,
    DialectType::Generic,
    DialectType::Hive,
    DialectType::Materialize,
    DialectType::MySQL,
    DialectType::Oracle,
    DialectType::PostgreSQL,
    DialectType::Presto,
    DialectType::Redshift,
    DialectType::RisingWave,
    DialectType::SingleStore,
    DialectType::Snowflake,
    DialectType::Solr,
    DialectType::Spark,
    DialectType::SQLite,
    DialectType::StarRocks,
    DialectType::Tableau,
    DialectType::Teradata,
    DialectType::TiDB,
    DialectType::Trino,
    DialectType::TSQL,
];

// ============== Explicit API (unchanged behavior) ==============

pub fn transpile(sql: &str, from: &str, to: &str) -> Result<String> {
    let from = parse_dialect(from)?;
    let to = parse_dialect(to)?;
    Ok(polyglot_sql::transpile(sql, from, to)
        .map_err(err)?
        .join(";\n"))
}

pub fn parse(sql: &str, dialect: &str) -> Result<String> {
    let expressions = polyglot_sql::parse(sql, parse_dialect(dialect)?).map_err(err)?;
    serde_json::to_string(&expressions).map_err(err)
}

pub fn optimize(sql: &str, dialect: &str) -> Result<String> {
    let dialect = parse_dialect(dialect)?;
    let expr = polyglot_sql::parse_one(sql, dialect).map_err(err)?;
    let optimized = polyglot_sql::optimizer::quick_optimize(expr, Some(dialect));
    polyglot_sql::generate(&optimized, dialect).map_err(err)
}

/// Returns `[valid, message, line, col]`.
pub fn validate(sql: &str, dialect: &str) -> Result<Vec<String>> {
    let result = polyglot_sql::validate(sql, parse_dialect(dialect)?);
    let (message, line, col) = if result.valid {
        ("", 0, 0)
    } else if let Some(error) = result.errors.first() {
        (
            error.message.as_str(),
            error.line.unwrap_or(0),
            error.column.unwrap_or(0),
        )
    } else {
        ("Unknown validation error", 0, 0)
    };
    Ok(vec![
        if result.valid { "1" } else { "0" }.to_string(),
        message.to_string(),
        line.to_string(),
        col.to_string(),
    ])
}

/// Returns `node_name, source_table` pairs, flattened.
pub fn lineage(sql: &str, dialect: &str, column: &str) -> Result<Vec<String>> {
    let dialect = parse_dialect(dialect)?;
    let expr = polyglot_sql::parse_one(sql, dialect).map_err(err)?;
    let root =
        polyglot_sql::lineage::lineage(column, &expr, Some(dialect), false).map_err(err)?;
    Ok(root
        .walk()
        .flat_map(|node| [node.name.clone(), node.source_name.clone()])
        .collect())
}

/// Returns `edit_type, expression` pairs, flattened.
pub fn diff(source: &str, target: &str, dialect: &str) -> Result<Vec<String>> {
    use polyglot_sql::diff::Edit;
    let dialect = parse_dialect(dialect)?;
    let source = polyglot_sql::parse_one(source, dialect).map_err(err)?;
    let target = polyglot_sql::parse_one(target, dialect).map_err(err)?;
    Ok(polyglot_sql::diff::diff(&source, &target, true)
        .into_iter()
        .flat_map(|edit| {
            let (kind, expression) = match edit {
                Edit::Insert { expression } => ("insert", expression),
                Edit::Remove { expression } => ("remove", expression),
                Edit::Move { target, .. } => ("move", target),
                Edit::Update { target, .. } => ("update", target),
                Edit::Keep { target, .. } => ("keep", target),
            };
            [
                kind.to_string(),
                polyglot_sql::generate(&expression, dialect).unwrap_or_default(),
            ]
        })
        .collect())
}

// ============== Session translation ==============

/// Dialects in which `/` between two integers is an integer division.
fn has_typed_division(dialect: DialectType) -> bool {
    matches!(
        dialect,
        DialectType::PostgreSQL
            | DialectType::Redshift
            | DialectType::Materialize
            | DialectType::RisingWave
            | DialectType::TSQL
            | DialectType::Fabric
            | DialectType::SQLite
            | DialectType::Presto
            | DialectType::Trino
            | DialectType::Athena
            | DialectType::Dune
            | DialectType::Teradata
            | DialectType::Drill
    )
}

fn is_placeholder(token: &Token) -> bool {
    token.token_type == TokenType::Parameter && token.text == "?"
}

/// Dialects whose `@name` is a session variable that the translation to DuckDB
/// would silently turn into something else.
fn has_untranslatable_at_variables(dialect: DialectType) -> bool {
    matches!(
        dialect,
        DialectType::TSQL
            | DialectType::Fabric
            | DialectType::MySQL
            | DialectType::TiDB
            | DialectType::SingleStore
            | DialectType::Doris
            | DialectType::StarRocks
    )
}

/// A `?` or `?N` placeholder in the source text, as byte offsets.
struct Placeholder {
    start: usize,
    end: usize,
    /// The explicit number of a `?N` placeholder.
    number: Option<u32>,
}

fn byte_offsets(sql: &str) -> Vec<usize> {
    // Token spans are character offsets.
    let mut offsets: Vec<usize> = sql.char_indices().map(|(offset, _)| offset).collect();
    offsets.push(sql.len());
    offsets
}

fn find_placeholders(sql: &str, tokens: &[Token]) -> Result<Vec<Placeholder>> {
    let mut result = Vec::new();
    if !tokens.iter().any(is_placeholder) {
        return Ok(result);
    }
    let offsets = byte_offsets(sql);
    let offset = |position: usize| {
        offsets
            .get(position)
            .copied()
            .ok_or_else(|| "Internal error: placeholder position out of range".to_string())
    };
    for (index, token) in tokens.iter().enumerate() {
        if !is_placeholder(token) {
            continue;
        }
        // `?N` is tokenized as `?` directly followed by a number.
        let numbered = tokens.get(index + 1).filter(|next| {
            next.token_type == TokenType::Number
                && next.span.start == token.span.end
                && next.text.bytes().all(|byte| byte.is_ascii_digit())
        });
        result.push(match numbered {
            Some(next) => Placeholder {
                start: offset(token.span.start)?,
                end: offset(next.span.end)?,
                number: Some(next.text.parse().map_err(err)?),
            },
            None => Placeholder {
                start: offset(token.span.start)?,
                end: offset(token.span.end)?,
                number: None,
            },
        });
    }
    Ok(result)
}

fn replace_spans(sql: &str, spans: impl Iterator<Item = (usize, usize, String)>) -> String {
    let mut result = String::with_capacity(sql.len() + 16);
    let mut last = 0;
    for (start, end, replacement) in spans {
        result.push_str(&sql[last..start]);
        result.push_str(&replacement);
        last = end;
    }
    result.push_str(&sql[last..]);
    result
}

fn marker(number: u32) -> String {
    format!("__polyglot_param_{number}__")
}

/// Translates one piece of source text, keeping every positional placeholder
/// bound to the value the caller supplies for it. Rewrites may reorder or
/// duplicate expressions (MySQL `LIMIT offset, count` becomes
/// `LIMIT count OFFSET offset`), so `?` is given an explicit number before the
/// translation and the generated DuckDB SQL refers to parameters as `$N`.
fn translate_text(
    sql: &str,
    dialect: &Dialect,
    strict: bool,
    next_number: &mut u32,
) -> Result<Vec<String>> {
    let dialect_type = dialect.dialect_type();
    let options = || {
        if strict {
            TranspileOptions::strict()
        } else {
            TranspileOptions::default()
        }
    };
    let transpile =
        |sql: &str| dialect.transpile_with(sql, DialectType::DuckDB, options()).map_err(err);
    let tokens = dialect.tokenize(sql).map_err(err)?;

    if has_untranslatable_at_variables(dialect_type) {
        if let Some(token) = tokens.iter().find(|token| {
            token.token_type == TokenType::Var
                && token.text.starts_with('@')
                && !token.text.starts_with("@@")
                && token.text.len() > 1
        }) {
            return Err(format!(
                "Unsupported: {dialect_type} variable {} has no DuckDB equivalent; use a positional '?' parameter instead",
                token.text
            ));
        }
    }

    let placeholders = find_placeholders(sql, &tokens)?;
    if placeholders.is_empty() {
        return transpile(sql);
    }
    let explicit = placeholders.iter().filter(|p| p.number.is_some()).count();
    if explicit != 0 && explicit != placeholders.len() {
        return Err(
            "Unsupported: '?' and '?N' parameters cannot be mixed in one statement".to_string(),
        );
    }
    if tokens
        .iter()
        .any(|token| token.token_type == TokenType::Parameter && token.text != "?")
    {
        return Err(
            "Unsupported: positional '?' parameters cannot be mixed with numbered parameters"
                .to_string(),
        );
    }
    let numbers: Vec<u32> = placeholders
        .iter()
        .map(|placeholder| {
            placeholder.number.unwrap_or_else(|| {
                *next_number += 1;
                *next_number
            })
        })
        .collect();
    let duckdb = Dialect::get(DialectType::DuckDB);
    let has_placeholder = |statements: &[String]| -> Result<bool> {
        for statement in statements {
            if duckdb.tokenize(statement).map_err(err)?.iter().any(is_placeholder) {
                return Ok(true);
            }
        }
        Ok(false)
    };

    // First choice: the source dialect accepts `$N` and carries it through.
    let numbered = replace_spans(
        sql,
        placeholders
            .iter()
            .zip(&numbers)
            .map(|(p, number)| (p.start, p.end, format!("${number}"))),
    );
    let first_error = match transpile(&numbered) {
        Ok(result) => {
            let mut valid = true;
            for statement in &result {
                valid &= !statement.contains("${")
                    && duckdb.tokenize(statement).map_err(err)?.iter().all(|token| {
                        token.token_type != TokenType::Parameter
                            || token
                                .text
                                .parse::<u32>()
                                .is_ok_and(|number| numbers.contains(&number))
                    });
            }
            if valid {
                return Ok(result);
            }
            None
        }
        Err(error) => Some(error),
    };

    // Second choice: carry each placeholder through as a marker identifier.
    let marked = replace_spans(
        sql,
        placeholders
            .iter()
            .zip(&numbers)
            .map(|(p, number)| (p.start, p.end, marker(*number))),
    );
    if let Ok(result) = transpile(&marked) {
        let mut seen = vec![false; numbers.len()];
        let mut rewritten = Vec::with_capacity(result.len());
        for statement in &result {
            let offsets = byte_offsets(statement);
            let tokens = duckdb.tokenize(statement).map_err(err)?;
            let mut spans = Vec::new();
            for token in &tokens {
                let found = numbers
                    .iter()
                    .position(|number| token.text.eq_ignore_ascii_case(&marker(*number)));
                if let Some(position) = found {
                    if token.token_type == TokenType::String {
                        spans.clear();
                        seen.fill(false);
                        break;
                    }
                    seen[position] = true;
                    spans.push((
                        offsets[token.span.start],
                        offsets[token.span.end],
                        format!("${}", numbers[position]),
                    ));
                }
            }
            rewritten.push(replace_spans(statement, spans.into_iter()));
        }
        if seen.iter().all(|seen| *seen) && !has_placeholder(&rewritten)? {
            return Ok(rewritten);
        }
    }

    // Some dialects use `?` as an operator (PostgreSQL JSON containment). The
    // original text is acceptable only if no positional placeholder survives.
    if explicit == 0 {
        if let Ok(result) = transpile(sql) {
            if !has_placeholder(&result)? {
                return Ok(result);
            }
        }
    }
    Err(first_error.unwrap_or_else(|| {
        format!(
            "Unsupported: positional '?' parameters could not be tracked through the {dialect_type} translation"
        )
    }))
}

/// Rewrites `a / b` into a call the extension resolves once DuckDB knows the
/// operand types, because the source dialect divides integers as integers
/// while DuckDB's `/` always produces a fractional result.
fn rewrite_typed_division(sql: &str, dialect: &Dialect) -> Result<Vec<String>> {
    dialect
        .parse(sql)
        .map_err(err)?
        .into_iter()
        .map(|statement| {
            let rewritten = polyglot_sql::traversal::transform_all(statement, &|node| {
                Ok(match node {
                    Expression::Div(op) => Expression::Function(Box::new(Function {
                        name: TYPED_DIVISION_FUNCTION.to_string(),
                        args: vec![op.left, op.right],
                        ..Default::default()
                    })),
                    other => other,
                })
            })
            .map_err(err)?;
            dialect.generate(&rewritten).map_err(err)
        })
        .collect()
}

/// The settings that control the parser override. The extension handles a
/// lone `SET`/`RESET` of them natively before it asks for a translation.
pub const CONTROL_SETTINGS: &[&str] = &["polyglot_input_dialect", "allow_parser_override_extension"];

/// A batch is translated as a whole, before its first statement runs, so a
/// statement in it cannot change how the rest of the batch is read.
fn reject_control_statements(tokens: &[Token]) -> Result<()> {
    for statement in tokens.split(|token| token.token_type == TokenType::Semicolon) {
        let Some(first) = statement.first() else {
            continue;
        };
        if !first.text.eq_ignore_ascii_case("SET") && !first.text.eq_ignore_ascii_case("RESET") {
            continue;
        }
        let setting = statement.iter().find_map(|token| {
            CONTROL_SETTINGS.iter().find(|setting| {
                token.token_type != TokenType::String && token.text.eq_ignore_ascii_case(setting)
            })
        });
        if let Some(setting) = setting {
            return Err(format!(
                "{setting} cannot change in the middle of a batch: the dialect that is active when a batch is submitted applies to all of its statements. Submit SET/RESET {setting} on its own."
            ));
        }
    }
    Ok(())
}

/// Translates a batch of statements written in `dialect` into DuckDB SQL, one
/// output string per statement, preserving the source statement order.
/// Statement boundaries are those of the source dialect.
///
/// Unlike [`transpile`], which is a faithful text-to-text translation, this
/// preserves what the statements *mean* when DuckDB executes them: positional
/// parameters keep their identity and typed division keeps its result type.
///
/// `session` is the mode of the parser override: known-unsupported constructs
/// are errors, and so is a batch that tries to change the session's dialect.
pub fn translate(sql: &str, dialect: &str, session: bool) -> Result<Vec<String>> {
    let strict = session;
    let dialect_type = parse_dialect(dialect)?;
    let dialect = Dialect::get(dialect_type);
    let tokens = dialect.tokenize(sql).map_err(err)?;
    if session {
        reject_control_statements(&tokens)?;
    }
    let divides = has_typed_division(dialect_type)
        && tokens.iter().any(|token| token.token_type == TokenType::Slash);
    let statements = if divides {
        rewrite_typed_division(sql, &dialect)?
    } else {
        vec![sql.to_string()]
    };
    let mut next_number = 0;
    let mut result = Vec::new();
    for statement in &statements {
        result.extend(translate_text(statement, &dialect, strict, &mut next_number)?);
    }
    Ok(result)
}

// ============== C ABI ==============

/// Receives one result string. `data` is not NUL-terminated and is only valid
/// during the call.
pub type EmitFn = unsafe extern "C" fn(context: *mut c_void, data: *const u8, len: usize);

#[repr(C)]
#[derive(Clone, Copy)]
pub struct StrRef {
    data: *const u8,
    len: usize,
}

impl StrRef {
    /// # Safety
    /// `data` must point to `len` readable bytes for the duration of the call.
    unsafe fn as_str(&self) -> Result<&str> {
        if self.len == 0 {
            return Ok("");
        }
        let bytes = unsafe { std::slice::from_raw_parts(self.data, self.len) };
        std::str::from_utf8(bytes).map_err(|_| "Input is not valid UTF-8".to_string())
    }
}

/// Runs `body`, emits each produced string and returns 0; on failure (including
/// a panic inside the translation engine) emits the error message and returns 1.
fn respond(emit: EmitFn, context: *mut c_void, body: impl FnOnce() -> Result<Vec<String>>) -> i32 {
    let outcome = catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|message| message.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        Err(format!("Internal polyglot error: {message}"))
    });
    match outcome {
        Ok(values) => {
            for value in &values {
                unsafe { emit(context, value.as_ptr(), value.len()) };
            }
            0
        }
        Err(message) => {
            unsafe { emit(context, message.as_ptr(), message.len()) };
            1
        }
    }
}

/// Emits the canonical name of a dialect name or alias.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_dialect_name(
    name: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || {
        Ok(vec![parse_dialect(unsafe { name.as_str() }?)?.to_string()])
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_dialects(emit: EmitFn, context: *mut c_void) -> i32 {
    respond(emit, context, || {
        Ok(DIALECT_TYPES.iter().map(|dialect| dialect.to_string()).collect())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_transpile(
    sql: StrRef,
    from: StrRef,
    to: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        Ok(vec![transpile(sql.as_str()?, from.as_str()?, to.as_str()?)?])
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_parse(
    sql: StrRef,
    dialect: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        Ok(vec![parse(sql.as_str()?, dialect.as_str()?)?])
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_optimize(
    sql: StrRef,
    dialect: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        Ok(vec![optimize(sql.as_str()?, dialect.as_str()?)?])
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_validate(
    sql: StrRef,
    dialect: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        validate(sql.as_str()?, dialect.as_str()?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_lineage(
    sql: StrRef,
    dialect: StrRef,
    column: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        lineage(sql.as_str()?, dialect.as_str()?, column.as_str()?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_diff(
    source: StrRef,
    target: StrRef,
    dialect: StrRef,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        diff(source.as_str()?, target.as_str()?, dialect.as_str()?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn polyglot_core_translate(
    sql: StrRef,
    dialect: StrRef,
    session: i32,
    emit: EmitFn,
    context: *mut c_void,
) -> i32 {
    respond(emit, context, || unsafe {
        translate(sql.as_str()?, dialect.as_str()?, session != 0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(sql: &str, dialect: &str) -> String {
        let result = translate(sql, dialect, true).unwrap();
        assert_eq!(result.len(), 1, "{result:?}");
        result.into_iter().next().unwrap()
    }

    fn error(sql: &str, dialect: &str) -> String {
        translate(sql, dialect, true).unwrap_err()
    }

    #[test]
    fn dialect_names_and_aliases() {
        assert_eq!(parse_dialect("mssql").unwrap().to_string(), "tsql");
        assert_eq!(parse_dialect(" Postgres ").unwrap().to_string(), "postgresql");
        assert!(parse_dialect("not_a_dialect").is_err());
    }

    #[test]
    fn tsql_top() {
        assert_eq!(
            one(
                "SELECT TOP 2 n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n",
                "tsql"
            ),
            "SELECT n FROM (VALUES (3), (1), (2)) AS t(n) ORDER BY n NULLS FIRST LIMIT 2"
        );
    }

    #[test]
    fn mysql_logical_or() {
        assert_eq!(one("SELECT TRUE || FALSE", "mysql"), "SELECT TRUE OR FALSE");
    }

    #[test]
    fn mysql_limit_keeps_parameter_identity() {
        assert_eq!(
            one("SELECT n FROM t ORDER BY n LIMIT ?, ?", "mysql"),
            "SELECT n FROM t ORDER BY n NULLS FIRST LIMIT $2 OFFSET $1"
        );
    }

    #[test]
    fn quoted_question_mark_is_not_a_parameter() {
        assert_eq!(one("SELECT '?', ?", "mysql"), "SELECT '?', $1");
        assert_eq!(one("SELECT $2 - $1, '?'", "postgres"), "SELECT $2 - $1, '?'");
    }

    #[test]
    fn named_parameters() {
        assert_eq!(one("SELECT @x + @x", "bigquery"), "SELECT $x + $x");
    }

    #[test]
    fn placeholders_are_numbered_in_source_order() {
        for dialect in ["snowflake", "sqlite", "oracle", "clickhouse", "spark", "hive", "trino"] {
            assert_eq!(one("SELECT ? + ?", dialect), "SELECT $1 + $2", "{dialect}");
        }
        assert_eq!(one("SELECT ?2 - ?1", "sqlite"), "SELECT $2 - $1");
        assert_eq!(
            one("SELECT TOP (?) a FROM t WHERE b = ?", "tsql"),
            "SELECT a FROM t WHERE b = $2 LIMIT $1"
        );
    }

    #[test]
    fn untrackable_parameters_are_rejected() {
        assert!(error("SELECT ?, ?2", "sqlite").contains("cannot be mixed"));
        assert!(error("SELECT ? + $1", "postgres").contains("cannot be mixed"));
        assert!(error("SELECT @x + 1", "tsql").contains("Unsupported: tsql variable @x"));
        assert!(error("SELECT @x", "mysql").contains("Unsupported: mysql variable @x"));
    }

    #[test]
    fn typed_division() {
        assert_eq!(
            one("SELECT 5 / 2", "postgres"),
            "SELECT POLYGLOT_TYPED_DIVISION(5, 2)"
        );
        assert_eq!(
            one("SELECT (a + 1) / b / ? FROM t", "tsql"),
            "SELECT POLYGLOT_TYPED_DIVISION(POLYGLOT_TYPED_DIVISION((a + 1), b), $1) FROM t"
        );
        // MySQL divides fractionally, like DuckDB.
        assert_eq!(one("SELECT 5 / 2", "mysql"), "SELECT 5 / NULLIF(2, 0)");
    }

    #[test]
    fn batches_use_source_statement_boundaries() {
        assert_eq!(
            translate(
                "SELECT ';' /* ; */; SELECT 1 -- ; trailing\n; SELECT 'a''b;'",
                "mysql",
                true
            )
            .unwrap(),
            ["SELECT ';' /* ; */", "SELECT 1 /* ; trailing */", "SELECT 'a''b;'"]
        );
    }

    #[test]
    fn batches_cannot_switch_dialect() {
        for sql in [
            "SELECT 1; SET polyglot_input_dialect = 'tsql'; SELECT 2",
            "SELECT 1; reset POLYGLOT_INPUT_DIALECT",
            "SET SESSION allow_parser_override_extension = 'default'; SELECT 1",
        ] {
            assert!(error(sql, "mysql").contains("cannot change in the middle of a batch"));
            // polyglot_query has no session to protect
            assert!(translate(sql, "mysql", false).is_ok());
        }
        assert!(translate("SELECT current_setting('polyglot_input_dialect'); SELECT 1", "mysql", true).is_ok());
    }

    #[test]
    fn translation_errors_are_reported() {
        assert!(translate("SELECT FROM WHERE", "tsql", true).is_err());
        assert!(translate("SELECT 1", "not_a_dialect", true).is_err());
    }
}
