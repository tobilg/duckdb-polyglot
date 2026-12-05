// C ABI of the Rust translation engine (src/lib.rs).
//
// Every function reports its results through `emit`: on success (return value 0)
// it is called once per result string; on failure (non-zero return value) it is
// called exactly once with the error message. Strings are UTF-8, not
// NUL-terminated, and only valid during the callback.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
	const uint8_t *data;
	size_t len;
} polyglot_str;

typedef void (*polyglot_emit_fn)(void *context, const uint8_t *data, size_t len);

// Canonical name of a dialect name or alias.
int32_t polyglot_core_dialect_name(polyglot_str name, polyglot_emit_fn emit, void *context);
// All supported dialect names.
int32_t polyglot_core_dialects(polyglot_emit_fn emit, void *context);
// Text-to-text translation; multiple statements are joined with ";\n".
int32_t polyglot_core_transpile(polyglot_str sql, polyglot_str from, polyglot_str to, polyglot_emit_fn emit,
                                void *context);
// The AST as JSON.
int32_t polyglot_core_parse(polyglot_str sql, polyglot_str dialect, polyglot_emit_fn emit, void *context);
int32_t polyglot_core_optimize(polyglot_str sql, polyglot_str dialect, polyglot_emit_fn emit, void *context);
// Emits valid ("1"/"0"), message, line, col.
int32_t polyglot_core_validate(polyglot_str sql, polyglot_str dialect, polyglot_emit_fn emit, void *context);
// Emits node_name, source_table for each lineage node.
int32_t polyglot_core_lineage(polyglot_str sql, polyglot_str dialect, polyglot_str column, polyglot_emit_fn emit,
                              void *context);
// Emits edit_type, expression for each edit.
int32_t polyglot_core_diff(polyglot_str source, polyglot_str target, polyglot_str dialect, polyglot_emit_fn emit,
                           void *context);
// Translates a batch into executable DuckDB SQL, one string per statement in
// source order, preserving parameter identity and typed division. With `session`
// set, known-unsupported constructs and attempts to change the session's dialect
// inside the batch are errors.
int32_t polyglot_core_translate(polyglot_str sql, polyglot_str dialect, int32_t session, polyglot_emit_fn emit,
                                void *context);

#ifdef __cplusplus
}
#endif
