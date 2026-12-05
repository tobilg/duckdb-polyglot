# This file is included by DuckDB's build system. It specifies which extension to load

duckdb_extension_load(polyglot
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
    EXTENSION_VERSION v0.7.0
)
