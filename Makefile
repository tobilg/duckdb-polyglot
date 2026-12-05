PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=polyglot
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# The extension is built against the DuckDB sources in ./duckdb and only loads
# into that exact DuckDB version. Stamp the binaries with the submodule's tag.
DUCKDB_SRCDIR ?= ./duckdb
OVERRIDE_GIT_DESCRIBE ?= $(shell git -C "$(DUCKDB_SRCDIR)" describe --tags --exact-match --match 'v[0-9]*' HEAD 2>/dev/null)

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# ---------------------------------------------------------------------------
# Client tests: prepared statements through the native prepare/bind API and a
# real Quack loopback server, both against the released DuckDB Python client.
# They need network access (PyPI, and the quack extension for test_quack).
# ---------------------------------------------------------------------------
CLIENT_TEST_DUCKDB_VERSION ?= $(patsubst v%,%,$(OVERRIDE_GIT_DESCRIBE))
CLIENT_TEST_VENV ?= build/client_test_venv
CLIENT_TEST_PYTHON = $(CLIENT_TEST_VENV)/bin/python
POLYGLOT_EXTENSION ?= $(PROJ_DIR)build/release/extension/polyglot/polyglot.duckdb_extension
CLIENT_TEST_ENV = POLYGLOT_EXTENSION='$(POLYGLOT_EXTENSION)' POLYGLOT_DUCKDB_VERSION='$(CLIENT_TEST_DUCKDB_VERSION)'

.PHONY: test_core test_prepared test_quack test_clients test_all

$(CLIENT_TEST_PYTHON):
	python3 -m venv $(CLIENT_TEST_VENV)
	$(CLIENT_TEST_PYTHON) -m pip install --quiet 'duckdb==$(CLIENT_TEST_DUCKDB_VERSION)'

# Unit tests of the Rust translation core
test_core:
	cargo test --locked

test_prepared: $(CLIENT_TEST_PYTHON)
	cd test/python && $(CLIENT_TEST_ENV) $(PROJ_DIR)$(CLIENT_TEST_PYTHON) -m unittest -v test_prepared

test_quack: $(CLIENT_TEST_PYTHON)
	cd test/python && $(CLIENT_TEST_ENV) $(PROJ_DIR)$(CLIENT_TEST_PYTHON) -m unittest -v test_quack

test_clients: test_prepared test_quack

# Everything: Rust unit tests, SQLLogicTests, prepared statements, Quack
test_all: test_core test_release test_clients
