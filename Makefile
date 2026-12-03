.PHONY: clean clean_all

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Main extension configuration
EXTENSION_NAME=pivot_table

# The extension registers its SQL macros with the V2 C API's macro registration
# (duckdb_v2_extension_register_macro_function), which is only available as unstable API in DuckDB 2.0.
# Unstable API binaries are pinned to TARGET_DUCKDB_VERSION: rebuild (no code changes expected) for each new DuckDB release.
USE_UNSTABLE_C_API=1

# The DuckDB version to target
TARGET_DUCKDB_VERSION=v2.0.1

all: configure release

# Include makefiles from DuckDB
include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/c_cpp.Makefile

configure: venv platform extension_version

debug: build_extension_library_debug build_extension_with_metadata_debug
release: build_extension_library_release build_extension_with_metadata_release

test: test_debug
test_debug: test_extension_debug
test_release: test_extension_release

clean: clean_build clean_cmake
clean_all: clean clean_configure

# Cross-check pivot_table (including all row and column totals) against plain GROUP BY queries
verify_totals: debug
	$(PYTHON_VENV_BIN) test/python/verify_totals.py build/debug/$(EXTENSION_NAME).duckdb_extension

# Check the order of the rows produced by the sort parameter against an independent oracle
verify_sort: debug
	$(PYTHON_VENV_BIN) test/python/verify_sort.py build/debug/$(EXTENSION_NAME).duckdb_extension
