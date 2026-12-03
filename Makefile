.PHONY: clean clean_all

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Main extension configuration
EXTENSION_NAME=pivot_table

# The extension registers its SQL macros with the V2 C API's macro registration
# (duckdb_v2_extension_register_macro_function). No V2 function is stable yet in DuckDB 2.x, so the binaries are
# pinned to TARGET_DUCKDB_VERSION (ABI type C_STRUCT_UNSTABLE) and must be rebuilt for each DuckDB release.
# The community extensions repository rebuilds every extension for each new DuckDB release, and the target version
# follows the DuckDB version being built (below), so no code change is needed as long as the API used here is unchanged.
# Once DuckDB stabilizes these functions, set this to 0 to build a single binary for all later DuckDB versions.
USE_UNSTABLE_C_API=1

# The V2 C API (the Wasm entrypoint is <name>_init_c_api_v2)
CAPI_VERSION=2

# The DuckDB version to target. In CI, the extension-ci-tools pass the DuckDB version being built to every build,
# including Docker builds (DUCKDB_VERSION, and DUCKDB_GIT_VERSION, which is the pinned commit if any, else DUCKDB_VERSION):
# target the first of them that is a release (vX.Y.Z), so that rebuilding for a new DuckDB release produces binaries
# for that release. Otherwise (local builds, or builds of an unreleased DuckDB commit) target the default version,
# with a warning in CI (also as a GitHub Actions annotation), because those binaries only load in the default version.
# DUCKDB_TAG is deliberately not read: the extension-ci-tools do not pass it to Docker builds, so Linux builds could
# target another version than the other platforms.
ifeq ($(strip $(TARGET_DUCKDB_VERSION)),)
	TARGET_DUCKDB_VERSION := v2.0.1
endif
duckdb_release = $(if $(filter v%,$(1)),$(if $(findstring -,$(1)),,$(if $(filter 3,$(words $(subst ., ,$(1)))),$(1))))
CI_DUCKDB_RELEASE := $(firstword $(call duckdb_release,$(DUCKDB_VERSION)) $(call duckdb_release,$(DUCKDB_GIT_VERSION)))
ifneq ($(CI_DUCKDB_RELEASE),)
	TARGET_DUCKDB_VERSION := $(CI_DUCKDB_RELEASE)
else ifneq ($(strip $(DUCKDB_VERSION)$(DUCKDB_GIT_VERSION)),)
NOT_A_RELEASE_WARNING := Building against DuckDB $(strip $(DUCKDB_VERSION) $(DUCKDB_GIT_VERSION)), which is not a release \
	(vX.Y.Z): the binary targets DuckDB $(TARGET_DUCKDB_VERSION) instead, and only loads in that version
$(warning $(NOT_A_RELEASE_WARNING))
ifeq ($(GITHUB_ACTIONS),true)
$(info ::warning title=pivot_table targets DuckDB $(TARGET_DUCKDB_VERSION)::$(NOT_A_RELEASE_WARNING))
endif
endif

all: configure release

# Include makefiles from DuckDB
include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/c_cpp.Makefile

configure: venv platform extension_version

debug: build_extension_library_debug build_extension_with_metadata_debug
release: build_extension_library_release build_extension_with_metadata_release

# Unstable C API binaries must be compiled with the headers of TARGET_DUCKDB_VERSION (see scripts/sync_duckdb_v2_headers.py)
.PHONY: sync_duckdb_v2_headers
sync_duckdb_v2_headers:
	$(PYTHON_VENV_BIN) scripts/sync_duckdb_v2_headers.py $(TARGET_DUCKDB_VERSION)
build_extension_library_debug build_extension_library_release: sync_duckdb_v2_headers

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

# Print the DuckDB version the build targets (see test/make/test_target_duckdb_version.sh)
print_target_duckdb_version:
	@echo $(TARGET_DUCKDB_VERSION)
