#!/usr/bin/env bash
# Checks which DuckDB version the Makefile targets for the version variables that CI passes, and when it warns.
# Usage: test/make/test_target_duckdb_version.sh
cd "$(dirname "$0")/../.." || exit 1
DEFAULT=v2.0.1
failures=0

# check <expected version> <warns: yes|no|annotation> [environment assignments...] [make:<make argument>...]
# "annotation" expects the warning on stderr and as a GitHub Actions annotation on stdout.
check() {
	local expected=$1 warns=$2
	shift 2
	local env_args=() make_args=()
	for arg in "$@"; do
		case $arg in
			make:*) make_args+=("${arg#make:}") ;;
			*) env_args+=("$arg") ;;
		esac
	done
	local stdout version warning stderr_file
	stderr_file=$(mktemp)
	# Start from a clean environment for the variables the Makefile reads (and for make's own variables)
	stdout=$(env -u DUCKDB_VERSION -u DUCKDB_GIT_VERSION -u DUCKDB_COMMIT -u DUCKDB_TAG -u TARGET_DUCKDB_VERSION \
		-u GITHUB_ACTIONS -u MAKEFLAGS -u MAKELEVEL -u MFLAGS "${env_args[@]}" \
		make --no-print-directory -s print_target_duckdb_version "${make_args[@]}" 2>"$stderr_file")
	version=$(printf '%s\n' "$stdout" | tail -n 1)
	warning=no
	if grep -q "which is not a release" "$stderr_file"; then
		warning=yes
		printf '%s\n' "$stdout" | grep -q '^::warning title=.*which is not a release' && warning=annotation
	fi
	rm -f "$stderr_file"
	if [ "$version" != "$expected" ] || [ "$warning" != "$warns" ]; then
		echo "FAIL: $* -> $version (warning: $warning), expected $expected (warning: $warns)"
		failures=$((failures + 1))
	fi
}

check $DEFAULT no                                              # local builds
check v2.0.2 no DUCKDB_VERSION=v2.0.2                          # CI builds of a release
check v2.0.2 no DUCKDB_VERSION=v2.0.2 DUCKDB_GIT_VERSION=v2.0.2
check v2.0.3 no DUCKDB_GIT_VERSION=v2.0.3                      # older extension-ci-tools only pass DUCKDB_GIT_VERSION
check v2.0.2 no DUCKDB_VERSION=v2.0.2 DUCKDB_GIT_VERSION=0123456789abcdef  # a pinned commit of a release
check v10.20.30 no DUCKDB_VERSION=v10.20.30
check $DEFAULT yes DUCKDB_VERSION=main                         # builds of unreleased DuckDB warn
check $DEFAULT yes DUCKDB_VERSION=0123456789abcdef DUCKDB_GIT_VERSION=0123456789abcdef
check $DEFAULT yes DUCKDB_VERSION=v2.0.1-dev123
check $DEFAULT yes DUCKDB_VERSION=v2.1.0-alpha
check $DEFAULT yes DUCKDB_VERSION=v2.0
check $DEFAULT yes DUCKDB_VERSION=2.0.2
check $DEFAULT annotation DUCKDB_VERSION=main GITHUB_ACTIONS=true  # in GitHub Actions, also as an annotation
check v2.0.2 no DUCKDB_VERSION=v2.0.2 GITHUB_ACTIONS=true
check $DEFAULT no DUCKDB_TAG=v2.0.9                            # DUCKDB_TAG does not reach Docker builds, so it is ignored
check v2.0.0 no TARGET_DUCKDB_VERSION=v2.0.0                   # an explicit target in the environment
check $DEFAULT no TARGET_DUCKDB_VERSION=                       # an empty one is ignored
check v2.0.2 no TARGET_DUCKDB_VERSION=v2.0.0 DUCKDB_VERSION=v2.0.2  # CI's release wins over the environment
check v2.0.0 no make:TARGET_DUCKDB_VERSION=v2.0.0 DUCKDB_VERSION=v2.0.2  # and the command line wins over both
check v2.0.0 no MAKEFLAGS=TARGET_DUCKDB_VERSION=v2.0.0 DUCKDB_VERSION=v2.0.2  # as in a sub-make of such a make

if [ $failures -ne 0 ]; then
	echo "$failures check(s) failed"
	exit 1
fi
echo "OK: the target DuckDB version is detected correctly"
