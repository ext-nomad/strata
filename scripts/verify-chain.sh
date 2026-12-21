#!/usr/bin/env bash
# Runs build, vet, lint, race tests, standalone vendor build, and patch checks.
# Set SKIP_PATCH_CHECK=1 to skip checks that need network access for upstream.

set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}" || exit 1

PASSED=0
FAILED=0
SKIPPED=0
FAILED_NAMES=()

if [ -t 1 ]; then
    C_RESET=$'\033[0m'; C_PASS=$'\033[32m'; C_FAIL=$'\033[31m'; C_SKIP=$'\033[33m'; C_HEAD=$'\033[1m'
else
    C_RESET=""; C_PASS=""; C_FAIL=""; C_SKIP=""; C_HEAD=""
fi

section() {
    echo ""
    echo "${C_HEAD}=== $1 ===${C_RESET}"
}

ok()   { echo "${C_PASS}  PASS${C_RESET}  $1"; }
bad()  { echo "${C_FAIL}  FAIL${C_RESET}  $1"; }
skip() { echo "${C_SKIP}  SKIP${C_RESET}  $1"; }

section "preflight"

MISSING=""
for tool in go git diff patch; do
    if ! command -v "${tool}" > /dev/null 2>&1; then
        MISSING="${MISSING} ${tool}"
    fi
done

if [ -n "${MISSING}" ]; then
    echo "${C_FAIL}  FAIL${C_RESET}  missing required tools:${MISSING}"
    exit 1
fi
echo "  found: go, git, diff, patch"

run_check() {
    local name="$1"; shift
    local log
    log="$(mktemp)"

    echo "--- ${name} ---"
    if "$@" > "${log}" 2>&1; then
        ok "${name}"
        PASSED=$((PASSED + 1))
    else
        bad "${name}"
        grep -E "(--- FAIL:|FAIL\t|[a-zA-Z0-9_]+_test\.go:[0-9]+:|DATA RACE)" "${log}" | sed 's/^/      /' || true
        sed 's/^/      /' "${log}" | tail -n 40
        FAILED=$((FAILED + 1))
        FAILED_NAMES+=("${name}")
    fi
    rm -f "${log}"
}

section "go checks"

run_check "go build ./..." go build ./...
run_check "go vet ./..." go vet ./...

if command -v golangci-lint > /dev/null 2>&1; then
    run_check "golangci-lint run" golangci-lint run
else
    skip "golangci-lint run (not installed)"
    SKIPPED=$((SKIPPED + 1))
fi

run_check "go test -race -count=1 ./..." env GORACE=halt_on_error=1 go test -race -count=1 ./...
run_check "vendor/anacrolix-torrent standalone build" bash -c 'cd vendor/anacrolix-torrent && GOWORK=off go build ./...'

check_patch_regeneration() {
    local backup
    backup="$(mktemp -d)"
    cp "${ROOT_DIR}/patches/anacrolix-torrent.patch" "${backup}/" 2>/dev/null

    if ! "${ROOT_DIR}/scripts/make-patches.sh" > "${backup}/log" 2>&1; then
        sed 's/^/      /' "${backup}/log" | tail -n 20
        cp "${backup}/anacrolix-torrent.patch" "${ROOT_DIR}/patches/" 2>/dev/null
        rm -rf "${backup}"
        return 1
    fi

    local rc=0
    if ! diff -q "${backup}/anacrolix-torrent.patch" "${ROOT_DIR}/patches/anacrolix-torrent.patch" > /dev/null 2>&1; then
        echo "  patches/anacrolix-torrent.patch does not match vendor/anacrolix-torrent:"
        diff -u "${backup}/anacrolix-torrent.patch" "${ROOT_DIR}/patches/anacrolix-torrent.patch" 2>/dev/null \
            | head -n 30 | sed 's/^/      /'
        cp "${ROOT_DIR}/patches/anacrolix-torrent.patch" "${ROOT_DIR}/patches/anacrolix-torrent.patch.regenerated"
        echo "  saved diff output to patches/anacrolix-torrent.patch.regenerated"
        rc=1
    fi

    cp "${backup}/anacrolix-torrent.patch" "${ROOT_DIR}/patches/" 2>/dev/null
    rm -rf "${backup}"
    return ${rc}
}

section "vendor patch checks"

if [ "${SKIP_PATCH_CHECK:-0}" = "1" ]; then
    skip "patch regeneration (SKIP_PATCH_CHECK=1)"
    SKIPPED=$((SKIPPED + 1))
    skip "patch apply check (SKIP_PATCH_CHECK=1)"
    SKIPPED=$((SKIPPED + 1))
else
    run_check "patch regeneration" check_patch_regeneration
    run_check "patch apply check" ./scripts/verify-patch-apply.sh
fi

echo ""
echo "${C_HEAD}=== summary ===${C_RESET}"
echo "  passed:  ${PASSED}"
echo "  failed:  ${FAILED}"
if [ "${SKIPPED}" -gt 0 ]; then
    echo "  skipped: ${SKIPPED}"
fi

if [ "${FAILED}" -ne 0 ]; then
    echo ""
    echo "${C_FAIL}FAIL${C_RESET}:"
    for name in "${FAILED_NAMES[@]}"; do
        echo "  - ${name}"
    done
    exit 1
fi

echo ""
echo "${C_PASS}OK${C_RESET}"
exit 0
