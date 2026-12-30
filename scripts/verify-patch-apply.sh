#!/usr/bin/env bash
# Applies patches/anacrolix-torrent.patch to a clean upstream checkout and
# verifies every file in vendor/anacrolix-torrent matches byte for byte.

set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}" || exit 1

ANACROLIX_REPO="${ANACROLIX_REPO:-https://github.com/anacrolix/torrent.git}"
ANACROLIX_VERSION="${ANACROLIX_VERSION:-v1.66.2}"
TMP_BASE="${TMPDIR:-/tmp}"
ANACROLIX_CACHE_DIR="${TMP_BASE%/}/anacrolix-torrent-${ANACROLIX_VERSION}"

FAIL=0

fail() {
    echo "  FAIL $1"
    FAIL=1
}

cache_is_valid() {
    [ -f "$1/go.mod" ] &&
        git -C "$1" rev-parse --is-inside-work-tree >/dev/null 2>&1 &&
        [ -z "$(git -C "$1" status --porcelain 2>/dev/null)" ]
}

if ! cache_is_valid "${ANACROLIX_CACHE_DIR}"; then
    rm -rf "${ANACROLIX_CACHE_DIR}"
    echo "  cloning anacrolix/torrent ${ANACROLIX_VERSION}..."
    git clone --quiet --depth 1 --branch "${ANACROLIX_VERSION}" \
        "${ANACROLIX_REPO}" "${ANACROLIX_CACHE_DIR}" || {
        echo "  FAIL cannot clone ${ANACROLIX_REPO} @ ${ANACROLIX_VERSION}"
        exit 1
    }
fi

WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

mkdir -p "${WORK}/vendor"
cp -R "${ANACROLIX_CACHE_DIR}" "${WORK}/vendor/anacrolix-torrent"
rm -rf "${WORK}/vendor/anacrolix-torrent/.git"

echo "=== applying recorded patch ==="
patch_file="patches/anacrolix-torrent.patch"
target="vendor/anacrolix-torrent"
if [ ! -f "${patch_file}" ]; then
    fail "${patch_file} is missing"
else
    if (cd "${WORK}" && patch -p1 --batch --forward --silent < "${ROOT_DIR}/${patch_file}") > "${WORK}/apply.log" 2>&1; then
        echo "  OK   ${patch_file} applies to ${target}"
    else
        fail "${patch_file} does not apply to ${target}:"
        sed 's/^/        /' "${WORK}/apply.log" | head -n 20
    fi
fi

echo "=== comparing applied tree with vendored tree ==="
if [ ! -d "${WORK}/${target}" ]; then
    fail "applied tree is missing ${target}"
else
    mismatched=0
    missing=0
    while IFS= read -r rel; do
        if [ ! -f "${WORK}/${target}/${rel}" ]; then
            missing=$((missing + 1))
            [ "${missing}" -le 5 ] && echo "        missing in applied tree: ${rel}"
            continue
        fi
        if ! cmp -s "${WORK}/${target}/${rel}" "${ROOT_DIR}/${target}/${rel}"; then
            mismatched=$((mismatched + 1))
            [ "${mismatched}" -le 5 ] && echo "        different content: ${rel}"
        fi
    done < <(cd "${ROOT_DIR}/${target}" && find . -type f ! -name '.DS_Store' | sed 's|^\./||' | LC_ALL=C sort)

    if [ "${missing}" -ne 0 ] || [ "${mismatched}" -ne 0 ]; then
        fail "${target}: ${missing} missing, ${mismatched} mismatched"
    else
        echo "  OK   ${target} matches upstream + patch"
    fi
fi

if [ "${FAIL}" -ne 0 ]; then
    echo ""
    echo "FAIL: patch does not reproduce vendor/anacrolix-torrent."
    exit 1
fi

echo ""
echo "OK: vendor/anacrolix-torrent matches upstream + patch."
