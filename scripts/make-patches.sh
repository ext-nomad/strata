#!/usr/bin/env bash
# Regenerates patches/anacrolix-torrent.patch deterministically against upstream.
# Computes a per-file diff only for files present in vendor/anacrolix-torrent,
# including vendor go.mod and go.sum. Compatible with BSD sed and GNU sed.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PATCHES_DIR="${ROOT_DIR}/patches"
mkdir -p "${PATCHES_DIR}"

ANACROLIX_REPO="${ANACROLIX_REPO:-https://github.com/anacrolix/torrent.git}"
ANACROLIX_VERSION="${ANACROLIX_VERSION:-v1.66.2}"
TMP_BASE="${TMPDIR:-/tmp}"
ANACROLIX_CACHE_DIR="${TMP_BASE%/}/anacrolix-torrent-${ANACROLIX_VERSION}"

MTIME='[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}'

if [ "${1:-}" = "--clean" ]; then
    echo "Cleaning cached upstream repositories..."
    rm -rf "${ANACROLIX_CACHE_DIR}"
    exit 0
fi

assert_reproducible() {
    local patch="$1"
    local cache_dir="$2"

    if grep -Fq "${ROOT_DIR}" "${patch}"; then
        echo "ERROR: ${patch} contains the repository path." >&2
        exit 1
    fi
    if grep -Fq "${cache_dir}" "${patch}"; then
        echo "ERROR: ${patch} contains the upstream cache path." >&2
        exit 1
    fi
    if grep -qE "^(\\-\\-\\- a/|\\+\\+\\+ b/).*[[:space:]]${MTIME}\$" "${patch}"; then
        echo "ERROR: ${patch} contains a file timestamp." >&2
        exit 1
    fi
    if grep -q "^Only in " "${patch}"; then
        echo "ERROR: ${patch} contains an 'Only in' entry." >&2
        exit 1
    fi
}

cache_is_valid() {
    [ -f "$1/go.mod" ] &&
        git -C "$1" rev-parse --is-inside-work-tree >/dev/null 2>&1 &&
        [ -z "$(git -C "$1" status --porcelain 2>/dev/null)" ]
}

echo "=== Generating anacrolix/torrent patch (upstream ${ANACROLIX_VERSION}) ==="
if ! cache_is_valid "${ANACROLIX_CACHE_DIR}"; then
    rm -rf "${ANACROLIX_CACHE_DIR}"
    echo "Cloning anacrolix/torrent ${ANACROLIX_VERSION} into ${ANACROLIX_CACHE_DIR}..."
    git clone --quiet --depth 1 --branch "${ANACROLIX_VERSION}" \
        "${ANACROLIX_REPO}" "${ANACROLIX_CACHE_DIR}"
fi

ANACROLIX_PATCH="${PATCHES_DIR}/anacrolix-torrent.patch"
RAW_ANACROLIX_PATCH="$(mktemp)"
trap 'rm -f "${RAW_ANACROLIX_PATCH}"' EXIT

while IFS= read -r rel; do
    upstream_file="${ANACROLIX_CACHE_DIR}/${rel}"
    vendored_file="${ROOT_DIR}/vendor/anacrolix-torrent/${rel}"

    if [ -e "${upstream_file}" ]; then
        diff -Nupr "${upstream_file}" "${vendored_file}" \
            >> "${RAW_ANACROLIX_PATCH}" || true
    else
        diff -Nupr /dev/null "${vendored_file}" \
            >> "${RAW_ANACROLIX_PATCH}" || true
    fi
done < <(cd "${ROOT_DIR}/vendor/anacrolix-torrent" && find . -type f ! -name '.DS_Store' | sed 's|^\./||' | LC_ALL=C sort)

LC_ALL=C sed -E \
    -e "s#^--- ${ANACROLIX_CACHE_DIR}/(.*)[[:space:]]+${MTIME}\$#--- a/vendor/anacrolix-torrent/\\1#" \
    -e "s#^\\+\\+\\+ ${ROOT_DIR}/vendor/anacrolix-torrent/(.*)[[:space:]]+${MTIME}\$#+++ b/vendor/anacrolix-torrent/\\1#" \
    -e "s#^--- /dev/null[[:space:]]+${MTIME}\$#--- /dev/null#" \
    -e "s#^Binary files ${ANACROLIX_CACHE_DIR}/(.*) and ${ROOT_DIR}/vendor/anacrolix-torrent/.* differ\$#Binary files a/vendor/anacrolix-torrent/\\1 and b/vendor/anacrolix-torrent/\\1 differ#" \
    -e "s#^Binary files /dev/null and ${ROOT_DIR}/vendor/anacrolix-torrent/(.*) differ\$#Binary files /dev/null and b/vendor/anacrolix-torrent/\\1 differ#" \
    "${RAW_ANACROLIX_PATCH}" > "${ANACROLIX_PATCH}"
rm -f "${RAW_ANACROLIX_PATCH}"
assert_reproducible "${ANACROLIX_PATCH}" "${ANACROLIX_CACHE_DIR}"

echo "Generated: ${ANACROLIX_PATCH} ($(wc -l < "${ANACROLIX_PATCH}") lines)"
echo "=== Done ==="
