#!/usr/bin/env bash
# scripts/bump-anacrolix.sh
# Automates updating vendor/anacrolix-torrent to a new upstream tag
# and applying patches/anacrolix-torrent.patch.
#
# Usage:
#   ./scripts/bump-anacrolix.sh <NEW_TAG> [--dry-run]
# Example:
#   ./scripts/bump-anacrolix.sh v1.66.2 --dry-run

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ANACROLIX_REPO="${ANACROLIX_REPO:-https://github.com/anacrolix/torrent.git}"

NEW_TAG=""
DRY_RUN=0

for arg in "$@"; do
    case "$arg" in
        --dry-run)
            DRY_RUN=1
            ;;
        -*)
            echo "Unknown option: $arg" >&2
            echo "Usage: $0 <NEW_TAG> [--dry-run]" >&2
            exit 1
            ;;
        *)
            if [ -z "$NEW_TAG" ]; then
                NEW_TAG="$arg"
            else
                echo "Unexpected argument: $arg" >&2
                echo "Usage: $0 <NEW_TAG> [--dry-run]" >&2
                exit 1
            fi
            ;;
    esac
done

if [ -z "$NEW_TAG" ]; then
    echo "Usage: $0 <NEW_TAG> [--dry-run]" >&2
    exit 1
fi

# 1. Determine current version and clone new tag into cache
CURRENT_VERSION=$(grep -E '^ANACROLIX_VERSION=' "${ROOT_DIR}/scripts/make-patches.sh" | sed -E 's/.*:-([^}]+)\}.*/\1/')
echo "=== Bumping anacrolix/torrent ==="
echo "Current upstream version: ${CURRENT_VERSION}"
echo "Target upstream version:  ${NEW_TAG}"

TMP_BASE="${TMPDIR:-/tmp}"
CACHE_DIR="${TMP_BASE%/}/anacrolix-torrent-${NEW_TAG}"
cache_is_valid() {
    [ -f "$1/go.mod" ] &&
        git -C "$1" rev-parse --is-inside-work-tree >/dev/null 2>&1 &&
        [ -z "$(git -C "$1" status --porcelain 2>/dev/null)" ]
}
if ! cache_is_valid "${CACHE_DIR}"; then
    rm -rf "${CACHE_DIR}"
    echo "Cloning anacrolix/torrent ${NEW_TAG} into ${CACHE_DIR}..."
    git clone --quiet --depth 1 --branch "${NEW_TAG}" "${ANACROLIX_REPO}" "${CACHE_DIR}"
else
    echo "Using cached clone in ${CACHE_DIR}"
fi

# 2. Form filtered vendor tree in a temporary directory
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

TARGET_VENDOR_DIR="${WORK_DIR}/vendor/anacrolix-torrent"
mkdir -p "${TARGET_VENDOR_DIR}"
cp -R "${CACHE_DIR}/." "${TARGET_VENDOR_DIR}/"

echo "Filtering upstream tree according to Strata vendoring rules..."
(
    cd "${TARGET_VENDOR_DIR}"
    rm -rf .git .github .circleci cmd testdata tests test internal/testutil internal/cmd fs/tfstest testing.go bad-storage.go bad_storage.go Dockerfile TODO
    rm -f portfwd.go webtorrent-enabled.go webrtc.go wstracker.go
    rm -rf webtorrent
    find . -type d -name testdata -exec rm -rf {} +
    rm -rf iplist/cmd mse/cmd storage/test storage/possum/lib
    rm -f .gitignore .gitmodules .golangci.yml .deepsource.toml justfile go.work go.work.sum
    find . -name "*.md" -delete
    find . -name "*_test.go" -delete
    rm -f storage/bolt*.go storage/default-dir-piece-completion-boltdb.go
    rm -rf analysis fs internal/alloclim internal/limiter internal/math storage/disabled storage/possum storage/sqlite tracker/http/server tracker/server tracker/udp/server util/dirwatch
    rm -f metainfo/README
    find . -mindepth 1 -depth -type d -empty -delete
)

# 3. Extract code portion from patches/anacrolix-torrent.patch and apply
echo "Extracting code patch (excluding go.mod and go.sum)..."
CODE_PATCH="${WORK_DIR}/code.patch"
awk '
BEGIN { skip = 0 }
/^--- / {
    header = $0
    if ((getline plus) > 0) {
        if (plus ~ /^\+\+\+ .*vendor\/anacrolix-torrent\/go\.(mod|sum)/) {
            skip = 1
        } else {
            skip = 0
            print header
            print plus
        }
    }
    next
}
skip == 0 { print }
' "${ROOT_DIR}/patches/anacrolix-torrent.patch" > "${CODE_PATCH}"

echo "Applying code patch to ${NEW_TAG}..."
PATCH_ARGS=(-p1 --batch --forward)
if patch --version 2>&1 | grep -qi "GNU patch"; then
    PATCH_ARGS+=(--reject-format=unified)
fi
PATCH_FAILED=0
(cd "${WORK_DIR}" && patch "${PATCH_ARGS[@]}" < "${CODE_PATCH}") > "${WORK_DIR}/patch.log" 2>&1 || PATCH_FAILED=1

# 4. Check for conflicts
REJ_FILES=$(find "${WORK_DIR}" -name "*.rej")
if [ "${PATCH_FAILED}" -ne 0 ] || [ -n "${REJ_FILES}" ]; then
    echo "ERROR: Conflicts detected while applying patch to ${NEW_TAG}:" >&2
    if [ -n "${REJ_FILES}" ]; then
        echo "Conflicting files (.rej):" >&2
        echo "${REJ_FILES}" | sed "s#^${WORK_DIR}/vendor/anacrolix-torrent/##" | sed "s#^${WORK_DIR}/##" >&2
        echo >&2
        for rej in ${REJ_FILES}; do
            rel_rej="${rej#"${WORK_DIR}/vendor/anacrolix-torrent/"}"
            rel_rej="${rel_rej#"${WORK_DIR}/"}"
            echo "=== Reject: ${rel_rej} ===" >&2
            cat "${rej}" >&2
            echo >&2
        done
    fi
    if [ -f "${WORK_DIR}/patch.log" ]; then
        echo "Patch output:" >&2
        cat "${WORK_DIR}/patch.log" >&2
    fi
    exit 1
fi

# 5. Dry-run exit
if [ "${DRY_RUN}" -eq 1 ]; then
    echo "OK: patch applies cleanly to ${NEW_TAG} (dry-run)."
    exit 0
fi

# 6. Live bump
echo "Replacing vendor/anacrolix-torrent..."
rm -rf "${ROOT_DIR}/vendor/anacrolix-torrent"
cp -R "${TARGET_VENDOR_DIR}" "${ROOT_DIR}/vendor/anacrolix-torrent"

echo "Tidying and compiling vendor/anacrolix-torrent..."
(cd "${ROOT_DIR}/vendor/anacrolix-torrent" && GOWORK=off go mod tidy && GOWORK=off go build ./...)

echo "Updating root go.mod..."
(cd "${ROOT_DIR}" && go mod edit -require="github.com/anacrolix/torrent@${NEW_TAG}" && go mod tidy)

echo "Updating default ANACROLIX_VERSION in scripts..."
sed -i.bak -E "s/^(ANACROLIX_VERSION=\"\$\{ANACROLIX_VERSION:-)[^\}]*(\}\")/\1${NEW_TAG}\2/" "${ROOT_DIR}/scripts/make-patches.sh"
rm -f "${ROOT_DIR}/scripts/make-patches.sh.bak"

sed -i.bak -E "s/^(ANACROLIX_VERSION=\"\$\{ANACROLIX_VERSION:-)[^\}]*(\}\")/\1${NEW_TAG}\2/" "${ROOT_DIR}/scripts/verify-patch-apply.sh"
rm -f "${ROOT_DIR}/scripts/verify-patch-apply.sh.bak"

echo "Regenerating patches and verifying patch application..."
"${ROOT_DIR}/scripts/make-patches.sh"
"${ROOT_DIR}/scripts/verify-patch-apply.sh"

echo "=== Successfully bumped anacrolix/torrent to ${NEW_TAG} ==="
