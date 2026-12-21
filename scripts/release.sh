#!/usr/bin/env bash
# Cuts a release commit and annotated v<version> tag from a clean main branch.
# Usage: ./scripts/release.sh <version> [--push] [--skip-checks]

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

RAW_VERSION=""
DO_PUSH=0
SKIP_CHECKS=0

for arg in "$@"; do
    case "$arg" in
        --push)
            DO_PUSH=1
            ;;
        --skip-checks)
            SKIP_CHECKS=1
            ;;
        -h|--help)
            echo "Usage: $0 <version> [--push] [--skip-checks]"
            exit 0
            ;;
        -*)
            echo "Unknown option: $arg" >&2
            echo "Usage: $0 <version> [--push] [--skip-checks]" >&2
            exit 1
            ;;
        *)
            if [ -z "${RAW_VERSION}" ]; then
                RAW_VERSION="$arg"
            else
                echo "Unexpected argument: $arg" >&2
                echo "Usage: $0 <version> [--push] [--skip-checks]" >&2
                exit 1
            fi
            ;;
    esac
done

if [ -z "${RAW_VERSION}" ]; then
    echo "Usage: $0 <version> [--push] [--skip-checks]" >&2
    exit 1
fi

VERSION="${RAW_VERSION#v}"
TAG="v${VERSION}"

if ! printf '%s\n' "${VERSION}" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'; then
    echo "ERROR: invalid version '${RAW_VERSION}' (expected semver like 1.0.1 or 1.1.0-rc.1)." >&2
    exit 1
fi

BRANCH="$(git branch --show-current)"
if [ "${BRANCH}" != "main" ]; then
    echo "ERROR: releases must be cut from 'main' (current branch: '${BRANCH}')." >&2
    exit 1
fi

if [ -n "$(git status --porcelain)" ]; then
    echo "ERROR: working tree is not clean. Commit or stash changes before releasing." >&2
    exit 1
fi

if git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null 2>&1; then
    echo "ERROR: tag '${TAG}' already exists locally." >&2
    exit 1
fi

if git remote get-url origin >/dev/null 2>&1; then
    if [ -n "$(git ls-remote --tags origin "refs/tags/${TAG}")" ]; then
        echo "ERROR: tag '${TAG}' already exists on origin." >&2
        exit 1
    fi
fi

if [ ! -f CHANGELOG.md ]; then
    echo "ERROR: CHANGELOG.md not found." >&2
    exit 1
fi

HAS_ENTRY="$(awk -v hdr="## [${VERSION}]" '
    index($0, hdr) == 1 && (length($0) == length(hdr) || substr($0, length(hdr)+1, 1) == " ") {
        found = 1
        exit
    }
    END { print found + 0 }
' CHANGELOG.md)"

if [ "${HAS_ENTRY}" != "1" ]; then
    echo "ERROR: CHANGELOG.md does not contain a '## [${VERSION}]' section." >&2
    exit 1
fi

VERSION_FILE="cmd/strata/version.go"
sed -i.bak -E "s/^(var AppVersion = \")[^\"]*(\")/\1${VERSION}\2/" "${VERSION_FILE}"
rm -f "${VERSION_FILE}.bak"

if ! grep -qx "var AppVersion = \"${VERSION}\"" "${VERSION_FILE}"; then
    echo "ERROR: failed to update AppVersion in ${VERSION_FILE}." >&2
    exit 1
fi

if [ "${SKIP_CHECKS}" -eq 0 ]; then
    "${ROOT_DIR}/scripts/verify-chain.sh"
fi

if ! git diff --quiet -- "${VERSION_FILE}"; then
    git add "${VERSION_FILE}"
    git commit -m "release: ${TAG}"
fi

git tag -a "${TAG}" -m "${TAG}"
echo "Created annotated tag ${TAG}."

if [ "${DO_PUSH}" -eq 1 ]; then
    git push origin main "${TAG}"
    echo "Pushed main and ${TAG} to origin."
else
    echo "Run to publish:"
    echo "  git push origin main ${TAG}"
fi
