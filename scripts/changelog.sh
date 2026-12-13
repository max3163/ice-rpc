#!/usr/bin/env bash
# Generate the root CHANGELOG.md from the Conventional Commit history.
#
#   scripts/changelog.sh [--tag vX.Y.Z] [--dry-run]
#
# With --tag, the commits since the previous tag are rendered as that version;
# without it, they are rendered under "[Unreleased]". The file is regenerated
# from the tag history, so running the script twice is idempotent.
#
# --dry-run prints the unreleased section to stdout without touching the file.
#
# Requires git-cliff: cargo install git-cliff --locked.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

tag=""
dry_run=false
while [[ $# -gt 0 ]]; do
    case "$1" in
        --tag)
            if [[ $# -lt 2 ]]; then
                echo "changelog: --tag requires a value" >&2
                exit 2
            fi
            tag="$2"
            shift 2
            ;;
        --dry-run)
            dry_run=true
            shift
            ;;
        -h|--help)
            sed -n '2,12p' "$0"
            exit 0
            ;;
        *)
            echo "changelog: unknown argument '$1'" >&2
            exit 2
            ;;
    esac
done

if ! command -v git-cliff >/dev/null 2>&1; then
    echo "changelog: 'git-cliff' not found on PATH (cargo install git-cliff --locked)" >&2
    exit 1
fi

if [[ "$dry_run" == true ]]; then
    if [[ -n "$tag" ]]; then
        git cliff --unreleased --tag "$tag" --strip header
    else
        git cliff --unreleased --strip header
    fi
    exit 0
fi

if [[ -n "$tag" ]]; then
    git cliff --tag "$tag" --output CHANGELOG.md
else
    git cliff --output CHANGELOG.md
fi
