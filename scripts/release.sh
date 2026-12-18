#!/usr/bin/env bash
# Full release of the ice-rpc workspace.
#
#   scripts/release.sh [patch|minor|major] [--yes] [--dry-run]
#   scripts/release.sh --resume [--retag] [--yes] [--dry-run]
#
# The release starts from a clean `main` exactly at `origin/main`. It bumps the
# shared workspace version, creates the release commit and the tag (cargo-release
# also synchronizes `gateway_nodejs/package.json` and its lock file), pushes the
# commit and the tag atomically, then publishes the Rust crates in dependency
# order. The reference addon is deliberately not published: an addon belongs to
# whoever owns the services it serves.
#
# Pushing the tag also triggers `.github/workflows/release.yml`, which creates
# the GitHub Release from the CHANGELOG.md section rendered above.
#
# `--resume` performs the push and the publication for a tag that already exists
# on `HEAD`, without bumping anything. Use it after `version-*` or an interrupted
# release. If later commits were added after the bump, `--retag` moves the tag
# onto `HEAD` first, so the published tag matches the pushed commit.
#
# `cargo release` handles the version bump, the release commit and the local tag
# (with `push = false` from `[workspace.metadata.release]`). This script adds the
# parts cargo-release is not configured to do: the root CHANGELOG.md generated
# with git-cliff for the released tag, the atomic push, and the crates.io
# ordering with an index wait.
#
# Environment:
#   CARGO_REGISTRY_TOKEN  crates.io token read by `cargo publish`
#   RELEASE_CRATES        override the crates.io publication order
#   GIT_REMOTE            remote to push to (default: origin)
#
# Requires git-cliff: cargo install git-cliff --locked.
#
# The release is deliberately not transactional: it refuses to start unless the
# working tree is clean, and a failure after the push leaves the tag published.
# In that case, resume with the individual `cargo publish` steps printed by the
# failure message.

set -euo pipefail

resume=false
level="patch"
if [[ "${1:-}" == "--resume" ]]; then
    resume=true
    shift
else
    level="${1:-patch}"
    if [[ $# -gt 0 ]]; then
        shift
    fi
fi

dry_run=false
assume_yes=false
retag=false
for arg in "$@"; do
    case "$arg" in
        --) ;;
        --dry-run) dry_run=true ;;
        --retag) retag=true ;;
        --yes|-y) assume_yes=true ;;
        -h|--help)
            sed -n '2,30p' "$0"
            exit 0
            ;;
        *)
            echo "release: unknown argument '$arg'" >&2
            exit 2
            ;;
    esac
done

if [[ "$resume" != true ]]; then
    case "$level" in
        patch|minor|major) ;;
        *)
            echo "release: level must be patch, minor or major (got '$level')" >&2
            exit 2
            ;;
    esac
fi
if [[ "$retag" == true && "$resume" != true ]]; then
    echo "release: --retag only applies with --resume" >&2
    exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

# --- the next version --------------------------------------------------------

current="$(awk -F'"' '/^version = "/ { print $2; exit }' Cargo.toml)"
if [[ ! "$current" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
    echo "release: unsupported workspace version '$current' (expected x.y.z)" >&2
    exit 1
fi
if [[ "$resume" == true ]]; then
    next="$current"
    tag="v$next"
else
    major="${BASH_REMATCH[1]}"
    minor="${BASH_REMATCH[2]}"
    patch="${BASH_REMATCH[3]}"
    case "$level" in
        major)
            major=$((major + 1))
            minor=0
            patch=0
            ;;
        minor)
            minor=$((minor + 1))
            patch=0
            ;;
        patch) patch=$((patch + 1)) ;;
    esac
    next="$major.$minor.$patch"
    tag="v$next"
fi

node_current="$(awk -F'"' '/^  "version":/ { print $4; exit }' gateway_nodejs/package.json)"
if [[ "$node_current" != "$current" ]]; then
    echo "release: gateway_nodejs/package.json is $node_current but the workspace is $current" >&2
    echo "release: synchronize the two files before releasing" >&2
    exit 1
fi

if [[ "$resume" == true ]]; then
    echo "release: resume $tag (no version bump)"
else
    echo "release: $current -> $next ($level), tag $tag"
fi

if [[ "$dry_run" == true ]]; then
    if [[ "$resume" != true ]]; then
        cargo release "$level" --workspace --no-publish --no-confirm --quiet
    fi
    echo "release: dry run complete; the real run would then:"
    if [[ "$retag" == true ]]; then
        echo "  move $tag onto HEAD"
    fi
    if [[ "$resume" != true ]]; then
        echo "  regenerate CHANGELOG.md for $tag and commit it"
    fi
    echo "  git push --atomic ${GIT_REMOTE:-origin} main $tag"
    echo "  cargo publish --locked for: ${RELEASE_CRATES:-ice-rpc-rx ice-rpc-macros ice-rpc ice-rpc-nodejs}"
    exit 0
fi

# --- preflight ---------------------------------------------------------------

branch="$(git rev-parse --abbrev-ref HEAD)"
if [[ "$branch" != "main" ]]; then
    echo "release: run from the main branch (current: $branch)" >&2
    exit 1
fi

if [[ -n "$(git status --porcelain)" ]]; then
    echo "release: the working tree is not clean:" >&2
    git status --short >&2
    exit 1
fi

remote="${GIT_REMOTE:-origin}"
if [[ "$resume" == true ]]; then
    if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
        echo "release: cannot resume: tag $tag does not exist locally" >&2
        exit 1
    fi
    if [[ "$(git rev-parse "$tag^{}")" != "$(git rev-parse HEAD)" ]]; then
        if [[ "$retag" == true ]]; then
            echo "release: moving $tag onto HEAD"
            git tag -f -a "$tag" -m "release: ice-rpc v$next"
        else
            echo "release: cannot resume: $tag does not point at HEAD" >&2
            echo "release: commit the later changes, or add --retag to move $tag onto HEAD" >&2
            exit 1
        fi
    fi
else
    git fetch --tags "$remote"
    if [[ "$(git rev-parse HEAD)" != "$(git rev-parse "$remote/main")" ]]; then
        echo "release: main must be exactly at $remote/main (pull or push first)" >&2
        exit 1
    fi
    if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
        echo "release: tag $tag already exists locally" >&2
        exit 1
    fi
    if git ls-remote --exit-code --tags "$remote" "refs/tags/$tag" >/dev/null 2>&1; then
        echo "release: tag $tag already exists on $remote" >&2
        exit 1
    fi
    if ! command -v git-cliff >/dev/null 2>&1; then
        echo "release: 'git-cliff' not found on PATH (cargo install git-cliff --locked)" >&2
        exit 1
    fi
fi

if [[ "$assume_yes" != true ]]; then
    read -r -p "release: push $tag and publish to crates.io? [y/N] " answer
    case "$answer" in
        y|Y|yes|YES) ;;
        *)
            echo "release: aborted"
            exit 1
            ;;
    esac
fi

# --- changelog, bump, commit, tag -------------------------------------------
# The root CHANGELOG.md is regenerated from the Conventional Commit history for
# the tag being released and committed first, so the release commit and its tag
# carry the matching section.
#
# `cargo release` then bumps `[workspace.package]` and the internal requirements,
# regenerates `Cargo.lock`, synchronizes `gateway_nodejs/package.json` and its
# lock file, commits and creates the local tag. `push = false` in the workspace
# metadata keeps it from pushing; `--no-publish` keeps it from publishing,
# because the order and the index wait are handled below.

if [[ "$resume" != true ]]; then
    echo "release: regenerating CHANGELOG.md for $tag"
    scripts/changelog.sh --tag "$tag"
    git add CHANGELOG.md
    if ! git diff --cached --quiet; then
        git commit -m "docs(changelog): $tag"
    fi

    cargo release "$level" --workspace --no-publish --no-confirm --quiet --execute

    if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
        echo "release: cargo release did not create $tag; nothing was pushed" >&2
        exit 1
    fi
fi

# --- push --------------------------------------------------------------------
# The commit and the tag travel together: a tag never points at a commit the
# remote does not have.

git push --atomic "$remote" main "$tag"

# --- crates.io, in dependency order -----------------------------------------

crates="${RELEASE_CRATES:-ice-rpc-rx ice-rpc-macros ice-rpc ice-rpc-nodejs}"

crate_published() {
    local crate="$1" version="$2" found
    found="$(cargo search "$crate" --limit 1 2>/dev/null |
        awk -v name="$crate" '$1 == name { gsub(/"/, "", $3); print $3; exit }')"
    [[ "$found" == "$version" ]]
}

wait_for_crate() {
    local crate="$1" version="$2" attempt
    for attempt in $(seq 1 60); do
        if crate_published "$crate" "$version"; then
            return 0
        fi
        sleep 2
    done
    return 1
}

for crate in $crates; do
    if crate_published "$crate" "$next"; then
        echo "release: $crate $next is already on crates.io, skipping"
        continue
    fi
    echo "release: publishing $crate $next"
    if ! cargo publish -p "$crate" --locked; then
        echo "release: $crate $next could not be published; $tag is already pushed" >&2
        echo "release: resume with: cargo publish -p $crate --locked" >&2
        exit 1
    fi
    if ! wait_for_crate "$crate" "$next"; then
        echo "release: timed out waiting for $crate $next on crates.io" >&2
        echo "release: the tag is pushed; check the index and resume the remaining crates" >&2
        exit 1
    fi
    echo "release: $crate $next is available on crates.io"
done

echo "release: $tag pushed; $current -> $next published on crates.io"
