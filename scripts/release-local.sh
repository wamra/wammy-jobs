#!/usr/bin/env bash
# Dry run of a release, on this Mac: checks that the tree is ready to be tagged, then prints the commands
# that publish it. This is a library, so a release is the tag and its release page; there is nothing to build.
# It pushes nothing, tags nothing and creates no release: you run the printed commands yourself.
# Usage: scripts/release-local.sh vX.Y.Z
# Run scripts/ci-local.sh first: a release should only go out when every CI job passes.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
TAG="${1:?usage: release-local.sh vX.Y.Z}"
[[ "$TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "release-local: '$TAG' is not vX.Y.Z" >&2; exit 1; }
[ -z "$(git status --porcelain)" ] || { echo "release-local: the working tree is not clean; commit first" >&2; exit 1; }
! git rev-parse -q --verify "refs/tags/$TAG" >/dev/null || [ "$(git rev-parse "$TAG^{commit}")" = "$(git rev-parse HEAD)" ] ||
  { echo "release-local: tag $TAG already exists on another commit" >&2; exit 1; }
NOTES="docs/releases/$TAG.md"
[ -s "$NOTES" ] || { echo "release-local: $NOTES is missing: write and commit it before the tag" >&2; exit 1; }
! grep -q '^EDIT:' "$NOTES" || { echo "release-local: $NOTES still has an EDIT: line" >&2; exit 1; }
SHA="$(git rev-parse --short=7 HEAD)"

cat <<CMDS

$TAG is ready at $SHA, notes in $NOTES.
Nothing was pushed. To publish $TAG, run these yourself:

  git push origin main
  git tag $TAG $SHA && git push origin $TAG
  gh release create $TAG --title $TAG --notes-file $NOTES --verify-tag
CMDS
