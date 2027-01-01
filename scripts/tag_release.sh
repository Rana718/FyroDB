#!/usr/bin/env bash
# Tags commit $SHA of `main` and starts the release, if its version has a
# changeset and no tag yet, and every suite has passed for this commit.
set -euo pipefail

: "${SHA:?}" "${GH_REPO:?}"
skip() { echo "::notice::No release: $1"; exit 0; }

version=$(sed -nE 's/^version = "([^"]+)".*/\1/p' Cargo.toml | head -n 1)
tag="v$version"
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || { echo "::error::Bad version '$version'"; exit 1; }
[[ -f .changeset/$version-changeset.md ]] || skip "there is no .changeset/$version-changeset.md"

tags=$(gh api "repos/$GH_REPO/git/matching-refs/tags/$tag" --jq '.[].ref')
if grep -qxF "refs/tags/$tag" <<<"$tags"; then skip "$tag exists already"; fi

# The suite that finishes last gets past this.
for suite in ci.yml e2e.yml verus.yml; do
   result=$(gh run list --workflow "$suite" --branch main --commit "$SHA" --json event,status,conclusion \
      --jq 'map(select(.event != "pull_request"))[0] | if . == null then "not started" elif .status == "completed" then .conclusion else .status end')
   [[ $result == success ]] || skip "$suite is '$result' for $SHA"
done

gh api "repos/$GH_REPO/git/refs" -f ref="refs/tags/$tag" -f sha="$SHA" --silent
echo "Tagged $SHA as $tag"
# A tag that a workflow creates does not start other workflows by itself.
gh workflow run release.yml --ref "$tag" || {
   echo "::error::$tag exists, but the release did not start. Run the Release workflow on $tag by hand."
   exit 1
}
echo "::notice::Released $tag from $SHA"
