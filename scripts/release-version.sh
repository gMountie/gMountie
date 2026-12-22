#!/usr/bin/env bash
# release-version.sh <alpha|production>
#
# Prints, for release.yml to append to $GITHUB_ENV:
#   TAG=   the tag the next release gets
#   SINCE= the release its notes start from: the newest tag for an alpha, the
#          newest STABLE tag for a production release (it spans its cycle)
#
# Alphas are prereleases of the NEXT stable version. While the newest tag is
# vX.Y.Z-alpha.N the cycle's version is fixed: the next alpha is alpha.N+1
# whatever the commits since, and a production release ends the cycle as
# vX.Y.Z. svu picks the version only when no cycle is open (newest tag is
# stable): it reads just the commits since the newest tag, so mid-cycle it
# could disagree with the version the alphas already carry.
set -euo pipefail

type=${1:?usage: release-version.sh <alpha|production>}

# Newest by version, not `git describe`: a stable release cut from its last
# alpha's commit leaves both tags on that commit.
tags=$(git -c versionsort.suffix=-alpha tag --merged HEAD --list 'v[0-9]*' --sort=-v:refname)
latest=$(sed -n 1p <<<"$tags")
since=$latest
[[ $type == production ]] && since=$(grep -m1 -v -- - <<<"$tags" || true)

if [[ $latest =~ ^(v[0-9]+\.[0-9]+\.[0-9]+)-alpha\.([0-9]+)$ ]]; then
  case $type in
    alpha) next="${BASH_REMATCH[1]}-alpha.$((BASH_REMATCH[2] + 1))" ;;
    production) next="${BASH_REMATCH[1]}" ;;
    *) echo "unknown release type '$type'" >&2; exit 1 ;;
  esac
else
  case $type in
    alpha) next=$(svu prerelease --pre-release alpha) ;;
    production) next=$(svu next) ;;
    *) echo "unknown release type '$type'" >&2; exit 1 ;;
  esac
fi

if git rev-parse -q --verify "refs/tags/$next" >/dev/null; then
  echo "$next already exists: nothing to release since $latest" >&2
  exit 1
fi
echo "newest tag ${latest:-none} -> $next (notes since ${since:-the first commit})" >&2
echo "TAG=$next"
echo "SINCE=$since"
