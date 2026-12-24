#!/usr/bin/env bash
# changelog-test.sh: check that cliff.toml puts commits under the right heading
# of the release notes. Run from the repo root; needs Docker.
set -euo pipefail
version=$(grep -A1 'depName=orhun/git-cliff' .github/workflows/release.yml | grep -oE 'v[0-9.]+$')
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp cliff.toml "$tmp/"
cd "$tmp"
git init -q .
commit() { git -c user.name=t -c user.email=t@example.com -c commit.gpgsign=false commit -q --allow-empty -m "$1"; }
commit 'chore: start'
git tag v0.1.0
commit $'fix(server): with a footer (#7)\n\nSome text.\n\nBREAKING CHANGE: Do this first,\nthen that.'
commit $'fix: with a paragraph\n\nBREAKING CHANGE: Named in the text.\n\nMore text without a footer.'
commit 'feat!: with a mark'
commit 'feat: something new'
commit 'fix: something old'
commit 'docs: not listed'
docker run --rm --user "$(id -u):$(id -g)" -v "$tmp:/app" "orhunp/git-cliff:${version#v}" \
  --config cliff.toml v0.1.0..HEAD --tag v0.2.0 >notes.md
cat notes.md
section() { awk -v want="### $1" '/^### /{on = $0 == want; next} on' notes.md; }
fail() { echo "FAIL: $*" >&2; exit 1; }
[ "$(section Breaking | grep -c '^- ')" = 3 ] || fail "not all three breaking changes are under Breaking"
section Breaking | grep -q '^- .*with a footer.* — Do this first, then that\.$' || fail "the footer's text is missing"
section Added | grep -q 'something new' || fail "a feature is missing"
[ "$(section Fixed | grep -c '^- ')" = 1 ] || fail "Fixed should list one commit"
! grep -q 'not listed' notes.md || fail "a docs commit is listed"
echo "changelog OK"
