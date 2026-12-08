#!/usr/bin/env bash
# chart-release-metadata.sh <tag> [chart-dir] [changelog]
#
# Appends the per-version Artifact Hub annotations to the chart's Chart.yaml
# before `helm package` (release.yml). `annotations` must be the last key in
# Chart.yaml; the keys below are appended to it:
#   artifacthub.io/prerelease  "true" for -alpha/-beta/-rc tags
#   artifacthub.io/images      the server image of this release (security scan)
#   artifacthub.io/changes     this tag's CHANGELOG section, one entry per
#                              top-level bullet, kind taken from its heading
set -euo pipefail

tag=${1:?usage: chart-release-metadata.sh <tag> [chart-dir] [changelog]}
chart=${2:-deployments/charts/gmountie-server}
changelog=${3:-CHANGELOG.md}
file="$chart/Chart.yaml"

tail -n +1 "$file" | grep -q '^annotations:' || { echo "no annotations: block in $file" >&2; exit 1; }

prerelease=false
[[ $tag == *-* ]] && prerelease=true

# The tag's section: from "## [<tag>]" up to the next "## [" heading. Each
# top-level "- " bullet becomes one change; its kind follows the "### "
# heading it sits under. Markdown emphasis and PR links are dropped (Artifact
# Hub renders the description as plain text).
changes=$(awk -v tag="$tag" '
  function kind(h) {
    h = tolower(h)
    if (h ~ /secur/) return "security"
    if (h ~ /fix/) return "fixed"
    if (h ~ /remov/) return "removed"
    if (h ~ /deprecat/) return "deprecated"
    if (h ~ /add|feature|new/) return "added"
    return "changed"
  }
  function flush() {
    if (text == "") return
    gsub(/\*\*/, "", text); gsub(/\\/, "\\\\", text); gsub(/"/, "\\\"", text)
    if (breaking) text = "BREAKING: " text
    printf "    - kind: %s\n      description: \"%s\"\n", k, text
    text = ""
  }
  index($0, "## [" tag "]") == 1 { in_sec = 1; k = "changed"; next }
  in_sec && /^## \[/ { flush(); exit }
  !in_sec { next }
  /^### / { flush(); h = substr($0, 5); k = kind(h); breaking = (tolower(h) ~ /break/); next }
  /^- / { flush(); text = substr($0, 3); next }
  /^  +[^ ]/ && text != "" { sub(/^ +/, ""); text = text " " $0; next }
  /^$/ { flush(); next }
  END { flush() }
' < <(sed -E 's/\[(#[0-9]+)\]\([^)]*\)/\1/g' "$changelog"))

{
  echo "  artifacthub.io/prerelease: \"$prerelease\""
  echo "  artifacthub.io/images: |"
  echo "    - name: gmountie-server"
  echo "      image: ghcr.io/gmountie/gmountie-server:$tag"
  if [[ -n $changes ]]; then
    echo "  artifacthub.io/changes: |"
    echo "$changes"
  fi
} >>"$file"
