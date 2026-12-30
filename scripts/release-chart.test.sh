#!/usr/bin/env bash
# release-chart.sh on the committed chart: the package's version, its appVersion and the version the
# release file names are the tag; the package runs the image by the digest given, whatever tag is set;
# the package carries the license and what a chart catalog shows of it; the checkout is untouched; and a tag or a digest that names no release writes nothing.
#
# FEED_FIXTURE is the document Costnative's own reader is tested on, when the caller has it: the release
# file must hold exactly its fields. Needs helm and jq.
#
# Usage: scripts/release-chart.test.sh
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RELEASE="$DIR/scripts/release-chart.sh"
FIXTURE="${FEED_FIXTURE:-{\"version\":\"0.2.3\",\"app_version\":\"0.3.0\"\}}"
DIGEST="sha256:$(printf 'c%.0s' {1..64})"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/release-chart-test.XXXXXX")"
trap 'rm -rf -- "$TMP_DIR"' EXIT

fail() { echo "release-chart: $*" >&2; exit 1; }

before="$(cat "$DIR/chart/Chart.yaml" "$DIR/chart/values.yaml")"
bash "$RELEASE" v0.1.17 "$DIGEST" "$TMP_DIR/out" >/dev/null
[[ "$(cat "$DIR/chart/Chart.yaml" "$DIR/chart/values.yaml")" == "$before" ]] || fail "the checkout's chart changed"

name="$(helm show chart "$DIR/chart" | sed -n 's/^name: *//p')"
package="$TMP_DIR/out/$name-0.1.17.tgz"
[[ "$(cd "$TMP_DIR/out" && echo *)" == "$name-0.1.17.tgz release.json" ]] || fail "wrote $(ls "$TMP_DIR/out")"
for field in version appVersion; do
  got="$(helm show chart "$package" | sed -n "s/^$field: *//p")"
  [[ "$got" == 0.1.17 ]] || fail "the package's $field is '$got', want the tag, 0.1.17"
done
echo "==> the package's version and appVersion are the tag"

repository="$(helm show values "$DIR/chart" | awk '/^image:/ { i = 1; next } /^[^[:space:]#]/ { i = 0 } i && $1 == "repository:" { print $2; exit }')"
image="$(helm template ci "$package" --set clusterToken=x --set image.tag=0.0.9 | sed -n 's/^ *image: *"\{0,1\}\([^"]*\)"\{0,1\}$/\1/p')"
[[ -n "$repository" && "$image" == "$repository@$DIGEST" ]] || fail "the package runs '$image', want $repository@$DIGEST"
echo "==> the package runs the released image by its digest"

tar -xzOf "$package" "$name/LICENSE" 2>/dev/null | cmp -s - "$DIR/LICENSE" || fail "the package lacks the repository's LICENSE"
metadata="$(helm show chart "$package")"
grep -qxF '  artifacthub.io/license: Apache-2.0' <<<"$metadata" || fail "the package's Chart.yaml names no artifacthub.io/license"
grep -qF "image: $repository@$DIGEST" <<<"$metadata" || fail "the package's artifacthub.io/images does not name $repository@$DIGEST"
echo "==> the package carries its license, and names it and the released image for a chart catalog"

jq -e '. == {version: "0.1.17", app_version: "0.1.17"}' "$TMP_DIR/out/release.json" >/dev/null \
  || fail "release.json is $(jq -c . "$TMP_DIR/out/release.json"), want the tag in both fields"
[[ "$(jq -c keys "$TMP_DIR/out/release.json")" == "$(jq -c keys <<<"$FIXTURE")" ]] \
  || fail "release.json holds $(jq -c keys "$TMP_DIR/out/release.json"), but Costnative reads $(jq -c keys <<<"$FIXTURE")"
echo "==> release.json names the tag in the fields Costnative reads"

refuse() {
  local out
  if out="$(bash "$RELEASE" "$1" "$2" "$TMP_DIR/refused" 2>&1)"; then fail "'$1' at '$2' must be refused, printed: $out"; fi
  [[ ! -e "$TMP_DIR/refused" ]] || fail "'$1' at '$2' was refused after it wrote $(ls "$TMP_DIR/refused")"
}
for tag in "" 0.1.17 v0.1 v0.1.17-rc.1 v0.1.17.1 latest; do refuse "$tag" "$DIGEST"; done
for digest in "" latest "${DIGEST%c}" "${DIGEST#sha256:}"; do refuse v0.1.17 "$digest"; done
echo "==> a tag or a digest that names no release is refused"
