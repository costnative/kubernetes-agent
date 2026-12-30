#!/usr/bin/env bash
# Package the chart for one release: its version and appVersion are the tag, and it pins the image that
# tag built by digest, so what a released chart runs cannot change when an image tag is pushed again.
# The package carries the repository's license, which Apache-2.0 asks of every copy, and names the image
# for a chart catalog's security scan.
# Writes <dir>/<chart>-<version>.tgz and <dir>/release.json, the file Costnative reads as the newest
# agent and the version its Argo CD and Flux manifests pin. The checkout stays as it is.
#
# Usage: scripts/release-chart.sh <vX.Y.Z> <sha256:digest of the image> <dir>   Needs helm and jq.
set -euo pipefail

[[ $# -eq 3 ]] || { echo "usage: $0 <vX.Y.Z> <sha256:digest> <dir>" >&2; exit 2; }
# Costnative takes a version only as three numbers and reads any other as no release at all.
[[ "$1" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "release-chart: '$1' is no release tag (vX.Y.Z)" >&2; exit 1; }
[[ "$2" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "release-chart: '$2' is no image digest" >&2; exit 1; }
version="${1#v}"
digest="$2"
out="$3"
chart="$(cd "$(dirname "${BASH_SOURCE[0]}")/../chart" && pwd)"

stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT
cp -Rp "$chart" "$stage/chart"
awk -v digest="$digest" '
  /^image:/ { in_image = 1; print; next }
  /^[^[:space:]#]/ { in_image = 0 }
  in_image && /^  digest:/ { print "  digest: \"" digest "\""; written++; next }
  { print }
  END { exit written != 1 }
' "$chart/values.yaml" > "$stage/chart/values.yaml" || { echo "release-chart: values.yaml has no single image.digest to write" >&2; exit 1; }

cp "$chart/../LICENSE" "$stage/chart/LICENSE"
repository="$(awk '/^image:/ { i = 1; next } /^[^[:space:]#]/ { i = 0 } i && $1 == "repository:" { print $2; exit }' "$chart/values.yaml")"
[[ -n "$repository" ]] || { echo "release-chart: values.yaml has no image.repository to name" >&2; exit 1; }
awk -v image="$repository@$digest" '
  { print }
  /^annotations:$/ {
    print "  artifacthub.io/images: |"
    print "    - name: kubernetes-agent"
    print "      image: " image
    print "      platforms:"
    print "        - linux/amd64"
    print "        - linux/arm64"
    written++
  }
  END { exit written != 1 }
' "$chart/Chart.yaml" > "$stage/chart/Chart.yaml" || { echo "release-chart: Chart.yaml has no single annotations block to write" >&2; exit 1; }

mkdir -p "$out"
helm package "$stage/chart" --version "$version" --app-version "$version" --destination "$out"
jq -n --arg version "$version" '{version: $version, app_version: $version}' > "$out/release.json"
