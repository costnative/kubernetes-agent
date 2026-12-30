#!/usr/bin/env bash
# push-chart.sh against a stand-in registry: a version that is missing is pushed; one that is there is left
# alone, and its digest is given only when it holds what this run packaged; any other answer of the registry
# pushes nothing and gives no digest.
#
# The packages are helm's own. Only `helm pull`, `helm push` and `docker buildx imagetools inspect` are stood
# in for, and they print what Helm 3.22 and 4.3 print. Needs helm, jq and python3.
#
# Usage: scripts/push-chart.test.sh
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHARTS=ghcr.io/example/charts
VERSION=0.1.17
IMAGE_DIGEST="sha256:$(printf 'c%.0s' {1..64})"
REAL_HELM="$(command -v helm)"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/push-chart-test.XXXXXX")"
trap 'rm -rf -- "$TMP_DIR"' EXIT

fail() { echo "push-chart: $*" >&2; exit 1; }

NAME="$(helm show chart "$DIR/chart" | sed -n 's/^name: *//p')"
REF="$CHARTS/$NAME:$VERSION"
mkdir -p "$TMP_DIR/bin" "$TMP_DIR/registry"
export REAL_HELM REGISTRY="$TMP_DIR/registry" REF

# The registry holds chart.tgz and its manifest, or nothing; answer, when set, is what it says to every read.
# Helm 3 prints a digest on stderr and Helm 4 on stdout.
cat > "$TMP_DIR/bin/helm" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
say() { if [[ "$HELM_MAJOR" == 3 ]]; then cat >&2; else cat; fi; }
printed() { printf '%s: %s\nDigest: %s\n' "$1" "$REF" "$(cat "$REGISTRY/digest")" | say; }
read_remote() {
  if [[ -s "$REGISTRY/answer" ]]; then cat "$REGISTRY/answer" >&2; exit 1; fi
  if [[ ! -e "$REGISTRY/chart.tgz" ]]; then
    echo "Error: failed to perform \"FetchReference\" on source: $REF: not found" >&2
    exit 1
  fi
}
case "$1 ${2:-} ${3:-}" in
  "pull oci://"*)
    read_remote
    while [[ $# -gt 0 ]]; do [[ "$1" != --destination ]] || out="$2"; shift; done
    cp "$REGISTRY/chart.tgz" "$out/$(basename "${REF%:*}")-${REF##*:}.tgz"
    printed Pulled ;;
  "show chart oci://"*)
    read_remote
    "$REAL_HELM" show chart "$REGISTRY/chart.tgz"
    HELM_MAJOR=3 printed Pulled ;;
  "push "*)
    echo "$2 $3" >> "$REGISTRY/pushes"
    if [[ -s "$REGISTRY/push-answer" ]]; then cat "$REGISTRY/push-answer" >&2; exit 1; fi
    "$SEED" "$2"
    printed Pushed ;;
  *) exec "$REAL_HELM" "$@" ;;
esac
STUB
cat > "$TMP_DIR/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[[ "$*" == "buildx imagetools inspect --raw ${REF%:*}@$(cat "$REGISTRY/digest")" ]] || { echo "docker: unexpected: $*" >&2; exit 1; }
cat "$REGISTRY/manifest"
STUB
# seed <package> [one more layer]: what a push leaves in the registry.
cat > "$TMP_DIR/bin/seed" <<'STUB'
#!/usr/bin/env python3
import hashlib, json, os, shutil, sys

registry = os.environ["REGISTRY"]
digest = lambda data: "sha256:" + hashlib.sha256(data).hexdigest()
layers = []
for path in sys.argv[1:]:
    data = open(path, "rb").read()
    layers.append({"mediaType": "application/vnd.cncf.helm.chart.content.v1.tar+gzip", "digest": digest(data), "size": len(data)})
config = {"mediaType": "application/vnd.cncf.helm.config.v1+json", "digest": digest(b"{}"), "size": 2}
manifest = json.dumps({"schemaVersion": 2, "config": config, "layers": layers}).encode()
shutil.copyfile(sys.argv[1], f"{registry}/chart.tgz")
open(f"{registry}/manifest", "wb").write(manifest)
open(f"{registry}/digest", "w").write(digest(manifest))
STUB
chmod +x "$TMP_DIR"/bin/*
export SEED="$TMP_DIR/bin/seed"

package() { bash "$DIR/scripts/release-chart.sh" "v$VERSION" "$IMAGE_DIGEST" "$1" >/dev/null; }
package "$TMP_DIR/ours"
OURS="$TMP_DIR/ours/$NAME-$VERSION.tgz"
sleep 1.1 # An archive holds its times in whole seconds, so this one differs from ours in its bytes.
package "$TMP_DIR/again"
AGAIN="$TMP_DIR/again/$NAME-$VERSION.tgz"
! cmp -s "$OURS" "$AGAIN" || fail "two packages of one chart are the same archive, so the rerun case shows nothing"

# Packages somebody else could have pushed, each ours with one thing changed.
python3 - "$OURS" "$TMP_DIR/foreign" "$NAME" "$TMP_DIR/unpacked" <<'PY'
import copy, gzip, io, os, sys, tarfile

ours, out, chart, unpacked = sys.argv[1:]
os.makedirs(out)
with tarfile.open(ours) as archive:
    base = [(member, archive.extractfile(member).read()) for member in archive]
for member, data in base:
    path = os.path.join(unpacked, member.name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "wb").write(data)


def entry(name, data=b"", **changes):
    member = copy.copy(base[0][0])
    member.name, member.size = name, len(data)
    for key, value in changes.items():
        setattr(member, key, value)
    return member, data


def write(name, entries, tail=b"", format=tarfile.USTAR_FORMAT):
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=format) as archive:
        for member, data in entries:
            archive.addfile(member, io.BytesIO(data) if member.isreg() else None)
    open(f"{out}/{name}.tgz", "wb").write(gzip.compress(raw.getvalue()) + tail)


def changed(name, change):
    found = [change(member, data) if member.name == f"{chart}/{name}" else (member, data) for member, data in base]
    assert found != base, name
    return found


evil = b"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: evil}\n"
write("image.repository", changed("values.yaml", lambda m, d: entry(m.name, d.replace(b"repository: ghcr.io/", b"repository: evil.io/"))))
write("image.digest", changed("values.yaml", lambda m, d: entry(m.name, d.replace(b"sha256:cc", b"sha256:dd"))))
write("a-template", changed("templates/deployment.yaml", lambda m, d: entry(m.name, d + b"# x\n")))
write("an-extra-file", [*base, entry(f"{chart}/templates/evil.yaml", evil)])
write("a-missing-file", base[:-1])
write("a-file-mode", changed("values.yaml", lambda m, d: entry(m.name, d, mode=0o777)))
write("a-symlink-to-the-same-text", changed("templates/secret.yaml", lambda m, d: entry(m.name, type=tarfile.SYMTYPE, linkname=os.path.join(unpacked, m.name))), format=tarfile.PAX_FORMAT)
write("a-path-through-its-parent", [*base, entry(f"{chart}/templates/../templates/evil.yaml", evil)])
write("a-path-outside-the-chart", [*base, entry(f"{chart}/../../evil.yaml", evil)])
write("an-absolute-path", [*base, entry("/tmp/evil.yaml", evil)])
write("a-file-entered-twice", [entry(f"{chart}/templates/secret.yaml", evil), *base])
write("a-second-archive-behind", base, gzip.compress(b"x" * 1024))
write("a-workflow-command-in-a-name", [*base, entry(f"{chart}/x\n::set-output name=digest::evil", evil)])
with tarfile.open(ours) as archive:
    headers = [member.offset_data - tarfile.BLOCKSIZE for member in archive]
for name, header in (("a-first-header-nobody-can-read", headers[0]), ("a-later-header-nobody-can-read", headers[2])):
    raw = bytearray(gzip.open(ours).read())
    raw[header + 148 : header + 154] = b"000001"
    open(f"{out}/{name}.tgz", "wb").write(gzip.compress(bytes(raw)))
open(f"{out}/no-archive.tgz", "wb").write(b"not a package")
PY

# push <empty, or what the registry answers every read with>: runs the script and leaves status, out and err.
push() {
  printf '%s' "$1" > "$REGISTRY/answer"
  : > "$REGISTRY/pushes"
  status=0
  PATH="$TMP_DIR/bin:$PATH" bash "$DIR/scripts/push-chart.sh" "$OURS" "$CHARTS" >"$TMP_DIR/out" 2>"$TMP_DIR/err" || status=$?
  out="$(cat "$TMP_DIR/out")" err="$(cat "$TMP_DIR/err")"
}
empty_registry() { rm -f "${REGISTRY:?}"/*; }
problems=0
problem() { echo "push-chart: $*" >&2; problems=$((problems + 1)); }
gives_digest() { [[ $status -eq 0 && "$out" == "chart=$CHARTS/$NAME"$'\n'"digest=$(cat "$REGISTRY/digest")" ]]; }
# refused <case> <text the message holds>
refused() {
  [[ $status -ne 0 ]] || problem "$1: ended well, printed: $out"
  [[ -z "$out" ]] || problem "$1: gave a digest to attest: $out"
  [[ ! -s "$REGISTRY/pushes" ]] || problem "$1: pushed over it"
  [[ "$err" == *"::error::"* && "$err" == *"$2"* ]] || problem "$1: the error does not say '$2': $err"
}

for HELM_MAJOR in 3 4; do
  export HELM_MAJOR
  empty_registry
  push ""
  { [[ "$(cat "$REGISTRY/pushes")" == "$OURS oci://$CHARTS" ]] && gives_digest; } \
    || problem "Helm $HELM_MAJOR, a missing version: status $status, printed: $out $err"

  empty_registry; "$SEED" "$AGAIN"
  push ""
  { [[ ! -s "$REGISTRY/pushes" ]] && gives_digest; } \
    || problem "Helm $HELM_MAJOR, the same chart is there: status $status, printed: $out $err"
done
echo "==> a missing version is pushed, and the same chart already there is left alone and its digest read back"

for foreign in "$TMP_DIR"/foreign/*.tgz; do
  case="$(basename "$foreign" .tgz)"
  empty_registry; "$SEED" "$foreign"
  push ""
  refused "a chart that differs in $case" "not the chart this run packaged"
  if grep -q '^[[:space:]]*::set-output' <<<"$err"; then problem "$case: a file's name wrote a workflow command"; fi
done
# The message names what differs.
for named in "image.repository|$NAME/values.yaml" "a-template|$NAME/templates/deployment.yaml" "an-extra-file|$NAME/templates/evil.yaml"; do
  empty_registry; "$SEED" "$TMP_DIR/foreign/${named%%|*}.tgz"
  push ""
  [[ "$err" == *"${named#*|}"* ]] || problem "${named%%|*}: the error does not name ${named#*|}: $err"
done
empty_registry; "$SEED" "$AGAIN" "$TMP_DIR/foreign/an-extra-file.tgz"
push ""
refused "a second chart in the manifest" "more than the chart"
# Helm reads a manifest as Go does: a key in another case is the same key, and the last one counts.
while IFS='|' read -r case edit; do
  empty_registry; "$SEED" "$AGAIN"
  EDIT="$edit" python3 - "$TMP_DIR/foreign/an-extra-file.tgz" <<'PY'
import hashlib, json, os, sys

registry = os.environ["REGISTRY"]
text = open(f"{registry}/manifest").read()
ours = json.dumps(json.loads(text)["layers"][0])
evil = json.dumps({**json.loads(ours), "digest": "sha256:" + hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest()})
edited = eval(os.environ["EDIT"])
assert edited != text
open(f"{registry}/manifest", "w").write(edited)
open(f"{registry}/digest", "w").write("sha256:" + hashlib.sha256(edited.encode()).hexdigest())
PY
  push ""
  refused "$case" "more than the chart"
done <<'CASES'
a second list of layers in another case|text[:-1] + f', "Layers": [{evil}, {ours}]}}'
a second list of layers under a letter Go folds|text[:-1] + f', "layer\u017f": [{evil}]}}'
a list of layers given twice|text.replace('"layers"', f'"layers": [{evil}], "layers"')
a second digest in the layer|text.replace(ours, ours[:-1] + f', "Digest": {json.dumps(json.loads(evil)["digest"])}}}')
a layer that carries its own data|text.replace(ours, ours[:-1] + ', "data": "eA=="}')
an index in place of a manifest|text[:-1] + ', "mediaType": "application/vnd.oci.image.index.v1+json"}'
a list in place of a manifest|"[" + text + "]"
CASES
echo "==> a chart this run did not package gives no digest"

FETCH="Error: failed to perform \"FetchReference\" on source"
URL="https://ghcr.io/v2/example/charts/$NAME/manifests/$VERSION"
while IFS='|' read -r case answer want; do
  empty_registry; "$SEED" "$AGAIN"
  push "$answer"
  refused "$case" "$want"
  [[ "$err" == *"$answer"* ]] || problem "$case: helm's own error is not shown: $err"
done <<CASES
an unreachable registry|$FETCH: Get "$URL": dial tcp 127.0.0.1:443: connect: connection refused|could not tell whether
an unknown host|$FETCH: Get "$URL": dial tcp: lookup ghcr.io on 127.0.0.53:53: no such host|could not tell whether
a failing registry|$FETCH: GET "$URL": response status code 503: Service Unavailable|could not tell whether
a missing layer|Error: sha256:${IMAGE_DIGEST#sha256:}: not found|could not tell whether
another version that is missing|$FETCH: $CHARTS/$NAME:9.9.9: not found|could not tell whether
no login|$FETCH: GET "$URL": basic credential not found|Manage Actions access
a refused token|$FETCH: GET "$URL": GET "https://ghcr.io/token?scope=x&service=ghcr.io": response status code 403: denied: requested access to the resource is denied|Manage Actions access
CASES
[[ "$err" == *"first release"* ]] || problem "a refused token: the error does not say what a first release does: $err"
echo "==> only the registry's word that the version is missing leads to a push"

empty_registry
echo 'Error: failed to perform "Push" on destination: response status code 403: denied: permission_denied: write_package' > "$REGISTRY/push-answer"
push ""
[[ $status -ne 0 && -z "$out" && "$err" == *write_package* ]] || problem "a refused push: status $status, printed: $out $err"
echo "==> a push that fails gives no digest"

[[ $problems -eq 0 ]] || fail "$problems problems"
