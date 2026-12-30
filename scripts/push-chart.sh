#!/usr/bin/env bash
# Push the packaged chart, or take the one already in the registry under its version when that is the same
# chart, and print the two lines the attestation needs: chart=<name in the registry> and digest=<sha256>.
# Everything else goes to stderr, and any failure prints neither line, so nothing is attested after it.
#
# A version the registry holds is never pushed again, because somebody can have installed it: a rerun finds
# there what its first attempt pushed. Somebody else could have pushed it too, and an attestation would then
# vouch for a chart this run never built, so it counts only when it holds what this run packaged.
#
# Usage: scripts/push-chart.sh <chart>-<X.Y.Z>.tgz <registry/path>
# Needs helm, docker with buildx and python3, and both helm and docker logged in to the registry.
set -euo pipefail

[[ $# -eq 2 ]] || { echo "usage: $0 <chart>-<X.Y.Z>.tgz <registry/path>" >&2; exit 2; }
package="$1"
charts="$2"
metadata="$(helm show chart "$package")"
name="$(sed -n 's/^name: *//p' <<<"$metadata")"
version="$(sed -n 's/^version: *//p' <<<"$metadata")"
chart="$charts/$name"

tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
stop() { echo "::error::$*" >&2; exit 1; }

# Helm ends with 1 whatever went wrong, so its text alone tells a version that is missing, which may be
# pushed, from a registry that could not be asked, where a push could replace a released version.
mkdir "$tmp/pushed"
if helm pull "oci://$chart" --version "$version" --destination "$tmp/pushed" >"$tmp/helm.log" 2>&1; then
  cat "$tmp/helm.log" >&2
  pushed=true
else
  cat "$tmp/helm.log" >&2
  answer="$(cat "$tmp/helm.log")"
  case "$answer" in
    *"$chart:$version: not found") pushed=false ;;
    *denied* | *unauthorized* | *"credential not found"*)
      stop "The registry refuses to let this run read $chart, so it cannot tell whether $version is already there, and nothing was pushed." \
        "If the package exists, give this repository the Write role in it: Organization -> Packages -> charts/$name -> Package settings -> Manage Actions access." \
        "If this is the first release and the package does not exist yet, create it once by hand from a checkout: 'helm package chart --version 0.0.0', then 'helm push $name-0.0.0.tgz oci://$charts' with a token that may write packages, and give this repository the Write role as above." \
        "Then rerun the failed jobs." ;;
    *) stop "helm could not tell whether $chart:$version is already in the registry, so nothing was pushed. Rerun the failed jobs once the registry answers." ;;
  esac
fi

if [[ "$pushed" == false ]]; then
  helm push "$package" "oci://$charts" 2>&1 | tee "$tmp/helm.log" >&2
fi
# Helm 3 prints the digest on stderr and Helm 4 on stdout.
digest="$(sed -n 's/^Digest: *//p' "$tmp/helm.log")"
[[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || stop "helm printed no single digest for $chart:$version, so it cannot be attested."

if [[ "$pushed" == true ]]; then
  echo "$chart:$version is already pushed, so it is compared with the chart this run packaged" >&2
  docker buildx imagetools inspect --raw "$chart@$digest" > "$tmp/manifest"
  # Two packages of one chart are the same archive but for the time in each file's header and the header's
  # checksum. Every other byte is compared as it is: unpacked folders would hide a link, a file mode, a file
  # entered twice or a path with .. in it, which helm and tar do not read alike. The files are then listed, because
  # the checksum left out is what a reader stops at when it is wrong.
  #
  # Which chart helm pulls from a manifest that names several differs by its version and from one pull to the
  # next, so the manifest has to name this one alone. Helm reads it as Go does, where a key in another case is
  # the same key and the last one counts, so a key that Go could take for another is refused, and so is every
  # key helm does not write.
  python3 - "$package" "$tmp/pushed/$name-$version.tgz" "$tmp/manifest" "$digest" <<'PY' ||
import gzip, hashlib, io, json, sys, tarfile

ours_path, theirs_path, manifest_path, digest = sys.argv[1:]
LARGEST = 64 << 20
TIME_AND_CHECKSUM = range(136, 156)
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
MANIFEST_KEYS = {"schemaVersion", "mediaType", "config", "layers", "annotations"}
LAYER_KEYS = {"mediaType", "digest", "size", "annotations"}


def unzip(data):
    with gzip.open(io.BytesIO(data)) as archive:
        return archive.read(LARGEST)


def files(data):
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        return [
            (m.name, m.type, m.mode, m.linkname, hashlib.sha256(archive.extractfile(m).read() if m.isreg() else b"").digest())
            for m in archive
        ]


def without_times(data, headers):
    data = bytearray(data)
    for header in headers:
        for at in TIME_AND_CHECKSUM:
            if header + at < len(data):
                data[header + at] = 0
    return data


def distinct(pairs):
    if len({key.casefold() for key, _ in pairs}) != len(pairs):
        raise ValueError("a key stands in it twice")
    return dict(pairs)


def names_only(manifest, chart):
    try:
        document = json.loads(manifest.decode(), object_pairs_hook=distinct)
    except ValueError:
        return False
    if not isinstance(document, dict) or not document.keys() <= MANIFEST_KEYS or document.get("mediaType", MANIFEST) != MANIFEST:
        return False
    layers = document.get("layers")
    return (
        isinstance(layers, list)
        and len(layers) == 1
        and isinstance(layers[0], dict)
        and layers[0].keys() <= LAYER_KEYS
        and layers[0].get("digest") == chart
    )


ours = unzip(open(ours_path, "rb").read())
pulled = open(theirs_path, "rb").read()
with tarfile.open(fileobj=io.BytesIO(ours), mode="r:") as archive:
    headers = [member.offset_data - tarfile.BLOCKSIZE for member in archive]
try:
    theirs = unzip(pulled)
except (OSError, EOFError) as error:
    sys.exit(f"- it is no gzip archive: {error!r}")
try:
    packaged, found = files(ours), files(theirs)
except (tarfile.TarError, ValueError) as error:
    sys.exit(f"- it is no tar archive: {error!r}")
if without_times(ours, headers) != without_times(theirs, headers) or packaged != found:
    differing = sorted({entry[0] for entry in set(packaged) ^ set(found)})
    # A name is somebody else's text, so it is printed escaped and never starts a line.
    for name in differing[:20]:
        print(f"- differs: {name!a}", file=sys.stderr)
    sys.exit(f"- {len(differing)} files differ" if differing else "- its files are the same, but the archive holds them another way")

manifest = open(manifest_path, "rb").read()
if "sha256:" + hashlib.sha256(manifest).hexdigest() != digest or not names_only(manifest, "sha256:" + hashlib.sha256(pulled).hexdigest()):
    sys.exit(f"- its manifest names more than the chart, or another one: {manifest[:2000]!a}")
PY
    stop "$chart:$version is already in the registry and is not the chart this run packaged, so it gets no attestation and no release." \
      "A rerun of the whole workflow ends here, because it builds the image again and the chart then pins another digest, where 'gh run rerun <run-id> --failed' keeps the first one." \
      "If this was no such rerun, find out who pushed the chart. Either way, release the next patch version."
fi

echo "chart=$chart"
echo "digest=$digest"
