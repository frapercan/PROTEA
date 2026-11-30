#!/usr/bin/env bash
# The method runtime image of one PROTEA revision (ADR-D70, decision 1).
#
#   bash deploy/method_runtime/build_image.sh <revision> [<record folder>]
#
# Builds apps/method_runtime/Dockerfile with podman from a clean copy of the
# revision's tree (git archive of apps/method_runtime and protea/, never the
# working tree), with the protea-method commit that revision's pyproject.toml pins,
# and tags it protea-method-runtime:<commit>. It then prints the record of the
# build as JSON: the tag, the image's id and digest, the commit and its tree, the
# protea-method commit, the torch build, the host and the time; given a record
# folder, it also writes the record there as method-runtime-<commit>.json.
#
# The image carries the CUDA build of torch the Dockerfile pins (TORCH_VERSION,
# TORCH_CUDA); set TORCH_CUDA in the environment for a node whose driver needs an
# older build. Building it takes several GB of disk. It pushes nothing: a release
# publishes the image through .github/workflows/method-runtime-container.yml.
#
# Exit status: 0 built, 1 the build failed, 2 a call it does not take.
set -euo pipefail

usage() {
    echo "usage: bash deploy/method_runtime/build_image.sh <revision> [<record folder>]" >&2
    exit 2
}

[ $# -ge 1 ] && [ $# -le 2 ] || usage
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
if ! commit=$(git -C "$repo" rev-parse --verify --quiet "$1^{commit}"); then
    echo "build_image.sh: $1 is not a commit of $repo" >&2
    exit 2
fi
records=${2:-}
if [ -n "$records" ] && [ ! -d "$records" ]; then
    echo "build_image.sh: the record folder $records does not exist" >&2
    exit 2
fi
tree=$(git -C "$repo" rev-parse "$commit^{tree}")
pin='s/^protea-method = .*rev = "\([0-9a-f]\{40\}\)".*/\1/p'
method_ref=$(git -C "$repo" show "$commit:pyproject.toml" | sed -n "$pin")
if [ -z "$method_ref" ]; then
    echo "build_image.sh: $commit's pyproject.toml pins no protea-method commit" >&2
    exit 1
fi
tag="protea-method-runtime:$commit"

context=$(mktemp -d "${TMPDIR:-/tmp}/protea-method-runtime-XXXXXX")
trap 'rm -rf "$context"' EXIT
git -C "$repo" archive --format=tar "$commit" apps/method_runtime protea | tar -x -C "$context"

build_args=(--build-arg "PROTEA_REVISION=$commit" --build-arg "PROTEA_METHOD_REF=$method_ref")
if [ -n "${TORCH_CUDA:-}" ]; then
    build_args+=(--build-arg "TORCH_CUDA=$TORCH_CUDA")
fi
podman build --file "$context/apps/method_runtime/Dockerfile" "${build_args[@]}" \
    --tag "$tag" "$context"

image_id=$(podman image inspect --format '{{.Id}}' "$tag")
digest=$(podman image inspect --format '{{.Digest}}' "$tag")
torch_build=$(sed -n 's/^ARG TORCH_VERSION=//p' "$context/apps/method_runtime/Dockerfile")
torch_cuda=${TORCH_CUDA:-$(sed -n 's/^ARG TORCH_CUDA=//p' "$context/apps/method_runtime/Dockerfile")}
record=$(printf '{\n  "built_at": "%s",\n  "digest": "%s",\n  "host": "%s",\n  "image": "%s",\n  "image_id": "%s",\n  "protea_method_ref": "%s",\n  "revision": "%s",\n  "torch": "%s+%s",\n  "tree": "%s"\n}' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$digest" "$(hostname)" "$tag" "$image_id" \
    "$method_ref" "$commit" "$torch_build" "$torch_cuda" "$tree")
if [ -n "$records" ]; then
    printf '%s\n' "$record" >"$records/method-runtime-$commit.json"
fi
printf '%s\n' "$record"
