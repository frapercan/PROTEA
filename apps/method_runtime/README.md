# protea-method-runtime

The method runtime image of one PROTEA revision (ADR-D70): a method fitted on the
platform is applied from this image, reading a bundle the platform built and
registered by sha256. The contract is documented once, in
`docs/source/architecture/method-interface.rst`; this file says how to build and
run the image.

## The three verbs

The entry point is `python -m protea.core.method_runtime`, built from PROTEA's
database-free modules (the Dockerfile copies exactly their import closure, which
`tests/test_method_runtime_image.py` checks). No verb opens a network connection.

```
describe [--method CODE] [--bundle /bundle]
build    --method CODE --inputs /inputs/manifest.json --out /bundle
predict  --bundle /bundle --query_file /app/data/queries.fasta \
         --output /app/output/predictions.tsv [--method_id UUID]
```

- `describe`: the codes this revision declares, a method's document, and a
  bundle's root sha256, instance and files once the bundle is verified.
- `build`: packages the inputs a manifest lists into a bundle with its
  `MANIFEST.json`, `SHA256SUMS` and root sha256. It never fits. The platform's
  `build_method_bundle` runs the same function and stores the bundle in its
  compartment.
- `predict`: verifies the bundle, runs the method's predict path on the queries and
  writes the TSV (`protein`, `go_id`, `aspect`, `score`) and the record of the run
  beside it (`predictions.json`). This revision declares the native arms of rungs 0,
  1, 2a and 2b, the count maps of rung 12a and the segment encoder's nearest donor of
  rung 12b, each with a predict path over the apply its native operation calls; the
  platform runs them with `run_method`.

Exit status: 0 done, 1 refused (the reason on standard error), 2 a call the command
line does not take.

## Building the image of a revision

```bash
bash deploy/method_runtime/build_image.sh <revision> [<record folder>]
```

Podman over this Dockerfile, from a clean copy of the revision's tree, with the
`protea-method` commit the revision pins and the CUDA build of torch the Dockerfile
pins (`TORCH_VERSION`, `TORCH_CUDA`; set `TORCH_CUDA` for a node whose driver needs
an older build). The image is tagged `protea-method-runtime:<commit>` and declares
its revision (`PROTEA_CODE_REVISION`, the `org.opencontainers.image.revision`
label). The script prints the build's record (tag, image id and digest, commit and
tree, `protea-method` commit, torch build, host, time) and writes it to the record
folder when one is given. It pushes nothing.

| Build arg | Default | Notes |
|-----------|---------|-------|
| `PROTEA_REVISION` | empty | The revision the image declares; `build_image.sh` and the release workflow pass it. |
| `PROTEA_METHOD_REF` | `main` | The `protea-method` commit; `build_image.sh` passes the one the revision pins. |
| `TORCH_VERSION` | `2.12.0` | The torch `poetry.lock` pins. |
| `TORCH_CUDA` | `cu130` | The CUDA build of torch; an older one for an older driver. |

## Running it

```bash
podman run --rm --network none \
    -v /path/to/bundle:/bundle:ro \
    -v $PWD/queries.fasta:/app/data/queries.fasta:ro \
    -v $PWD/out:/app/output \
    protea-method-runtime:<commit> \
        predict --bundle /bundle --query_file /app/data/queries.fasta \
                --output /app/output/predictions.tsv
```

A method that runs on the card adds the node's device
(`--device nvidia.com/gpu=all`).

## Publication

A release publishes this Dockerfile as `ghcr.io/frapercan/protea/method-runtime`
through `.github/workflows/method-runtime-container.yml`, declaring the release's
revision. There is no second image name.

## The earlier CLI

The image still carries the FASTA-in, TSV-out CLI of ADR-D15 tier 3,
`/app/protea_predict.py` with the ProtT5 query encoder (`prott5_encoder.py`),
`self_prior.py` and `universal_scorer.py`, over the earlier frozen bundle layout
(`manifest.json`, `reference_embeddings.parquet`, `reference_annotations.parquet`,
`go_term_metadata.parquet`, optional `pca_state.npz`, `anc2vec.npz` and
`reranker/`). The LAFA submission images under `apps/lafa_*` call it by path; it is
no longer the entry point, and route step B4 retires it with them. To run it by
hand:

```bash
podman run --rm --entrypoint python \
    -v /path/to/frozen-bundle:/bundle:ro \
    -v $PWD/queries.fasta:/queries.fasta:ro \
    -v $PWD/out:/out \
    protea-method-runtime:<commit> /app/protea_predict.py \
        --query_file /queries.fasta --frozen_data_dir /bundle --output /out/predictions.tsv
```
