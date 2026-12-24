# syntax=docker/dockerfile:1.7
#
# protea-sparse-knn: LAFA submission over learned sparse codes.
#
# Ankh-base embeddings projected through a learned sparse encoder, then
# nearest-neighbour GO transfer against a frozen reference bank. One
# backbone, one retrieval pass, all three aspects.
#
# Layered on ``protea-method-runtime`` (ADR-D15) for torch and
# transformers. It adds:
#
#   * sparse_driver.py:    embed, project, retrieve, transfer, propagate,
#   * protea-backends:     the backend that produced the bank, so the
#                          queries are tokenised the same way,
#   * scipy:               the sparse product used for retrieval,
#   * lafa_entrypoint.sh:  the bind-mount layout from the LAFA guide.
#
# Run example (matches the LAFA evaluator harness)::
#
#     docker run --rm \
#         -v /path/to/bundle:/bundle:ro \
#         -v $PWD/data:/app/data:ro \
#         -v $PWD/out:/app/output:rw \
#         ghcr.io/frapercan/protea/sparse-knn:latest \
#         --query_file /app/data/test_sequences.fasta \
#         --graph /app/data/go-basic.obo \
#         --output_file /app/output/predictions.tsv
#
# The backbone's weights are NOT in the image: Ankh is licensed CC BY-NC-SA 4.0,
# which is not ours to redistribute under this image's licence. The first run
# fetches Ankh base from its official repository into /hf-cache, at a pinned
# commit, and every run checks each file against its pinned sha256
# (backbone.py); mount a cache there to keep the files between runs. Paths are
# arguments, as the LAFA container guide asks, and its argument names are
# accepted.

ARG METHOD_RUNTIME_REF=latest
FROM ghcr.io/frapercan/protea/method-runtime:${METHOD_RUNTIME_REF} AS runtime

USER root

# Bind-mount points expected by the LAFA evaluator.
RUN mkdir -p /input /output /bundle /hf-cache \
    && chown -R protea:protea /input /output /bundle /hf-cache

# protea-backends is the producer of the frozen bank. Pinning the
# resolved commit rather than a branch keeps the image reproducible and
# matches the internal-dependency rule; a branch pin would make that
# branch the delivery channel.
ARG PROTEA_BACKENDS_REF
RUN test -n "${PROTEA_BACKENDS_REF}" \
    || (echo "PROTEA_BACKENDS_REF build arg is required" >&2 && exit 2)

# Pin torch to a CUDA build the evaluator's driver can actually load. The base
# image installs `torch>=2.0` from the default index, which resolves to the
# newest CUDA available on the day it was built; that currently means CUDA 13.0,
# which needs an NVIDIA driver of 580 or later. Clusters routinely run older
# drivers, and the failure is at load time on their machine rather than at build
# time on ours. CUDA 12.1 loads on driver 525 and later, which covers everything
# from 2022 onward, and this method has no CUDA-specific code to lose by it.
ARG TORCH_VERSION=2.5.1
ARG TORCH_CUDA=cu121
# The wheel is around 2.5 GB, so the default socket timeout is not generous
# enough to be reliable on a domestic link.
RUN pip install --no-cache-dir --timeout 120 --retries 10 \
    --index-url "https://download.pytorch.org/whl/${TORCH_CUDA}" \
    --extra-index-url https://pypi.org/simple \
    "torch==${TORCH_VERSION}+${TORCH_CUDA}"

RUN pip install --no-cache-dir \
    "protea-backends @ git+https://github.com/frapercan/protea-backends@${PROTEA_BACKENDS_REF}" \
    "scipy>=1.11"

WORKDIR /app
RUN mkdir -p /app/apps/lafa_sparse_knn
COPY apps/lafa_sparse_knn/__init__.py /app/apps/lafa_sparse_knn/__init__.py
COPY apps/lafa_sparse_knn/sparse_driver.py /app/apps/lafa_sparse_knn/sparse_driver.py
COPY apps/lafa_sparse_knn/backbone.py /app/apps/lafa_sparse_knn/backbone.py
COPY apps/lafa_sparse_knn/NOTICE /app/NOTICE
COPY apps/lafa_sparse_knn/lafa_entrypoint.sh /app/lafa_entrypoint.sh
RUN touch /app/apps/__init__.py \
    && chmod 0755 /app/lafa_entrypoint.sh \
    && chown -R protea:protea /app/apps /app/lafa_entrypoint.sh

# The base image sets created, revision and version for itself, and they are
# inherited unless overridden. Left alone the registry page advertises the base
# image's build date and commit as if they were this image's, which is worse
# than saying nothing. They are passed in at build time instead.
ARG IMAGE_VERSION=dev
ARG IMAGE_REVISION=unknown
ARG IMAGE_CREATED=unknown

LABEL org.opencontainers.image.title="protea-sparse-knn" \
      org.opencontainers.image.description="Protein function prediction by nearest-neighbour GO transfer in the space of a learned sparse encoder. Ankh-base embeddings projected to a 2048-dimensional dictionary, top 128 components kept, matched against a frozen bank of 575,503 proteins. One retrieval pass covers all three GO aspects. Frozen at the GOA release of 2025-09-04." \
      org.opencontainers.image.source="https://github.com/frapercan/PROTEA" \
      org.opencontainers.image.url="https://github.com/frapercan/PROTEA/tree/develop/apps/lafa_sparse_knn" \
      org.opencontainers.image.documentation="https://huggingface.co/XaxiPiruli/protea-sparse-knn" \
      org.opencontainers.image.authors="Francisco Miguel Perez Canales (ORCID 0009-0008-6422-2303)" \
      org.opencontainers.image.vendor="PROTEA" \
      org.opencontainers.image.licenses="Unlicense" \
      org.opencontainers.image.version="${IMAGE_VERSION}" \
      org.opencontainers.image.revision="${IMAGE_REVISION}" \
      org.opencontainers.image.created="${IMAGE_CREATED}" \
      org.opencontainers.image.base.name="ghcr.io/frapercan/protea/method-runtime:latest" \
      net.functionbench.lafa.method="protea-sparse-knn" \
      net.functionbench.lafa.cutoff="2025-09-04" \
      net.functionbench.lafa.backbone="ElnaggarLab/ankh-base" \
      io.github.frapercan.protea.backbone="ElnaggarLab/ankh-base@d99cb6b966530dfc2ae96bc69d9255c2a07308b0" \
      io.github.frapercan.protea.backbone.licenses="CC-BY-NC-SA-4.0" \
      io.github.frapercan.protea.backbone.attribution="Ankh base, ElnaggarLab (Elnaggar et al., arXiv:2301.06568), CC BY-NC-SA 4.0; fetched at run time, not shipped; predictions derived from it are for non-commercial research. See /app/NOTICE."

# HF_HOME is the variable transformers actually reads; setting only HF_CACHE
# leaves the mount ignored and the backbone re-downloaded on every run, which is
# slow with a network and fatal without one. HF_CACHE is kept because the
# entrypoint and the sibling containers use it.
#
# HF_HUB_OFFLINE stops transformers contacting the hub at all. The backend loads
# the backbone from the folder backbone.py returns, every file of which it has
# checked against its pinned sha256, so the hub has nothing to supply. The one
# outbound request the container makes is backbone.py fetching an absent file
# from the official repository at the pinned commit; with a seeded cache mounted
# at /hf-cache it makes none.
ENV HF_HOME=/hf-cache \
    HF_HUB_CACHE=/hf-cache/hub \
    HF_HUB_OFFLINE=1 \
    HF_CACHE=/hf-cache \
    PROTEA_SPARSE_BUNDLE=/bundle \
    PROTEA_SPARSE_QUERY=/input/queries.fasta \
    PROTEA_SPARSE_OBO=/input/go-basic.obo \
    PROTEA_SPARSE_OUTPUT=/output/predictions.tsv \
    PYTHONPATH=/app

USER protea
ENTRYPOINT ["/app/lafa_entrypoint.sh"]
