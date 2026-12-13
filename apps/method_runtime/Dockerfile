# syntax=docker/dockerfile:1.7
#
# protea-method-runtime: the method runtime image of one PROTEA revision (ADR-D70).
#
# One image per revision, built from PROTEA's database-free modules: its entry point
# is ``python -m protea.core.method_runtime`` with three verbs.
#
#   describe [--method CODE] [--bundle /bundle]
#       what the runtime declares for a method, and a bundle's identity once verified;
#   build --method CODE --inputs /inputs/manifest.json --out /bundle
#       packages the inputs a manifest lists into a bundle with its MANIFEST.json,
#       its SHA256SUMS and its root sha256 (never fits);
#   predict --bundle /bundle --query_file /app/data/queries.fasta \
#           --output /app/output/predictions.tsv [--method_id UUID]
#       runs a method from its verified bundle and writes the platform form: a TSV
#       and the record of the run beside it.
#
# No verb opens a network connection; bundles and queries are bind mounted. The
# contract is documented once, in docs/source/architecture/method-interface.rst.
#
# A revision's image is built locally with podman by
# ``deploy/method_runtime/build_image.sh <revision>``, which tags it
# ``protea-method-runtime:<revision>`` and records its digest. A release publishes
# the same Dockerfile as ``ghcr.io/frapercan/protea/method-runtime``
# (.github/workflows/method-runtime-container.yml).
#
# The image still carries the earlier FASTA-in, TSV-out CLI of ADR-D15 tier 3,
# ``/app/protea_predict.py`` with the ProtT5 query encoder, which the LAFA
# submission images under apps/lafa_* call by path; route step B4 retires them.

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# System deps:
#  - git: install protea-method via git+https.
#  - ca-certificates: TLS for the install + HuggingFace fetches.
#  - libgomp1: OpenMP runtime required by LightGBM at import time
#    (python:3.12-slim does not ship it; without it lightgbm fails
#    with "libgomp.so.1: cannot open shared object file").
RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates libgomp1 \
    && rm -rf /var/lib/apt/lists/*

# The CUDA build of torch, pinned: the version poetry.lock pins for PROTEA
# (tests/test_method_runtime_image.py holds the two together) and the CUDA build
# the node with the card runs (deploy/dev/install-cuda-torch.sh). The wheel carries
# the CUDA runtime; the node's driver reaches the container through its device
# (``podman run --device nvidia.com/gpu=all``). A node with an older driver passes
# an older TORCH_CUDA.
ARG TORCH_VERSION=2.12.0
ARG TORCH_CUDA=cu130
RUN pip install --timeout 120 --retries 10 \
    --index-url "https://download.pytorch.org/whl/${TORCH_CUDA}" \
    --extra-index-url https://pypi.org/simple \
    "torch==${TORCH_VERSION}+${TORCH_CUDA}"

# protea-method pulls numpy, pandas, lightgbm, faiss-cpu and protea-contracts, and
# carries the segment encoder's search and transfer (its knn_search and pipeline); its
# t5 extra adds protea-backends, whose plugins (ESM, the T5 family, Ankh) embed a
# sequence a supervised head's bundle does not hold, with the padded pass the bank was
# computed with (at a protea-backends commit that has it), from a model cache the caller
# mounts (HF_HOME), since no verb opens a network connection. The rest covers the ProtT5
# query encoder and the parquet bundle reader of the earlier CLI, and scipy the count
# map's reading and a regime calibration's maps (it reaches the image through LightGBM
# too, named here because the verbs' closure needs it), at 1.12 or later: the maps'
# module fits by scipy.optimize.isotonic_regression, which 1.12 added, and the image
# imports it. build_image.sh passes the commit the revision's pyproject.toml pins.
# LightGBM is pinned to the version poetry.lock pins
# for PROTEA (tests/test_method_runtime_image.py holds the two together): the
# own-annotation ranker's booster is fitted on the platform and read here, by one LightGBM.
ARG PROTEA_METHOD_REF=main
ARG LIGHTGBM_VERSION=4.6.0
RUN pip install \
    "protea-method[t5] @ git+https://github.com/frapercan/protea-method.git@${PROTEA_METHOD_REF}" \
    "lightgbm==${LIGHTGBM_VERSION}" \
    "pyarrow>=14" \
    "scipy>=1.12" \
    "transformers>=4.40,<4.50" \
    "sentencepiece>=0.2.1,<0.3"

WORKDIR /app
COPY apps/method_runtime/protea_predict.py /app/protea_predict.py
COPY apps/method_runtime/prott5_encoder.py /app/prott5_encoder.py
COPY apps/method_runtime/self_prior.py /app/self_prior.py
COPY apps/method_runtime/universal_scorer.py /app/universal_scorer.py
COPY apps/method_runtime/__init__.py /app/__init__.py

# The import closure of the entry point inside protea/, and nothing else: no module
# that needs a database. tests/test_method_runtime_image.py fails when these lines
# and the closure disagree. The runtime's own modules are copied one by one too, so a
# predict path no declared method reaches yet stays out of the image: the co-annotation's,
# until the stage driver picks its join and shrinkage and its image-run code is declared.
# Outside protea/ the closure needs pyarrow, installed above, for the bundles' parquet
# files, numpy and scipy for the count map's reading and a regime calibration's maps,
# LightGBM for the own-annotation ranker, and torch for the supervised heads, which embed
# a sequence their bundle does not hold through the embedding bank's builder and the
# protea-backends plugin the bundle names.
COPY protea/__init__.py /app/protea/__init__.py
COPY protea/core/__init__.py /app/protea/core/__init__.py
COPY protea/core/_artifact_identity.py /app/protea/core/_artifact_identity.py
COPY protea/core/_binding_rule.py /app/protea/core/_binding_rule.py
COPY protea/core/calibration/__init__.py /app/protea/core/calibration/__init__.py
COPY protea/core/calibration/calibration_stratum.py /app/protea/core/calibration/calibration_stratum.py
COPY protea/core/calibration/isotonic.py /app/protea/core/calibration/isotonic.py
COPY protea/core/calibration/merging.py /app/protea/core/calibration/merging.py
COPY protea/core/calibration/nested.py /app/protea/core/calibration/nested.py
COPY protea/core/calibration/regime.py /app/protea/core/calibration/regime.py
COPY protea/core/calibration/venn_abers.py /app/protea/core/calibration/venn_abers.py
COPY protea/core/code_revision.py /app/protea/core/code_revision.py
COPY protea/core/count_map/__init__.py /app/protea/core/count_map/__init__.py
COPY protea/core/count_map/reading.py /app/protea/core/count_map/reading.py
COPY protea/core/domain/__init__.py /app/protea/core/domain/__init__.py
COPY protea/core/domain/aspect.py /app/protea/core/domain/aspect.py
COPY protea/core/domain/category.py /app/protea/core/domain/category.py
COPY protea/core/domain/cell.py /app/protea/core/domain/cell.py
COPY protea/core/earlier_names.py /app/protea/core/earlier_names.py
COPY protea/core/embedding_bank/__init__.py /app/protea/core/embedding_bank/__init__.py
COPY protea/core/embedding_bank/build.py /app/protea/core/embedding_bank/build.py
COPY protea/core/embedding_identity.py /app/protea/core/embedding_identity.py
COPY protea/core/embedding_space/__init__.py /app/protea/core/embedding_space/__init__.py
COPY protea/core/embedding_space/statistics.py /app/protea/core/embedding_space/statistics.py
COPY protea/core/embedding_space/transforms.py /app/protea/core/embedding_space/transforms.py
COPY protea/core/file_stage.py /app/protea/core/file_stage.py
COPY protea/core/heads/__init__.py /app/protea/core/heads/__init__.py
COPY protea/core/heads/apply.py /app/protea/core/heads/apply.py
COPY protea/core/heads/definitions.py /app/protea/core/heads/definitions.py
COPY protea/core/heads/files.py /app/protea/core/heads/files.py
COPY protea/core/heads/networks.py /app/protea/core/heads/networks.py
COPY protea/core/hierarchy_restoration.py /app/protea/core/hierarchy_restoration.py
COPY protea/core/homology/__init__.py /app/protea/core/homology/__init__.py
COPY protea/core/homology/transfer.py /app/protea/core/homology/transfer.py
COPY protea/core/marks.py /app/protea/core/marks.py
COPY protea/core/method_runtime/__init__.py /app/protea/core/method_runtime/__init__.py
COPY protea/core/method_runtime/__main__.py /app/protea/core/method_runtime/__main__.py
COPY protea/core/method_runtime/bundle.py /app/protea/core/method_runtime/bundle.py
COPY protea/core/method_runtime/contract.py /app/protea/core/method_runtime/contract.py
COPY protea/core/method_runtime/count_map.py /app/protea/core/method_runtime/count_map.py
COPY protea/core/method_runtime/homology_transfer.py /app/protea/core/method_runtime/homology_transfer.py
COPY protea/core/method_runtime/methods.py /app/protea/core/method_runtime/methods.py
COPY protea/core/method_runtime/own_annotation_ranker.py /app/protea/core/method_runtime/own_annotation_ranker.py
COPY protea/core/method_runtime/own_annotations.py /app/protea/core/method_runtime/own_annotations.py
COPY protea/core/method_runtime/parity.py /app/protea/core/method_runtime/parity.py
COPY protea/core/method_runtime/regime_calibration.py /app/protea/core/method_runtime/regime_calibration.py
COPY protea/core/method_runtime/segment_encoder.py /app/protea/core/method_runtime/segment_encoder.py
COPY protea/core/method_runtime/supervised_head.py /app/protea/core/method_runtime/supervised_head.py
COPY protea/core/method_runtime/term_frequency.py /app/protea/core/method_runtime/term_frequency.py
COPY protea/core/method_runtime/verbs.py /app/protea/core/method_runtime/verbs.py
COPY protea/core/method_runtime/world_model.py /app/protea/core/method_runtime/world_model.py
COPY protea/core/model_licences.py /app/protea/core/model_licences.py
COPY protea/core/own_annotation_ranker/__init__.py /app/protea/core/own_annotation_ranker/__init__.py
COPY protea/core/own_annotation_ranker/apply.py /app/protea/core/own_annotation_ranker/apply.py
COPY protea/core/plugins.py /app/protea/core/plugins.py
COPY protea/core/row_alignment.py /app/protea/core/row_alignment.py
COPY protea/core/strata.py /app/protea/core/strata.py
COPY protea/core/term_codes/__init__.py /app/protea/core/term_codes/__init__.py
COPY protea/core/term_codes/codes.py /app/protea/core/term_codes/codes.py
COPY protea/core/term_codes/whitening.py /app/protea/core/term_codes/whitening.py
COPY protea/core/world_model/__init__.py /app/protea/core/world_model/__init__.py
COPY protea/core/world_model/application.py /app/protea/core/world_model/application.py
COPY protea/core/world_model/apply.py /app/protea/core/world_model/apply.py
COPY protea/core/world_model/codecs.py /app/protea/core/world_model/codecs.py
COPY protea/core/world_model/cut_inputs.py /app/protea/core/world_model/cut_inputs.py
COPY protea/core/world_model/definitions.py /app/protea/core/world_model/definitions.py
COPY protea/core/world_model/examples/__init__.py /app/protea/core/world_model/examples/__init__.py
COPY protea/core/world_model/examples/batches.py /app/protea/core/world_model/examples/batches.py
COPY protea/core/world_model/examples/graph.py /app/protea/core/world_model/examples/graph.py
COPY protea/core/world_model/examples/masks.py /app/protea/core/world_model/examples/masks.py
COPY protea/core/world_model/examples/state_tables.py /app/protea/core/world_model/examples/state_tables.py
COPY protea/core/world_model/examples/twins.py /app/protea/core/world_model/examples/twins.py
COPY protea/core/world_model/files.py /app/protea/core/world_model/files.py
COPY protea/core/world_model/fusion.py /app/protea/core/world_model/fusion.py
COPY protea/core/world_model/losses.py /app/protea/core/world_model/losses.py
COPY protea/core/world_model/neighbours.py /app/protea/core/world_model/neighbours.py
COPY protea/core/world_model/network.py /app/protea/core/world_model/network.py
COPY protea/core/world_model/sequence_head.py /app/protea/core/world_model/sequence_head.py

# The image holds no .git, so it declares the revision it was built from: what
# protea.core.code_revision reports and every record of the verbs carries.
ARG PROTEA_REVISION=
ENV PYTHONPATH=/app \
    PROTEA_CODE_REVISION=${PROTEA_REVISION}

# Image-level metadata: callers introspect ``LABEL`` keys via
# ``docker inspect`` when assembling a LAFA submission manifest.
LABEL org.opencontainers.image.title="protea-method-runtime" \
      org.opencontainers.image.description="The method runtime of one PROTEA revision: describe, build and predict over bundles registered by sha256." \
      org.opencontainers.image.source="https://github.com/frapercan/PROTEA" \
      org.opencontainers.image.revision="${PROTEA_REVISION}" \
      org.opencontainers.image.licenses="Unlicense"

# Drop privileges. /bundle and /hf-cache are bind-mount points the
# caller provides.
RUN useradd --create-home --uid 1000 protea
USER protea

ENTRYPOINT ["python", "-m", "protea.core.method_runtime"]
