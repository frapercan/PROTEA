"""Compute protein language model embeddings of sequences under an embedding configuration.

A coordinator, serialised: it waits through ``RetryLaterError`` while the card is busy (see
*The card is one resource* in :doc:`/architecture/operations`).

| **How to invoke this:** see *Compute sequence embeddings* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``EmbeddingConfig``, ``SequenceEmbedding`` (see *Embeddings* in :doc:`/architecture/data_model`).
| **Lifecycle pattern:** parent-child coordinator with deferred completion (see :doc:`/architecture/job_lifecycle`).

Coordinator operation: determines which sequences need embeddings and fans
out ``ComputeEmbeddingsBatchOperation`` messages to ``protea.embeddings.batch``.
Does **not** run GPU inference directly; returns ``OperationResult(deferred=True)``
immediately after publishing batch messages.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` that defines model, layers, pooling.
   * - ``accessions``
     - ``null``
     - List of UniProt accessions to embed; ``null`` = embed all proteins.
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet`` (alternative to ``accessions``).
   * - ``sequences_per_job``
     - ``64``
     - Sequences per batch message. Tune to GPU memory.
   * - ``device``
     - ``"cuda"``
     - Device for batch workers (``"cuda"`` or ``"cpu"``).
   * - ``skip_existing``
     - ``true``
     - Skip sequences that already have an embedding for this config.
   * - ``batch_size``
     - ``1``
     - Model forward-pass batch size inside each batch worker. Default of
       ``1`` is deliberate: the largest supported backend
       (``prot_t5_xl_uniref50`` at ``max_length=2048``) OOMs on a 12 GB
       GPU with anything higher. Callers running smaller models on roomier
       GPUs can raise this explicitly.

.. rubric:: Execution flow

.. code-block:: text

   1. resolve embedding config; raise RetryLaterError(delay=60s) if another
      embedding job is RUNNING (GPU exclusive lock)
   2. resolve sequence IDs from accessions or query_set_id
   3. if skip_existing: filter out sequence IDs that already have embeddings
   4. partition sequence IDs into batches of sequences_per_job
   5. publish N ComputeEmbeddingsBatch messages to protea.embeddings.batch
   6. publish N StoreEmbeddings slots to protea.embeddings.write
   7. update Job.progress_total = N
   8. return OperationResult(deferred=True, result={"batches": N})
"""

from __future__ import annotations

import time
import uuid
from typing import Annotated, Any
from uuid import UUID

from pydantic import BeforeValidator, Field, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.operations._batch_skip_existing import (
    close_fully_stored_batch,
    sequences_still_missing,
)
from protea.core.operations._card_guard import refuse_if_card_busy
from protea.core.operations._compute_embeddings_backends import (
    ChunkEmbedding,
    _aggregate_1d,
    _aggregate_residue_layers,
    _chunk_and_pool,
    _compute_chunk_spans,
    _embed_ankh,
    _embed_esm,
    _embed_esm3c,
    _embed_t5,
    _validate_layers,
)
from protea.core.operations._compute_embeddings_helpers import (
    _residue_budget,
    build_batch_dispatch_messages,
    build_store_message,
    clean_config_ids,
    missing_for_any_config,
    normalise_config_ids,
    serialize_inferred_chunks,
)
from protea.core.operations._embedding_pass_group import (
    assert_layers_available,
    load_pass_group,
    run_group_inference,
    shared_pass_emitter,
    warn_if_pass_not_shared,
)
from protea.core.operations._long_sequence_isolation import (
    load_lengths_for_isolation,
    refuse_and_record,
)
from protea.core.operations._parent_guard import parent_cancelled
from protea.core.operations.store_embeddings import (
    StoredConfigEmbeddings,
    StoreEmbeddingsOperation,
    StoreEmbeddingsPayload,
)
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence

# Re-export the backend embed functions so:
#   * ``getattr(sys.modules[__name__], fn_name)`` in ``_dispatch_embed``
#     resolves the entry from this module's namespace, and
#   * the documented ``unittest.mock.patch(
#       "protea.core.operations.compute_embeddings._embed_*")``
#     pattern keeps working without any test changes.
#
# The three ``Store*`` names moved to ``store_embeddings`` on 2026-10-28 and are
# re-exported here for the same reason: every caller that reads them from this
# module keeps working, and the registry does not move. Listing them is not
# decoration -- implicit re-export is off, so without it the catalog's import
# fails type checking.
__all__ = [
    "ChunkEmbedding",
    "StoreEmbeddingsOperation",
    "StoreEmbeddingsPayload",
    "StoredConfigEmbeddings",
    "_aggregate_1d",
    "_aggregate_residue_layers",
    "_chunk_and_pool",
    "_compute_chunk_spans",
    "_embed_ankh",
    "_embed_esm",
    "_embed_esm3c",
    "_embed_t5",
    "_validate_layers",
]

PositiveInt = Annotated[int, Field(gt=0)]
#: A config group, accepting the one-config payload shape (see ``clean_config_ids``).
ConfigIdGroup = Annotated[list[str], BeforeValidator(clean_config_ids)]


# ---------------------------------------------------------------------------
# Payloads
# ---------------------------------------------------------------------------


class _ConfigGroupPayload(ProteaPayload, frozen=True):
    """Base for the payloads that carry a group of configs sharing one forward pass."""

    embedding_config_ids: ConfigIdGroup

    _accept_legacy = model_validator(mode="before")(normalise_config_ids)

    @property
    def embedding_config_id(self) -> str:
        """The group's first config, for callers that only ever meant one.

        A read-only view, not a second stored field: two fields holding one fact
        drift, and the one that drifts is whichever a reader happened to pick.
        """
        return self.embedding_config_ids[0]


class ComputeEmbeddingsPayload(_ConfigGroupPayload, frozen=True):
    """Coordinator payload: decides *which* sequences to embed and how to batch.

    The coordinator publishes N ephemeral operation messages to
    ``protea.embeddings.batch``.  Any worker consuming that queue picks up a
    message and runs ``ComputeEmbeddingsBatchOperation``: no child Job rows
    are created in the DB.

    Fields
    ------
    embedding_config_ids : list[str]
        UUIDs of the EmbeddingConfig rows to compute from ONE forward pass, in
        practice a layer grid over one model.  The group is checked by
        ``_embedding_pass_group``.  A payload written in the one-config shape
        (``embedding_config_id`` as a string, as the twelve historical jobs are)
        is folded into this field and behaves exactly as it did.
    accessions : list[str] | None
        Restrict to proteins with these UniProt accessions.  None = all.
    sequences_per_job : int
        How many sequences each batch message processes.  Tune to GPU memory.
    device : str
        Device passed down to each batch worker (``"cuda"`` or ``"cpu"``).
    skip_existing : bool
        Skip sequences that already have an embedding for EVERY config in the
        group.  A sequence one config is missing is still inferred, and the
        configs that already hold it skip it again at write time.
    batch_size : int
        Model forward-pass batch size inside each batch worker.  Defaults to
        ``1`` because the largest supported backend (``prot_t5_xl_uniref50``
        at ``max_length=2048``) OOMs on a 12 GB GPU with anything higher.
        Callers running smaller models on roomier GPUs can raise it explicitly.
    isolate_above_residues : int | None
        A batch of its own for anything longer, so one sequence the card cannot
        fit cannot dead-letter the 63 beside it. Absent by default.
    refuse_above_residues : int | None
        Never dispatched at all above this, and recorded as not encoded with
        the reason. Absent by default. Both measurements, and why the two are
        different questions, are in ``_long_sequence_isolation``.
    """

    accessions: list[str] | None = None
    query_set_id: str | None = None
    sequences_per_job: PositiveInt = 64
    device: str = "cuda"
    skip_existing: bool = True
    batch_size: PositiveInt = 1
    isolate_above_residues: PositiveInt | None = None
    refuse_above_residues: PositiveInt | None = None


class ComputeEmbeddingsBatchPayload(_ConfigGroupPayload, frozen=True):
    """Payload for a batch message: one forward pass serving the whole config group."""

    sequence_ids: list[int]
    parent_job_id: str
    device: str = "cuda"
    skip_existing: bool = True
    batch_size: PositiveInt = 1


# ---------------------------------------------------------------------------
# Operation
# ---------------------------------------------------------------------------


class ComputeEmbeddingsOperation:
    """Computes protein language model embeddings using a stored EmbeddingConfig.

    Backends
    --------
    - **esm / auto** : HuggingFace ``EsmModel`` (ESM-2 family).
      Sequences are processed one at a time.  CLS and EOS special tokens
      are stripped before residue-level pooling.

    - **esm3c** : ESM SDK ``ESMC`` (ESM3c family).
      No external tokenizer; uses ``ESMProtein`` + ``LogitsConfig``.
      Runs FP16 on GPU; BOS and EOS stripped before pooling.

    - **t5** : HuggingFace ``T5EncoderModel`` (ProstT5, prot_t5_xl…).
      Sequences are batched.  ProSTT5 mode (``<AA2fold>`` prefix) is
      auto-detected from ``model_name``.  EOS token is included in the
      residue tensor (consistent with PIS behaviour).

    - **ankh** : HuggingFace ``T5EncoderModel`` loaded via ``AutoTokenizer``
      (``ElnaggarLab/ankh-base``, ``ElnaggarLab/ankh-large``).  Shares the
      batched T5 pipeline with ``t5`` but never injects the ``<AA2fold>``
      prefix.  Ambiguous residues (``U``, ``Z``, ``O``, ``B``) are replaced
      with ``X`` before tokenisation.

    - **protst** : text-aligned ProtST-ESM1b (``mila-intel/ProtST-esm1b``).
      Returns the whole-protein ``protein_feature`` projection (512-d,
      orthogonal text-aligned signal); one full-sequence chunk per
      sequence, honouring only ``normalize`` (residue-level knobs do not
      apply).  Served entirely by the ``protst`` protea-backends plugin.

    Layer indexing (reverse convention, matches PIS)
    ------------------------------------------------
    ``layer_indices = [0]`` → last (most semantic) layer.
    ``layer_indices = [1]`` → penultimate layer.  And so on.

    Pipeline per sequence
    ---------------------
    1. Forward pass → raw hidden states per layer.
    2. Extract layers using reverse indexing; validate against model depth.
    3. Aggregate layers (``mean`` / ``last`` / ``concat``).
    4. Optional per-residue L2 normalisation (``normalize_residues``).
    5. Apply chunking if ``use_chunking=True``.
    6. Pool each chunk (``mean`` / ``max`` / ``mean_max`` / ``cls``).
    7. Optional final L2 normalisation (``normalize``).
    """

    name = "compute_embeddings"
    description = (
        "Coordinator: partition sequences for an EmbeddingConfig into GPU batches "
        "and dispatch them to compute_embeddings_batch workers."
    )

    def summarize_payload(self, payload: dict[str, Any], *, session: Session | None = None) -> str:
        p = payload or {}
        bits: list[str] = []

        # Both shapes read straight from the raw payload: summaries render for
        # jobs already on record, so nothing here can assume the model saw it.
        cfg_ids_raw = p.get("embedding_config_ids") or (
            [p["embedding_config_id"]] if p.get("embedding_config_id") else []
        )
        cfg_id_raw = cfg_ids_raw[0] if cfg_ids_raw else None
        if cfg_id_raw and session is not None:
            try:
                cfg = session.get(EmbeddingConfig, uuid.UUID(str(cfg_id_raw)))
            except Exception:
                cfg = None
            if cfg is not None:
                model_label = cfg.display_name or cfg.model_name or str(cfg.id)[:8]
                head = f"{model_label} ({cfg.model_backend})"
                bits.append(head)
                bits.append(f"max_len={cfg.max_length}")
                bits.append(f"pool={cfg.pooling}")
                if cfg.normalize:
                    bits.append("L2")
                if cfg.use_chunking:
                    bits.append(f"chunk={cfg.chunk_size}/{cfg.chunk_overlap}")
        elif cfg_id_raw:
            bits.append(f"cfg={str(cfg_id_raw)[:8]}")
        if len(cfg_ids_raw) > 1:
            bits.append(f"{len(cfg_ids_raw)} configs/pass")

        if p.get("query_set_id"):
            bits.append(f"qs={str(p['query_set_id'])[:8]}")
        if p.get("accessions"):
            bits.append(f"n_acc={len(p['accessions'])}")
        if p.get("sequences_per_job"):
            bits.append(f"per_job={p['sequences_per_job']}")
        if p.get("batch_size") is not None:
            bits.append(f"bs={p['batch_size']}")
        bits.append(f"dev={p.get('device', 'cuda')}")
        if p.get("skip_existing") is False:
            bits.append("overwrite")
        return " · ".join(bits)

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        """Coordinator: partition sequences into child jobs and dispatch them."""
        p = ComputeEmbeddingsPayload.model_validate(contract_payload(payload))
        parent_job_id = UUID(payload["_job_id"])

        # Refused here as well as in the batch worker so a group that does not
        # share a pass costs no GPU time at all, rather than one batch's worth.
        configs = load_pass_group(session, p.embedding_config_ids)

        self._refuse_if_gpu_busy(session, parent_job_id)

        config_ids = [cfg.id for cfg in configs]
        sequence_ids = self._load_sequence_ids(session, p, config_ids, emit)
        n_configs = len(configs)
        if not sequence_ids:
            emit("compute_embeddings.no_sequences", None, {}, "warning")
            return OperationResult(result={"batches": 0, "sequences": 0, "configs": n_configs})

        lengths = load_lengths_for_isolation(session, sequence_ids, p, emit)
        sequence_ids = refuse_and_record(sequence_ids, p, lengths, emit, p.device)
        operations = build_batch_dispatch_messages(p, parent_job_id, sequence_ids, lengths)
        n_batches = len(operations)
        result = {
            "batches": n_batches,
            "sequences": len(sequence_ids),
            "configs": n_configs,
        }

        emit(
            "compute_embeddings.dispatching",
            None,
            {
                "total_sequences": len(sequence_ids),
                "sequences_per_job": p.sequences_per_job,
                "batches": n_batches,
                "configs": n_configs,
                "isolate_above_residues": p.isolate_above_residues,
            },
            "info",
        )

        return OperationResult(
            result=result,
            progress_current=0,
            progress_total=n_batches,
            deferred=True,
            publish_operations=operations,
        )

    def _refuse_if_gpu_busy(self, session: Session, parent_job_id: UUID) -> None:
        """Wait while another pass holds the card, whichever operation it is.

        This used to look only at other ``compute_embeddings`` jobs in RUNNING, so a
        residue pass on the same card was invisible to it. :mod:`._card_guard` checks
        every coordinator that sends batches to the card.
        """
        refuse_if_card_busy(session, parent_job_id)

    def _load_sequence_ids(
        self,
        session: Session,
        p: ComputeEmbeddingsPayload,
        config_ids: list[uuid.UUID],
        emit: EmitFn,
    ) -> list[int]:
        emit("compute_embeddings.load_sequences_start", None, {}, "info")

        if p.query_set_id:
            query_set_uuid = uuid.UUID(p.query_set_id)
            seq_ids_q = (
                session.query(QuerySetEntry.sequence_id)
                .filter(QuerySetEntry.query_set_id == query_set_uuid)
                .distinct()
                .subquery()
            )
            q = session.query(Sequence.id).filter(Sequence.id.in_(select(seq_ids_q)))
        elif p.accessions:
            seq_ids_q = (
                session.query(Protein.sequence_id)
                .filter(Protein.accession.in_(p.accessions))
                .filter(Protein.sequence_id.isnot(None))
                .distinct()
                .subquery()
            )
            q = session.query(Sequence.id).filter(Sequence.id.in_(select(seq_ids_q)))
        else:
            q = session.query(Sequence.id)

        if p.skip_existing:
            q = q.filter(missing_for_any_config(config_ids))

        ids = [row[0] for row in q.all()]
        emit(
            "compute_embeddings.load_sequences_done", None, {"sequences_to_embed": len(ids)}, "info"
        )
        return ids

    def _embed_batch(
        self,
        model: Any,
        tokenizer: Any,
        sequences: list[str],
        config: EmbeddingConfig,
        device: str,
    ) -> list[list[ChunkEmbedding]]:
        """Embed a list of sequences, returning per-chunk results for each.

        Delegates to ``_dispatch_embed``, which routes through the
        backend plugin's ``embed_chunks`` (T2A.5b plugin-only path).
        """
        return _dispatch_embed(model, tokenizer, sequences, config, device)


# ---------------------------------------------------------------------------
# Batch operation (child job)
# ---------------------------------------------------------------------------


class ComputeEmbeddingsBatchOperation:
    """Processes one batch of sequences for a parent compute_embeddings job.

    Reads ``sequence_ids`` from the payload, loads the model, runs inference,
    stores embeddings, and atomically increments the parent job's
    ``progress_current``.  The last batch to finish marks the parent SUCCEEDED.
    """

    name = "compute_embeddings_batch"
    description = (
        "GPU child job: run a forward pass on a small batch of sequences "
        "and forward the resulting vectors to the store_embeddings worker."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        p = payload or {}
        n = len(p.get("sequence_ids") or [])
        bits = []
        if n:
            bits.append(f"n={n}")
        if p.get("device"):
            bits.append(p["device"])
        return " · ".join(bits)

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ComputeEmbeddingsBatchPayload.model_validate(contract_payload(payload))
        parent_job_id = UUID(p.parent_job_id)

        # Only a cancellation stops the batch; see store_embeddings for why a
        # FAILED coordinator must not (#1095, #1096).
        if parent_cancelled(session, p.parent_job_id, emit, "compute_embeddings_batch"):
            return OperationResult(result={"skipped": True})

        configs = load_pass_group(session, p.embedding_config_ids)

        sequences = sequences_still_missing(session, p, configs, emit)
        if not sequences:
            return close_fully_stored_batch(session, parent_job_id, len(p.sequence_ids), emit)
        t0 = time.perf_counter()
        emit(
            "compute_embeddings_batch.start",
            None,
            {
                "sequences": len(sequences),
                "configs": len(configs),
                "parent_job_id": str(parent_job_id),
            },
            "info",
        )

        per_config = self._infer_group(session, configs, sequences, p, emit)

        total_s = time.perf_counter() - t0
        phases = getattr(self, "_last_phase_timings", None) or {}
        inferred = len(per_config[0][1]) if per_config else 0
        fields: dict[str, Any] = {
            "sequences_inferred": inferred,
            "configs_written": len(per_config),
            "elapsed_seconds": total_s,
            # First config, and exact: the guard pinned ``max_length`` group-wide.
            **_residue_budget(sequences, configs[0]),
            **phases,
        }
        # The fraction the substrate plan turns on. Reported per batch so it can
        # be aggregated per model and per device without re-deriving it from
        # timestamps, which do not survive concurrent workers.
        if phases and total_s > 0:
            accounted = sum(phases.values())
            fields["inference_fraction"] = round(phases["inference_s"] / total_s, 4)
            fields["unaccounted_s"] = round(total_s - accounted, 3)
        emit("compute_embeddings_batch.done", None, fields, "info")
        return OperationResult(
            result={"sequences_inferred": inferred, "configs_written": len(per_config)},
            publish_operations=[build_store_message(parent_job_id, p, per_config)],
        )

    def _infer_group(
        self,
        session: Session,
        configs: list[EmbeddingConfig],
        sequences: list[Sequence],
        p: ComputeEmbeddingsBatchPayload,
        emit: EmitFn,
    ) -> list[tuple[str, list[dict]]]:
        """Infer the whole group as ``(config_id, write_sequences)`` pairs.

        The model is loaded from the group's first config because the guard has
        pinned ``model_name`` and ``model_backend``, and with them the
        ``(name, backend, device)`` cache key: every config in the group resolves
        the same weights. The learned-code path is reached only for a group of
        one, because ``assert_shared_forward_pass`` refuses to group a learned
        config: its pass is a base config's, which the group does not describe.
        """
        from protea.core.operations._learned_code_embed import is_learned_code_config

        if len(configs) == 1 and is_learned_code_config(configs[0]):
            rows = self._infer_all_learned_code(session, configs[0], sequences, p, emit)
            return [(str(configs[0].id), rows)]

        t_load0 = time.perf_counter()
        model, tokenizer = self._load_model(configs[0], p.device, emit)
        load_s = time.perf_counter() - t_load0
        assert_layers_available(configs, model)
        warn_if_pass_not_shared(configs, emit)

        def embed_group(seq_strs: list[str]) -> list[list[list[ChunkEmbedding]]]:
            return self._embed_batch_group(model, tokenizer, seq_strs, configs, p.device)

        per_config, self._last_phase_timings = run_group_inference(
            embed_group, configs, sequences, p.batch_size, load_s
        )
        return per_config

    def _infer_all_learned_code(
        self,
        session: Session,
        config: EmbeddingConfig,
        sequences: list[Sequence],
        p: ComputeEmbeddingsBatchPayload,
        emit: EmitFn,
    ) -> list[dict]:
        """Learned-code path: base-embed each query on the fly, then apply the head.

        A learned-code config (e.g. the pinned ``d8979601`` k-WTA retrieval
        encoder) has no HuggingFace model to load; its codes are produced from a
        BASE PLM config's embeddings. ``embed_learned_code`` resolves the base
        config + head artifact and returns the 2048-d codes as one ChunkEmbedding
        per sequence, which serialise + persist under the learned config exactly
        like any other embedding (KNN then reuses them; computed once per query).
        """
        from protea.core.operations._learned_code_embed import embed_learned_code

        def embed_base(
            base_config: EmbeddingConfig, seq_batch: list[str]
        ) -> list[list[ChunkEmbedding]]:
            model, tokenizer = _get_or_load_model(base_config, p.device, emit)
            return _dispatch_embed(model, tokenizer, seq_batch, base_config, p.device)

        batch_chunks = embed_learned_code(
            session,
            config,
            [s.sequence for s in sequences],
            emit,
            embed_base=embed_base,
            batch_size=p.batch_size,
        )
        return serialize_inferred_chunks(sequences, batch_chunks)

    def _load_model(self, config: EmbeddingConfig, device: str, emit: EmitFn) -> tuple[Any, Any]:
        return _get_or_load_model(config, device, emit)

    def _embed_batch(
        self,
        model: Any,
        tokenizer: Any,
        sequences: list[str],
        config: EmbeddingConfig,
        device: str,
    ) -> list[list[ChunkEmbedding]]:
        """Per-batch dispatch shim; delegates to ``_dispatch_embed`` (T2A.5b)."""
        return _dispatch_embed(model, tokenizer, sequences, config, device)

    def _embed_batch_group(
        self,
        model: Any,
        tokenizer: Any,
        sequences: list[str],
        configs: list[EmbeddingConfig],
        device: str,
    ) -> list[list[list[ChunkEmbedding]]]:
        """Per-batch group dispatch: one chunk-list-per-sequence per config, in group order.

        ``embed_chunks_multi`` when the backend offers it (the route the saved
        hours live on); one ``self._embed_batch`` per config otherwise, correct
        and N passes. See ``shared_pass_emitter`` and ``warn_if_pass_not_shared``.

        THE SEAM THAT COVERS BOTH ROUTES IS THIS METHOD, and not
        ``_embed_batch``. An earlier version of this docstring promised that
        ``patch.object(op, "_embed_batch")`` kept the group path covered, and
        that holds only on the fallback: when the installed plugin offers
        ``embed_chunks_multi`` the patch is bypassed and the real backend runs
        on whatever doubles the test handed to ``_load_model``. So a test that
        patched ``_embed_batch`` in order NOT to reach a backend passed or
        failed according to which commit of a separately pinned dependency was
        installed, which is not a property a test is allowed to have: it was
        green for a year because the pin happened to lack the method, and it
        went red on the bump without anything about the test or the operation
        changing.

        A test that does not care how a batch is embedded patches
        ``_embed_batch_group``; one that cares which route ran asserts the
        route. ``tests/test_embedding_pass_group.py`` now does both, so this
        branch is covered rather than inferred from the pin.
        """
        shared = shared_pass_emitter(configs[0])
        if shared is not None:
            return shared(model, tokenizer, sequences, configs, _effective_device(device))
        return [self._embed_batch(model, tokenizer, sequences, cfg, device) for cfg in configs]


# ---------------------------------------------------------------------------
# Write operation (CPU worker — no GPU required)
# ---------------------------------------------------------------------------


_MODEL_CACHE: dict[tuple[str, str, str], tuple[Any, Any]] = {}


def _get_or_load_model(config: EmbeddingConfig, device: str, emit: EmitFn) -> tuple[Any, Any]:
    from protea.config.tuning import get_tuning

    cache_max = get_tuning().worker.model_cache_max
    key = (config.model_name, config.model_backend, device)
    if key not in _MODEL_CACHE:
        if len(_MODEL_CACHE) >= cache_max:
            evict_key = next(iter(_MODEL_CACHE))
            old_model, old_tokenizer = _MODEL_CACHE.pop(evict_key)
            del old_model, old_tokenizer
            import gc

            import torch

            gc.collect()
            if torch.cuda.is_available():
                torch.cuda.empty_cache()
                torch.cuda.synchronize()
        _MODEL_CACHE[key] = _load_model(config, device, emit)
    return _MODEL_CACHE[key]


def _get_backend_plugins() -> dict[str, Any]:
    """Thin wrapper around ``protea.core.plugins.discover_plugins``.

    The shared discovery helper handles the cache + name-mismatch hard
    error; this shim exists so the resolver below has a stable internal
    name for monkey-patching in tests.
    """
    from protea.core.plugins import discover_plugins

    return discover_plugins("protea.backends")


def _resolve_backend(backend_name: str) -> Any:
    """Resolve a ``model_backend`` identifier to a plugin instance.

    The ``"auto"`` legacy alias maps to ``"esm"``. Unknown identifiers
    raise ``ValueError`` listing the discovered backends so the failure
    message is actionable.
    """
    plugins = _get_backend_plugins()
    key = "esm" if backend_name == "auto" else backend_name
    if key not in plugins:
        raise ValueError(f"Unknown model_backend: {backend_name!r}. Discovered: {sorted(plugins)}")
    return plugins[key]


def _effective_device(device: str, emit: EmitFn | None = None) -> str:
    """Return the device to actually use, degrading ``cuda`` to ``cpu`` when
    no CUDA runtime is available.

    A config (or default) asking for ``cuda`` on a host whose torch build is
    CPU-only previously surfaced as a hard, non-retryable
    ``AssertionError: Torch not compiled with CUDA enabled`` that failed the
    whole embedding job (and any annotation of a novel sequence). Falling back
    to CPU keeps the instance operational; it is slower, but it works.
    """
    if not device.lower().startswith("cuda"):
        return device
    import torch

    if torch.cuda.is_available():
        return device
    if emit is not None:
        emit(
            "compute_embeddings.cuda_unavailable_cpu_fallback",
            None,
            {"requested": device},
            "warning",
        )
    return "cpu"


def _load_model(config: EmbeddingConfig, device: str, emit: EmitFn) -> tuple[Any, Any]:
    """Load ``(model, tokenizer)`` via the ``protea.backends`` plugin
    matching ``config.model_backend``.

    Each plugin owns its own torch / transformers / esm imports (lazy
    inside ``plugin.load_model``) and the device + dtype dance.  The
    return shape ``(model, tokenizer)`` matches the legacy hardcoded
    dispatch exactly; for ESM-C the tokenizer slot is ``None`` because
    the standalone ``esm`` SDK takes raw sequence strings.
    """
    emit(
        "compute_embeddings.model_load_start",
        None,
        {"model_name": config.model_name, "backend": config.model_backend},
        "info",
    )
    plugin = _resolve_backend(config.model_backend)
    model, tokenizer = plugin.load_model(config.model_name, _effective_device(device, emit), emit)
    emit("compute_embeddings.model_load_done", None, {}, "info")
    return model, tokenizer


# ---------------------------------------------------------------------------
# Backend dispatch (T2A.5b: pure plugin path)
# ---------------------------------------------------------------------------


def _dispatch_embed(
    model: Any,
    tokenizer: Any,
    sequences: list[str],
    config: EmbeddingConfig,
    device: str,
) -> list[list[ChunkEmbedding]]:
    """Route the batch to the resolved backend plugin's ``embed_chunks``.

    T2A.5b collapsed the legacy ``_BACKEND_FN_NAMES`` fall-back into a
    single line: every ``model_backend`` PROTEA supports out of the box
    (``esm``, ``auto``, ``t5``, ``ankh``, ``esm3c``) is now served by the
    matching ``protea-backends`` plugin via ``plugin.embed_chunks``.
    ``_resolve_backend`` raises ``ValueError`` for unknown identifiers,
    so the dispatch never silently falls back on a wrong backend. The
    legacy ``_embed_*`` shims in ``_compute_embeddings_backends`` are
    retained as the bit-exact regression reference for the parity tests.
    """
    plugin = _resolve_backend(config.model_backend)
    # Match the device the model was actually loaded on (see _effective_device):
    # if cuda was requested but is unavailable, the model lives on CPU and the
    # inputs must follow, or embed_chunks would try to move them to a missing
    # GPU and re-trigger the "not compiled with CUDA" failure.
    return plugin.embed_chunks(model, tokenizer, sequences, config, _effective_device(device))  # type: ignore[no-any-return]
