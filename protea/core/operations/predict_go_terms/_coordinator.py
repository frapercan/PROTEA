"""Coordinator operation that fans out predict_go_terms_batch messages.

Extracted from the monolithic ``predict_go_terms.py`` as part of T2B.6.
"""

from __future__ import annotations

import uuid
from typing import Any
from uuid import UUID

import numpy as np
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult
from protea.core.operations._donor_admission import donor_set_refusal
from protea.core.operations.predict_go_terms._common import (
    _BATCH_QUEUE,
    PredictGOTermsPayload,
    _RerankerBinding,
    _RerankerDispatch,
)
from protea.core.operations.predict_go_terms._exact_cosine import (
    description_sentence,
    receipt_block,
)
from protea.core.operations.predict_go_terms._fused_cosine import (
    FusedSearch,
    fused_search,
    refuse_uncovered_donors,
)
from protea.core.operations.predict_go_terms._photo_sequences import member_sequences, photo_of
from protea.core.operations.predict_go_terms._receipt import run_receipt
from protea.core.operations.predict_go_terms._residue_words import (
    SearchReads,
    WordsSearch,
    residue_words_search,
    with_what_the_search_reads,
)
from protea.core.operations.predict_go_terms._search_space import SearchSpace, search_space
from protea.core.operations.predict_go_terms._stored_sparse import (
    StoredSparseSearch,
    stored_sparse_search,
)
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.reranker_model import RerankerModel
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry


def _category_payload_fields(
    per_category: dict[str, _RerankerBinding],
) -> dict[str, str | None]:
    """Flatten per-category bindings into batch-payload fields.

    Always emits the six ``reranker_<cat>_*`` keys so the batch payload shape is
    stable; values are ``None`` when per-category dispatch was not requested.
    """
    fields: dict[str, str | None] = {}
    for cat in ("nk", "lk", "pk"):
        binding = per_category.get(cat.upper())
        fields[f"reranker_{cat}_artifact_uri"] = binding.artifact_uri if binding else None
        fields[f"reranker_{cat}_feature_schema_sha"] = (
            binding.feature_schema_sha if binding else None
        )
    return fields


def _refuse_an_undeclared_corpus(count: int) -> None:
    """Stop a dispatch that selected a large population without naming one.

    Giving neither ``query_set_id`` nor ``query_accessions`` selects every protein
    that has an embedding. That reads like a filter which matched everything and
    is in fact a filter that was never applied, and the two are indistinguishable
    from the outside: the job succeeds, the rows are correct, and only the
    population is wrong.

    On 2026-08-18 it ran twelve jobs over 616,846 proteins where 6,216 were
    intended. Nothing failed. One run reached 37 minutes and 3.3 million rows
    before anyone noticed, and it was noticed by comparing two numbers reported an
    hour apart rather than by anything the system said.

    The submission path has never had this hole: ``protea-predict`` requires
    ``--query_file``. This brings the internal path to the same stance, and the
    refusal names both counts so the caller can see at a glance whether the number
    is the one they meant.
    """
    from protea.config.tuning import get_tuning

    limit = get_tuning().operation.max_implicit_query_population
    if limit <= 0 or count <= limit:
        return
    raise ValueError(
        f"this dispatch named no query population and selected {count:,} proteins, "
        f"above the {limit:,} allowed implicitly. Pass query_accessions or "
        "query_set_id to state the population. To score the whole corpus "
        "deliberately, pass its accessions explicitly. Raising "
        "PROTEA_TUNING__operation__max_implicit_query_population also works "
        "and is process-wide: it lifts this gate for every dispatch the worker "
        "handles afterwards, including ones somebody else sent"
    )


def _refuse_donors_the_cut_does_not_declare(session: Session, p: PredictGOTermsPayload) -> None:
    """Refuse a donor set or channels the run's cut photo does not declare.

    A donor set is a declared set of the members of one photo
    (``declare_photo_member_set``), and the run's donors are the members of the
    photo that loaded its annotation set: a set of another photo's members, a
    set of another kind or no photo at all would restrict the pool by a list
    that is not the corpus at this cut, under a cache key and a receipt that
    say it is. Evidence channels are read at the photo's cut, with the channel
    table it was classified with, so an annotation set no photo loaded has none.
    """
    policy = p.donor_policy
    if policy.donor_set_id is None and policy.evidence_channels is None:
        return
    photo = photo_of(session, p.annotation_set_id)
    if photo is None:
        named = (
            "donor_policy.donor_set_id" if policy.donor_set_id else "donor_policy.evidence_channels"
        )
        raise ValueError(
            f"{named} restricts the donors at a cut, and annotation set "
            f"{p.annotation_set_id} was loaded by no cut photo"
        )
    if policy.donor_set_id is None:
        return
    refusal = donor_set_refusal(session, policy.donor_set_id, photo)
    if refusal is not None:
        raise ValueError(refusal)


def _donor_bits(policy: dict[str, Any], self_exclusion: str | None) -> list[str]:
    """The donor set, the channels and the exclusion after retrieval, as a job summary says them."""
    bits: list[str] = []
    if policy.get("donor_set_id"):
        bits.append(f"donors={str(policy['donor_set_id'])[:8]}")
    if policy.get("evidence_channels"):
        bits.append(f"channels={len(policy['evidence_channels'])}")
    if self_exclusion == "accession_after_retrieval":
        bits.append("query-left-after-retrieval")
    return bits


def _donor_sentences(p: PredictGOTermsPayload) -> str:
    """The donor set, the channels and the exclusion after retrieval, as the set's description says them.

    Empty when the run names none of them, so every other run's description reads
    as it always did. Two arms that differ only in these would otherwise carry one
    description.
    """
    policy = p.donor_policy
    said: list[str] = []
    if policy.donor_set_id is not None:
        said.append(f"Donors: the members donor set {policy.donor_set_id} lists.")
    if policy.evidence_channels is not None:
        said.append(
            "Donations through the evidence channels "
            + ", ".join(policy.evidence_channels)
            + " at the cut."
        )
    if p.self_exclusion == "accession_after_retrieval":
        said.append("Each query leaves its own neighbourhood after the asked depth is retrieved.")
    return "".join(f" {sentence}" for sentence in said)


def _space_bit(transform: str | None) -> list[str]:
    """The declared search space, as a job summary says it."""
    return [] if not transform else [f"space={transform}"]


def _space_sentence(space: SearchSpace | None) -> str:
    """The declared search space and the statistics row that defines it, as the set's description says them."""
    return (
        ""
        if space is None
        else f" Searched in the {space.transform} space of statistics {space.statistics_id}."
    )


#: An exact run's search: the standardised residue words, a configuration stored sparse, or a
#: fused exact cosine.
ExactRun = WordsSearch | StoredSparseSearch | FusedSearch


def _reads(exact: ExactRun | None, embedding_config_id: uuid.UUID) -> SearchReads:
    """What the run's search reads of a query (``with_what_the_search_reads``)."""
    if isinstance(exact, FusedSearch):
        stored = tuple(part.config_id for part in exact.parts if part.words is None)
        return SearchReads(stored, any(part.words is not None for part in exact.parts))
    return SearchReads.of(embedding_config_id, words=isinstance(exact, WordsSearch))


def _what_the_search_reads(
    session: Session, p: PredictGOTermsPayload, config: EmbeddingConfig
) -> tuple[SearchSpace | None, ExactRun | None]:
    """The declared space, or the exact search, the run reads, read and verified before the set exists.

    Once here, so a space the search cannot run (or a transform its statistics cannot
    build), words whose declaration or statistics are missing, do not hash to their names or
    are of another photo, and what an exact search cannot run are refused whole, not by every
    batch, and the receipt records what was read. The exact searches first (the words, a
    configuration stored sparse, ADR-D72, then a fused exact cosine, ADR-D73, whose components
    must hold exactly its pool's donors, both ways): they refuse a declared space by name
    (``embedding_transform``) with every other option they cannot run, so an exact run never
    reaches the space's refusals, which speak of dense vectors.
    """
    exact = (
        residue_words_search(session, p, config)
        or stored_sparse_search(session, p, config)
        or fused_search(session, p, config)
    )
    if isinstance(exact, FusedSearch):
        refuse_uncovered_donors(session, p, exact)
    if exact is not None:
        return None, exact
    space = search_space(session, p)
    if space is not None:
        space.apply(np.empty((0, space.d), dtype=np.float32))
    return space, None


def _new_prediction_set(
    p: PredictGOTermsPayload,
    ids: tuple[Any, Any, Any],
    queries: int,
    parent_job_id: UUID,
    space: SearchSpace | None = None,
    exact: ExactRun | None = None,
) -> PredictionSet:
    """The set this run writes into: its inputs, its receipt, what it is and who made it.

    An exact run's search (``exact``) adds its receipt's block and its description's sentence.
    """
    embedding_config_id, annotation_set_id, ontology_snapshot_id = ids
    return PredictionSet(
        embedding_config_id=embedding_config_id,
        annotation_set_id=annotation_set_id,
        ontology_snapshot_id=ontology_snapshot_id,
        query_set_id=uuid.UUID(p.query_set_id) if p.query_set_id else None,
        limit_per_entry=p.limit_per_entry,
        distance_threshold=p.distance_threshold,
        meta={**run_receipt(p, parent_job_id, space), **receipt_block(exact)},
        description=(
            f"Nearest-neighbour transfer from embedding configuration {embedding_config_id} "
            f"over annotation set {annotation_set_id}, {queries} queries, at most "
            f"{p.limit_per_entry} per entry.{_donor_sentences(p)}{_space_sentence(space)}"
            f"{description_sentence(exact)}"
        ),
        job_id=parent_job_id,
        producer_git_sha=code_revision(),
    )


class PredictGOTermsOperation:
    """Coordinator: validates, creates PredictionSet, dispatches N batch messages.

    Pipeline:

    1. Validate ``EmbeddingConfig``, ``AnnotationSet`` and
       ``OntologySnapshot``.
    2. Load query accessions that have embeddings (no embedding data; keeps
       the coordinator session light).
    3. Create the ``PredictionSet``.
    4. Partition accessions into batches and publish to
       ``protea.predictions.batch``.

    The actual KNN search and GO transfer happen inside
    ``PredictGOTermsBatchOperation``.
    """

    name = "predict_go_terms"
    description = (
        "Coordinator: create a PredictionSet and partition query proteins into "
        "KNN batches dispatched to predict_go_terms_batch workers."
    )

    def summarize_payload(self, payload: dict[str, Any], *, session: Session | None = None) -> str:
        p = payload or {}
        bits: list[str] = []

        cfg_id_raw = p.get("embedding_config_id")
        if cfg_id_raw and session is not None:
            try:
                cfg = session.get(EmbeddingConfig, uuid.UUID(str(cfg_id_raw)))
            except Exception:
                cfg = None
            if cfg is not None:
                model_label = cfg.display_name or cfg.model_name or str(cfg.id)[:8]
                bits.append(f"{model_label} ({cfg.model_backend})")
        elif cfg_id_raw:
            bits.append(f"cfg={str(cfg_id_raw)[:8]}")

        ann_id_raw = p.get("annotation_set_id")
        if ann_id_raw and session is not None:
            try:
                ann = session.get(AnnotationSet, uuid.UUID(str(ann_id_raw)))
            except Exception:
                ann = None
            if ann is not None:
                label = f"{ann.source}@{ann.source_version}" if ann.source_version else ann.source
                bits.append(f"ref={label}")
        elif ann_id_raw:
            bits.append(f"ann={str(ann_id_raw)[:8]}")

        if p.get("query_set_id"):
            bits.append(f"qs={str(p['query_set_id'])[:8]}")
        if p.get("limit_per_entry"):
            bits.append(f"k={p['limit_per_entry']}")
        if p.get("search_backend"):
            backend = p["search_backend"]
            if backend == "faiss" and p.get("faiss_index_type"):
                backend = f"faiss/{p['faiss_index_type']}"
            bits.append(backend)
        if p.get("aspect_separated_knn"):
            bits.append("aspect-knn")
        bits.extend(_donor_bits(p.get("donor_policy") or {}, p.get("self_exclusion")))
        bits.extend(_space_bit(p.get("embedding_transform")))
        if p.get("compute_alignments"):
            bits.append("+align")
        if p.get("compute_taxonomy"):
            bits.append("+tax")
        return " · ".join(bits)

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = PredictGOTermsPayload.model_validate(contract_payload(payload))
        parent_job_id = UUID(payload["_job_id"])
        embedding_config_id, annotation_set_id, ontology_snapshot_id, config = (
            self._validate_inputs(session, p)
        )
        _refuse_donors_the_cut_does_not_declare(session, p)
        space, exact = _what_the_search_reads(session, p, config)
        self._emit_start(emit, p, config.model_name)
        dispatch = _RerankerDispatch(
            single=self._resolve_reranker_binding(session, p, emit),
            per_category=self._resolve_category_bindings(session, p, emit),
        )

        query_accessions = self._load_query_accessions(
            session, p, embedding_config_id, emit, reads=_reads(exact, embedding_config_id)
        )
        if not query_accessions:
            emit("predict_go_terms.no_queries", None, {}, "warning")
            return OperationResult(result={"batches": 0, "queries": 0})

        ids = (embedding_config_id, annotation_set_id, ontology_snapshot_id)
        prediction_set = _new_prediction_set(
            p, ids, len(query_accessions), parent_job_id, space, exact
        )
        session.add(prediction_set)
        session.flush()

        batches = [
            query_accessions[i : i + p.batch_size]
            for i in range(0, len(query_accessions), p.batch_size)
        ]
        n_batches = len(batches)
        self._emit_dispatching(emit, len(query_accessions), n_batches, prediction_set.id)
        session.execute(
            text(
                "UPDATE job SET meta = jsonb_set("
                "  jsonb_set(COALESCE(meta, '{}'::jsonb), '{expected_batches}', to_jsonb(:n)),"
                "  '{batches_completed}', to_jsonb(0)"
                ") WHERE id = :jid"
            ),
            {"n": n_batches, "jid": parent_job_id},
        )
        operations = self._build_batch_operations(
            p, prediction_set.id, parent_job_id, batches, dispatch
        )
        return OperationResult(
            result={
                "batches": n_batches,
                "queries": len(query_accessions),
                "prediction_set_id": str(prediction_set.id),
            },
            progress_current=0,
            progress_total=n_batches,
            deferred=True,
            publish_operations=operations,
        )

    @staticmethod
    def _emit_start(emit: EmitFn, p: PredictGOTermsPayload, model_name: str) -> None:
        """Emit the ``predict_go_terms.start`` event with the resolved config."""
        emit(
            "predict_go_terms.start",
            None,
            {
                "embedding_config_id": p.embedding_config_id,
                "model_name": model_name,
                "annotation_set_id": p.annotation_set_id,
                "limit_per_entry": p.limit_per_entry,
                "search_backend": p.search_backend,
            },
            "info",
        )

    @staticmethod
    def _emit_dispatching(
        emit: EmitFn, queries: int, batches: int, prediction_set_id: uuid.UUID
    ) -> None:
        """Emit the ``predict_go_terms.dispatching`` event before the workers fan out."""
        emit(
            "predict_go_terms.dispatching",
            None,
            {
                "queries": queries,
                "batches": batches,
                "prediction_set_id": str(prediction_set_id),
            },
            "info",
        )

    @staticmethod
    def _validate_inputs(
        session: Session, p: PredictGOTermsPayload
    ) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, EmbeddingConfig]:
        """Resolve and validate the three FK UUIDs; return the EmbeddingConfig row."""
        embedding_config_id = uuid.UUID(p.embedding_config_id)
        annotation_set_id = uuid.UUID(p.annotation_set_id)
        ontology_snapshot_id = uuid.UUID(p.ontology_snapshot_id)
        config = session.get(EmbeddingConfig, embedding_config_id)
        if config is None:
            raise ValueError(f"EmbeddingConfig {p.embedding_config_id} not found")
        if session.get(AnnotationSet, annotation_set_id) is None:
            raise ValueError(f"AnnotationSet {p.annotation_set_id} not found")
        if session.get(OntologySnapshot, ontology_snapshot_id) is None:
            raise ValueError(f"OntologySnapshot {p.ontology_snapshot_id} not found")
        _refuse_a_snapshot_the_terms_do_not_come_from(
            session, annotation_set_id, ontology_snapshot_id
        )
        return embedding_config_id, annotation_set_id, ontology_snapshot_id, config

    @staticmethod
    def _resolve_reranker_binding(
        session: Session, p: PredictGOTermsPayload, emit: EmitFn
    ) -> _RerankerBinding | None:
        """Look up the RerankerModel row, validate its artifact + schema fields."""
        if not p.reranker_model_id:
            return None
        reranker_row = session.get(RerankerModel, uuid.UUID(p.reranker_model_id))
        if reranker_row is None:
            raise ValueError(f"RerankerModel {p.reranker_model_id} not found")
        if not reranker_row.artifact_uri:
            raise ValueError(
                f"RerankerModel {p.reranker_model_id} has no artifact_uri; "
                "register it via scripts/register_reranker.py"
            )
        if not reranker_row.feature_schema_sha:
            raise ValueError(
                f"RerankerModel {p.reranker_model_id} has no feature_schema_sha; "
                "cannot validate feature alignment at inference time"
            )
        emit(
            "predict_go_terms.reranker_bound",
            None,
            {
                "reranker_model_id": p.reranker_model_id,
                "reranker_name": reranker_row.name,
                "feature_schema_sha": reranker_row.feature_schema_sha,
            },
            "info",
        )
        return _RerankerBinding(
            artifact_uri=reranker_row.artifact_uri,
            feature_schema_sha=reranker_row.feature_schema_sha,
        )

    @staticmethod
    def _build_batch_message(
        p: PredictGOTermsPayload,
        prediction_set_id: uuid.UUID,
        parent_job_id: UUID,
        batch_accs: list[str],
        dispatch: _RerankerDispatch,
    ) -> dict[str, Any]:
        """Serialise one batch into the predict_go_terms_batch dispatch payload."""
        binding = dispatch.single
        payload = {
            "embedding_config_id": p.embedding_config_id,
            "annotation_set_id": p.annotation_set_id,
            "ontology_snapshot_id": p.ontology_snapshot_id,
            "prediction_set_id": str(prediction_set_id),
            "parent_job_id": str(parent_job_id),
            "query_accessions": batch_accs,
            "query_set_id": p.query_set_id,
            "limit_per_entry": p.limit_per_entry,
            "distance_threshold": p.distance_threshold,
            "search_backend": p.search_backend,
            "metric": p.metric,
            "faiss_index_type": p.faiss_index_type,
            "faiss_nlist": p.faiss_nlist,
            "faiss_nprobe": p.faiss_nprobe,
            "faiss_hnsw_m": p.faiss_hnsw_m,
            "faiss_hnsw_ef_search": p.faiss_hnsw_ef_search,
            "compute_alignments": p.compute_alignments,
            "compute_taxonomy": p.compute_taxonomy,
            "compute_reranker_features": p.compute_reranker_features,
            "compute_v6_features": p.compute_v6_features,
            "compute_lineage_features": p.compute_lineage_features,
            "compute_classifier": p.compute_classifier,
            "compute_self_prior": p.compute_self_prior,
            "compute_association": p.compute_association,
            # Forwarded, and dumped rather than passed as objects: this payload
            # is JSON-serialised onto AMQP. Both were silently dropped before,
            # see test_coordinator_forwards_payload_fields.
            "donor_policy": (p.donor_policy.model_dump(mode="json") if p.donor_policy else None),
            # Retriever, not donor policy: who may be a neighbour, not which annotations may
            # donate. Measured 2026-08-28 with self-retrieval allowed: the query was its own
            # nearest neighbour for 95.0 per cent of candidate rows at depth 1.
            "exclude_self_neighbour": getattr(p, "exclude_self_neighbour", False),
            # Who leaves with the query and when; the space both sides are mapped into.
            "self_exclusion": getattr(p, "self_exclusion", None),
            "embedding_transform": p.embedding_transform,
            "compute_protst": getattr(p, "compute_protst", False),
            "compute_ia": getattr(p, "compute_ia", False),
            "ia_file": getattr(p, "ia_file", None),
            "expand_votes_to_ancestors": p.expand_votes_to_ancestors,
            "aspect_separated_knn": p.aspect_separated_knn,
            "reranker_model_id": p.reranker_model_id,
            "reranker_artifact_uri": binding.artifact_uri if binding else None,
            "reranker_feature_schema_sha": binding.feature_schema_sha if binding else None,
        }
        payload.update(_category_payload_fields(dispatch.per_category))
        return {
            "operation": "predict_go_terms_batch",
            "job_id": str(parent_job_id),
            "payload": payload,
        }

    def _build_batch_operations(
        self,
        p: PredictGOTermsPayload,
        prediction_set_id: uuid.UUID,
        parent_job_id: UUID,
        batches: list[list[str]],
        dispatch: _RerankerDispatch,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Build the predict_go_terms_batch dispatch operations for each batch."""
        return [
            (
                _BATCH_QUEUE,
                self._build_batch_message(p, prediction_set_id, parent_job_id, accs, dispatch),
            )
            for accs in batches
        ]

    def _resolve_category_bindings(
        self, session: Session, p: PredictGOTermsPayload, emit: EmitFn
    ) -> dict[str, _RerankerBinding]:
        """Resolve the NK / LK / PK RerankerModel rows into per-category bindings.

        Returns ``{}`` unless all three ``reranker_model_id_<cat>`` ids are set
        (per-category dispatch is all-or-nothing). Reuses the same artifact /
        schema validation as the single-booster resolver so a misconfigured
        per-category model fails loudly at coordination time, not mid-batch.
        """
        ids = {cat: getattr(p, f"reranker_model_id_{cat}", None) for cat in ("nk", "lk", "pk")}
        if not all(ids.values()):
            return {}
        bindings = {
            cat.upper(): self._binding_for_model(session, model_id) for cat, model_id in ids.items()
        }
        emit(
            "predict_go_terms.per_category_reranker_bound",
            None,
            {cat: ids[cat.lower()] for cat in bindings},
            "info",
        )
        return bindings

    @staticmethod
    def _binding_for_model(session: Session, model_id: str) -> _RerankerBinding:
        """Validate one RerankerModel row and return its artifact binding."""
        row = session.get(RerankerModel, uuid.UUID(model_id))
        if row is None:
            raise ValueError(f"RerankerModel {model_id} not found")
        if not row.artifact_uri:
            raise ValueError(f"RerankerModel {model_id} has no artifact_uri")
        if not row.feature_schema_sha:
            raise ValueError(f"RerankerModel {model_id} has no feature_schema_sha")
        return _RerankerBinding(
            artifact_uri=row.artifact_uri,
            feature_schema_sha=row.feature_schema_sha,
        )

    def _load_query_accessions(
        self,
        session: Session,
        p: PredictGOTermsPayload,
        embedding_config_id: uuid.UUID,
        emit: EmitFn,
        reads: SearchReads | None = None,
    ) -> list[str]:
        """Load accessions for query proteins that have an embedding, IN ORDER.

        Those the search reads (``reads``, a vector of the configuration by default): under
        the standardised residue words, which store no vector, the proteins that have a
        sequence; under a fused exact cosine, those with a row of every stored component and,
        with the words, a sequence (``with_what_the_search_reads``). A configuration stored
        sparse keeps a row for each protein it covers, as a dense one does.

        ORDERED FOR THE SAME REASON THE BANK IS. Without an ``ORDER BY`` the
        plan decides the order, ``_dispatch_batches`` slices it into batches,
        and the batch a query rides in is a property of the plan rather than
        of the query set. ``_bank_order`` closed this on the reference side
        and this side was left open; exploration 3 measured the cost, and the
        PR carries it. Ordering does not make the arithmetic exact, it makes
        it the same arithmetic every time.
        """
        emit("predict_go_terms.load_queries_start", None, {}, "info")

        if p.query_set_id:
            query_set_id = uuid.UUID(p.query_set_id)
            if session.get(QuerySet, query_set_id) is None:
                raise ValueError(f"QuerySet {p.query_set_id} not found")
            searchable = with_what_the_search_reads(
                session.query(QuerySetEntry.accession),
                QuerySetEntry.sequence_id,
                reads or SearchReads.of(embedding_config_id),
            )
            rows = (
                searchable.filter(QuerySetEntry.query_set_id == query_set_id)
                .order_by(QuerySetEntry.accession)
                .all()
            )
        else:
            rows = _accessions_with_a_vector(session, p, embedding_config_id, emit, reads)
        accessions = [r[0] for r in rows]
        implicit = not p.query_set_id and not p.query_accessions
        emit(
            "predict_go_terms.load_queries_done",
            None,
            {"queries": len(accessions), "population_declared": not implicit},
            "info",
        )
        if implicit:
            _refuse_an_undeclared_corpus(len(accessions))
        return accessions


def _accessions_with_a_vector(
    session: Session,
    p: PredictGOTermsPayload,
    embedding_config_id: uuid.UUID,
    emit: EmitFn,
    reads: SearchReads | None = None,
) -> list[Any]:
    """The queries with a vector of the config, by the photo's sequences on a photo's run.

    Those the search reads (``reads``, a vector of the configuration by default): under the
    standardised residue words, the queries with a sequence at the photo's cut. A run that
    reads sequences always has a photo (refused otherwise before this, by
    ``residue_words_search``), so the branch without one reads vectors only.
    """
    reads = reads or SearchReads.of(embedding_config_id)
    photo = photo_of(session, p.annotation_set_id)
    if photo is not None:
        # A photo's run: each query searches with its sequence at the cut, and
        # its alignments read the same sequences (``photo_sequences``).
        members = member_sequences(photo)
        q = with_what_the_search_reads(
            session.query(members.c.accession), members.c.sequence_id, reads
        )
        if p.query_accessions:
            q = q.filter(members.c.accession.in_(p.query_accessions))
        emit("predict_go_terms.photo_sequences", None, {"photo_id": str(photo)}, "info")
        return q.order_by(members.c.accession).all()
    q = with_what_the_search_reads(
        session.query(Protein.accession).join(Protein.sequence),
        Protein.sequence_id,
        reads._replace(sequence=False),
    )
    if p.query_accessions:
        q = q.filter(Protein.accession.in_(p.query_accessions))
    return q.order_by(Protein.accession).all()


def _refuse_a_snapshot_the_terms_do_not_come_from(
    session: Session,
    annotation_set_id: uuid.UUID,
    ontology_snapshot_id: uuid.UUID,
) -> None:
    """A run's ontology snapshot has to be the one its terms belong to.

    WHY. Every predicted term arrives from a donor's annotation, so its
    snapshot is the annotation set's, whatever the payload says. The payload's
    value was validated for existence and then recorded, and nothing checked
    the two agreed. All three sets in the store declare a snapshot none of
    their terms belongs to: a consumer that filters by the declared value gets
    zero rows, silently.

    It is not only a label. ``_lineage_feature`` builds its parent map and
    ``_ia_feature`` its information-accretion map from the declared snapshot,
    so a mismatch does not fail, it looks up terms of one release in a map
    built from another and quietly misses. Those two features happened to be
    off in the runs that carry the mismatch, which is why nothing showed.
    """
    declared = session.get(AnnotationSet, annotation_set_id)
    if declared is None or declared.ontology_snapshot_id == ontology_snapshot_id:
        return
    raise ValueError(
        f"OntologySnapshot {ontology_snapshot_id} is not the snapshot "
        f"AnnotationSet {annotation_set_id} draws its terms from "
        f"({declared.ontology_snapshot_id}). Every predicted term comes from a "
        "donor annotation, so the two cannot differ without the recorded "
        "snapshot being false and the lineage and IA maps being built from "
        "the wrong release."
    )
