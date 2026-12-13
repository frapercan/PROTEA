"""Embeddings service: pure-logic helpers extracted from
``protea.api.routers.embeddings``.

Validation rules, ORM ↔ dict serialisers, and the predictions-TSV
streaming generator live here so non-router callers (CLI tools,
batch scripts) can reuse them without pulling FastAPI in.

The router translates the domain exceptions raised here to HTTP
responses:

- :class:`InvalidEmbeddingConfigError` → ``422 Unprocessable Entity``
  (validation errors carry a list of human-readable messages in
  ``.errors``).
- :class:`EntityNotFoundError` → ``404 Not Found`` (e.g. a
  ``PredictionSet`` UUID does not resolve).
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core.embedding_identity import IDENTITY_FIELDS
from protea.core.operations._method_score_predictions import COMPACT_FORM, stored_form
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.go_prediction import GOPrediction
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.scoring_config import ScoringConfig
from protea.infrastructure.orm.models.method.method import Method

# VALID_* sets canonically defined in _embeddings_validation_helpers; re-exported
# here so existing callers and ``__all__`` consumers keep working.
from protea.services._embeddings_validation_helpers import (  # noqa: E402,F401
    VALID_BACKENDS,
    VALID_LAYER_AGG,
    VALID_POOLING,
)
from protea.services._prediction_set_summary import (
    TOP_TERMS,
    go_term_distribution,
    per_protein_counts,
    summary_of,
)


class EmbeddingsServiceError(Exception):
    """Base class for embeddings-service domain errors."""


class EntityNotFoundError(EmbeddingsServiceError):
    """Generic 404; a referenced entity does not exist.

    Construct with the entity label (e.g. ``"PredictionSet"``) and
    the looked-up UUID; the message becomes ``"<entity> not found"``.
    Pickle-safe via ``__reduce__`` so the structured ``entity`` /
    ``entity_id`` attributes survive a round-trip without tripping
    flake8-bugbear B042.
    """

    def __init__(self, entity: str, entity_id: uuid.UUID) -> None:  # noqa: B042
        super().__init__(f"{entity} not found")
        self.entity = entity
        self.entity_id = entity_id

    def __reduce__(self) -> tuple[type, tuple[str, uuid.UUID]]:
        return (self.__class__, (self.entity, self.entity_id))


class InvalidEmbeddingConfigError(EmbeddingsServiceError):
    """Validation failure for an EmbeddingConfig request body.

    ``errors`` carries a list of human-readable messages, one per
    failed rule, suitable for inclusion in the HTTP 422 response
    body.
    """

    def __init__(self, errors: list[str]) -> None:
        self.errors = errors
        super().__init__("; ".join(errors) if errors else "invalid embedding config")


class InvalidUUIDFieldError(EmbeddingsServiceError):
    """Predict request body had a field that does not parse as UUID.

    Carries the offending field name in ``field``; the router
    translates this to ``422`` with detail
    ``"<field> must be a valid UUID"``.
    """

    def __init__(self, field: str) -> None:  # noqa: B042
        super().__init__(f"{field} must be a valid UUID")
        self.field = field

    def __reduce__(self) -> tuple[type, tuple[str]]:
        return (self.__class__, (self.field,))


_PREDICT_ENTITY_MAP: tuple[tuple[str, str, type], ...] = (
    ("embedding_config_id", "EmbeddingConfig", EmbeddingConfig),
    ("annotation_set_id", "AnnotationSet", AnnotationSet),
    ("ontology_snapshot_id", "OntologySnapshot", OntologySnapshot),
)


def validate_predict_request(session: Session, body: dict[str, Any]) -> dict[str, uuid.UUID]:
    """Parse + validate the three required UUID fields of a predict request.

    Returns a dict mapping field name to its parsed :class:`uuid.UUID`.
    Raises :class:`InvalidUUIDFieldError` for parse failures (router →
    422) or :class:`EntityNotFoundError` if a referenced entity does
    not exist (router → 404). Field order is preserved so the first
    failure wins, matching the previous in-router behaviour.
    """
    parsed: dict[str, uuid.UUID] = {}
    for field, _, _ in _PREDICT_ENTITY_MAP:
        try:
            parsed[field] = uuid.UUID(str(body.get(field)))
        except (ValueError, AttributeError):
            raise InvalidUUIDFieldError(field) from None

    for field, label, model_cls in _PREDICT_ENTITY_MAP:
        if session.get(model_cls, parsed[field]) is None:
            raise EntityNotFoundError(label, parsed[field])

    return parsed


# validate_embedding_config_body lives in _embeddings_validation_helpers and
# is re-exported below so existing router/CLI imports keep working unchanged.
from protea.services._embeddings_validation_helpers import (  # noqa: E402,F401
    validate_embedding_config_body,
)


def config_to_dict(c: EmbeddingConfig, embedding_count: int | None = None) -> dict[str, Any]:
    """Serialise an :class:`EmbeddingConfig` ORM row to its API dict shape.

    The ``embedding_count`` field is only included when the caller
    has a number to report (the bare ``GET /configs/{id}`` endpoint
    does not).
    """
    out: dict[str, Any] = {
        "id": str(c.id),
        "model_name": c.model_name,
        "model_backend": c.model_backend,
        "layer_indices": c.layer_indices,
        "layer_agg": c.layer_agg,
        "pooling": c.pooling,
        "normalize_residues": c.normalize_residues,
        "normalize": c.normalize,
        "embedding_scale": c.embedding_scale,
        "max_length": c.max_length,
        "use_chunking": c.use_chunking,
        "chunk_size": c.chunk_size,
        "chunk_overlap": c.chunk_overlap,
        "description": c.description,
        "display_name": c.display_name,
        "family": c.family,
        "kind": c.kind,
        # Which column holds the vectors, dense or sparse (ADR-D72).
        "vector_storage": c.vector_storage,
        "derived_from_embedding_config_id": (
            str(c.derived_from_embedding_config_id) if c.derived_from_embedding_config_id else None
        ),
        # The cut, read by the leakage guard. Serialised because a field that
        # decides whether a configuration may be scored at all should be
        # visible from the surface that creates it.
        "trained_on_annotation_set_id": (
            str(c.trained_on_annotation_set_id) if c.trained_on_annotation_set_id else None
        ),
        "created_at": c.created_at.isoformat(),
    }
    if embedding_count is not None:
        out["embedding_count"] = embedding_count
    return out


# cascade_delete_embedding_config + compute_go_term_distribution own the
# heavy DB work; service-layer wrappers above keep the existence check.
from protea.services._embeddings_admin_helpers import (  # noqa: E402
    cascade_delete_embedding_config,
    compute_go_term_distribution,
)

# PREDICTIONS_TSV_COLUMNS / _format_float / _format_optional canonically
# defined in _embeddings_predictions_helpers; re-exported here so existing
# callers (and ``__all__`` consumers) keep working.
from protea.services._embeddings_predictions_helpers import (  # noqa: E402,F401
    EXPLAINED_ROWS_DEFAULT,
    PREDICTIONS_TSV_COLUMNS,
    _format_float,
    _format_optional,
    build_predictions_for_protein,
    iter_predictions_tsv,
)

#: The one field an operator may correct after the fact (``PATCH /embeddings/configs/{config_id}``):
#: the long descriptor, the sentence that says what the configuration's vectors are (ADR-D58, note
#: of 2026-12-04). The short descriptor, ``display_name``, is a name and is never rewritten once a
#: row exists (ADR-D58, decision 2). A recipe field derives the id, so another value makes another
#: configuration, and every other field records how the configuration was made.
CORRECTABLE_FIELDS: tuple[str, ...] = ("description",)


def describe_embedding_config(
    session: Session,
    config_id: uuid.UUID,
    body: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Correct a configuration's description; return the configuration and what changed.

    ``body`` is ``{"description": <a sentence>}``, a non-empty string, stored without the
    whitespace around it. Everything else is refused: ``display_name`` because a name is never
    rewritten, a recipe field because the id is derived from the recipe and another recipe is
    another configuration (``POST /embeddings/configs``), ``null`` because a description is
    corrected and never cleared, and any other field because it records how the configuration
    was made. The change is ``{"before": ..., "after": ...}`` when the description moves and
    empty when it does not, so the caller records only a real correction.

    The configuration is read under a row lock, so two corrections at once are applied one
    after the other, each recording the description the other left.

    Raises :class:`InvalidEmbeddingConfigError` (422) for a body it refuses, before reading the
    configuration, and :class:`EntityNotFoundError` (404) when ``config_id`` names none.
    """
    errors = _description_body_errors(body)
    if errors:
        raise InvalidEmbeddingConfigError(errors)
    config = session.get(EmbeddingConfig, config_id, with_for_update=True)
    if config is None:
        raise EntityNotFoundError("EmbeddingConfig", config_id)
    after = body["description"].strip()
    before = config.description
    if before == after:
        return config_to_dict(config), {}
    config.description = after
    session.flush()
    return config_to_dict(config), {"before": before, "after": after}


def _description_body_errors(body: Any) -> list[str]:
    """Why ``body`` cannot correct a description, one message per reason; empty when it can."""
    if not isinstance(body, dict):
        return ['the body is {"description": "<a sentence>"}']
    errors = [_why_not_correctable(field) for field in sorted(set(body) - set(CORRECTABLE_FIELDS))]
    if "description" not in body:
        errors.append('the body names the description to correct: {"description": "<a sentence>"}')
        return errors
    value = body["description"]
    if not isinstance(value, str) or not value.strip():
        errors.append(
            "description is a non-empty string: a description is corrected, never cleared"
        )
    elif "\x00" in value:
        errors.append("description holds a NUL character, which a text column cannot store")
    return errors


def _why_not_correctable(field: str) -> str:
    if field == "display_name":
        return (
            "display_name is the configuration's short descriptor, a name, and a name is never "
            "rewritten once a row exists"
        )
    if field in IDENTITY_FIELDS:
        return (
            f"{field} is part of the recipe the id is derived from; another recipe is another "
            "configuration (POST /embeddings/configs)"
        )
    return f"{field} records how the configuration was made; only the description is corrected"


def assert_prediction_set_exists(session: Session, prediction_set_id: uuid.UUID) -> None:
    """Raise :class:`EntityNotFoundError` if the PredictionSet UUID is unknown."""
    if session.get(PredictionSet, prediction_set_id) is None:
        raise EntityNotFoundError("PredictionSet", prediction_set_id)


def _id_text(value: uuid.UUID | None) -> str | None:
    """A nullable id as text, without turning an absent one into the word None."""
    return None if value is None else str(value)


def _prediction_sets_query(session: Session) -> Any:
    """The 100 most recent prediction sets with their producer and references.

    The producer is joined OUTER, both halves of it: a method's prediction set
    has no embedding configuration (ADR-D60, decision 3), and an inner join
    would drop it from the listing while the row sat in the table. The corpus
    and the ontology stay inner joins, because both columns are NOT NULL and
    restricted, so they cannot lose a row.
    """
    return (
        session.query(PredictionSet, EmbeddingConfig, Method, AnnotationSet, OntologySnapshot)
        .outerjoin(EmbeddingConfig, PredictionSet.embedding_config_id == EmbeddingConfig.id)
        .outerjoin(Method, PredictionSet.method_id == Method.id)
        .join(AnnotationSet, PredictionSet.annotation_set_id == AnnotationSet.id)
        .join(OntologySnapshot, PredictionSet.ontology_snapshot_id == OntologySnapshot.id)
        .order_by(PredictionSet.created_at.desc())
        .limit(100)
    )


def _code_successor(method: Method | None) -> str | None:
    """The current code that replaces a method's code renamed by its content, or None.

    A method registered under an earlier code keeps it (a code is part of its
    identity); :func:`protea.core.earlier_names.method_code_successor` names the code
    that replaces it.
    """
    return None if method is None else earlier_names.method_code_successor(method.code)


def list_prediction_sets_data(session: Session) -> list[dict[str, Any]]:
    """Top 100 most-recent ``PredictionSet`` rows joined with their context.

    Returns a list of dicts each carrying the embedding-config name,
    annotation-set label, ontology version, plus the per-set
    ``prediction_count``. A set counted once (``prediction_set.summary``,
    #1279) gives its count from there; only the listed sets not counted yet
    are counted, by one ``GROUP BY`` restricted to them. The listing used to
    group every row of ``go_prediction``, every set's and not only the 100
    listed: 7.7 s on dev with 110 sets, measured 2026-11-21.

    A set produced by a method carries ``method_id`` and ``method_code``;
    one with no embedding configuration carries None in both configuration
    fields rather than being left out (:func:`_prediction_sets_query`).
    """
    rows = _prediction_sets_query(session).all()
    counts = {ps.id: int(ps.summary["rows"]) for ps, *_ in rows if ps.summary}
    pending = [ps.id for ps, *_ in rows if not ps.summary]
    if pending:
        for set_id, cnt in (
            session.query(GOPrediction.prediction_set_id, func.count(GOPrediction.id))
            .filter(GOPrediction.prediction_set_id.in_(pending))
            .group_by(GOPrediction.prediction_set_id)
        ):
            counts[set_id] = int(cnt)
        # A scored set holds its pairs as arrays, one row per protein.
        for set_id, pairs in (
            session.query(
                PredictionScore.prediction_set_id,
                func.sum(func.cardinality(PredictionScore.go_term_ids)),
            )
            .filter(PredictionScore.prediction_set_id.in_(pending))
            .group_by(PredictionScore.prediction_set_id)
        ):
            counts[set_id] = counts.get(set_id, 0) + int(pairs or 0)
    return [
        {
            "id": str(ps.id),
            "embedding_config_id": _id_text(ps.embedding_config_id),
            "embedding_config_name": ec.model_name if ec is not None else None,
            "method_id": _id_text(ps.method_id),
            "method_code": method.code if method is not None else None,
            "method_code_successor": _code_successor(method),
            "annotation_set_id": str(ps.annotation_set_id),
            "annotation_set_label": (
                f"{ann.source} {ann.source_version}" if ann.source_version else ann.source
            ),
            "ontology_snapshot_id": str(ps.ontology_snapshot_id),
            "ontology_snapshot_version": snap.obo_version,
            "query_set_id": str(ps.query_set_id) if ps.query_set_id else None,
            "limit_per_entry": ps.limit_per_entry,
            "distance_threshold": ps.distance_threshold,
            "created_at": ps.created_at.isoformat(),
            "prediction_count": int(counts.get(ps.id, 0)),
        }
        for ps, ec, method, ann, snap in rows
    ]


def get_prediction_set_data(
    session: Session,
    prediction_set_id: uuid.UUID,
    *,
    per_protein: bool = False,
) -> dict[str, Any]:
    """Retrieve a prediction set with its counts, read from its summary.

    The counts are the set's summary (``_prediction_set_summary``), counted on
    the first read and kept: a set does not change after it is written.
    ``per_protein_counts`` (every protein's number of terms, some 37,000 entries
    on a window's set) is returned only when asked for; the set's page reads the
    total and pages through the proteins instead.

    Raises :class:`EntityNotFoundError` when the UUID does not resolve.
    """
    ps = session.get(PredictionSet, prediction_set_id)
    if ps is None:
        raise EntityNotFoundError("PredictionSet", prediction_set_id)

    summary = summary_of(session, ps.id, ps.summary)
    config_id = (ps.meta or {}).get("scoring_config_id")

    return {
        "id": str(ps.id),
        "embedding_config_id": _id_text(ps.embedding_config_id),
        "method_id": _id_text(ps.method_id),
        "annotation_set_id": str(ps.annotation_set_id),
        "ontology_snapshot_id": str(ps.ontology_snapshot_id),
        "query_set_id": str(ps.query_set_id) if ps.query_set_id else None,
        "limit_per_entry": ps.limit_per_entry,
        "distance_threshold": ps.distance_threshold,
        "created_at": ps.created_at.isoformat(),
        "prediction_count": summary["rows"],
        "protein_count": summary["proteins"],
        # True while the job that writes the set runs: the counts are read live
        # and will change, and nothing is kept until the set is complete.
        "counts_provisional": bool(summary.get("provisional")),
        "per_protein_counts": (
            per_protein_counts(session, ps.id, live=bool(summary.get("provisional")))
            if per_protein
            else None
        ),
        # A scored set names the candidate set it scored and the configuration
        # it read; both None on a candidate set.
        "scored_from": (ps.meta or {}).get("scored_from"),
        "scoring_config_id": config_id,
        "scoring_config_name": _scoring_config_names(session, [config_id]).get(config_id or ""),
        # A candidate set is scored by score_prediction_set, one set per scoring.
        "scored_sets": scored_sets_of(session, ps.id),
        # The form its rows are stored in: wide (go_prediction, the rows the wide
        # export writes) or compact (prediction_score, exported in three columns);
        # None while the set holds no rows.
        "stored_form": stored_form(session, ps.id),
    }


def scored_sets_of(session: Session, candidate_set_id: uuid.UUID) -> list[dict[str, Any]]:
    """The scored sets made from a candidate set, newest first, with their configuration.

    Empty for a scored set, since nothing is scored from one. The configuration is
    named when its id resolves; a set whose record names none keeps the id it has.
    """
    rows = (
        session.query(PredictionSet.id, PredictionSet.meta, PredictionSet.created_at)
        .filter(PredictionSet.meta["scored_from"].astext == str(candidate_set_id))
        .order_by(PredictionSet.created_at.desc())
        .all()
    )
    names = _scoring_config_names(
        session, [(meta or {}).get("scoring_config_id") for _, meta, _ in rows]
    )
    return [
        {
            "id": str(set_id),
            "scoring_config_id": (meta or {}).get("scoring_config_id"),
            "scoring_config_name": names.get((meta or {}).get("scoring_config_id") or ""),
            "created_at": created_at.isoformat(),
        }
        for set_id, meta, created_at in rows
    ]


def _scoring_config_names(session: Session, config_ids: list[str | None]) -> dict[str, str]:
    """The name of each scoring configuration id that resolves; the rest are left out."""
    known = {uuid.UUID(c) for c in config_ids if c and _is_uuid(c)}
    if not known:
        return {}
    query = session.query(ScoringConfig.id, ScoringConfig.name)
    return {str(i): n for i, n in query.filter(ScoringConfig.id.in_(known))}


def _is_uuid(text: str) -> bool:
    try:
        uuid.UUID(text)
    except ValueError:
        return False
    return True


# prepare_three_column_export + iter_predictions_three_columns_tsv live in
# _embeddings_three_column_helpers and are re-exported below so existing
# router/CLI imports keep working unchanged.
from protea.services._embeddings_three_column_helpers import (  # noqa: E402,F401
    iter_predictions_three_columns_tsv,
    prepare_three_column_export,
)


def delete_prediction_set_cascade(
    session: Session,
    prediction_set_id: uuid.UUID,
) -> dict[str, Any]:
    """Delete a :class:`PredictionSet` and all its :class:`GOPrediction` rows.

    Returns ``{"deleted": <id>, "predictions_deleted": <count>}``. Raises
    :class:`EntityNotFoundError` when the UUID does not resolve so the
    router can translate to 404.
    """
    ps = session.get(PredictionSet, prediction_set_id)
    if ps is None:
        raise EntityNotFoundError("PredictionSet", prediction_set_id)

    deleted_predictions = (
        session.query(GOPrediction)
        .filter(GOPrediction.prediction_set_id == prediction_set_id)
        .delete(synchronize_session=False)
    )
    session.delete(ps)
    return {"deleted": str(prediction_set_id), "predictions_deleted": deleted_predictions}


def delete_embedding_config_cascade(
    session: Session,
    config_id: uuid.UUID,
) -> dict[str, Any]:
    """Cascade-delete an :class:`EmbeddingConfig` and all linked rows.

    Raises :class:`EntityNotFoundError` when ``config_id`` does not
    resolve. Body lives in
    :func:`_embeddings_admin_helpers.cascade_delete_embedding_config`.
    """
    c = session.get(EmbeddingConfig, config_id)
    if c is None:
        raise EntityNotFoundError("EmbeddingConfig", config_id)
    return cascade_delete_embedding_config(session, c)


# list_proteins_in_prediction_set lives in _embeddings_proteins_helpers and
# is re-exported below so existing router/CLI imports keep working unchanged.
from protea.services._embeddings_proteins_helpers import (  # noqa: E402,F401
    list_proteins_in_prediction_set,
)


def get_predictions_for_protein(
    session: Session,
    *,
    prediction_set_id: uuid.UUID,
    accession: str,
    go_id: str | None = None,
    top: int = EXPLAINED_ROWS_DEFAULT,
) -> list[dict[str, Any]]:
    """Return the predicted GO terms of one protein, from either form, each with its explanation.

    ``go_id`` keeps one term's rows; the ``top`` best rows by score are explained (see
    :func:`~protea.services._embeddings_predictions_helpers.build_predictions_for_protein`).
    Raises :class:`EntityNotFoundError` when the PredictionSet does
    not resolve. (No 404 for unknown accession; returns empty list,
    matching the legacy endpoint's behaviour.)
    """
    if session.get(PredictionSet, prediction_set_id) is None:
        raise EntityNotFoundError("PredictionSet", prediction_set_id)
    return build_predictions_for_protein(
        session,
        prediction_set_id=prediction_set_id,
        accession=accession,
        go_id=go_id,
        top=top,
    )


def get_go_term_distribution_data(
    session: Session,
    *,
    prediction_set_id: uuid.UUID,
    limit: int = 50,
) -> dict[str, Any]:
    """Return the most-frequent GO terms predicted in this set + per-aspect totals.

    Raises :class:`EntityNotFoundError` when the PredictionSet does
    not resolve. Body lives in
    :func:`_embeddings_admin_helpers.compute_go_term_distribution`.
    """
    ps = session.get(PredictionSet, prediction_set_id)
    if ps is None:
        raise EntityNotFoundError("PredictionSet", prediction_set_id)
    if limit <= TOP_TERMS:
        return go_term_distribution(summary_of(session, ps.id, ps.summary), limit)
    return compute_go_term_distribution(
        session,
        prediction_set_id=prediction_set_id,
        limit=limit,
    )


__all__ = [
    "COMPACT_FORM",
    "PREDICTIONS_TSV_COLUMNS",
    "VALID_BACKENDS",
    "VALID_LAYER_AGG",
    "VALID_POOLING",
    "EmbeddingsServiceError",
    "EntityNotFoundError",
    "InvalidEmbeddingConfigError",
    "CORRECTABLE_FIELDS",
    "InvalidUUIDFieldError",
    "assert_prediction_set_exists",
    "config_to_dict",
    "delete_embedding_config_cascade",
    "describe_embedding_config",
    "delete_prediction_set_cascade",
    "get_go_term_distribution_data",
    "get_prediction_set_data",
    "get_predictions_for_protein",
    "iter_predictions_three_columns_tsv",
    "iter_predictions_tsv",
    "list_prediction_sets_data",
    "list_proteins_in_prediction_set",
    "prepare_three_column_export",
    "stored_form",
    "validate_embedding_config_body",
    "validate_predict_request",
]
