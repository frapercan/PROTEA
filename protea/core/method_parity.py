"""The two sides of ``check_method_parity``, read from the sets the platform stores (ADR-D70).

``check_method_parity`` (:mod:`protea.core.method_runtime.parity`) is pure: it compares
two sides already read. This module reads a side from a prediction set, whichever way
the set stores its scores (a method's own ``go_prediction`` rows, as an ingested or an
own-annotation set holds them, or the compact ``prediction_score`` rows of a native
writer), with every term's GO id and aspect in the set's snapshot:

- the method the set names (its code and id) and its instance release; a code renamed
  by its content is read under its current name, as every reader reads it
  (:mod:`protea.core.earlier_names`), and the side keeps the spelling the method row
  stores, which the report states;
- the facts both sides must state alike: the window (``meta.evaluation_set_id``), the
  corpus, the snapshot and the population (the query set, or the digest of the list the
  set was handed);
- the receipt of an image-run set: the image digest, the bundle root and the method id
  its producer's record names (the record the image wrote, with the image's digest).

A nearest-neighbour arm's scored set names an embedding configuration and no method row
(rung 12b's native arm). It is read under the code its configuration and its donors
name (:func:`configuration_side`), at the cut of the photo whose corpus it transfers
from; it names no window, so it is compared restricted to the window's targets.

:func:`compare_sets` reads both sides and compares them; the ladder's driver calls it,
or reads the sides itself and calls the pure function.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from typing import Any

from protea_contracts.payloads import DonorPolicy
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import DeclaredDonors, configuration_code
from protea.core.method_runtime.parity import (
    RECEIPT_FACTS,
    ParityReport,
    ParitySide,
    Row,
    check_method_parity,
)
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: A set's rows in either form, each with its GO id and aspect in the set's snapshot.
_ROWS = text(
    "SELECT p.protein_accession, t.go_id, t.aspect, p.method_score "
    "FROM go_prediction p JOIN go_term t ON t.id = p.go_term_id "
    "WHERE p.prediction_set_id = :s "
    "UNION ALL "
    "SELECT s.protein_accession, t.go_id, t.aspect, u.score "
    "FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = :s"
)


class ParitySideRefused(ValueError):
    """A set the comparison cannot read as a side, with the reason."""


def set_rows(session: Session, prediction_set_id: uuid.UUID) -> tuple[Row, ...]:
    """Every row of a set: protein, GO id, aspect and score; a row without a score is refused."""
    rows: list[Row] = []
    for protein, go_id, aspect, score in session.execute(_ROWS, {"s": prediction_set_id}):
        if score is None:
            raise ParitySideRefused(
                f"set {prediction_set_id} holds {protein} {go_id} without a score: a set of "
                "candidates is compared once it is scored"
            )
        rows.append((str(protein), str(go_id), str(aspect), float(score)))
    return tuple(rows)


def side_of(session: Session, prediction_set_id: uuid.UUID | str) -> ParitySide:
    """One set as ``check_method_parity`` reads it (see the module docstring)."""
    pset = session.get(PredictionSet, uuid.UUID(str(prediction_set_id)))
    if pset is None:
        raise ParitySideRefused(f"prediction set {prediction_set_id} not found")
    method = pset.method
    if method is None:
        return configuration_side(session, pset)
    meta: dict[str, Any] = pset.meta or {}
    population = _population(pset)
    producer = meta.get("producer") or {}
    current = earlier_names.method_code_successor(method.code)
    return ParitySide(
        method_code=current or method.code,
        method_id=str(method.id),
        rows=set_rows(session, pset.id),
        facts={
            "instance_release": method.instance_release,
            "evaluation_set_id": meta.get("evaluation_set_id"),
            "annotation_set_id": str(pset.annotation_set_id),
            "ontology_snapshot_id": str(pset.ontology_snapshot_id),
            "population": population,
        },
        receipt={
            fact: producer.get(fact) if isinstance(producer, dict) else None
            for fact in RECEIPT_FACTS
        },
        earlier_code=method.code if current else None,
    )


def _population(pset: PredictionSet) -> str | None:
    """Who a set was asked about: its query set, or the digest of the list it was handed."""
    if pset.query_set_id is not None:
        return str(pset.query_set_id)
    return ((pset.meta or {}).get("query_population") or {}).get("sha256")


def configuration_side(session: Session, pset: PredictionSet) -> ParitySide:
    """A nearest-neighbour arm's scored set, which names an embedding configuration and no method.

    Its code is the one its configuration and its donors name
    (:func:`protea.core.method_runtime.methods.configuration_code`), at the cut of the photo
    whose corpus it transfers from. It names no window, so it is compared restricted to the
    window's targets (``proteins``), where the window and the population are not read.
    """
    from protea.core.operations.export_bundle_inputs import donor_set_rule

    meta: dict[str, Any] = pset.meta or {}
    config = (
        session.get(EmbeddingConfig, pset.embedding_config_id)
        if pset.embedding_config_id is not None
        else None
    )
    photo = session.execute(
        select(CutPhoto).where(
            CutPhoto.annotation_set_id == pset.annotation_set_id, CutPhoto.kind == "full"
        )
    ).scalar_one_or_none()
    if config is None or photo is None or "donor_policy" not in meta:
        raise ParitySideRefused(
            f"prediction set {pset.id} names no method, nor a configuration transferring from "
            "a photo's corpus: parity compares the sets of two methods"
        )
    policy = DonorPolicy.model_validate(meta["donor_policy"])
    rule = (
        donor_set_rule(session, str(policy.donor_set_id))
        if policy.donor_set_id is not None
        else (int(photo.cut_release), frozenset(), frozenset())
    )
    if rule is None:
        raise ParitySideRefused(f"no code names the donors of prediction set {pset.id}")
    donors = DeclaredDonors(rule[0], rule[1], rule[2], frozenset(policy.evidence_channels or ()))
    try:
        code = configuration_code(config.model_name, donors)
    except BundleRefused as refused:
        raise ParitySideRefused(str(refused)) from refused
    return ParitySide(
        method_code=code,
        method_id="",
        rows=set_rows(session, pset.id),
        facts={
            "instance_release": int(photo.cut_release),
            "evaluation_set_id": None,
            "annotation_set_id": str(pset.annotation_set_id),
            "ontology_snapshot_id": str(pset.ontology_snapshot_id),
            "population": _population(pset),
        },
    )


def compare_sets(
    session: Session,
    native_set_id: uuid.UUID | str,
    image_set_id: uuid.UUID | str,
    *,
    proteins: Collection[str] | None = None,
) -> ParityReport:
    """``check_method_parity`` of two stored sets: the native one and its image-run one."""
    return check_method_parity(
        side_of(session, native_set_id), side_of(session, image_set_id), proteins=proteins
    )


__all__ = ["ParitySideRefused", "compare_sets", "configuration_side", "set_rows", "side_of"]
