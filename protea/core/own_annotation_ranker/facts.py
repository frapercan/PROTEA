"""What the ranker's feature table is computed from, read at a window's t0: the one reader of the store.

For a window of the own-graph frame and the own annotations set written on it (rung
1, whose rows are the candidates), it reads, at the window's t0 and nothing later:

- **the candidates**: the set's rows with the explanation each one carries (the
  aspect, the evidence codes of the direct rows that imply the term, the channel
  mask), so the table holds exactly the rows the set holds;
- **the targets' own rows**, counted: each target's direct non-experimental rows but
  ``ND``, not ``NOT``-qualified, grouped by GO id, code and channel at the cut (the rows
  ``run_own_annotations`` reads, by the same predicate), in the admitted channels;
- **t0's experimental corpus**: every protein's closed experimental state at t0, as
  the frame states an end (:func:`protea.core.own_graph_frame.end_state`: named
  under t0's ontology, its ``NOT`` terms and everything under them out, closed through
  ``is_a`` and ``part_of`` within one aspect). Each target's known terms and t0
  category are its own state; the experimental frequency and the co-annotation bound
  are counted over every protein's;
- **the direct frequency**: per term, the proteins with a direct row of it at t0, any
  code but ``ND``, ``NOT`` rows out, in the truth and the admitted channels (every row
  when every own channel is admitted);
- **the window's ontology** (its pivot, t0's on this frame), for each term's closure
  and aspect, and **each target's organism** at the cut (``cut_photo_member.taxon_id``
  of the window's opening photo).

It refuses a window of another frame (its t0 side is closed under a pivot that may be
t1's), a set that is not an own annotations set of the window, and a set written under
other channels than the table's: the codes behind a term and the rows counted would
not agree.
"""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
from sqlalchemy import distinct, func, text
from sqlalchemy.orm import Session

from protea.core import earlier_names, own_graph_frame
from protea.core._evaluation_graph import _load_parents_by_go_id, _load_pivot_term_universe
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core.evaluation import _EXP_CODES
from protea.core.method_runtime.own_annotations import OwnTerm
from protea.core.operations._donor_admission import (
    admit_channels,
    channels_of_the_cut,
    positive_rows,
)
from protea.core.own_annotation_ranker.coannotation import coannotation_bound
from protea.core.own_annotation_ranker.features import (
    CutStatistics,
    OwnRowCount,
    TargetState,
    admitted_channels,
    every_channel,
    feature_table,
)
from protea.core.t0_category import categories_of
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import (
    ProteinGOAnnotation,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: Codes that are not knowledge about the protein, never counted: no data available.
NOT_KNOWLEDGE = ("ND",)
#: The stem of every code the native own annotations method writes under
#: (``protea.core.operations.run_own_annotations.method_code``).
OWN_ANNOTATIONS_CODE = "own-annotations-"


class FeaturesRefused(ValueError):
    """A feature table the reader will not compute, with the reason."""


def set_channels(pset: PredictionSet) -> tuple[str, ...]:
    """The own channels an own annotations set was written under (every one when unset)."""
    recipe = (pset.method.recipe if pset.method is not None else None) or {}
    return admitted_channels(recipe.get("evidence_channels"))


def refuse_unless_candidates(
    pset: PredictionSet | None, window: EvaluationSet, channels: Sequence[str]
) -> PredictionSet:
    """The own annotations set of ``window``, written under ``channels``, or a refusal."""
    if pset is None:
        raise FeaturesRefused("the candidates' prediction set is not stored")
    meta = pset.meta or {}
    if str(meta.get("evaluation_set_id")) != str(window.id):
        raise FeaturesRefused(
            f"prediction set {pset.id} was read on window {meta.get('evaluation_set_id')}, "
            f"not on {window.id}: the candidates are the own terms of the window's targets"
        )
    method = pset.method
    code = "" if method is None else earlier_names.method_code_successor(method.code) or method.code
    if method is None or method.runtime != "native" or not code.startswith(OWN_ANNOTATIONS_CODE):
        raise FeaturesRefused(
            f"prediction set {pset.id} was not written by the native own annotations method, "
            "whose rows and their explanations are the ranker's candidates"
        )
    written = set_channels(pset)
    if written != tuple(channels):
        raise FeaturesRefused(
            f"prediction set {pset.id} was written under the channels {list(written)}, and the "
            f"table counts {list(channels)}: the codes behind a term and the rows counted would "
            "not agree"
        )
    return pset


def own_graph_window(session: Session, evaluation_set_id: str) -> EvaluationSet:
    """A window of the own-graph frame, whose t0 side a method may read, or a refusal."""
    window = session.get(EvaluationSet, uuid.UUID(str(evaluation_set_id)))
    if window is None:
        raise FeaturesRefused(f"evaluation set {evaluation_set_id} not found")
    if window.truth_profile != own_graph_frame.PROFILE:
        raise FeaturesRefused(
            f"window {window.id} is of the {window.truth_profile!r} frame; the ranker reads a "
            "target's t0 category and known terms, which are read on the own-graph frame only"
        )
    return window


def opening_photo(session: Session, window: EvaluationSet) -> CutPhoto:
    """The full photo the window opens at."""
    photo = (
        session.query(CutPhoto)
        .filter(CutPhoto.annotation_set_id == window.old_annotation_set_id, CutPhoto.kind == "full")
        .one_or_none()
    )
    if photo is None:
        raise FeaturesRefused(f"window {window.id} does not open at a loaded full photo")
    return photo


_CANDIDATES = text(
    "SELECT pe.accession, gt.go_id, pe.payload FROM prediction_explanation pe "
    "JOIN go_term gt ON gt.id = pe.go_term_id WHERE pe.prediction_set_id = :s"
)


def candidate_terms(session: Session, prediction_set_id: uuid.UUID) -> dict[str, list[OwnTerm]]:
    """Each target's own terms, as the set's explanations record them."""
    found: dict[str, list[OwnTerm]] = defaultdict(list)
    for accession, go_id, payload in session.execute(_CANDIDATES, {"s": prediction_set_id}):
        why = payload or {}
        mask = why.get("channel_mask")
        found[str(accession)].append(
            OwnTerm(
                str(go_id),
                str(why["aspect"]),
                tuple(sorted(str(c) for c in why.get("codes") or ())),
                None if mask is None else int(mask),
            )
        )
    return dict(found)


_OWN_ROWS = text(
    "SELECT pga.protein_accession, gt.go_id, pga.evidence_code, "
    "evidence_channel_of(:table, pga.evidence_code, pga.db_reference, pga.with_from, "
    "coalesce(m.superset, false)), count(*) "
    "FROM protein_go_annotation pga JOIN go_term gt ON gt.id = pga.go_term_id "
    "LEFT JOIN cut_photo_member m ON m.photo_id = :photo AND m.accession = pga.protein_accession "
    "WHERE pga.annotation_set_id = :s AND pga.protein_accession = ANY(:t) "
    "AND NOT (pga.evidence_code = ANY(:skip)) "
    "AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%') "
    "GROUP BY 1, 2, 3, 4"
)


def own_row_counts(
    session: Session, photo: CutPhoto, targets: Collection[str], channels: Sequence[str]
) -> dict[str, list[OwnRowCount]]:
    """Each target's direct own rows in ``channels``, grouped by GO id, code and channel.

    A row whose channel the photo's table cannot read has none, and counts only when
    every own channel is admitted, as ``run_own_annotations`` admits it.
    """
    admit_all = every_channel(channels)
    found: dict[str, list[OwnRowCount]] = defaultdict(list)
    bound = {
        "table": photo.channel_table_sha256,
        "photo": photo.id,
        "s": photo.annotation_set_id,
        "t": sorted(targets),
        "skip": [*_EXP_CODES, *NOT_KNOWLEDGE],
    }
    for accession, go_id, code, channel, rows in session.execute(_OWN_ROWS, bound):
        if not admit_all and channel not in channels:
            continue
        found[str(accession)].append(
            OwnRowCount(str(go_id), str(code), None if channel is None else str(channel), int(rows))
        )
    return dict(found)


def direct_holders(session: Session, photo: CutPhoto, channels: Sequence[str]) -> dict[str, int]:
    """Per term, the proteins with a direct positive row of it at t0, any code but ``ND``.

    Every row counts when every own channel is admitted; otherwise only the rows of the
    truth and of ``channels``, read as a donor policy reads them (stored, or computed).
    """
    rows = (
        session.query(ProteinGOAnnotation)
        .join(GOTerm, GOTerm.id == ProteinGOAnnotation.go_term_id)
        .filter(
            ProteinGOAnnotation.annotation_set_id == photo.annotation_set_id,
            ~ProteinGOAnnotation.evidence_code.in_(NOT_KNOWLEDGE),
            positive_rows(),
        )
    )
    if not every_channel(channels):
        listed = ["truth", *channels]
        source = channels_of_the_cut(
            session, photo.annotation_set_id, SimpleNamespace(evidence_channels=listed)
        )
        rows = admit_channels(rows, listed, source, whole_set=True)
    counted = rows.with_entities(
        GOTerm.go_id, func.count(distinct(ProteinGOAnnotation.protein_accession))
    ).group_by(GOTerm.go_id)
    return {str(go_id): int(n) for go_id, n in counted}


def experimental_corpus(session: Session, window: EvaluationSet) -> own_graph_frame.ByAspect:
    """Every protein's closed experimental state at t0, as the frame states the window's start."""
    ontology = load_end_ontology(session, window.old_native_snapshot_id)
    rows, not_rows = load_end_rows(
        session, window.old_annotation_set_id, window.not_codes == "experimental"
    )
    state, _ = own_graph_frame.end_state(ontology, rows, not_rows, Counter(), "t0")
    return state


def organisms(session: Session, photo: CutPhoto, targets: Collection[str]) -> dict[str, int | None]:
    """Each target's NCBI taxon as the photo records it."""
    found = session.execute(
        text(
            "SELECT accession, taxon_id FROM cut_photo_member "
            "WHERE photo_id = :p AND accession = ANY(:a)"
        ),
        {"p": photo.id, "a": sorted(targets)},
    )
    return {str(a): (None if t is None else int(t)) for a, t in found}


def target_states(
    corpus: own_graph_frame.ByAspect, targets: Collection[str], taxa: Mapping[str, int | None]
) -> dict[str, TargetState]:
    """Each target's t0 state: its known terms by aspect, its categories and its organism."""
    categories = categories_of(targets, corpus)
    states: dict[str, TargetState] = {}
    for accession in targets:
        held = corpus.get(accession) or {}
        states[accession] = TargetState(
            known={aspect: frozenset(terms) for aspect, terms in held.items()},
            categories={a: categories[(accession, a)].code for a in ("P", "F", "C")},
            organism=taxa.get(accession),
        )
    return states


@dataclass(frozen=True)
class WindowFeatures:
    """A window's feature table and what was read to compute it."""

    table: pa.Table
    channels: tuple[str, ...]
    record: dict[str, Any]


def cut_statistics(
    session: Session, window: EvaluationSet, corpus: own_graph_frame.ByAspect, holders: Any
) -> CutStatistics:
    """The term facts of the window's t0: closure, aspects, frequencies, co-annotation."""
    universe, aspect_of = _load_pivot_term_universe(session, window.pivot_snapshot_id)
    terms = sorted(universe)
    states = (frozenset().union(*held.values()) for held in corpus.values())
    bound = coannotation_bound(states, terms)
    return CutStatistics(
        parents=_load_parents_by_go_id(session, window.pivot_snapshot_id),
        aspect_of=dict(aspect_of),
        experimental_holders={t: int(n) for t, n in zip(terms, bound.holders, strict=True) if n},
        direct_holders=holders,
        coannotation=bound,
    )


def window_features(
    session: Session, evaluation_set_id: str, prediction_set_id: str, channels: Sequence[str]
) -> WindowFeatures:
    """The feature table of a window's candidates, read at its t0 (the module says what)."""
    window = own_graph_window(session, evaluation_set_id)
    pset = refuse_unless_candidates(
        session.get(PredictionSet, uuid.UUID(str(prediction_set_id))), window, channels
    )
    photo = opening_photo(session, window)
    candidates = candidate_terms(session, pset.id)
    corpus = experimental_corpus(session, window)
    cut = cut_statistics(session, window, corpus, direct_holders(session, photo, channels))
    states = target_states(corpus, list(candidates), organisms(session, photo, candidates))
    rows = own_row_counts(session, photo, candidates, channels)
    table = feature_table(candidates, rows, states, cut)
    record = {
        "evaluation_set_id": str(window.id),
        "prediction_set_id": str(pset.id),
        "photo_id": str(photo.id),
        "evidence_channels": list(channels),
        "targets": len(candidates),
        "rows": table.num_rows,
        "corpus_proteins": len(corpus),
        "anchors": len(cut.coannotation.anchor_row),
    }
    return WindowFeatures(table, tuple(channels), record)


__all__ = [
    "FeaturesRefused",
    "WindowFeatures",
    "candidate_terms",
    "cut_statistics",
    "direct_holders",
    "experimental_corpus",
    "opening_photo",
    "organisms",
    "own_graph_window",
    "own_row_counts",
    "refuse_unless_candidates",
    "set_channels",
    "target_states",
    "window_features",
]
