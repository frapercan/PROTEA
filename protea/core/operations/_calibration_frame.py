"""What a calibration reads of a window: a fitting window's truth, or an apply window's t0 side.

A **fit** reads its fitting windows (role ``training``, LAFA's frame): each window's
groundtruth (the gains of its benchmark pairs, the partial-knowledge known terms),
its terms of interest, its t0 categories, the evaluator's ancestry and the files the
evaluator scores the out-of-fold scores against. An **apply** reads the window it
applies to through its t0 side and its declared target set only, never its
groundtruth, its buckets or its t1 annotation set: the targets are the window's
declared target set (a toy window's sample, a full window's ``evaluation_targets``
set), and a window without one is refused.

The instance a fit lives at is the cut its latest fitting window ends at, and its
photos (every full photo at or before that cut) are the ones its fold assignment is
drawn over.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core import own_graph_frame
from protea.core._evaluation_leakage import _release, frame_of
from protea.core.calibration.folds import FoldAssignment, fold_assignment, instance_photos
from protea.core.contracts.method import InstanceCut
from protea.core.contracts.operation import EmitFn
from protea.core.evaluation import load_evaluation_data_for_set
from protea.core.method_write import declared_targets
from protea.core.operating_point.grid import EvaluatorInputs
from protea.core.operating_point.hierarchy import Ancestry, ancestry_from_obo
from protea.core.operations._evaluate_prediction_set_data_helpers import (
    write_ground_truth_files,
    write_terms_of_interest,
)
from protea.core.operations._evaluate_prediction_set_setup import window_terms_of_interest
from protea.core.operations._evaluation_artifacts import resolve_ia_file, resolve_obo
from protea.core.t0_category import T0Categories, t0_side
from protea.core.term_frequency import ROOTS
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.information_accretion_set import (
    InformationAccretionSet,
)
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

#: The window role a fit reads: the fitting windows.
FITTING_ROLE = "training"


class CalibrationRefused(ValueError):
    """A fit or an apply the operation will not make, with the reason."""


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    """An emit that records nothing, for the staging helpers' own events."""


def window_photo(session: Session, eset: EvaluationSet) -> CutPhoto:
    """The full photo the window opens at."""
    photo = session.execute(
        select(CutPhoto).where(
            CutPhoto.annotation_set_id == eset.old_annotation_set_id, CutPhoto.kind == "full"
        )
    ).scalar_one_or_none()
    if photo is None:
        raise CalibrationRefused(f"window {eset.id} does not open at a loaded full photo")
    return photo


def own_graph_window(session: Session, evaluation_set_id: str) -> EvaluationSet:
    """A window of LAFA's frame, whose t0 side a method may read, or a refusal."""
    eset = session.get(EvaluationSet, uuid.UUID(str(evaluation_set_id)))
    if eset is None:
        raise CalibrationRefused(f"evaluation set {evaluation_set_id} not found")
    if eset.truth_profile != own_graph_frame.PROFILE:
        raise CalibrationRefused(
            f"window {eset.id} is of the {eset.truth_profile!r} frame; a calibration keys its "
            "strata by the t0 category, which is read on LAFA's frame only"
        )
    return eset


def fitting_windows(session: Session, ids: Sequence[str]) -> list[EvaluationSet]:
    """The fitting windows, refusing any that is not one, ordered by the cut they end at.

    Only windows of role ``training`` are fitted on: the selection window's labels
    are never read by a fit, not even cross-fitted.
    """
    windows = [own_graph_window(session, i) for i in ids]
    for eset in windows:
        if eset.window_role != FITTING_ROLE:
            raise CalibrationRefused(
                f"window {eset.id} has role {eset.window_role!r}; a fit reads the fitting "
                f"windows (role {FITTING_ROLE!r}) only, and nothing is fitted on another "
                "window's labels, not even cross-fitted"
            )
    ends = {str(w.id): _end_release(session, w) for w in windows}
    return sorted(windows, key=lambda w: (ends[str(w.id)], str(w.id)))


def information_accretion_sets(
    session: Session, windows: Sequence[EvaluationSet], ids: dict[str, str]
) -> dict[str, dict[str, Any]]:
    """Each fitting window's information-accretion set, refused unless the window may read it.

    A window's out-of-fold grid is weighted by a table computed on the window's own
    graph (its pivot) from a corpus dated at or before the window's start: a table
    counted on a later corpus would weigh the window's terms by what was learnt after
    its t0. Returns what the fit records of each set, by window.
    """
    found: dict[str, dict[str, Any]] = {}
    for eset in windows:
        window = str(eset.id)
        row = session.get(InformationAccretionSet, uuid.UUID(ids[window]))
        if row is None:
            raise CalibrationRefused(f"window {window}: accretion set {ids[window]} is not stored")
        if row.ontology_snapshot_id != eset.pivot_snapshot_id:
            raise CalibrationRefused(
                f"window {window}: accretion set {row.id} was computed on ontology snapshot "
                f"{row.ontology_snapshot_id}, and the window is evaluated on its pivot "
                f"{eset.pivot_snapshot_id}; a window's grid is weighted by a table of its own graph"
            )
        start = _release(session, eset.old_annotation_set_id)
        counted = _release(session, row.annotation_set_id)
        if start is None or counted is None or counted > start:
            raise CalibrationRefused(
                f"window {window}: accretion set {row.id} counts corpus {row.annotation_set_id} "
                f"(release {counted}), and the window starts at release {start}; a window's grid "
                "is weighted by a corpus dated at or before its start"
            )
        found[window] = {
            "id": str(row.id),
            "content_sha256": row.content_sha256,
            "ontology_snapshot_id": str(row.ontology_snapshot_id),
            "annotation_set_id": str(row.annotation_set_id),
            "corpus_release": counted,
            "evidence_regime": row.evidence_regime,
            "cohort": row.cohort,
        }
    return found


def _end_release(session: Session, eset: EvaluationSet) -> int:
    frame = frame_of(session, eset)
    if frame is None:
        raise CalibrationRefused(f"window {eset.id} has no release ordinals to date it by")
    return frame.end


@dataclass(frozen=True)
class Instance:
    """The cut a fit lives at, its photos and the fold assignment drawn over them."""

    cut: InstanceCut
    latest_window: EvaluationSet
    folds: FoldAssignment


def fit_instance(
    session: Session,
    windows: Sequence[EvaluationSet],
    seed: str,
    count: int,
    store: Any | None = None,
) -> Instance:
    """The instance of a fit: the cut its latest fitting window ends at, and its folds.

    With a ``store``, the instance's assignment is drawn once and read back by every
    later fit (:func:`protea.core.calibration.folds.fold_assignment`).
    """
    latest = windows[-1]
    release = _end_release(session, latest)
    corpus = session.get(AnnotationSet, latest.new_annotation_set_id)
    if corpus is None:
        raise CalibrationRefused(f"window {latest.id} ends at a corpus that is gone")
    photos = instance_photos(session, release)
    if not photos:
        raise CalibrationRefused(f"no full photo is loaded at or before cut {release}")
    return Instance(
        cut=InstanceCut(release, corpus.ontology_snapshot_id),
        latest_window=latest,
        folds=fold_assignment(session, photos, seed, count, store),
    )


def aspect_of_terms(session: Session, snapshot_id: Any) -> dict[str, str]:
    """Every term of a snapshot to its aspect code."""
    rows = session.execute(
        text("SELECT go_id, aspect FROM go_term WHERE ontology_snapshot_id = :s"),
        {"s": snapshot_id},
    )
    return {str(go_id): str(aspect) for go_id, aspect in rows}


def _pivot(session: Session, eset: EvaluationSet) -> OntologySnapshot:
    snapshot = session.get(OntologySnapshot, eset.pivot_snapshot_id)
    if snapshot is None:
        raise CalibrationRefused(f"window {eset.id}: its pivot snapshot is gone")
    return snapshot


@dataclass(frozen=True)
class WindowSide:
    """A window's t0 side, which fits and applies both read: what a method may know."""

    window: EvaluationSet
    photo: CutPhoto
    targets: tuple[str, ...]
    t0: T0Categories
    t0_state: own_graph_frame.ByAspect
    aspect_of: dict[str, str]
    ancestry: Ancestry
    obo_path: str


def window_obo(session: Session, eset: EvaluationSet, workdir: Path) -> str:
    """The ontology file the evaluator reads for the window (its pivot's), fetched once."""
    workdir.mkdir(parents=True, exist_ok=True)
    return resolve_obo(str(workdir), _pivot(session, eset), _quiet)


def window_side(
    session: Session, eset: EvaluationSet, targets: Sequence[str], obo_path: str
) -> WindowSide:
    """The t0 side of ``eset`` for ``targets``: their t0 categories and states, the ancestry."""
    t0, t0_state = t0_side(session, eset, targets)
    return WindowSide(
        window=eset,
        photo=window_photo(session, eset),
        targets=tuple(sorted(set(targets))),
        t0=t0,
        t0_state=t0_state,
        aspect_of=aspect_of_terms(session, eset.pivot_snapshot_id),
        ancestry=ancestry_from_obo(obo_path),
        obo_path=obo_path,
    )


def apply_side(session: Session, evaluation_set_id: str, workdir: Path) -> tuple[WindowSide, Any]:
    """The apply window's t0 side on its declared targets, and the set that declares them."""
    eset = own_graph_window(session, evaluation_set_id)
    declared = declared_targets(session, eset)
    if declared is None:
        raise CalibrationRefused(
            f"window {eset.id} declares no target set (a sample's target_query_set_id, or one "
            "evaluation_targets set); an apply reads the targets a window declares and never "
            "its truth, so declare them first (export_evaluation_targets)"
        )
    obo_path = window_obo(session, eset, workdir)
    return window_side(session, eset, declared.accessions, obo_path), declared


@dataclass(frozen=True)
class FitWindow:
    """A fitting window: its t0 side and its truth, staged as the evaluator scores it."""

    side: WindowSide
    gains: dict[str, frozenset[str]]
    benchmark: dict[tuple[str, str], str]
    pk_known: dict[str, frozenset[str]]
    toi: frozenset[str]
    inputs: EvaluatorInputs

    @property
    def window(self) -> EvaluationSet:
        return self.side.window


def benchmark_pairs(
    buckets: dict[str, dict[str, set[str]]], aspect_of: dict[str, str], toi: frozenset[str]
) -> dict[tuple[str, str], str]:
    """Each (protein, aspect) the evaluator averages over, with the bucket that holds its gains."""
    pairs: dict[tuple[str, str], str] = {}
    for category, bucket in buckets.items():
        for protein, terms in bucket.items():
            for term in terms:
                aspect = aspect_of.get(term)
                if aspect is not None and term in toi and term not in ROOTS:
                    pairs[(protein, aspect)] = category
    return pairs


def _stage(
    session: Session, eset: EvaluationSet, data: Any, workdir: Path, ia_set_id: str
) -> tuple[EvaluatorInputs, frozenset[str]]:
    """The files the evaluator scores against, written as ``evaluate_prediction_set`` writes them."""
    snapshot = _pivot(session, eset)
    obo_path = window_obo(session, eset, workdir)
    ia_path = resolve_ia_file(str(workdir), snapshot, None, _quiet, session, ia_set_id)
    gt = write_ground_truth_files(workdir, data)
    _, toi = window_terms_of_interest(session, eset, eset.pivot_snapshot_id)
    toi_path = os.path.join(str(workdir), "terms_of_interest.txt")
    write_terms_of_interest(toi_path, toi, emit=_quiet)
    inputs = EvaluatorInputs(
        obo_path=obo_path,
        ground_truth={"NK": gt["nk"], "LK": gt["lk"], "PK": gt["pk"]},
        pk_known_path=gt["pk_known"],
        toi_path=toi_path,
        ia_path=ia_path,
    )
    return inputs, frozenset(toi)


def fit_window(
    session: Session, eset: EvaluationSet, workdir: Path, ia_set_id: str, emit: EmitFn
) -> FitWindow:
    """A fitting window read whole: its benchmark pairs, gains, known terms and staged files."""
    workdir.mkdir(parents=True, exist_ok=True)
    data, _ = load_evaluation_data_for_set(session, eset)
    inputs, toi = _stage(session, eset, data, workdir, ia_set_id)
    buckets = {"NK": data.nk, "LK": data.lk, "PK": data.pk}
    targets = sorted(set(data.nk) | set(data.lk) | set(data.pk))
    side = window_side(session, eset, targets, inputs.obo_path)
    gains: dict[str, frozenset[str]] = {}
    for bucket in buckets.values():
        for protein, terms in bucket.items():
            gains[protein] = gains.get(protein, frozenset()) | frozenset(terms)
    pairs = benchmark_pairs(buckets, side.aspect_of, toi)
    emit(
        "calibration.fitting_window",
        None,
        {"evaluation_set_id": str(eset.id), "targets": len(targets), "pairs": len(pairs)},
        "info",
    )
    return FitWindow(
        side=side,
        gains=gains,
        benchmark=pairs,
        pk_known={p: frozenset(t) for p, t in data.pk_known.items()},
        toi=toi,
        inputs=inputs,
    )


__all__ = [
    "FITTING_ROLE",
    "CalibrationRefused",
    "FitWindow",
    "Instance",
    "WindowSide",
    "apply_side",
    "aspect_of_terms",
    "benchmark_pairs",
    "fit_instance",
    "fit_window",
    "fitting_windows",
    "information_accretion_sets",
    "own_graph_window",
    "window_obo",
    "window_photo",
    "window_side",
]
