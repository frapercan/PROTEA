"""Refuse to score an encoding the frame cannot certify.

``leakage_guard`` has existed since the morning of 2026-08-20 with a
correct rule, a full docstring and its own tests, and until this module
nothing called it. ``plans/rungs.yaml`` declares for rung 2 that "CI
refuses one whose cut falls inside the frame it is about to be scored
in", and CI did not, because the refusal lived in a function with no
caller. Three fitted artifacts were about to be evaluated against a gate
that was decorative.

This is the caller. It sits at the start of an evaluation, where the
frame is known and the encoding is reachable through the prediction set.

WHAT ``fitted`` MEANS, AND WHY IT IS NOT CIRCULAR

The guard asks the caller to assert whether the encoding was fitted, and
that assertion cannot come from the training-cut column: an artifact that
was fitted and failed to declare has NULL there, and reading NULL as "not
fitted" would wave through precisely the case the guard exists to catch.

It comes from the backend tag instead. ``residue-sparse`` and
``learned-code`` are produced only by operations that read a frozen,
fitted artifact; the pretrained backbones carry their own family name.
The tag is a fact about how a code was computed rather than a label
anyone chose, which is what makes it usable as evidence here.

A METHOD IS CERTIFIED BY WHAT IT DECLARES (ADR-D60, decision 3). A
prediction set that names a method is checked on everything the method
declares that has a release: its instance cut, every training window it
was fitted or held out on, and every pin reference that names a dated
platform row (``DATED_REFERENCES``). Each must end at or before the
release where the frame starts, the boundary ``training_cut_verdict``
draws, and one that cannot be dated is refused like an undeclared cut. The
silence above for a frame without release ordinals does not extend to a
method: there is nothing to certify its declarations against, so it is
refused. A pin whose references name nothing datable (a store key, an
image, a weights row that declares no training cut) makes no claim about
labels and is not refused here; under the author's rule on weights,
label-free pretrained weights enter as declared exceptions and weights
fitted on GO labels are refit in the platform, where they arrive with
training windows this guard does date.

THE GUARD FOLLOWS INPUTS. A set an apply step wrote (a reading, a regime
calibration, the calibrated maximum, the coverage guarantee) names the sets
it read in ``meta.input_sets``, and each of them is certified on the same
frame, recursively: a fitted method applied to an input fitted too late
would otherwise pass through the reading, whose own method is clean.

WHAT A FIT READS, AND THE THRESHOLD A READING IS READ AT. A fit scores its
inputs on each fitting window, so besides its method every row a fitting
input read must be dated by the window's start: its donor corpus
(``annotation_set_id``), its donor set's photo and every photo its method
pins (:func:`refuse_late_reads`). A reading or a comparison at a declared
threshold reads it on a window too, and the weights that declare it were
fitted on labels that must end at or before that window's start
(:func:`refuse_late_weights`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import NamedTuple

from sqlalchemy.orm import Session

from protea.core.contracts.method import row_reference
from protea.core.leakage_guard import (
    Frame,
    LeakageRefusal,
    check_training_cut,
    training_cut_verdict,
)
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method, MethodPin
from protea.infrastructure.orm.models.query.query_set import QuerySet

#: Backends produced only by fitting against annotations. Anything else is a
#: pretrained backbone used as it ships, which has no cut to declare.
#:
#: ``ingested-method`` joins them for the same reason and not by analogy. The
#: rows under it are written by ``ingest_method_predictions``, which exists
#: only for a method whose score the platform did not compute: a model fitted
#: elsewhere, against some release of our annotations. Leaving it out would
#: have made the rule of the research screens -- a method appears only on
#: windows whose t0 is at or after its cut -- unenforceable for exactly the
#: arms it was written for, because an ingested set reaches its cut the same
#: way a learned code does, through ``trained_on_annotation_set_id``.
FITTED_BACKENDS: frozenset[str] = frozenset(
    {"residue-sparse", "learned-code", "residue-vocabulary", "ingested-method"}
)


def _release(session: Session, annotation_set_id: uuid.UUID | None) -> int | None:
    """The release ordinal of an annotation set, or None if it has none."""
    if annotation_set_id is None:
        return None
    row = session.get(AnnotationSet, annotation_set_id)
    if row is None or row.source_version is None:
        return None
    try:
        return int(row.source_version)
    except ValueError:
        return None


def frame_of(session: Session, eval_set: EvaluationSet) -> Frame | None:
    """The window an evaluation set scores, as release ordinals."""
    start = _release(session, eval_set.old_annotation_set_id)
    end = _release(session, eval_set.new_annotation_set_id)
    if start is None or end is None:
        return None
    return Frame(start=start, end=end)


def refuse_uncertifiable_encoding(
    session: Session,
    pred_set: PredictionSet,
    eval_set: EvaluationSet,
    _seen: frozenset[str] = frozenset(),
) -> None:
    """Raise ``LeakageRefusal`` unless this encoding may be scored on this frame.

    For a configuration, silent when the frame cannot be expressed in release
    ordinals, which is a property of older evaluation sets rather than of the
    encoding, and refusing those would block work the guard has nothing to
    say about.

    A set that names a method is also held to :func:`refuse_uncertifiable_method`,
    before and independently of its configuration (a method of the
    embedding-reranker family carries both), and that check refuses a frame
    without ordinals. Every set it names in ``input_sets`` is then held to
    this same function, on the same frame.
    """
    frame = frame_of(session, eval_set)
    method_id = getattr(pred_set, "method_id", None)
    if method_id is not None:
        refuse_uncertifiable_method(session, method_id, frame)
    _refuse_uncertifiable_inputs(session, pred_set, eval_set, _seen)
    if frame is None:
        return
    config_id = pred_set.embedding_config_id
    config = session.get(EmbeddingConfig, config_id) if config_id is not None else None
    if config is None:
        return
    cut = encoding_training_cut(
        config.model_backend,
        config.model_name,
        _release(session, config.trained_on_annotation_set_id),
    )
    check_training_cut(
        fitted=cut.fitted, training_release=cut.training_release, frame=frame, name=cut.name
    )


class EncodingCut(NamedTuple):
    """What the leakage guard holds an encoding to: whether it read labels, and up to which release."""

    fitted: bool
    training_release: int | None
    name: str


def encoding_training_cut(backend: str, model_name: str, config_release: int | None) -> EncodingCut:
    """Whether an encoding is fitted and on which release: the one reading the guard and the pages share.

    A configuration is fitted when its backend is in :data:`FITTED_BACKENDS`, on the release of
    the annotation set it was trained on (``config_release``). A fused exact cosine (ADR-D73)
    is not fitted inside, but its weights may have been picked by F on fitting windows, which
    reads their labels up to the last window's end: such a configuration is held as fitted on
    the release its declaration's pick names (``last_release_read``), and weights declared by
    hand read no label. The declaration is read from the artifact store. The refusal of
    :func:`refuse_uncertifiable_encoding` and the window summary's badge both read this, so
    they cannot disagree.

    :raises LeakageRefusal: when a fused exact cosine's declaration cannot be read or verified.
    """
    from protea.core import fused_exact_cosine

    if backend != fused_exact_cosine.BACKEND:
        return EncodingCut(backend in FITTED_BACKENDS, config_release, f"encoding {model_name!r}")
    try:
        _digest, declared = fused_exact_cosine.resolve(fused_exact_cosine._store(), model_name)
    except fused_exact_cosine.FusedDeclarationRefused as unreadable:
        raise LeakageRefusal(
            f"the weights of encoding {model_name!r} cannot be certified: {unreadable}"
        ) from unreadable
    release = fused_exact_cosine.weights_release(declared)
    return EncodingCut(
        release is not None,
        release,
        f"the weights of encoding {model_name!r}, picked by F on fitting windows,",
    )


def _refuse_uncertifiable_inputs(
    session: Session, pred_set: PredictionSet, eval_set: EvaluationSet, seen: frozenset[str]
) -> None:
    """Certify every set ``pred_set`` read (``meta.input_sets``) on the same frame, recursively."""
    inputs = (getattr(pred_set, "meta", None) or {}).get("input_sets") or {}
    if not inputs:
        return
    seen = seen | {str(pred_set.id)}
    for label, set_id in sorted(inputs.items()):
        if str(set_id) in seen:
            continue
        child = session.get(PredictionSet, uuid.UUID(str(set_id)))
        if child is None:
            raise LeakageRefusal(
                f"prediction set {pred_set.id} read its input {label!r} from set {set_id}, which "
                "is not in the record, so what that input was fitted on cannot be certified."
            )
        try:
            refuse_uncertifiable_encoding(session, child, eval_set, seen)
        except LeakageRefusal as exc:
            raise LeakageRefusal(
                f"prediction set {pred_set.id} read its input {label!r} from set {set_id}, "
                f"which cannot be scored on this frame: {exc}"
            ) from exc


@dataclass(frozen=True)
class DeclaredCut:
    """One release a method declares it read, and what declared it."""

    what: str
    release: int | None


def _window_end(session: Session, evaluation_set_id: uuid.UUID) -> int | None:
    """The release a window ends at, or None when it cannot be read."""
    window = session.get(EvaluationSet, evaluation_set_id)
    return None if window is None else _release(session, window.new_annotation_set_id)


@dataclass(frozen=True)
class ReachedCorpus:
    """The corpus a dated reference reaches: its annotation set and that set's release."""

    annotation_set_id: uuid.UUID | None
    release: int | None


def reached_corpus(session: Session, ref: str) -> ReachedCorpus | None:
    """The corpus a reference reaches, or None when it names nothing datable.

    An annotation set reaches itself, a window the corpus it ends at, and a
    weights row the annotation set it was fitted on. A weights row that declares
    no training cut makes no claim, like a pretrained backbone's NULL in
    ``embedding_config``. A dated reference to a row that is gone, or whose
    release cannot be read, is a claim nobody can check, and comes back with no
    release so the caller refuses it.
    """
    row = row_reference(ref)
    if row is None:
        return None
    table, row_id = row
    if table == "annotation_set":
        return ReachedCorpus(row_id, _release(session, row_id))
    if table == "evaluation_set":
        window = session.get(EvaluationSet, row_id)
        end = None if window is None else window.new_annotation_set_id
        return ReachedCorpus(end, _release(session, end))
    weights = session.get(ModelWeights, row_id)
    if weights is None:
        return ReachedCorpus(None, None)
    if weights.trained_on_annotation_set_id is None:
        return None
    fitted_on = weights.trained_on_annotation_set_id
    return ReachedCorpus(fitted_on, _release(session, fitted_on))


def _pin_cut(session: Session, pin: MethodPin, ref: str) -> DeclaredCut | None:
    """The release a pin reference dates, or None when it names nothing datable."""
    reached = reached_corpus(session, ref)
    if reached is None:
        return None
    return DeclaredCut(f"its {pin.role} pin {pin.sha256[:12]} through {ref}", reached.release)


def declared_cuts(session: Session, method: Method) -> list[DeclaredCut]:
    """Every release ``method`` declares: instance, windows and dated pins."""
    cuts = [DeclaredCut("its instance cut", method.instance_release)]
    for window in method.training_windows:
        cuts.append(
            DeclaredCut(
                f"its {window.role} window {window.evaluation_set_id}",
                _window_end(session, window.evaluation_set_id),
            )
        )
    for pin in method.pins:
        for ref in pin.refs or ():
            cut = _pin_cut(session, pin, ref)
            if cut is not None:
                cuts.append(cut)
    return cuts


def refuse_uncertifiable_method(
    session: Session, method_id: uuid.UUID, frame: Frame | None
) -> None:
    """Raise ``LeakageRefusal`` unless everything the method declares ends by t0.

    Every offending declaration is named in one refusal, so a method with a
    late window and a late pin is not fixed one round trip at a time.
    """
    method = session.get(Method, method_id)
    if method is None:
        raise LeakageRefusal(
            f"the prediction set names method {method_id}, which is not in the record, "
            "so nothing it read can be dated."
        )
    name = f"method {method.code!r} ({method_id})"
    if frame is None:
        raise LeakageRefusal(
            f"{name} produced this prediction set, and the frame it would be scored on "
            "cannot be expressed in release ordinals, so its instance cut, its training "
            "windows and its pins cannot be certified against it."
        )
    late: list[str] = []
    for cut in declared_cuts(session, method):
        verdict = training_cut_verdict(fitted=True, training_release=cut.release, frame=frame)
        if verdict == "contaminated":
            late.append(f"{cut.what} ends at release {cut.release}")
        elif verdict == "undeclared":
            late.append(f"{cut.what} cannot be dated")
    if late:
        raise LeakageRefusal(
            f"{name} cannot be scored on the {frame.start} to {frame.end} frame: "
            + "; ".join(late)
            + f". Everything a method read must end at or before release {frame.start}, "
            "where the frame starts, or the evaluation measures its memory of the terms "
            "it scores."
        )


def _photo_cut(session: Session, photo_id: object) -> int | None:
    """The cut a photo was taken at, or None when it is not stored."""
    try:
        photo = session.get(CutPhoto, uuid.UUID(str(photo_id)))
    except ValueError:
        return None
    return None if photo is None else int(photo.cut_release)


def _donor_set_cut(session: Session, query_set_id: object) -> int | None:
    """The cut of the photo a donor set was declared from, or None when it names none."""
    try:
        donors = session.get(QuerySet, uuid.UUID(str(query_set_id)))
    except ValueError:
        return None
    if donors is None or donors.cut_photo_id is None:
        return None
    return _photo_cut(session, donors.cut_photo_id)


def _read_cuts(session: Session, pred_set: PredictionSet) -> list[DeclaredCut]:
    """The releases a set read beside its method: its corpus, its donor set, its photos."""
    cuts = [DeclaredCut("its donor corpus", _release(session, pred_set.annotation_set_id))]
    meta = getattr(pred_set, "meta", None) or {}
    donor_set = (meta.get("donor_policy") or {}).get("donor_set_id")
    if donor_set is not None:
        cuts.append(DeclaredCut(f"its donor set {donor_set}", _donor_set_cut(session, donor_set)))
    method = session.get(Method, pred_set.method_id) if pred_set.method_id is not None else None
    for pin in method.pins if method is not None else ():
        for ref in pin.refs or ():
            table, _, row = ref.partition(":")
            if table == "cut_photo":
                cuts.append(
                    DeclaredCut(f"its {pin.role} pin through {ref}", _photo_cut(session, row))
                )
    return cuts


def refuse_late_reads(
    session: Session,
    pred_set: PredictionSet,
    eval_set: EvaluationSet,
    _seen: frozenset[str] = frozenset(),
) -> None:
    """Raise ``LeakageRefusal`` unless every row a set read is dated by the frame's start.

    The donor corpus, the donor set's photo and every photo the set's method pins
    must be the window's t0 or earlier, and so must those of every set it names in
    ``input_sets``, recursively. A row that cannot be dated is refused like a late one.
    """
    frame = frame_of(session, eval_set)
    if frame is None:
        raise LeakageRefusal(
            f"window {eval_set.id} has no release ordinals, so what set {pred_set.id} read "
            "cannot be dated against it."
        )
    late = [
        f"{cut.what} " + ("cannot be dated" if cut.release is None else f"is of {cut.release}")
        for cut in _read_cuts(session, pred_set)
        if cut.release is None or cut.release > frame.start
    ]
    if late:
        raise LeakageRefusal(
            f"prediction set {pred_set.id} cannot be fitted on the {frame.start} to "
            f"{frame.end} window: " + "; ".join(late) + f". Everything a fitting input read "
            f"must be dated at or before release {frame.start}, where the window starts."
        )
    seen = _seen | {str(pred_set.id)}
    for label, set_id in sorted(((pred_set.meta or {}).get("input_sets") or {}).items()):
        if str(set_id) in seen:
            continue
        child = session.get(PredictionSet, uuid.UUID(str(set_id)))
        if child is None:
            raise LeakageRefusal(
                f"prediction set {pred_set.id} read its input {label!r} from set {set_id}, "
                "which is not in the record, so what it read cannot be dated."
            )
        refuse_late_reads(session, child, eval_set, seen)


def refuse_late_weights(session: Session, weights_id: object, eval_set: EvaluationSet) -> None:
    """Raise ``LeakageRefusal`` unless weights were fitted on labels ending by the frame's start.

    The weights a declared threshold is read from chose it on the labels of the
    windows they were fitted on; read on a window that starts before those labels
    end, the threshold has seen what the window scores.
    """
    frame = frame_of(session, eval_set)
    try:
        weights = session.get(ModelWeights, uuid.UUID(str(weights_id)))
    except ValueError:
        weights = None
    if weights is None:
        raise LeakageRefusal(
            f"weights {weights_id} are not in the record, so they cannot be dated."
        )
    if frame is None:
        raise LeakageRefusal(
            f"window {eval_set.id} has no release ordinals, so weights {weights_id} cannot be "
            "dated against it."
        )
    release = _release(session, weights.trained_on_annotation_set_id)
    verdict = training_cut_verdict(fitted=True, training_release=release, frame=frame)
    if verdict != "clean":
        found = "declare no dated corpus" if release is None else f"end at release {release}"
        raise LeakageRefusal(
            f"weights {weights_id} ({weights.kind}) {found}, and window {eval_set.id} starts at "
            f"release {frame.start}; a threshold is read only on a window that starts at or "
            "after the labels it was declared on end."
        )
