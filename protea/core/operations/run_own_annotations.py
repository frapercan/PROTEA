"""Read a window's targets from their own non-experimental annotations at t0.

democafa's ``goa_nonexp`` baseline, run inside the platform as a native method of
the explainable-units family. For the window named by ``evaluation_set_id``
(t0 -> t1):

1. The photo whose annotation set starts the window, and the window's targets:
   its declared target set when it has one, otherwise the proteins its truth
   scores.
2. Every target's own rows in t0's annotation set with a non-experimental
   evidence code (any code but the thirteen of the truth and ``ND``, which only
   says there is no data), not NOT-qualified.
3. Those direct terms reconciled exactly as the evaluator reconciles t0's
   experimental side (``protea.core._cut_state.cut_state`` with ``raw``: the
   remap, the binding rule, the closure under t0's graph, the pivot's universe
   and aspects), minus the target's NOT terms at t0 and their descendants, and
   without the three roots. On a window of LAFA's frame, which that path does
   not build, they are stated as the frame states an end
   (:func:`protea.core.own_graph_frame.end_truth`): named and closed under t0's own
   ontology, each NOT term of t0 and everything under it taken out of the
   direct terms first. Only t0's NOT rows count, by the window's ``not_codes``:
   the method reads nothing later than t0.
4. Every term scores 1, as democafa's baseline does: the method has no
   parameter. Its explanation names the evidence codes of the direct
   annotations whose closure holds the term. Each target's kept terms
   (:func:`own_terms`) become rows through
   :func:`protea.core.method_runtime.own_annotations.own_annotation_rows`, the one
   apply the runtime image's ``predict`` also calls on the terms a bundle holds
   (ADR-D70).

THE CHANNELS. Each own row has an evidence channel at the cut (ADR-D59), read
with the photo's channel table and the target's review state there
(``evidence_channel_of``). ``evidence_channels`` admits only the rows of the
channels it lists: the literal arm, CAFA5's baseline, reads every channel but the
truth and no_data (the default, and every set written before the field); the
recipe arm reads the four recipe channels a protein's own annotations can carry,
and leaves the mirror channel (``signature_electronic``) out. Whatever the filter,
each written term records the channels of the direct rows that imply it: a
bitmask in its explanation (``channel_mask``, one bit per channel in the order of
:data:`protea.core.cut_photo.channels.CHANNELS`) and a parquet of (protein, term,
mask) as the set's ``evidence_artifact``, so a set can be split by channel without
running again. Which rows are written and their scores do not depend on it.

THE TARGETS. A window that declares its target set (a toy window's sample, a full
window's ``evaluation_targets`` set) is read on those proteins and the set names
it as its query set; any other window is read on its truth's targets, named by
their digest, as before.

It reads labels at t0 and nothing later and fits nothing, so it needs no
training window; the same method over the same window again hands back the set
the running code wrote (the same ``code_revision`` and ``dependency_revisions``,
``same_revision`` in the result), and under other code writes a new set, its result
naming the set it did not reuse (``sets_not_reused``).

Reads a window's targets from their own non-experimental annotations at t0
(democafa's ``goa_nonexp`` baseline, rung 1 of the literature ladder), a native method
of the explainable-units family. A job on ``protea.training``.

Each own row has its evidence channel at the cut, read with the photo's channel table
and the target's review state there. ``evidence_channels`` admits the rows of the
channels it lists among ``curated``, ``phylogenetic``, ``orthology_electronic``,
``reviewed_field_electronic`` and ``signature_electronic``; unset (or every one of
them) is the literal arm and every set written before the field, and the recipe arm
lists the first four, leaving the mirror channel out. A channel set is a method of its
own, whose code names its channels; a set whose short name (the code and the cut, on
either frame, at the mark) would pass ADR-D58's limit
(:data:`~protea.core.contracts.short_name.SHORT_NAME_MAX`) is refused with the payload,
before anything runs, and the limit is set so that none does. Whatever the filter, each
written term's explanation records the channels of the direct rows that imply it
(``channel_mask``, one bit per channel in the order of
``protea.core.cut_photo.channels.CHANNELS``), and the (protein, term, mask) record of
every row is the set's ``evidence_artifact``, so a set splits by channel without
running again; which rows are written and their scores do not depend on it. A window
that declares its target set is read on it and the set names it as its query set.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, opening on a loaded full photo.
   * - ``evidence_channels``
     - Optional: the own channels admitted.
"""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from collections.abc import Container, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple

import pyarrow as pa
from protea_contracts.payloads import EvidenceChannel
from pydantic import field_validator
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core import own_graph_frame
from protea.core._cut_state import cut_state, window_of
from protea.core._evaluation_graph import _bfs_closure, _load_parents_by_go_id
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.count_map.inputs import ROOTS
from protea.core.cut_photo.channels import CHANNELS
from protea.core.evaluation import _EXP_CODES
from protea.core.marks import MARK_RELEASE
from protea.core.method_runtime.own_annotations import OwnTerm, own_annotation_rows
from protea.core.method_write import (
    DeclaredTargets,
    SetContext,
    artifact_store,
    copy_explanations,
    copy_predictions,
    decide_reuse_on_window,
    declared_targets,
    ensure_method,
    new_prediction_set,
    population_spelling,
    store_evidence,
    window_targets,
)
from protea.core.operations.run_count_map import CountMapRefused, term_ids
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

#: Codes that are not knowledge about the protein: no biological data available.
NOT_KNOWLEDGE = ("ND",)
CODE = "own-annotations-nonexp"
#: The same rule on a window of the own-graph frame is a variant at the same cut,
#: and a variant needs a code of its own (``method_short_name``). It was
#: ``own-annotations-nonexp-lafa`` until 2026-11-30, and the rows under that code
#: stay as history (:func:`protea.core.earlier_names.method_code_successor`).
OWN_GRAPH_CODE = "own-annotations-nonexp-own-graph"

#: How a run states the targets' terms, by the window's truth profile. The words
#: are part of the method's recipe, so the method of a LAFA window is another
#: method, and the one of every other window keeps the id it always had.
RECONCILED_STATE = "reconciled as the evaluator reconciles t0, minus t0's NOT terms, roots out"
OWN_GRAPH_STATE = (
    "named and closed under t0's own ontology as LAFA's frame states an end, each NOT term "
    "of t0 and everything under it taken out first, roots out"
)

#: The channels a protein's own non-experimental annotations can carry: every channel
#: but the truth (its experimental side, the window's) and no_data (no knowledge).
OWN_CHANNELS: tuple[str, ...] = tuple(c for c in CHANNELS if c not in ("truth", "no_data"))
#: The recipe's own channels: every own channel but the mirror, signature_electronic.
RECIPE_OWN_CHANNELS: tuple[str, ...] = tuple(c for c in OWN_CHANNELS if c != "signature_electronic")
#: One bit per channel, in the order of ``CHANNELS``: a term's ``channel_mask``.
CHANNEL_BITS: dict[str, int] = {channel: 1 << i for i, channel in enumerate(CHANNELS)}
#: Each own channel's word in a method code.
_CHANNEL_WORDS = {
    "curated": "curated",
    "phylogenetic": "phylogenetic",
    "orthology_electronic": "orthology",
    "reviewed_field_electronic": "reviewed-field",
    "signature_electronic": "signature",
}


class RunOwnAnnotationsPayload(ProteaPayload, frozen=True):
    """The window whose targets are read, and the channels of their own rows admitted.

    ``evidence_channels`` unset, or naming every own channel, is today's rule: every
    channel but the truth and no_data. The channels are kept in the order of
    ``CHANNELS``, so two orders of one list are one method. A set whose method would
    have a short name longer than ADR-D58's limit is refused here, before anything runs,
    rather than when the method row is made; the limit holds every set.
    """

    evaluation_set_id: str
    evidence_channels: list[EvidenceChannel] | None = None

    @field_validator("evaluation_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @field_validator("evidence_channels")
    @classmethod
    def own_channels_once(cls, v: list[str] | None) -> list[str] | None:
        if v is None:
            return None
        if not v:
            raise ValueError("evidence_channels lists no channel; leave it unset for every one")
        repeated = sorted({c for c in v if v.count(c) > 1})
        if repeated:
            raise ValueError(f"evidence_channels lists {repeated} more than once")
        foreign = sorted(set(v) - set(OWN_CHANNELS))
        if foreign:
            raise ValueError(
                f"evidence_channels names {foreign}: a protein's own non-experimental rows carry "
                f"only {list(OWN_CHANNELS)}; the truth is the window's and no_data is no knowledge"
            )
        ordered = [c for c in OWN_CHANNELS if c in v]
        if len(ordered) == len(OWN_CHANNELS):
            return None
        # The method's short name is its code and its cut (method_short_name). Neither the
        # window's frame nor its cut is known here, so the longest is asked for: the code
        # of either frame at the mark, the latest cut a photo can have.
        names = [f"{method_code(own_graph, ordered)}-{MARK_RELEASE}" for own_graph in (False, True)]
        longest = max(names, key=len)
        if len(longest) > SHORT_NAME_MAX:
            raise ValueError(
                f"evidence_channels {ordered} name a method too long for ADR-D58: its short name "
                f"would be {longest!r}, {len(longest)} characters, and one holds {SHORT_NAME_MAX}"
            )
        return ordered


class OwnRows(NamedTuple):
    """``{target: {native go_id: {codes}}}`` and ``{target: {native go_id: {channels}}}``."""

    codes: dict[str, dict[str, set[str]]]
    channels: dict[str, dict[str, set[str]]]


def own_rows(
    session: Session,
    photo: CutPhoto,
    targets: Iterable[str],
    channels: Sequence[str] | None = None,
) -> OwnRows:
    """The targets' own non-NOT, non-experimental rows but ND, with each row's channel at the cut.

    The channel is read with the photo's channel table and the target's review
    state at the cut; a row the table cannot classify has none, and is admitted
    only when no channel is asked for.
    """
    rows = session.execute(
        text(
            "SELECT pga.protein_accession, gt.go_id, pga.evidence_code, "
            "evidence_channel_of(:table, pga.evidence_code, pga.db_reference, pga.with_from, "
            "coalesce(m.superset, false)) "
            "FROM protein_go_annotation pga JOIN go_term gt ON gt.id = pga.go_term_id "
            "LEFT JOIN cut_photo_member m "
            "ON m.photo_id = :photo AND m.accession = pga.protein_accession "
            "WHERE pga.annotation_set_id = :s AND pga.protein_accession = ANY(:t) "
            "AND NOT (pga.evidence_code = ANY(:skip)) "
            "AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%')"
        ),
        {
            "table": photo.channel_table_sha256,
            "photo": photo.id,
            "s": photo.annotation_set_id,
            "t": sorted(set(targets)),
            "skip": [*_EXP_CODES, *NOT_KNOWLEDGE],
        },
    )
    admitted = None if channels is None else set(channels)
    codes: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    found: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for protein, go_id, code, channel in rows:
        if admitted is not None and channel not in admitted:
            continue
        codes[str(protein)][str(go_id)].add(str(code))
        found[str(protein)][str(go_id)].update({str(channel)} if channel else set())
    return OwnRows(
        {p: dict(terms) for p, terms in codes.items()},
        {p: dict(terms) for p, terms in found.items()},
    )


def term_codes(
    direct: Mapping[str, set[str]], parents: Mapping[str, set[str]]
) -> dict[str, set[str]]:
    """Every term of the direct terms' closure, with the codes of the direct terms that imply it.

    The same walk gives a term's channels: hand it the channels of each direct term.
    """
    out: dict[str, set[str]] = defaultdict(set)
    for go_id, codes in direct.items():
        for term in _bfs_closure({go_id}, parents):
            out[term] |= codes
    return dict(out)


def channel_mask(channels: Iterable[str]) -> int:
    """The bitmask of a set of channels: one bit per channel, in the order of ``CHANNELS``."""
    return sum(CHANNEL_BITS[channel] for channel in set(channels))


def own_terms(
    positives: Mapping[str, Mapping[str, set[str]]],
    negatives: Mapping[str, set[str]],
    codes: Mapping[str, Mapping[str, set[str]]],
    known: Container[str],
    channels: Mapping[str, Mapping[str, set[str]]] | None = None,
) -> dict[str, list[OwnTerm]]:
    """Each target's kept terms: every reconciled term but roots, denials and unknown terms.

    ``known`` holds the GO ids the set may be written in (the window's pivot). The
    terms of a target come in aspect, then GO id, order. With ``channels`` (each
    target's closed terms with the channels that imply them, as :func:`term_codes`
    gives them), a term records its ``channel_mask``. A term that no direct closure
    names (a remap) takes every code and every channel of its target.
    """
    kept: dict[str, list[OwnTerm]] = {}
    for protein in sorted(positives):
        denied = negatives.get(protein, set())
        mine = codes.get(protein, {})
        every = tuple(sorted(set().union(*mine.values()))) if mine else ()
        held = (channels or {}).get(protein, {})
        all_held: set[str] = set().union(*held.values()) if held else set()
        terms = [
            OwnTerm(
                go_id,
                aspect,
                tuple(sorted(mine[go_id])) if go_id in mine else every,
                None if channels is None else channel_mask(held.get(go_id, all_held)),
            )
            for aspect in sorted(positives[protein])
            for go_id in sorted(positives[protein][aspect])
            if go_id not in ROOTS and go_id not in denied and go_id in known
        ]
        if terms:
            kept[protein] = terms
    return kept


def prediction_rows(
    positives: Mapping[str, Mapping[str, set[str]]],
    negatives: Mapping[str, set[str]],
    codes: Mapping[str, Mapping[str, set[str]]],
    ids: Mapping[str, int],
    channels: Mapping[str, Mapping[str, set[str]]] | None = None,
) -> Iterator[tuple[str, int, float, dict[str, Any]]]:
    """(accession, go_term_id, 1.0, explanation) for every kept term (:func:`own_terms`).

    The rows of the one apply,
    :func:`protea.core.method_runtime.own_annotations.own_annotation_rows`, with each
    GO id written as its ``go_term`` id.
    """
    kept = own_terms(positives, negatives, codes, ids, channels)
    for protein, go_id, _aspect, score, why in own_annotation_rows(kept, sorted(kept)):
        yield protein, ids[go_id], score, why


def method_code(own_graph: bool, channels: Sequence[str] | None) -> str:
    """The method's code: today's for every own channel, a code of its own for a channel set.

    The recipe arm's four channels are ``recipe-channels``; any other set is named by
    its channels' words. A rule on the own-graph frame is a variant at the same cut and
    takes the ``-own-graph`` code (``method_short_name``), ``-lafa`` until 2026-11-30.
    """
    if channels is None:
        return OWN_GRAPH_CODE if own_graph else CODE
    words = (
        "recipe-channels"
        if tuple(channels) == RECIPE_OWN_CHANNELS
        else "-".join(_CHANNEL_WORDS[c] for c in channels)
    )
    return f"own-annotations-{words}" + ("-own-graph" if own_graph else "")


def method_spec(
    photo: CutPhoto, truth_profile: str | None = None, channels: Sequence[str] | None = None
) -> MethodSpec:
    """The method a run is: the rule, at the photo's cut, pinned to the photo it reads.

    Unset channels leave the recipe as it always was, so every set written before the
    field keeps its method.
    """
    own_graph = truth_profile == own_graph_frame.PROFILE
    recipe: dict[str, Any] = {
        "source": "the target's own annotations at t0 (democafa goa_nonexp)",
        "evidence": "every code but the thirteen of the truth and ND, not NOT-qualified",
        "state": OWN_GRAPH_STATE if own_graph else RECONCILED_STATE,
        "score": 1.0,
    }
    if channels is not None:
        recipe["evidence_channels"] = list(channels)
    return MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=method_code(own_graph, channels),
        instance=InstanceCut(photo.cut_release, photo.ontology_snapshot_id),
        recipe=recipe,
        pins=(Pin("photo", photo.manifest_sha256, (f"cut_photo:{photo.id}",)),),
        runtime="native",
        explains=True,
    )


def resolve(session: Session, evaluation_set_id: str) -> tuple[EvaluationSet, CutPhoto]:
    """The window and the photo that starts it, or a refusal."""
    eset = session.get(EvaluationSet, uuid.UUID(evaluation_set_id))
    if eset is None:
        raise CountMapRefused(f"evaluation set {evaluation_set_id} not found")
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.annotation_set_id == eset.old_annotation_set_id)
    ).scalar_one_or_none()
    if photo is None or photo.kind != "full":
        raise CountMapRefused("the window does not start at a loaded full photo")
    return eset, photo


@dataclass(frozen=True)
class OwnRead:
    """What a run read: the targets, the set that declared them, the rows it writes, and
    each target's kept terms, which the rows are written from."""

    targets: list[str]
    declared: DeclaredTargets | None
    rows: list[tuple[str, int, float, dict[str, Any]]]
    terms: dict[str, list[OwnTerm]] = field(default_factory=dict)


def read_own(
    session: Session,
    eset: EvaluationSet,
    photo: CutPhoto,
    channels: Sequence[str] | None = None,
) -> OwnRead:
    """The window's targets and every row of their own reconciled terms in the admitted channels."""
    targets, declared = window_targets(session, eset)
    direct = own_rows(session, photo, targets, channels)
    old = session.get(AnnotationSet, eset.old_annotation_set_id)
    if eset.truth_profile == own_graph_frame.PROFILE:
        positives = own_graph_positives(session, eset, old.ontology_snapshot_id, direct.codes)
        negatives: Mapping[str, set[str]] = {}
    else:
        raw = {p: set(terms) for p, terms in direct.codes.items()}
        state = cut_state(session, window_of(eset), raw=raw)
        positives, negatives = state.positives, state.negatives
    parents = _load_parents_by_go_id(session, old.ontology_snapshot_id)
    codes = {p: term_codes(terms, parents) for p, terms in direct.codes.items()}
    held = {p: term_codes(terms, parents) for p, terms in direct.channels.items()}
    ids = term_ids(session, eset.pivot_snapshot_id)
    kept = own_terms(positives, negatives, codes, ids, held)
    rows = [
        (protein, ids[go_id], score, why)
        for protein, go_id, _aspect, score, why in own_annotation_rows(kept, sorted(kept))
    ]
    return OwnRead(targets, declared, rows, kept)


def own_graph_positives(
    session: Session,
    eset: EvaluationSet,
    t0_snapshot_id: uuid.UUID,
    direct: Mapping[str, Mapping[str, set[str]]],
) -> dict[str, dict[str, set[str]]]:
    """The targets' own terms as LAFA's frame states t0, from t0's rows alone.

    Named and closed under t0's own ontology, each NOT term of t0 and everything
    under it taken out of the direct terms before the closure. The NOT rows are
    t0's, by the window's ``not_codes``; t1's are later than the method may read.
    """
    t0 = load_end_ontology(session, t0_snapshot_id)
    _, not_rows = load_end_rows(
        session, eset.old_annotation_set_id, eset.not_codes == "experimental"
    )
    negations = {p: not_rows[p] for p in direct if p in not_rows}
    positives = {p: set(terms) for p, terms in direct.items()}
    return own_graph_frame.end_truth(t0, positives, negations, Counter(), "t0")


def channel_record(
    rows: Iterable[tuple[str, int, float, dict[str, Any]]], ids: Mapping[str, int]
) -> pa.Table:
    """The channel record: (protein, term, channel mask) of every written row."""
    go_id_of = {term_id: go_id for go_id, term_id in ids.items()}
    listed = [(a, go_id_of[t], int(w["channel_mask"])) for a, t, _, w in rows]
    table = pa.table(
        {
            "accession": pa.array([a for a, _, _ in listed], pa.string()),
            "go_id": pa.array([g for _, g, _ in listed], pa.string()),
            "channel_mask": pa.array([m for _, _, m in listed], pa.uint8()),
        }
    )
    bits = ",".join(f"{channel}={bit}" for channel, bit in CHANNEL_BITS.items())
    return table.replace_schema_metadata({"channel_bits": bits})


class RunOwnAnnotationsOperation:
    """Read a window's targets from their own non-experimental annotations at t0."""

    name = "run_own_annotations"
    description = (
        "Read a window's targets from their own non-experimental annotations at t0 (democafa's "
        "goa_nonexp baseline), in every channel or the admitted ones, reconciled as the evaluator "
        "reconciles t0, as a native method's prediction set with explanations and the channel "
        "record of every term (explainable-units family)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"own non-experimental annotations for window {str(payload.get('evaluation_set_id', ''))[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = RunOwnAnnotationsPayload.model_validate(contract_payload(payload))
        eset, photo = resolve(session, p.evaluation_set_id)
        method = ensure_method(session, method_spec(photo, eset.truth_profile, p.evidence_channels))
        # The declared target set alone: the truth's targets are read with the rows (read_own).
        reuse = decide_reuse_on_window(session, method.id, eset.id, declared_targets(session, eset))
        if reuse.reused is not None:
            emit("run_own_annotations.already_read", None, reuse.reuse_record(), "info")
            return OperationResult(result=reuse.reuse_result())
        read = read_own(session, eset, photo, p.evidence_channels)
        return self._write(session, (eset, photo, method, read, reuse), payload, emit)

    @staticmethod
    def _write(
        session: Session, run: tuple[Any, ...], payload: dict[str, Any], emit: EmitFn
    ) -> OperationResult:
        eset, photo, method, read, reuse = run
        rows, targets = read.rows, read.targets
        covered = len({r[0] for r in rows})
        emit(
            "run_own_annotations.inputs",
            None,
            {"targets": len(targets), "targets_with_a_term": covered, "rows": len(rows)},
            "info",
        )
        evidence = store_evidence(
            artifact_store(),
            channel_record(rows, term_ids(session, eset.pivot_snapshot_id)),
            method_name=method.short_name,
            evaluation_set_id=eset.id,
        )
        pset = new_prediction_set(
            session,
            method,
            SetContext(
                annotation_set_id=photo.annotation_set_id,
                ontology_snapshot_id=eset.pivot_snapshot_id,
                limit_per_entry=max(Counter(r[0] for r in rows).values(), default=1),
                description=(
                    f"The own non-experimental annotations at cut {photo.cut_release} of the "
                    f"{len(targets):,} targets of window {eset.id}: {covered:,} of them carry one."
                ),
                meta={
                    "evaluation_set_id": str(eset.id),
                    "targets_with_a_term": covered,
                    "evidence_artifact": evidence,
                },
                job_id=job_id_from_payload(payload),
                **population_spelling(targets, read.declared),
            ),
        )
        written = copy_predictions(session, pset, ((a, t, s) for a, t, s, _ in rows))
        explained = copy_explanations(session, pset, ((a, t, w) for a, t, _, w in rows))
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            "rows": written,
            "explanations": explained,
            "targets_with_a_term": covered,
            "evidence_artifact": evidence,
            **reuse.rerun_record(),
        }
        emit("run_own_annotations.done", reuse.rerun_message(f"{written} rows"), result, "info")
        return OperationResult(result=result)


__all__ = ["OwnRead", "RunOwnAnnotationsOperation", "RunOwnAnnotationsPayload", "own_terms"]
