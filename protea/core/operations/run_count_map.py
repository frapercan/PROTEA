"""Fit a count map at a window's start and read the window's targets (ADR-D65).

The explainable-units family's first source, run inside the platform (ADR-D64).
For the window named by ``evaluation_set_id`` (t0 -> t1):

1. The photo whose annotation set starts the window, and the lexicon bank named,
   which must cover that photo. The units are the lexicon's themes, or the
   families of one scope of the segment families named, which must be that
   photo's under that bank.
2. Every protein's state at t0 (``protea.core._cut_state.window_state``): the
   window's own rules, with t0's NOT terms alone; a window of LAFA's frame states
   it as that frame states an end, under t0's own ontology.
3. The donors are the photo's truth members and the targets the window's
   (``protea.core.method_write.window_targets``): its declared target set when it
   has one (a toy window's sample, a full window's ``evaluation_targets`` set),
   read from the query set and the truth never read, the proteins its truth scores
   otherwise; both by their sequence md5 in the photo. A target the photo gives no
   sequence is read from the prior alone, and counted.
4. Per aspect, m is fitted on the donors alone and the targets are read
   (``protea.core.count_map``). A reading leaves out of a target's units the donors
   that share its sequence (``exclusion`` ``sequence``, the laboratory's rule) or
   only the target's own accession (``accession``, the rule the platform's retrieval
   follows; twins under other accessions stay donors), and keeps the ``top`` best
   terms per target and aspect, or, with ``top`` null, every term the evaluator can
   count (the grid floor).
5. The map is registered as ``count_map`` weights fitted on t0's annotation set;
   the method row is derived from its spec (instance at t0; pins: the lexicon,
   the bank's manifest, the families' manifest when they give the units, the
   map); one prediction set holds its scores as compact rows (``prediction_score``,
   one per target, through ``protea.core.method_write.copy_scores``), and names the
   targets by the query set that declares them when one does, by their digest
   otherwise. No explanation is stored per row: what the reading read of every target
   (its units, what its exclusion group takes out, its denied terms) goes to the
   artifact store as the set's ``evidence_artifact``, the reading-inputs file of
   ``protea.core.explainers.count_map``, which recomputes any target's rows with
   their witnesses along this reading, bit for bit. Sets written before stored
   ``go_prediction`` rows and one explanation per row, and every reader reads both.

It reads GO labels at t0 and nothing later, so its instance is the cut and it
names no training window. The same method over the same window again hands back
the set the running code wrote (the same ``code_revision`` and
``dependency_revisions``, ``same_revision`` in the result); under other code it
writes a new set, its result naming the set it did not reuse
(``sets_not_reused``). Every run needs the author's word (ADR-D64, decision 6).
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import numpy as np
from pydantic import PositiveInt, field_validator, model_validator
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from protea.core import own_graph_frame
from protea.core._cut_state import CutState, window_state
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.count_map.inputs import (
    Who,
    aspect_problem,
    columns_of,
    family_units,
    member_md5s,
    theme_units,
)
from protea.core.count_map.reading import GRID_FLOOR
from protea.core.count_map.run import AspectResult, fit_and_read, map_bytes
from protea.core.explainers.count_map import reading_inputs_table
from protea.core.method_write import (
    DeclaredTargets,
    SetContext,
    copy_scores,
    decide_reuse_on_window,
    ensure_method,
    new_prediction_set,
    population_spelling,
    store_evidence,
    window_targets,
)
from protea.core.source_guards import SourceGuardError
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.lexicon_bank import LexiconBank
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.segment_families import SegmentFamilies
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store
from protea.services import model_weights_service as weights_service

#: How a run states every protein at t0, by the window's frame. The words are
#: part of the method's recipe (``protea.core._cut_state.window_state``).
RECONCILED_STATE = "the window's rules at t0, with t0's NOT terms only"
OWN_GRAPH_STATE = (
    "named and closed under t0's own ontology as LAFA's frame states an end, each NOT term "
    "of t0 and everything under it taken out first"
)
#: What a reading leaves out of a target's units, by the payload's ``exclusion``; the
#: words are the recipe's. The fit leaves the same group out of each donor's reading.
EXCLUSION = {
    "sequence": "the donors that share the target's sequence md5",
    "accession": (
        "the target's own accession only, in the fit and in the reading: donors that share "
        "its sequence under another accession stay"
    ),
}
#: The recipe's words for a reading at the grid floor.
FLOOR = (
    "every term whose four-decimal rendering is at or above the first threshold of the "
    f"evaluator's grid, {GRID_FLOOR}, with no top"
)


class CountMapRefused(SourceGuardError):
    """A count map the operation will not fit, with the reason."""


class RunCountMapPayload(ProteaPayload, frozen=True):
    """The window to read, the lexicon bank whose cut gives the units, and the reading's depth.

    ``units`` are the lexicon's themes, or the families of one ``scope`` of the
    segment families named by ``segment_families_id``; the two fields go
    together and only with families. ``top`` is the reading's depth per target and
    aspect, or null for the grid floor (every term the evaluator can count);
    ``exclusion`` is what a target's reading leaves out: the donors sharing its
    sequence, or its own accession only.
    """

    evaluation_set_id: str
    lexicon_bank_id: str
    units: Literal["themes", "families"] = "themes"
    segment_families_id: str | None = None
    scope: Literal["strict", "permissive"] | None = None
    top: PositiveInt | None = 100
    exclusion: Literal["sequence", "accession"] = "sequence"

    @field_validator("evaluation_set_id", "lexicon_bank_id", "segment_families_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else str(uuid.UUID(str(v)))

    @model_validator(mode="after")
    def families_need_their_table_and_scope(self) -> RunCountMapPayload:
        named = self.segment_families_id is not None and self.scope is not None
        if self.units == "families" and not named:
            raise ValueError("families as units need segment_families_id and scope")
        if self.units == "themes" and (self.segment_families_id or self.scope):
            raise ValueError("segment_families_id and scope go only with families as units")
        return self

    @property
    def label(self) -> str:
        """The units as names spell them: ``themes`` or ``families-<scope>``."""
        return "themes" if self.units == "themes" else f"families-{self.scope}"


@dataclass(frozen=True)
class Sources:
    """The rows a run reads from."""

    eset: EvaluationSet
    photo: CutPhoto
    bank: LexiconBank
    lexicon: ModelWeights
    #: The segment families and the scope whose families are the units; None for themes.
    families: SegmentFamilies | None = None
    scope: str | None = None

    @property
    def units(self) -> str:
        """The units in prose: the lexicon's themes or one scope's segment families."""
        if self.families is None:
            return f"{self.lexicon.name}'s themes"
        return f"{self.lexicon.name}'s segment families ({self.scope})"


def resolve(session: Session, p: RunCountMapPayload) -> Sources:
    """The window, the photo that starts it, the bank and its lexicon, or a refusal."""
    eset = session.get(EvaluationSet, uuid.UUID(p.evaluation_set_id))
    if eset is None:
        raise CountMapRefused(f"evaluation set {p.evaluation_set_id} not found")
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.annotation_set_id == eset.old_annotation_set_id)
    ).scalar_one_or_none()
    if photo is None or photo.kind != "full":
        raise CountMapRefused("the window does not start at a loaded full photo")
    bank = session.get(LexiconBank, uuid.UUID(p.lexicon_bank_id))
    if bank is None:
        raise CountMapRefused(f"lexicon bank {p.lexicon_bank_id} not found")
    if photo.manifest_sha256 not in {x["manifest_sha256"] for x in bank.photos}:
        raise CountMapRefused(
            f"the lexicon bank {bank.short_name} does not cover photo {photo.cut_release}"
        )
    lexicon = session.get(ModelWeights, bank.model_weights_id)
    if lexicon is None:
        raise CountMapRefused("the bank's lexicon is not registered")
    if p.units == "themes":
        return Sources(eset, photo, bank, lexicon)
    families = session.get(SegmentFamilies, uuid.UUID(str(p.segment_families_id)))
    if families is None:
        raise CountMapRefused(f"segment families {p.segment_families_id} not found")
    if families.cut_photo_id != photo.id or families.lexicon_bank_id != bank.id:
        raise CountMapRefused(
            f"the segment families {families.short_name} are not the photo's under this bank"
        )
    return Sources(eset, photo, bank, lexicon, families, p.scope)


@dataclass(frozen=True)
class Gathered:
    """What the cut says: states, donors, targets, sequences and units; and the targets' set."""

    state: CutState
    donors: list[str]
    targets: list[str]
    md5_of: dict[str, str]
    units: tuple[dict[str, np.ndarray], int]
    without_sequence: int
    #: The window's declared target set the targets were read from; None when they are the truth's.
    declared: DeclaredTargets | None = None


def gather(session: Session, store: Any, src: Sources) -> Gathered:
    """Every input of the fit and the reading, read at t0."""
    state = window_state(session, src.eset)
    donor_md5 = member_md5s(session, src.photo.id)
    targets, declared = window_targets(session, src.eset)
    target_md5 = member_md5s(session, src.photo.id, targets)
    md5_of = {**donor_md5, **target_md5}
    wanted = set(md5_of.values())
    if src.families is None:
        units = theme_units(store, list(src.bank.shards), wanted)
    else:
        units = family_units(store, list(src.families.outputs), str(src.scope), wanted)
    n_units = 1 + max((int(u.max()) for u in units.values() if len(u)), default=0)
    return Gathered(
        state,
        sorted(donor_md5),
        targets,
        md5_of,
        (units, n_units),
        sum(1 for t in targets if t not in target_md5),
        declared,
    )


def fit_all(data: Gathered, p: RunCountMapPayload, emit: EmitFn) -> list[AspectResult]:
    """Each aspect fitted on its donors and read on the targets."""
    results = []
    for aspect, columns in columns_of(data.state.aspect).items():
        if not columns.terms:
            emit(
                "run_count_map.aspect_skipped", f"{aspect}: no terms", {"aspect": aspect}, "warning"
            )
            continue
        problem = aspect_problem(
            columns,
            data.state.positives,
            data.state.negatives,
            data.md5_of,
            data.units,
            Who(data.donors, data.targets, p.exclusion),
        )
        if not problem.donors:
            emit(
                "run_count_map.aspect_skipped",
                f"{aspect}: no donors",
                {"aspect": aspect},
                "warning",
            )
            continue
        result = fit_and_read(columns, problem, p.top)
        summary = {k: v for k, v in result.record.items() if k != "grid"}
        emit(
            "run_count_map.aspect", f"{aspect}: m {result.record['strength']:.3g}", summary, "info"
        )
        results.append(result)
    return results


def register_map(
    session: Session, store: Any, src: Sources, results: list[AspectResult], name: str
) -> ModelWeights:
    """The map as ``count_map`` weights, fitted on t0's annotation set; found again on a rerun."""
    blob = map_bytes(results)
    sha = hashlib.sha256(blob).hexdigest()
    key = weights_service.content_key("count_map", name, sha, ".npz")
    found = session.execute(
        select(ModelWeights).where(ModelWeights.uri == key)
    ).scalar_one_or_none()
    if found is not None:
        return found
    store.put(key, blob)
    info = weights_service.WeightsInfo(
        kind="count_map",
        name=name,
        description=(
            f"The count map of {src.units} at cut {src.photo.cut_release}: per aspect, the donors "
            "that carry each unit and hold each term, the base rates and the strength fitted on "
            "the donors alone (ADR-D65)."
        ),
        meta={
            "aspects": {
                r.columns.aspect: {k: v for k, v in r.record.items() if k != "grid"}
                for r in results
            }
        },
        trained_on_annotation_set_id=src.photo.annotation_set_id,
    )
    return weights_service.register_by_reference(session, store, info, key, sha)


def map_code(src: Sources, p: RunCountMapPayload) -> str:
    """The map's code, which names its weights and begins its method's.

    A window of the own-graph frame states t0 its own way, so the same map over it
    is a variant at the same cut, and a variant needs a code of its own
    (``method_short_name``): ``-own-graph``, as an own annotation channel set's (the
    marker it carried until 2026-11-30 is in :mod:`protea.core.earlier_names`). So
    does a map whose donors are left out by accession, whose strength is fitted for
    that reading. Every other map keeps the code it had.
    """
    own_graph = src.eset.truth_profile == own_graph_frame.PROFILE
    code = f"count-map-{p.label}-{src.lexicon.name}" + ("-own-graph" if own_graph else "")
    return code + ("-accession" if p.exclusion == "accession" else "")


def method_code(src: Sources, p: RunCountMapPayload) -> str:
    """The method's code: the map's, and ``-grid`` for a reading at the grid floor.

    The depth changes the reading and not the map, so the two readings of one map
    share its weights and are two methods.
    """
    return map_code(src, p) + ("-grid" if p.top is None else "")


def refuse_a_name_too_long(src: Sources, p: RunCountMapPayload) -> None:
    """Refuse, before anything is read, a method whose short name ADR-D58 cannot hold."""
    name = f"{method_code(src, p)}-{src.photo.cut_release}"
    if len(name) > SHORT_NAME_MAX:
        raise CountMapRefused(
            f"the method's short name {name!r} is longer than {SHORT_NAME_MAX} characters"
        )


def method_spec(src: Sources, weights: ModelWeights, p: RunCountMapPayload) -> MethodSpec:
    """The method a run is: the recipe, at the photo's cut, pinned to its files.

    A themes run's spec is exactly what it was before families existed, so its
    method keeps its id; a families run adds its scope and its families' pin.
    """
    scoped = {} if src.families is None else {"scope": p.scope}
    pins = (
        Pin("lexicon", src.lexicon.sha256, (f"model_weights:{src.lexicon.id}",)),
        Pin("lexicon-bank", src.bank.manifest_sha256, (f"lexicon_bank:{src.bank.id}",)),
    )
    if src.families is not None:
        pins += (
            Pin(
                "segment-families",
                src.families.manifest_sha256,
                (f"segment_families:{src.families.id}",),
            ),
        )
    own_graph = src.eset.truth_profile == own_graph_frame.PROFILE
    floored = {} if p.top is not None else {"floor": FLOOR}
    return MethodSpec(
        family=Family.EXPLAINABLE_UNITS,
        code=method_code(src, p),
        instance=InstanceCut(src.photo.cut_release, src.photo.ontology_snapshot_id),
        recipe={
            "source": "count map (ADR-D65)",
            "units": p.units,
            **scoped,
            "donors": "the photo's truth members",
            "state": OWN_GRAPH_STATE if own_graph else RECONCILED_STATE,
            "exclusion": EXCLUSION[p.exclusion],
            "strength": "per aspect, the leave-group-out bits of the donors: 29 points on log m in [1e-3, 1e4], then 30 golden steps",
            "reading": "the best unit per term, floored at the base rate, NOT terms at t0 and their descendants out, roots out",
            "top": p.top,
            **floored,
        },
        pins=(*pins, Pin("count-map", weights.sha256, (f"model_weights:{weights.id}",))),
        runtime="native",
        explains=True,
    )


#: The targets whose rows go to the store at once: one ``copy_scores`` call each.
TARGETS_PER_BLOCK = 2_000


def score_blocks(
    results: list[AspectResult], targets: list[str], term_ids: dict[str, int]
) -> Iterator[list[tuple[str, int, float]]]:
    """(accession, go_term_id, score) for every row of every aspect, a block of targets at a time.

    A block holds every aspect's rows of :data:`TARGETS_PER_BLOCK` targets, so
    ``copy_scores`` writes each target's one compact row whole and never holds the
    reading's rows at once.
    """
    by_target = []
    for result in results:
        order = np.argsort(result.rows.target, kind="stable")
        by_target.append((result, order, result.rows.target[order]))
    for low in range(0, len(targets), TARGETS_PER_BLOCK):
        block: list[tuple[str, int, float]] = []
        for result, order, target in by_target:
            start, end = np.searchsorted(target, [low, low + TARGETS_PER_BLOCK])
            terms, rows = result.columns.terms, result.rows
            for i in order[start:end].tolist():
                go_id = terms[int(rows.term[i])]
                block.append((targets[int(rows.target[i])], term_ids[go_id], float(rows.score[i])))
        if block:
            yield block


def reading_inputs(results: list[AspectResult], targets: list[str]) -> Any:
    """The reading-inputs file of the set: what each aspect's reading read of every target."""
    readings = []
    for result in results:
        if result.targets is None:
            raise ValueError(f"aspect {result.columns.aspect}'s reading kept no targets' view")
        readings.append((result.columns.aspect, result.targets))
    return reading_inputs_table(readings, targets)


def written_depth(results: list[AspectResult], top: int | None) -> int:
    """The set's ``limit_per_entry``: three times the depth, or the most rows a target received.

    At the grid floor no depth was asked for, so the set says what it wrote, as the
    other native writers do.
    """
    if top is not None:
        return 3 * top
    per_target: dict[int, int] = {}
    for result in results:
        targets, counts = np.unique(result.rows.target, return_counts=True)
        for target, count in zip(targets.tolist(), counts.tolist(), strict=True):
            per_target[target] = per_target.get(target, 0) + count
    return max(per_target.values(), default=0)


def term_ids(session: Session, snapshot_id: uuid.UUID) -> dict[str, int]:
    rows = session.execute(
        text("SELECT go_id, id FROM go_term WHERE ontology_snapshot_id = :s"), {"s": snapshot_id}
    )
    return {str(g): int(i) for g, i in rows}


class RunCountMapOperation:
    """Fit a count map at a window's start and read its targets (ADR-D65)."""

    name = "run_count_map"
    description = (
        "Fit the explainable-units family's count map at a window's start (donors, states and "
        "lexicon units at t0) and write its reading of the window's targets as a method's "
        "prediction set of compact scores, with the inputs that explain them on request "
        "(ADR-D64, ADR-D65)."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        units = payload.get("units", "themes")
        if units == "families":
            units = f"families ({payload.get('scope', '')})"
        depth = "at the grid floor" if "top" in payload and payload["top"] is None else ""
        by = "by accession" if payload.get("exclusion") == "accession" else ""
        extra = ", ".join(x for x in (depth, by) if x)
        window = str(payload.get("evaluation_set_id", ""))[:8]
        return f"count map of {units} for window {window}" + (f" ({extra})" if extra else "")

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = RunCountMapPayload.model_validate(contract_payload(payload))
        src = resolve(session, p)
        refuse_a_name_too_long(src, p)
        store = get_artifact_store(load_settings(Path(__file__).resolve().parents[3]))
        data = gather(session, store, src)
        emit(
            "run_count_map.inputs",
            None,
            {
                "donors": len(data.donors),
                "targets": len(data.targets),
                "targets_without_a_sequence": data.without_sequence,
                "targets_from_a_declared_set": data.declared is not None,
            },
            "info",
        )
        results = fit_all(data, p, emit)
        name = f"{map_code(src, p)}-{src.photo.cut_release}"
        weights = register_map(session, store, src, results, name)
        method = ensure_method(session, method_spec(src, weights, p))
        reuse = decide_reuse_on_window(session, method.id, src.eset.id, data.declared)
        if reuse.reused is not None:
            emit("run_count_map.already_read", None, reuse.reuse_record(), "info")
            return OperationResult(result=reuse.reuse_result())
        return self._write(session, (src, data, results, method, reuse, store), p, payload, emit)

    @staticmethod
    def _write(
        session: Session,
        run: tuple[Any, ...],
        p: RunCountMapPayload,
        payload: dict[str, Any],
        emit: EmitFn,
    ) -> OperationResult:
        src, data, results, method, reuse, store = run
        evidence = store_evidence(
            store,
            reading_inputs(results, data.targets),
            method_name=method.short_name,
            evaluation_set_id=src.eset.id,
        )
        pset = new_prediction_set(
            session,
            method,
            SetContext(
                annotation_set_id=src.photo.annotation_set_id,
                ontology_snapshot_id=src.eset.pivot_snapshot_id,
                limit_per_entry=written_depth(results, p.top),
                description=(
                    f"The count map of {src.units} at cut {src.photo.cut_release}, "
                    f"read on the {len(data.targets):,} targets of window {src.eset.id}."
                ),
                meta={
                    "evaluation_set_id": str(src.eset.id),
                    "targets_without_a_sequence": data.without_sequence,
                    "aspects": {
                        r.columns.aspect: {k: v for k, v in r.record.items() if k != "grid"}
                        for r in results
                    },
                    "evidence_artifact": evidence,
                },
                job_id=job_id_from_payload(payload),
                **population_spelling(data.targets, data.declared),
            ),
        )
        ids = term_ids(session, src.eset.pivot_snapshot_id)
        written = sum(
            copy_scores(session, pset, block) for block in score_blocks(results, data.targets, ids)
        )
        result = {
            "prediction_set_id": str(pset.id),
            "method_id": str(method.id),
            "method": method.short_name,
            "rows": written,
            "evidence_artifact": evidence,
            **reuse.rerun_record(),
        }
        emit("run_count_map.done", reuse.rerun_message(f"{written} rows"), result, "info")
        return OperationResult(result=result)


__all__ = ["CountMapRefused", "RunCountMapOperation", "RunCountMapPayload"]
