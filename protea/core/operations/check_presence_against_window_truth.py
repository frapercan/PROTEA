"""Check that a knowledge presence store reproduces the stored truth of fitting windows.

The construction check of the knowledge-state data model (invariant 9, decision 9, which it
replaces Q21 with): for each window of the own-graph frame named in
``evaluation_set_ids``, whose two ends are photos the store holds, the window's truth is
built again from the store and compared with the truth the window stored, pair by pair in
each of its six buckets (``nk``, ``lk``, ``pk``, ``known``, ``pk_known``, ``removed``):

1. **The ends.** Each end's rows as the frame reads them (:func:`protea.core.
   knowledge_presence.truth_check.end_rows`): the experimental rows without ``NOT``, and the
   ``NOT`` rows by the window's ``not_codes``, each GO id as the snapshot wrote it.
2. **The truth.** The platform's own frame (:func:`protea.core.own_graph_frame.
   own_graph_truth`) on those rows and the window's two native ontologies, restricted to the
   window's target population read from the store's member runs.
3. **The comparison.** Every pair held by one truth only is a difference, and each
   difference gets the first cause that holds of its protein
   (:data:`~protea.core.knowledge_presence.truth_check.CAUSES`): absent from the store, a
   population that differs from the platform's, rows at the start or at the end that differ
   from the platform's rows (read for the differing proteins only), or unattributed.
4. **The t0 category** (invariant 18, decision 21). Per (protein, aspect) the stored truth
   scores, the knowledge category at t0 read from the store on t0's own ontology with the
   input states untouched (the binding rule a flag, never applied) is compared with the
   category the stored truth files the gains under; every difference gets the first cause
   that holds (:data:`~protea.core.knowledge_presence.truth_check.CATEGORY_CAUSES`): the
   population, a ``NOT`` row, the naming, the trimming, a binding-only function side, or
   unattributed.

Beside the windows it records the store's construction reports (section 8.5): the naming
report of each snapshot on the axis of every opening cut the store holds a photo of, keyed
by the cut (the cut axis each export reads), and on its own (from the manifest),
the assigner continuity report with its declared aliases, the restoration report per step and
evidence group, and the discontinuity report (:mod:`protea.core.knowledge_presence.reports`).

The record, ``differences.parquet`` and ``t0_category_differences.parquet`` go to the
artifact store under
``knowledge-presence-readings/<store>/construction-check/<record sha256>/``. Nothing is
fitted, and nothing after the store's mark is read. A job on ``protea.training``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``knowledge_presence_set_id``
     - The declared store (``load_knowledge_presence``).
   * - ``evaluation_set_ids``
     - The fitting windows: own-graph windows whose two ends are photos the store holds.

.. rubric:: Result fields

``set_id``, ``windows`` (per window its ends, the pairs per bucket held by both, by the store
only and by the stored truth only, the differences by cause, and the t0 category
comparison, and the frame's statistics from the store beside ``evaluation_set.stats``),
``differences``, ``t0_category_differences``, ``unattributed``, ``every_difference_attributed``, ``record_sha256``, ``prefix`` and
``files``.
"""

from __future__ import annotations

import uuid
from typing import Any, Final

import pyarrow as pa
from pydantic import Field, field_validator
from sqlalchemy.orm import Session

from protea.core._end_ontology import EndOntology
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core._window_population import (
    restricted_to,
    same_sequence_at_both_ends,
    superset_at_start,
)
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.evaluation import EvaluationData, load_evaluation_data_for_set
from protea.core.knowledge_presence import reports
from protea.core.knowledge_presence import truth_check as check
from protea.core.knowledge_presence.store import Store
from protea.core.operations._presence_readings import (
    cut_axis,
    opening_cuts,
    ordinal_of_corpus,
    store_record,
    written_reading,
)
from protea.core.operations._window_on_sample import declared_sample
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused, opened_store
from protea.core.own_graph_frame import (
    OwnGraphInputs,
    OwnGraphWindow,
    own_graph_truth,
    refuse_unless_own_graph,
)
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.knowledge_presence import KnowledgePresenceSet

READING: Final[str] = "construction-check"
DIFFERENCES: Final[str] = "differences.parquet"
T0_CATEGORY_DIFFERENCES: Final[str] = "t0_category_differences.parquet"
#: The proteins whose platform rows are read in one query.
ROWS_BATCH: Final[int] = 5000
_DIFFERENCE_SCHEMA = pa.schema(
    [
        ("evaluation_set_id", pa.string()),
        ("bucket", pa.string()),
        ("accession", pa.string()),
        ("go_id", pa.string()),
        ("side", pa.string()),
        ("cause", pa.string()),
    ]
)
_CATEGORY_DIFFERENCE_SCHEMA = pa.schema(
    [
        ("evaluation_set_id", pa.string()),
        ("accession", pa.string()),
        ("aspect", pa.string()),
        ("stored", pa.string()),
        ("store", pa.string()),
        ("cause", pa.string()),
    ]
)


class CheckPresenceAgainstWindowTruthPayload(ProteaPayload, frozen=True):
    """The store and the fitting windows whose stored truth it must reproduce."""

    knowledge_presence_set_id: str
    evaluation_set_ids: list[str] = Field(min_length=1)

    @field_validator("knowledge_presence_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))

    @field_validator("evaluation_set_ids", mode="before")
    @classmethod
    def must_be_distinct_uuids(cls, v: Any) -> list[str]:
        ids = [str(uuid.UUID(str(x))) for x in v]
        if len(set(ids)) != len(ids):
            raise ValueError("a window is named once")
        return ids


def frame_of(window: EvaluationSet) -> OwnGraphWindow:
    """The window as the own-graph frame reads it; refused for another frame's rules."""
    frame = OwnGraphWindow(
        window.old_annotation_set_id,
        window.new_annotation_set_id,
        window.old_native_snapshot_id,
        window.new_native_snapshot_id,
        window.truth_profile,
        window.toi_rule,
        window.not_codes,
        window.binding_rule,
    )
    try:
        refuse_unless_own_graph(frame)
    except ValueError as exc:
        raise KnowledgePresenceRefused(f"window {window.id}: {exc}") from exc
    return frame


def _platform_population(
    session: Session, window: EvaluationSet, frame: OwnGraphWindow
) -> frozenset[str] | None:
    if window.target_population == "superset_at_t0":
        return superset_at_start(session, frame.old_set_id).accessions
    if window.target_population == "swissprot_same_sequence":
        return same_sequence_at_both_ends(session, frame.old_set_id, frame.new_set_id).accessions
    return None


def _declared_scope(session: Session, window: EvaluationSet) -> frozenset[str] | None:
    """The sample the window scores, or ``None`` when it scores its whole population.

    A window drawn on a sample (``target_query_set_id``) stores the truth of that sample and
    of nothing else, so a population rule read over the store's runs reaches proteins its
    truth was never built for. Every pair of theirs would be a store-only difference with no
    cause to its name. The sample's accessions are read as every other reader of a window
    reads them, checked against the set's own population digest.
    """
    if window.target_query_set_id is None:
        return None
    return declared_sample(session, window.target_query_set_id).accessions


def _kept_to(
    population: frozenset[str] | None, scope: frozenset[str] | None
) -> frozenset[str] | None:
    """A population inside the window's scope; ``None`` only when neither restricts."""
    if scope is None:
        return population
    return scope if population is None else population & scope


def _platform_rows(
    session: Session, frame: OwnGraphWindow, accessions: frozenset[str]
) -> tuple[check.EndRows, check.EndRows]:
    """Both ends' rows of ``accessions`` as the platform's frame reads them, in batches."""
    experimental = frame.not_codes == "experimental"
    ends = []
    for set_id in (frame.old_set_id, frame.new_set_id):
        positives: dict[str, set[str]] = {}
        negations: dict[str, set[str]] = {}
        ordered = sorted(accessions)
        for start in range(0, len(ordered), ROWS_BATCH):
            piece = ordered[start : start + ROWS_BATCH]
            found, denied = load_end_rows(session, set_id, experimental, piece)
            positives.update(found)
            negations.update(denied)
        ends.append(check.EndRows(positives, negations))
    return ends[0], ends[1]


def _built_from_the_store(
    store: Store,
    frame: OwnGraphWindow,
    ends: tuple[int, int],
    axes: tuple[EndOntology, EndOntology],
) -> tuple[tuple[check.EndRows, check.EndRows], EvaluationData, dict[str, Any]]:
    """Both ends' rows as the frame reads them from the store, and the frame's truth and
    statistics built from them on the window's two native ontologies."""
    experimental = frame.not_codes == "experimental"
    rows = (
        check.end_rows(store, ends[0], experimental),
        check.end_rows(store, ends[1], experimental),
    )
    negations: dict[str, set[str]] = {}
    for end in rows:
        for accession, go_ids in end.negations.items():
            negations.setdefault(accession, set()).update(go_ids)
    built, stats = own_graph_truth(
        OwnGraphInputs(axes[0], axes[1], rows[0].positives, rows[1].positives, negations)
    )
    return rows, built, stats


def window_check(
    session: Session, row: KnowledgePresenceSet, store: Store, window_id: str
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """One window built again from the store and compared with its stored truth, pair by
    pair and by t0 category; the summary and both lists of differences."""
    window = session.get(EvaluationSet, uuid.UUID(window_id))
    if window is None:
        raise KnowledgePresenceRefused(f"no evaluation set has the id {window_id}")
    frame = frame_of(window)
    t0 = ordinal_of_corpus(session, row, store, frame.old_set_id)
    t1 = ordinal_of_corpus(session, row, store, frame.new_set_id)
    axes = (
        load_end_ontology(session, frame.old_native),
        load_end_ontology(session, frame.new_native),
    )
    rows, built, built_stats = _built_from_the_store(store, frame, (t0, t1), axes)
    scope = _declared_scope(session, window)
    mine = _kept_to(check.population(store, window.target_population, t0, t1), scope)
    if mine is not None:
        built, _left_out = restricted_to(built, mine)
    stored, _pivot = load_evaluation_data_for_set(session, window)
    comparison = check.compared(built, stored)
    differing = comparison.accessions()
    evidence = check.Evidence(
        held=check.held_at(store, (t0, t1)).union(
            *(end.positives.keys() | end.negations.keys() for end in rows)
        ),
        store_population=mine,
        platform_population=(
            _kept_to(_platform_population(session, window, frame), scope) if differing else None
        ),
        store_rows=rows,
        platform_rows=_platform_rows(session, frame, differing),
    )
    differences = check.attributed(comparison, evidence)
    categories, category_differences = check.t0_categories(
        store, (t0, t1), check.stored_categories(stored, axes[0]), axes
    )
    summary = {
        "evaluation_set_id": window_id,
        "t0": int(store.snapshots[t0].release),
        "t1": int(store.snapshots[t1].release),
        "target_population": window.target_population,
        "buckets": comparison.counts(),
        "differences": len(differences),
        "by_cause": check.by_cause(differences),
        "t0_category": categories,
        "window_statistics": window_statistics(built_stats, dict(window.stats or {})),
    }
    return (
        summary,
        [{"evaluation_set_id": window_id, **d} for d in differences],
        [{"evaluation_set_id": window_id, **d} for d in category_differences],
    )


def window_statistics(store: dict[str, Any], stored: dict[str, Any]) -> dict[str, Any]:
    """The frame's statistics computed from the store's two ends beside the window's own
    (``evaluation_set.stats``), key by key on the keys both hold, with their equality, and
    the keys only one side holds (invariant 20)."""
    shared = sorted(set(store) & set(stored))
    compared = {
        k: {"store": store[k], "stored": stored[k], "equal": store[k] == stored[k]} for k in shared
    }
    return {
        "compared": compared,
        "equal": all(entry["equal"] for entry in compared.values()),
        "store_only_keys": sorted(set(store) - set(stored)),
        "stored_only_keys": sorted(set(stored) - set(store)),
    }


def store_reports(session: Session, row: KnowledgePresenceSet, store: Store) -> dict[str, Any]:
    """The construction reports of section 8.5: naming per snapshot on every opening cut's
    axis, continuity, restoration and discontinuity."""
    cuts = [cut for cut in opening_cuts(session, row) if cut <= store.mark]
    return {
        "naming_on_each_cut_axis": {
            str(cut): reports.naming_by_axis(store, cut_axis(session, row, cut), cut)
            for cut in cuts
        },
        "naming_on_their_own": [
            {"release": int(s["release"]), "naming": s.get("naming")}
            for s in store.manifest.get("snapshots", [])
        ],
        "continuity": reports.continuity(store),
        "restoration": reports.restoration(store),
        "discontinuity": reports.discontinuity(store),
    }


class CheckPresenceAgainstWindowTruthOperation:
    """Check that a knowledge presence store reproduces the stored truth of fitting windows."""

    name = "check_presence_against_window_truth"
    description = (
        "Build each fitting window's truth again from a declared knowledge presence store, "
        "compare it pair by pair with the window's stored truth, attribute every difference "
        "to a cause, and record the store's naming, continuity, restoration and "
        "discontinuity reports; nothing is fitted."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        windows = payload.get("evaluation_set_ids") or []
        return f"construction check over {len(windows)} windows" if windows else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = CheckPresenceAgainstWindowTruthPayload.model_validate(contract_payload(payload))
        row, store = opened_store(session, p.knowledge_presence_set_id)
        windows, differences, categories = [], [], []
        for window_id in p.evaluation_set_ids:
            summary, found, by_category = window_check(session, row, store, window_id)
            windows.append(summary)
            differences.extend(found)
            categories.extend(by_category)
            emit("check_presence_against_window_truth.window", None, summary, "info")
        table = pa.Table.from_pylist(differences, schema=_DIFFERENCE_SCHEMA)
        category_table = pa.Table.from_pylist(categories, schema=_CATEGORY_DIFFERENCE_SCHEMA)
        unattributed = sum(
            w["by_cause"]["unattributed"] + w["t0_category"]["by_cause"]["unattributed"]
            for w in windows
        )
        record = {
            "reading": READING,
            "store": store_record(row, store),
            "windows": windows,
            "reports": store_reports(session, row, store),
        }
        tables = {DIFFERENCES: table, T0_CATEGORY_DIFFERENCES: category_table}
        written = written_reading(row, READING, tables, record)
        result = {
            "set_id": str(row.id),
            "windows": windows,
            "differences": len(differences),
            "t0_category_differences": len(categories),
            "unattributed": unattributed,
            "every_difference_attributed": unattributed == 0,
            **written,
        }
        emit("check_presence_against_window_truth.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "DIFFERENCES",
    "READING",
    "T0_CATEGORY_DIFFERENCES",
    "CheckPresenceAgainstWindowTruthOperation",
    "CheckPresenceAgainstWindowTruthPayload",
    "frame_of",
    "store_reports",
    "window_check",
    "window_statistics",
]
