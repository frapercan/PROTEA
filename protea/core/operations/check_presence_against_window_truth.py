"""Check that a knowledge presence store reproduces the stored truth of fitting windows.

The construction check of the knowledge-state data model (invariant 9, decision 9, which it
replaces Q21 with): for each window of LAFA's own-graph frame named in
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

Beside the windows it records the store's construction reports (section 8.5): the naming
report of each snapshot on the axis of the store's mark and on its own (from the manifest),
the assigner continuity report with its declared aliases, the restoration report per step and
evidence group, and the discontinuity report (:mod:`protea.core.knowledge_presence.reports`).

The record and ``differences.parquet`` go to the artifact store under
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
only and by the stored truth only, and the differences by cause), ``differences``,
``unattributed``, ``every_difference_attributed``, ``record_sha256``, ``prefix`` and
``files``.
"""

from __future__ import annotations

import uuid
from typing import Any, Final

import pyarrow as pa
from pydantic import Field, field_validator
from sqlalchemy.orm import Session

from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core._window_population import (
    restricted_to,
    same_sequence_at_both_ends,
    superset_at_start,
)
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.evaluation import load_evaluation_data_for_set
from protea.core.knowledge_presence import reports
from protea.core.knowledge_presence import truth_check as check
from protea.core.knowledge_presence.store import Store
from protea.core.operations._presence_readings import (
    mark_axis,
    ordinal_of_corpus,
    store_record,
    written_reading,
)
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


def window_check(
    session: Session, row: KnowledgePresenceSet, store: Store, window_id: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One window built again from the store and compared with its stored truth."""
    window = session.get(EvaluationSet, uuid.UUID(window_id))
    if window is None:
        raise KnowledgePresenceRefused(f"no evaluation set has the id {window_id}")
    frame = frame_of(window)
    t0 = ordinal_of_corpus(session, row, store, frame.old_set_id)
    t1 = ordinal_of_corpus(session, row, store, frame.new_set_id)
    experimental = frame.not_codes == "experimental"
    rows = check.end_rows(store, t0, experimental), check.end_rows(store, t1, experimental)
    negations: dict[str, set[str]] = {}
    for end in rows:
        for accession, go_ids in end.negations.items():
            negations.setdefault(accession, set()).update(go_ids)
    built, _ = own_graph_truth(
        OwnGraphInputs(
            load_end_ontology(session, frame.old_native),
            load_end_ontology(session, frame.new_native),
            rows[0].positives,
            rows[1].positives,
            negations,
        )
    )
    mine = check.population(store, window.target_population, t0, t1)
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
        platform_population=_platform_population(session, window, frame) if differing else None,
        store_rows=rows,
        platform_rows=_platform_rows(session, frame, differing),
    )
    differences = check.attributed(comparison, evidence)
    summary = {
        "evaluation_set_id": window_id,
        "t0": int(store.snapshots[t0].release),
        "t1": int(store.snapshots[t1].release),
        "target_population": window.target_population,
        "buckets": comparison.counts(),
        "differences": len(differences),
        "by_cause": check.by_cause(differences),
    }
    return summary, [{"evaluation_set_id": window_id, **d} for d in differences]


def store_reports(session: Session, row: KnowledgePresenceSet, store: Store) -> dict[str, Any]:
    """The construction reports of section 8.5: naming per axis, continuity, restoration and
    discontinuity."""
    return {
        "naming_on_the_mark_axis": reports.naming_by_axis(
            store, mark_axis(session, row), store.mark
        ),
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
        windows, differences = [], []
        for window_id in p.evaluation_set_ids:
            summary, found = window_check(session, row, store, window_id)
            windows.append(summary)
            differences.extend(found)
            emit("check_presence_against_window_truth.window", None, summary, "info")
        table = pa.Table.from_pylist(differences, schema=_DIFFERENCE_SCHEMA)
        unattributed = sum(w["by_cause"]["unattributed"] for w in windows)
        record = {
            "reading": READING,
            "store": store_record(row, store),
            "windows": windows,
            "reports": store_reports(session, row, store),
        }
        written = written_reading(row, READING, {DIFFERENCES: table}, record)
        result = {
            "set_id": str(row.id),
            "windows": windows,
            "differences": len(differences),
            "unattributed": unattributed,
            "every_difference_attributed": unattributed == 0,
            **written,
        }
        emit("check_presence_against_window_truth.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "DIFFERENCES",
    "READING",
    "CheckPresenceAgainstWindowTruthOperation",
    "CheckPresenceAgainstWindowTruthPayload",
    "frame_of",
    "store_reports",
    "window_check",
]
