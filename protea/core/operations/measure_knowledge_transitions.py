"""Measure a knowledge presence store's transitions: the counts table and the campaign blocks.

Invariant 20 and decisions 10 and 11 of the knowledge-state data model, before anything is
trained: every atomic step of a declared store (two consecutive snapshots) up to
``cut_release`` is read on the axis of that cut's photo, and its events are counted per
stratum on the two populations of section 5.6 (:mod:`protea.core.knowledge_presence.counts`):

- ``at_risk``, the training population: every protein that is a member at the step's
  earlier end under the truth-only rule, chosen there alone, every evidence group a target
  block, censored per group at the later end by the observation mask;
- ``swissprot_same_sequence``, the platform population every reading is read on.

It also names the campaign blocks (section 5.12): per step and (assigner, code) block, its
share of the step's annotation-origin gains and of its keys gone, and the blocks the
description-length rule names, in order of bits saved, against each block's share over every
step counted. The steps read end at the cut, so the blocks of a reading up to cut 211 are
named from pre-211 counts alone. On a store whose steps are not the series' atomic steps the
names are provisional.

It writes ``counts.parquet`` (one row per population and cell, with its proteins and pairs),
``blocks.parquet`` (per step and block) and the record (the proteins at risk per step, the
named blocks) under ``knowledge-presence-readings/<store>/transitions/<record sha256>/``.
Nothing is fitted. A job on ``protea.training``. The slices of proteins are counted in
processes of their own, sized from one process's own memory peak over the heaviest slices,
the worker's memory headroom and its usable cores, unless
``PROTEA_KNOWLEDGE_TRANSITION_PROCESSES`` fixes how many. An event says how they were sized
(``measure_knowledge_transitions.sized``), and another the slices counted, after the first,
every twentieth and the last (``measure_knowledge_transitions.slices``, with the job's
progress).

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``knowledge_presence_set_id``
     - The declared store (``load_knowledge_presence``).
   * - ``cut_release``
     - Optional: the last snapshot read, a photo of the store whose ontology is the axis;
       the store's mark when absent.

.. rubric:: Result fields

``set_id``, ``cut_release``, ``steps`` (per step the proteins at risk), ``counts_rows``,
``block_rows``, ``named_blocks``, ``record_sha256``, ``prefix`` and ``files``.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import asdict
from typing import Any, Final

import pyarrow as pa
from pydantic import PositiveInt, field_validator
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.store import Store
from protea.core.operations._presence_readings import cut_axis, store_record, written_reading
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused, opened_store
from protea.core.utils import contract_payload

READING: Final[str] = "transitions"
COUNTS: Final[str] = "counts.parquet"
BLOCKS: Final[str] = "blocks.parquet"


class MeasureKnowledgeTransitionsPayload(ProteaPayload, frozen=True):
    """The store, and the last snapshot read when it is not the mark."""

    knowledge_presence_set_id: str
    cut_release: PositiveInt | None = None

    @field_validator("knowledge_presence_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def provisional(store: Store, cut: int) -> bool:
    """Whether the block names are provisional: the store holds no snapshot of the series
    up to the cut, its steps joining photos and lattice points (section 5.12)."""
    read = store.snapshots[: store.ordinal(cut) + 1]
    return not any(snapshot.kind == "series" for snapshot in read)


def sizing_event(emit: EmitFn) -> Callable[[counts.Sizing], None]:
    """One event with how many processes count the slices and what sized them."""

    def told(sizing: counts.Sizing) -> None:
        fields = {**asdict(sizing), "probe_slices": list(sizing.probe_slices)}
        emit("measure_knowledge_transitions.sized", None, fields, "info")

    return told


def slice_events(emit: EmitFn) -> counts.SliceProgress:
    """An event after the first slice, every twentieth of them and the last, with the job's
    progress and the largest peak a counting process has reported."""

    def told(done: int, total: int, largest_peak: int | None) -> None:
        if done in (1, total) or done * 20 // total > (done - 1) * 20 // total:
            fields = {
                "slices_counted": done,
                "slices": total,
                "largest_process_peak_bytes": largest_peak,
                "_progress_current": done,
                "_progress_total": total,
            }
            emit("measure_knowledge_transitions.slices", None, fields, "info")

    return told


class MeasureKnowledgeTransitionsOperation:
    """Count a knowledge presence store's events per step and stratum and name its blocks."""

    name = "measure_knowledge_transitions"
    description = (
        "Count the events of every atomic step of a declared knowledge presence store per "
        "stratum, with proteins and pairs on the training population (at risk at the earlier "
        "end) and on the platform population, and name the campaign blocks of the steps by "
        "the description-length rule; nothing is fitted."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        cut = payload.get("cut_release")
        return f"knowledge transitions up to cut {cut}" if cut else "knowledge transitions"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = MeasureKnowledgeTransitionsPayload.model_validate(contract_payload(payload))
        row, store = opened_store(session, p.knowledge_presence_set_id)
        cut = int(p.cut_release) if p.cut_release is not None else store.mark
        if cut > store.mark:
            raise KnowledgePresenceRefused(
                f"the store {row.short_name} is marked at {store.mark}, before the cut {cut}"
            )
        axis = cut_axis(session, row, cut)
        tally = counts.count_steps(
            store,
            axis,
            cut,
            processes=counts.processes_from_env(),
            report=counts.Report(on_sized=sizing_event(emit), on_slice=slice_events(emit)),
        )
        rows, blocks = counts.counts_rows(tally), counts.block_rows(tally)
        named = counts.named_blocks(blocks)
        steps = [
            {"earlier": earlier, "later": later, "at_risk": n}
            for (earlier, later), n in sorted(tally.at_risk.items())
        ]
        record = {
            "reading": READING,
            "store": store_record(row, store),
            "cut_release": cut,
            "populations": list(counts.POPULATIONS),
            "strata": list(counts.STRATA),
            "strata_not_held": dict(counts.STRATA_NOT_HELD),
            "steps": steps,
            "named_blocks": named,
            "provisional_names": provisional(store, cut),
        }
        tables = {
            COUNTS: pa.Table.from_pylist(rows, schema=counts.COUNTS_SCHEMA),
            BLOCKS: pa.Table.from_pylist(blocks, schema=counts.BLOCKS_SCHEMA),
        }
        written = written_reading(row, READING, tables, record)
        result = {
            "set_id": str(row.id),
            "cut_release": cut,
            "steps": steps,
            "counts_rows": len(rows),
            "block_rows": len(blocks),
            "named_blocks": len(named),
            **written,
        }
        emit("measure_knowledge_transitions.done", None, result, "info")
        return OperationResult(result=result)


__all__ = [
    "BLOCKS",
    "COUNTS",
    "READING",
    "MeasureKnowledgeTransitionsOperation",
    "MeasureKnowledgeTransitionsPayload",
    "provisional",
    "sizing_event",
    "slice_events",
]
