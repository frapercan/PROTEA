"""The seam checks (addendum 6.3, invariant 47): every declared seam checked before any reading.

For each declared seam (:data:`.declared.DECLARED_SEAMS`) the steps of the instance it falls
in are found from its own dating source, and at each of them the step's events by group,
by block code and by block assigner are compared with the neighbouring atomic steps (the
one before and the one after, inside the instance), before and after attribution, by the
description-length rule of the knowledge-state design, 5.12 (no fixed threshold):

- **before**: whether the cell's share of the step's events saves bits against its share
  over the neighbours (the seam is visible in the raw events);
- **after**: whether the share of world-classed events in the cell still saves bits
  against the neighbours' world share. A seam is **absorbed** when no cell at any of its
  steps does, and **unabsorbed** otherwise: listed for review before any reading (the form
  of invariant 26).

A seam whose steps the instance does not hold (before its first snapshot, after its cut,
or a census value never seen up to the cut) is ``not_held``; one whose dating source is not
read (a store of format 1 has no census; no ontology history store; the GAF header's
declared GO release, which no store holds) is ``not_dated``, with the reason. Every seam
gets a row either way.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any, Final

import pyarrow as pa

from protea.core.knowledge_presence.store import Store
from protea.core.observation_model.declared import DECLARED_SEAMS, DeclaredSeam
from protea.core.observation_model.instruments import CensusHistory, Instance
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.ontology_history.bursts import bits_saved

STATUSES: Final[tuple[str, ...]] = ("absorbed", "unabsorbed", "not_held", "not_dated")
#: The cells a seam step is compared by: the event's group and its block's code and assigner.
CELL_KINDS: Final[dict[str, str]] = {
    "group": "group",
    "code": "block_code",
    "assigner": "block_assigner",
}
SEAM_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        ("instance", pa.int32()),
        ("seam", pa.string()),
        ("status", pa.string()),
        ("reason", pa.string()),
        ("earlier", pa.int32()),
        ("later", pa.int32()),
        ("cell_kind", pa.string()),
        ("cell", pa.string()),
        ("step_events", pa.int64()),
        ("events", pa.int64()),
        ("world_events", pa.int64()),
        ("neighbour_step_events", pa.int64()),
        ("neighbour_events", pa.int64()),
        ("neighbour_world_events", pa.int64()),
        ("bits_saved_before", pa.float64()),
        ("bits_saved_after", pa.float64()),
        ("visible", pa.bool_()),
        ("unabsorbed", pa.bool_()),
    ]
)


class SeamSources:
    """What dates the seams of one instance."""

    def __init__(
        self,
        store: Store,
        instance: Instance,
        census: CensusHistory,
        ontology: OntologySteps | None,
        named: Mapping[str, Sequence[Mapping[str, Any]]],
    ) -> None:
        self.store, self.instance, self.census = store, instance, census
        self.ontology, self.named = ontology, named

    def steps(self) -> list[int]:
        return list(range(self.instance.last))

    def release(self, ordinal: int) -> int:
        return self.store.snapshots[ordinal].release

    def go_crossing(self, go_ordinal: int) -> list[int]:
        """The steps whose GO releases cross into ``go_ordinal``."""
        assert self.ontology is not None
        go = [self.ontology.go_ordinal(self.release(o)) for o in range(self.instance.last + 1)]
        return [o for o in self.steps() if go[o] < go_ordinal <= go[o + 1]]


def _spans(seam: DeclaredSeam, src: SeamSources) -> list[int]:
    return [
        o
        for o in src.steps()
        for first, last in seam.spans
        if src.release(o) < last and src.release(o + 1) > first
    ]


def _census(seam: DeclaredSeam, src: SeamSources) -> list[int]:
    found = []
    for table, value in seam.census_values:
        first = src.census.first_matching(table, value.split("\t"))
        if first:
            found.append(first - 1)
    return found


def _go_folder(seam: DeclaredSeam, src: SeamSources) -> list[int]:
    folder = date.fromisoformat(seam.go_folder)
    snaps = src.store.snapshots
    return [o for o in src.steps() if snaps[o].go_release < folder <= snaps[o + 1].go_release]


def _first_fact(seam: DeclaredSeam, src: SeamSources) -> list[int]:
    assert src.ontology is not None and seam.fact_kind is not None
    first = src.ontology.first_with_fact(seam.fact_kind)
    return src.go_crossing(first) if first else []


def _bulk(seam: DeclaredSeam, src: SeamSources) -> list[int]:
    assert src.ontology is not None
    named = src.ontology.manifest.get("bulk_events", {}).get(str(src.instance.cut), [])
    found: list[int] = []
    for event in named:
        if any(str(event["category"]).startswith(c) for c in seam.categories):
            found += src.go_crossing(int(event["step"]) + 1)
    return found


def _blocks(_seam: DeclaredSeam, src: SeamSources) -> list[int]:
    ordinal = {s.release: s.ordinal for s in src.store.snapshots}
    return [ordinal[int(b["earlier"])] for named in src.named.values() for b in named]


def seam_steps(seam: DeclaredSeam, src: SeamSources) -> tuple[list[int], str]:
    """The ordinals ``o`` of the steps ``o -> o + 1`` the seam falls in, or why it is not
    dated (an empty reason when it is)."""
    if seam.dated_by == "gaf_header":
        return [], "the GAF header's declared GO release is not held by the presence store"
    if seam.dated_by == "census" and not src.census.held:
        return [], "a store of format 1 holds no census"
    if seam.dated_by in ("ontology_first_fact", "ontology_bulk") and src.ontology is None:
        return [], "no ontology history store was read"
    readers = {
        "spans": _spans,
        "census": _census,
        "go_folder": _go_folder,
        "ontology_first_fact": _first_fact,
        "ontology_bulk": _bulk,
        "named_blocks": _blocks,
    }
    return sorted(set(readers[seam.dated_by](seam, src))), ""


def _cells(rows: Sequence[Mapping[str, Any]], column: str) -> dict[tuple[Any, ...], Counter]:
    """Per (earlier, later): events and world events per cell, and the step's events."""
    found: dict[tuple[Any, ...], Counter[tuple[str, str]]] = {}
    for row in rows:
        if row["frame"] != "cut_axis" or row["population"] != "at_risk":
            continue
        step = found.setdefault((row["earlier"], row["later"]), Counter())
        cell = str(row[column])
        step[("events", cell)] += row["pairs"]
        step[("step", "")] += row["pairs"]
        if str(row["primary_class"]).startswith("world:"):
            step[("world", cell)] += row["pairs"]
    return found


def _named(successes: int, trials: int, null: float) -> tuple[float, bool]:
    if trials == 0:
        return 0.0, False
    saved = bits_saved(successes, trials, null)
    return saved, successes / trials > null and saved > 0.5 * math.log2(trials)


def _compare(here: Counter, near: Sequence[Counter], cell: str) -> dict[str, Any]:
    n_near = sum(c[("events", cell)] for c in near)
    step_near = sum(c[("step", "")] for c in near)
    w_near = sum(c[("world", cell)] for c in near)
    before, visible = _named(
        here[("events", cell)], here[("step", "")], n_near / step_near if step_near else 0.0
    )
    after, unabsorbed = _named(
        here[("world", cell)], here[("events", cell)], w_near / n_near if n_near else 0.0
    )
    return {
        "step_events": here[("step", "")],
        "events": here[("events", cell)],
        "world_events": here[("world", cell)],
        "neighbour_step_events": step_near,
        "neighbour_events": n_near,
        "neighbour_world_events": w_near,
        "bits_saved_before": None if math.isinf(before) else before,
        "bits_saved_after": None if math.isinf(after) else after,
        "visible": visible,
        "unabsorbed": unabsorbed,
    }


def _step_rows(
    src: SeamSources, ordinal: int, rows: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    found = []
    pair = (src.release(ordinal), src.release(ordinal + 1))
    neighbours = [
        (src.release(o), src.release(o + 1))
        for o in (ordinal - 1, ordinal + 1)
        if 0 <= o < src.instance.last
    ]
    for kind, column in CELL_KINDS.items():
        by_step = _cells(rows, column)
        here = by_step.get(pair, Counter())
        near = [by_step.get(n, Counter()) for n in neighbours]
        for cell in sorted({c for name, c in here if name == "events"}):
            found.append(
                {
                    "earlier": pair[0],
                    "later": pair[1],
                    "cell_kind": kind,
                    "cell": cell,
                    **_compare(here, near, cell),
                }
            )
    return found


def seam_checks(src: SeamSources, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """One check per declared seam (a row per step and cell, or one row saying why none)."""
    out = []
    for seam in DECLARED_SEAMS:
        steps, reason = seam_steps(seam, src)
        base = {"instance": src.instance.cut, "seam": seam.name}
        checked = [r for o in steps for r in _step_rows(src, o, rows)]
        if not checked:
            status = "not_dated" if reason else "not_held"
            reason = reason or ("no event on its steps" if steps else "no step of the instance")
            out.append({**base, "status": status, "reason": reason})
            continue
        status = "unabsorbed" if any(r["unabsorbed"] for r in checked) else "absorbed"
        out += [{**base, "status": status, "reason": "", **r} for r in checked]
    return out


def seam_report(checks: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Each seam's status, and the unabsorbed ones listed for review before any reading."""
    status = {row["seam"]: row["status"] for row in checks}
    return {
        "status": dict(sorted(status.items())),
        "unabsorbed": sorted(s for s, v in status.items() if v == "unabsorbed"),
        "not_checked": sorted(s for s, v in status.items() if v in ("not_held", "not_dated")),
    }


__all__ = [
    "CELL_KINDS",
    "SEAM_SCHEMA",
    "STATUSES",
    "SeamSources",
    "seam_checks",
    "seam_report",
    "seam_steps",
]
