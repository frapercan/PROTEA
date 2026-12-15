"""The form ``presence`` of ``export_world_model_training_set``: the past read from a store.

Section 9.2 of the knowledge-state data model. The export writes the same folder pattern per
opening cut, so the holes arm runs unchanged, and reads the cut's past from the declared
knowledge presence store (``load_knowledge_presence``) instead of from annotation dates:

- the store is opened verified from its set row (:func:`protea.core.operations.
  load_knowledge_presence.opened_store`), and refused unless its snapshot of the cut is the
  export's photo, the cut is at or before its mark, and the cut's lattice is in its bands;
- :mod:`protea.core.knowledge_presence.export_form` computes ``states_by_group``,
  ``earlier_states`` (with ``held_at_cut``), ``history`` and ``transitions`` from it, on the
  cut's own ontology (the cut axis);
- ``states.parquet``, ``denials.parquet`` and the members, targets, donors, terms and
  neighbours files are written as the form ``dates`` writes them: ``states.parquet`` is the
  experimental-only projection kept for the like-for-like arm (decision 20), never adoptable
  alone; ``direct_rows.parquet`` holds the same rows as ``dated_rows.parquet`` without the
  date.

**The five declared differences from the form ``dates``**, recorded in ``calibration.json``
beside the counts so that a difference in a reading can be attributed: (1) the source of the
past, a real snapshot instead of annotation dates; (2) the intersection, none, the arm
``held_at_cut`` reading the past kept to the cut's state; (3) the span, the lattice point's
distance in days against the dates' 1,096; (4) the calibration counts removals; (5) the
binding rule's moment, on target states only (decision 21): the past and the states by group
are input states, untouched, and the transitions' gains are read against the later target
state.

**The calibration** reads the real gains from the lattice snapshot to the cut on the graph the
cluster stage reads back, by kind, for the past as exported and for the arm ``held_at_cut``,
with the removals counted apart.

No label after the cut is read: every store read asks about the cut or earlier, and the
reader refuses anything after the cut it is asked about.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import numpy as np
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core._binding_rule import PROTEIN_BINDING
from protea.core._end_ontology import EndOntology
from protea.core.knowledge_presence import export_form
from protea.core.knowledge_presence.lattice import Lattice
from protea.core.knowledge_presence.store import Store
from protea.core.operations.load_knowledge_presence import (
    KnowledgePresenceRefused,
    opened_store,
)
from protea.core.row_alignment import lookup_by
from protea.core.world_model import files
from protea.core.world_model.cut_states import SPAN_DAYS, CutStates
from protea.core.world_model.examples.calibration import gain_categories, removal_counts
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)

#: The kinds of pseudo-gain, in the order of the calibration's counts.
_KINDS: Final[tuple[str, ...]] = ("no_knowledge", "limited_knowledge", "partial_knowledge")


class PresenceForm(BaseModel):
    """The store the form ``presence`` reads, and the share of its transition panel."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    knowledge_presence_set_id: str
    #: The share of the store's proteins in the transition panel (1: every protein at risk).
    #: Required: the panel is drawn from the whole store at each pair's earlier end, so the
    #: share sets the transitions' size, and a stage names it from a measured pilot.
    transition_panel_share: float = Field(gt=0.0, le=1.0)

    @field_validator("knowledge_presence_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


@dataclass(frozen=True)
class OpenedPresence:
    """A declared store opened for one cut: its row, the store, the cut's lattice, the share."""

    row: KnowledgePresenceSet
    store: Store
    cut: int
    lattice: Lattice
    share: float

    @property
    def earlier(self) -> int:
        """The lattice snapshot about three years back, the past the form reads."""
        return self.lattice.points[0].release


def open_presence(session: Session, form: PresenceForm, photo: CutPhoto) -> OpenedPresence:
    """The declared store, refused unless its snapshot of the photo's cut is this photo and
    the cut's lattice is in its bands; before anything is written."""
    row, store = opened_store(session, form.knowledge_presence_set_id)
    cut = int(photo.cut_release)
    if cut > store.mark:
        raise KnowledgePresenceRefused(
            f"the store {row.short_name} is marked at {store.mark}, before the cut {cut}"
        )
    snapshot = session.execute(
        select(KnowledgePresenceSnapshot).where(
            KnowledgePresenceSnapshot.set_id == row.id, KnowledgePresenceSnapshot.release == cut
        )
    ).scalar_one_or_none()
    if snapshot is None or snapshot.cut_photo_id != photo.id:
        raise KnowledgePresenceRefused(
            f"the store {row.short_name} holds no snapshot of cut {cut} that is the export's "
            "photo: the presence form reads the cut's own photo in the store"
        )
    try:
        lattice = export_form.cut_lattice(store, cut)
    except export_form.PresenceFormRefused as exc:
        raise KnowledgePresenceRefused(str(exc)) from exc
    return OpenedPresence(row, store, cut, lattice, float(form.transition_panel_share))


@dataclass(frozen=True)
class PresenceParts:
    """The parts the form adds or replaces, and what the manifest records of them.

    ``tables`` are held whole (``earlier_states``, bounded by the export's members);
    ``written`` are files already written slice by slice in a scratch folder
    (``states_by_group``, ``history``, ``transitions``), which the export copies.
    """

    tables: dict[str, pa.Table]
    written: dict[str, Path]
    record: dict[str, Any]
    counts: dict[str, int]


def presence_parts(
    found: OpenedPresence,
    axis: EndOntology,
    sides: tuple[list[str], list[str]],
    states: CutStates,
    scratch: Path,
) -> PresenceParts:
    """The store's parts of one export: ``sides`` are the members and every exported protein
    (members, targets and donors), ``states`` the like-for-like states at the cut; the files
    written slice by slice go to ``scratch``."""
    members, everyone = sides
    store, cut = found.store, found.cut
    written = {
        name: scratch / name for name in (files.STATES_BY_GROUP, files.HISTORY, files.TRANSITIONS)
    }
    by_group = export_form.states_by_group(
        store, cut, everyone, axis, written[files.STATES_BY_GROUP]
    )
    held = {a: states.closed.get(a, frozenset()) for a in members}
    earlier = export_form.earlier_states(store, found.earlier, members, axis, held)
    history = export_form.history(store, cut, everyone, axis, written[files.HISTORY])
    events = export_form.transitions(
        store, found.lattice, cut, axis, found.share, written[files.TRANSITIONS]
    )
    record = _parts_record(found, history["points"], events["pairs"], by_group["keys_by_code"])
    counts = {
        files.STATES_BY_GROUP: int(by_group["rows"]),
        files.HISTORY: int(history["rows"]),
        files.TRANSITIONS: int(events["rows"]),
    }
    return PresenceParts(
        tables={files.EARLIER_STATES: earlier}, written=written, record=record, counts=counts
    )


def _parts_record(
    found: OpenedPresence,
    points: list[int],
    pairs: dict[str, Any],
    keys_by_code: dict[str, int],
) -> dict[str, Any]:
    """What the manifest records of the store's parts."""
    store = found.store
    return {
        "knowledge_presence": {
            "set_id": str(found.row.id),
            "short_name": found.row.short_name,
            "manifest_sha256": found.row.manifest_sha256,
            "store_sha256": found.row.store_sha256,
            "mark": int(store.mark),
        },
        "lattice": {
            "points": [
                [p.release, p.goa_date.isoformat(), p.days_back] for p in found.lattice.points
            ],
            "in_band": list(found.lattice.in_band),
            "earlier_snapshot": found.earlier,
        },
        "mask_calibration": {
            "rule": files.PRESENCE_FORM,
            "earlier_snapshot": found.earlier,
            "days_back": found.lattice.points[0].days_back,
        },
        "history_points": points,
        "transition_panel": {
            "share": found.share,
            "salt": export_form.PANEL_SALT,
            "rule": export_form.PANEL_RULE,
            "pairs": pairs,
        },
        "states_by_group": {"keys_by_code": keys_by_code},
    }


def _pairs(terms: pa.Table, found: dict[str, frozenset[str]], members: list[str]) -> Any:
    go_ids, _, _ = files.ontology(terms)
    index = {g: i for i, g in enumerate(go_ids)}
    flat = [(r, index[t]) for r, a in enumerate(members) for t in found.get(a, ()) if t in index]
    rows = np.asarray([r for r, _ in flat], dtype=np.int64)
    return rows, np.asarray([t for _, t in flat], dtype=np.int64)


def _earlier_of(table: pa.Table, held_only: bool) -> dict[str, frozenset[str]]:
    found: dict[str, set[str]] = {}
    for row in table.to_pylist():
        if row["held_at_cut"] or not held_only:
            found.setdefault(row["accession"], set()).add(row["go_id"])
    return {a: frozenset(t) for a, t in found.items()}


def removals_by_binding_rule(
    terms: pa.Table, states: CutStates, earlier: pa.Table
) -> dict[str, int]:
    """The earlier pairs absent from the cut's state only because the cut's binding rule took
    the function side: protein binding and its ancestors (roots aside), of the members whose
    cut function side the rule dropped (``binding_only_function``), not held at the cut.

    The like-for-like states at the cut apply the binding rule per state while the past is
    untouched (decision 21), so these pairs read as removals; counted apart, they keep the
    binding moment (declared difference 5) out of the removals (declared difference 4).
    """
    rows = lookup_by(
        terms.select(["go_id", "parents"]).to_pylist(),
        lambda r: r["go_id"],
        context="the export's terms",
    )
    parents = {go_id: row["parents"] for go_id, row in rows.items()}
    binding: set[str] = set()
    walk = [PROTEIN_BINDING] if PROTEIN_BINDING in parents else []
    while walk:
        term = walk.pop()
        if term not in binding:
            binding.add(term)
            walk.extend(parents.get(term) or ())
    binding -= {t for t in binding if not parents.get(t)}
    flagged = states.binding_only_function
    pairs = [
        r["accession"]
        for r in earlier.to_pylist()
        if not r["held_at_cut"] and r["accession"] in flagged and r["go_id"] in binding
    ]
    return {"pairs": len(pairs), "proteins": len(set(pairs))}


def presence_calibration(
    terms: pa.Table, states: CutStates, members: list[str], parts: PresenceParts
) -> dict[str, Any]:
    """The real gains from the lattice snapshot to the cut by kind (``pseudo_gains``, the name
    the form ``dates`` gives the gains its masks are calibrated on), for the past as exported
    and kept to the cut's state (``held_at_cut``), the removals apart, and the five declared
    differences."""
    _, graph, _ = files.ontology(terms)
    current = _pairs(terms, states.closed, members)
    arms = {}
    for held_only in (False, True):
        earlier = _pairs(terms, _earlier_of(parts.tables[files.EARLIER_STATES], held_only), members)
        gains = gain_categories(current, earlier, graph, len(members))
        arms[held_only] = {
            "pseudo_gains": {kind: n for kind, n in zip(_KINDS, gains.counts(), strict=True)},
            "removals": removal_counts(current, earlier, graph),
        }
    record: dict[str, Any] = {"form": files.PRESENCE_FORM, **arms[False], "held_at_cut": arms[True]}
    record["removals_by_binding_rule"] = removals_by_binding_rule(
        terms, states, parts.tables[files.EARLIER_STATES]
    )
    lattice = parts.record["lattice"]
    release, _goa_date, days_back = lattice["points"][0]
    record["earlier_snapshot"] = {"release": release, "days_back": days_back}
    record["declared_differences"] = {
        "source": f"the store's snapshot {release} instead of annotation dates",
        "intersection": "none; held_at_cut marks the pairs the cut's state also holds",
        "span_days": {"presence": days_back, "dates": SPAN_DAYS},
        "removals": (
            "counted apart, never calibrated on; removals_by_binding_rule counts those the "
            "cut's per-state binding rule alone made"
        ),
        "binding_rule": (
            "on target states only (decision 21): the past and the states by group are input "
            "states, untouched, with binding_only_function as a flag"
        ),
    }
    return record


__all__ = [
    "OpenedPresence",
    "PresenceForm",
    "PresenceParts",
    "open_presence",
    "presence_calibration",
    "presence_parts",
    "removals_by_binding_rule",
]
