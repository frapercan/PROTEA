"""The instrument history per instance, and each step's instrument state (addendum 6.1).

**Measured rows, per instance.** An instance (an opening cut) measures its instrument from
its own steps at or before its cut, never once for the store (the critique, issue 6):

- from every photo companion's census (a store of format 2): the first release of every
  evidence code, assigner, reference class (each ``GO_REF``) and with/from prefix up to
  the cut. The first release at or before a step's later snapshot is a fact there; the
  last release is hindsight, reported and never an input (``last_is_input`` false);
- the campaign blocks named on the instance's steps (decision 11, from the counts the
  attribution pass adds up, :mod:`.tally`): the gain blocks and the loss blocks;
- the ontology's bulk events the ontology history store names per instance (its manifest's
  ``bulk_events``), and the bulk changes of GO's published mappings, named here per
  instance by the same description-length rule over the instance's GO steps.

**Declared rows** (:data:`.declared.DECLARED_INSTRUMENT_EVENTS`) are written beside them
with ``input`` false: they describe the instrument for review only.

**The step's state** (:func:`step_states`): per instance and atomic step ``(s, s')``, the
instrument kinds measured at or before ``s'`` (values the census first holds at ``s'``, the
ontology and mapping bulk events of the GO steps inside the step, the blocks the instance
names there, an archive gap), the format era (the GAF widths the census counts at ``s'``)
and the pairing gaps of both ends: what the instrument-conditioned arm may read (6.4).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any, Final

import pyarrow.parquet as pq

from protea.core.knowledge_presence.store import Store
from protea.core.observation_model.declared import DECLARED_INSTRUMENT_EVENTS
from protea.core.observation_model.ontology_steps import OntologySteps
from protea.core.ontology_history.bursts import bulk_events

#: The census tables a measured row is read from, with the component they describe.
CENSUS_COMPONENTS: Final[dict[str, str]] = {
    "code": "evidence vocabulary",
    "assigned_by": "assigners",
    "reference_class": "GO_REF",
    "with_from_prefixes": "with/from prefix",
}
#: Every census table the observation model reads (the measured rows and the seams' dates).
CENSUS_TABLES_READ: Final[tuple[str, ...]] = (
    *CENSUS_COMPONENTS,
    "code_by_with_from_prefixes",
    "columns",
)
_KEYS: Final[tuple[str, ...]] = ("key_1", "key_2", "key_3", "key_4")


def lowest(presence: int) -> int | None:
    return (presence & -presence).bit_length() - 1 if presence else None


@dataclass
class CensusHistory:
    """Per census row ``(table, keys)``, its presence over the store's ordinals to a cut."""

    rows: dict[tuple[str, tuple[str, ...]], int] = field(default_factory=dict)
    held: bool = False

    def values(self, table: str) -> dict[str, int]:
        """Each value of a one-key table, with/from prefixes split, and its presence."""
        found: dict[str, int] = {}
        for (name, keys), presence in self.rows.items():
            if name != table:
                continue
            values = keys[0].split("|") if table == "with_from_prefixes" else [keys[0]]
            for value in values:
                if value:
                    found[value] = found.get(value, 0) | presence
        return found

    def first_matching(self, table: str, parts: Sequence[str]) -> int | None:
        """The first ordinal a row of ``table`` holds every part, one per key, each matched
        against that key's ``|``-separated items."""
        presence = 0
        for (name, keys), held in self.rows.items():
            if name == table and all(
                p in keys[i].split("|") for i, p in enumerate(parts) if i < len(keys)
            ):
                presence |= held
        return lowest(presence)

    def at(self, table: str, ordinal: int) -> list[str]:
        """The values of a one-key table held at ``ordinal``, sorted."""
        return sorted(v for v, p in self.values(table).items() if p >> ordinal & 1)


def census_history(store: Store, last: int) -> CensusHistory:
    """The census rows of the snapshots up to the ordinal ``last``; none for format 1."""
    if store.format < 2:
        return CensusHistory()
    table = pq.read_table(
        store.folder / "census.parquet",
        filters=[("snapshot", "<=", last), ("table", "in", list(CENSUS_TABLES_READ))],
    )
    found: dict[tuple[str, tuple[str, ...]], int] = {}
    for row in table.to_pylist():
        if not row["rows"]:
            continue
        keys = tuple(row[k] for k in _KEYS if row[k] is not None)
        key = (str(row["table"]), keys)
        found[key] = found.get(key, 0) | 1 << int(row["snapshot"])
    return CensusHistory(found, True)


def new_values_at(census: CensusHistory, ordinal: int) -> dict[str, list[str]]:
    """Per census table, the values first held at ``ordinal`` (none at the first snapshot)."""
    if ordinal == 0:
        return {}
    found = {}
    for table in CENSUS_COMPONENTS:
        firsts = [v for v, p in census.values(table).items() if lowest(p) == ordinal]
        if firsts:
            found[table] = sorted(firsts)
    return found


@dataclass(frozen=True)
class Instance:
    """One instance's reading of the store: its cut, the ordinal of the cut, the releases."""

    cut: int
    last: int
    releases: tuple[int, ...]


def _declared_rows(instance: int) -> list[dict[str, Any]]:
    rows = []
    for row in DECLARED_INSTRUMENT_EVENTS:
        rows.append(
            {
                **_empty(instance, "declared", row.event_id),
                **{k: v for k, v in asdict(row).items() if k not in ("event_id", "scope")},
                "scope": list(row.scope),
            }
        )
    return rows


def _empty(instance: int, kind: str, event_id: str) -> dict[str, Any]:
    return {
        "instance": instance,
        "row_kind": kind,
        "event_id": event_id,
        "component": "",
        "when": "",
        "event": "",
        "evidence": "",
        "status": "measured" if kind == "measured" else "",
        "status_note": "",
        "scope": [],
        "first_release": None,
        "last_release": None,
        "first_is_input": kind == "measured",
        "last_is_input": False,
    }


def census_rows(instance: Instance, census: CensusHistory) -> list[dict[str, Any]]:
    """The measured rows of the census: each value's first and last release to the cut."""
    rows = []
    for table, component in CENSUS_COMPONENTS.items():
        for value, presence in sorted(census.values(table).items()):
            first = lowest(presence)
            assert first is not None
            row = _empty(instance.cut, "measured", f"census:{table}:{value}")
            row.update(
                component=component,
                event=f"{table} {value}",
                evidence="the photo companions' census",
                scope=[f"{table}:{value}"],
                first_release=instance.releases[first],
                last_release=instance.releases[presence.bit_length() - 1],
            )
            rows.append(row)
    return rows


def block_rows(instance: Instance, named: Sequence[Mapping[str, Any]], kind: str) -> list:
    """The measured rows of the blocks named on the instance's steps."""
    rows = []
    for block in named:
        step = f"{block['earlier']}-{block['later']}"
        row = _empty(instance.cut, "measured", f"{kind}:{step}:{block['assigner']}:{block['code']}")
        row.update(
            component="curation blocks",
            when=step,
            event=f"{kind} ({block['direction']}, {block['bits_saved']} bits)",
            evidence="the counts of the instance's steps (decision 11)",
            scope=[f"assigner:{block['assigner']}", f"code:{block['code']}"],
            first_release=int(block["later"]),
        )
        rows.append(row)
    return rows


def go_step_release(instance: Instance, ontology: OntologySteps, go_step: int) -> int | None:
    """The later end of the store step holding the GO step ``go_step -> go_step + 1``."""
    for release in instance.releases[1:]:
        if ontology.go_ordinal(release) >= go_step + 1:
            return release
    return None


def ontology_rows(
    instance: Instance, ontology: OntologySteps | None, mapping_bulk: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """The ontology's bulk events and the published mappings' bulk changes, per instance."""
    if ontology is None:
        return []
    found = [
        ("ontology content", "ontology_bulk", e)
        for e in ontology.manifest.get("bulk_events", {}).get(str(instance.cut), [])
    ] + [("mapping files", "mapping_bulk", e) for e in mapping_bulk]
    rows = []
    for component, kind, named in found:
        release = go_step_release(instance, ontology, int(named["step"]))
        row = _empty(instance.cut, "measured", f"{kind}:{named['step']}:{named['category']}")
        row.update(
            component=component,
            when=f"GO step {named['step']}",
            event=f"{named['category']} ({named['events']} of {named['step_events']})",
            evidence="the ontology history store",
            scope=[named["category"]],
            first_release=release,
        )
        rows.append(row)
    return rows


def mapping_bulk(ontology: OntologySteps | None, instance: Instance) -> list[dict[str, Any]]:
    """The published mappings' bulk changes named over the instance's GO steps."""
    if ontology is None:
        return []
    last_go = ontology.go_ordinal(instance.cut)
    return bulk_events(ontology.mapping_changes(), last_go - 1) if last_go else []


def instrument_rows(
    instance: Instance,
    census: CensusHistory,
    blocks: Mapping[str, Sequence[Mapping[str, Any]]],
    ontology: OntologySteps | None,
) -> list[dict[str, Any]]:
    """Every row of ``instrument_events.parquet`` for one instance."""
    rows = _declared_rows(instance.cut) + census_rows(instance, census)
    for kind, named in blocks.items():
        rows += block_rows(instance, named, kind)
    rows += ontology_rows(instance, ontology, mapping_bulk(ontology, instance))
    return rows


@dataclass(frozen=True)
class StateSources:
    """What the step states of one instance read, each part measured up to its cut."""

    census: CensusHistory
    blocks: Mapping[str, Sequence[Mapping[str, Any]]]
    ontology: OntologySteps | None
    mapping_bulk: Sequence[Mapping[str, Any]]


def _bulk_in(named: Sequence[Mapping[str, Any]], go: tuple[int, int]) -> list[str]:
    return sorted({n["category"] for n in named if go[0] <= int(n["step"]) < go[1]})


def step_state(
    store: Store, instance: Instance, ordinal: int, sources: StateSources
) -> dict[str, Any]:
    """The instrument state of the step ``ordinal -> ordinal + 1`` of one instance."""
    s0, s1 = store.snapshots[ordinal], store.snapshots[ordinal + 1]
    new = new_values_at(sources.census, ordinal + 1)
    named = sorted(
        f"{kind}:{b['assigner']}|{b['code']}"
        for kind, blocks in sources.blocks.items()
        for b in blocks
        if (int(b["earlier"]), int(b["later"])) == (s0.release, s1.release)
    )
    ontology_bulk: list[str] = []
    mappings: list[str] = []
    gap = False
    if sources.ontology is not None:
        go = (sources.ontology.go_ordinal(s0.release), sources.ontology.go_ordinal(s1.release))
        bulk = sources.ontology.manifest.get("bulk_events", {}).get(str(instance.cut), [])
        ontology_bulk = _bulk_in(bulk, go)
        mappings = _bulk_in(sources.mapping_bulk, go)
        gap = sources.ontology.step(s0.release, s1.release).archive_gap
    kinds = {f"new_{table}" for table in new}
    kinds |= {name.split(":", 1)[0] for name in named}
    kinds |= {"ontology_bulk"} if ontology_bulk else set()
    kinds |= {"mapping_bulk"} if mappings else set()
    kinds |= {"archive_gap"} if gap else set()
    return {
        "instance": instance.cut,
        "earlier": s0.release,
        "later": s1.release,
        "active_kinds": sorted(kinds),
        "new_values": sorted(f"{t}:{v}" for t, values in new.items() for v in values),
        "ontology_bulk": ontology_bulk,
        "mapping_bulk": mappings,
        "named_blocks": named,
        "format_era": "|".join(sources.census.at("columns", ordinal + 1)),
        "uniprot_gap_days_t0": s0.uniprot_gap_days,
        "uniprot_gap_days_t1": s1.uniprot_gap_days,
        "go_gap_days_t0": s0.go_gap_days,
        "go_gap_days_t1": s1.go_gap_days,
        "horizon_days": (s1.goa_date - s0.goa_date).days,
    }


def step_states(store: Store, instance: Instance, sources: StateSources) -> list[dict[str, Any]]:
    """Every atomic step's instrument state, up to the instance's cut."""
    return [step_state(store, instance, o, sources) for o in range(instance.last)]


__all__ = [
    "CENSUS_COMPONENTS",
    "CENSUS_TABLES_READ",
    "CensusHistory",
    "Instance",
    "StateSources",
    "block_rows",
    "census_history",
    "census_rows",
    "go_step_release",
    "instrument_rows",
    "lowest",
    "mapping_bulk",
    "new_values_at",
    "ontology_rows",
    "step_state",
    "step_states",
]
