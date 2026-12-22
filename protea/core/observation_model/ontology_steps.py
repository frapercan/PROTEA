"""What the attribution reads of the ontology history store, per snapshot step.

The ontology history store (:mod:`protea.core.ontology_history`) holds the events of every
GO step on its own axis, the GO release. A snapshot step ``(s, s')`` reads the GO steps
inside ``(go(s), go(s')]`` and nothing after ``go(s')`` (invariant 46):

- **annotation-rule events** (rule 7 of 6.2, the critique's issue 3): a term entering
  ``gocheck_do_not_annotate`` or ``gocheck_do_not_manually_annotate`` (the latter only for
  the non-electronic groups), a taxon constraint added, the term obsoleted or merged, each
  by the id the event names. The subsets, obsoletions and merges are read from the full
  go.obo (the ``go`` layer), which the annotation pipelines read; a taxon constraint from
  either layer, since go-plus carried the constraints before go.obo did (I06), and a
  constraint that moves from one layer to the other at a step is no new constraint. The
  store's own events already mask the plus layer's reader-specific kinds at the reader
  switch (taxon constraints are among the kinds both readers give alike);
- **the gain half of a migration**: a merge or a ``replaced_by`` whose successor the
  protein gains at the step while it loses a key on the term merged away or replaced, so
  the gain and the loss are one migration pair (:meth:`StepOntology.gain_events`). On the
  cut axis a migration's old and new ids name one term and make no gain, so the cut-axis
  pass never asks for it;
- **archive gaps**: a paired folder of the step without ``external2go`` (3.1), so the
  published lag is unknown there;
- **the published evidence** of an applied fact ``(item, GO id)`` that changed (3.3 rule 1):
  for a gain, the first GO release of the latest run of releases publishing it at or before
  ``go(s')`` (:meth:`OntologySteps.published_at`); for a loss, symmetric, the first release
  at or before ``go(s')`` from which it is no longer published
  (:meth:`OntologySteps.withdrawn_at`); none when no such release exists
  (``unpublished_at_step``, a censored lag; no later folder is read, the critique's issue 5).

The events are read once, filtered to the kinds these rules name. Standard library and
``pyarrow`` only.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

import pyarrow.parquet as pq

from protea.core.ontology_history.facts import Kind, Layer
from protea.core.ontology_history.read import Store, open_store, ordinal_of

#: The subsets whose new members GO's pipelines stop annotating (rule 7).
DO_NOT_ANNOTATE: Final[str] = "gocheck_do_not_annotate"
DO_NOT_MANUALLY_ANNOTATE: Final[str] = "gocheck_do_not_manually_annotate"
#: The events rule 7 reads, by the kind it records them as.
RULE_EVENTS: Final[dict[str, str]] = {
    "subset_added": "subset",
    "taxon_constraint_added": "taxon_constraint",
    "obsoleted": "obsoleted",
    "merged": "merged",
    "replaced_by_added": "replaced_by",
}
#: A taxon constraint taken away, read only to see a constraint move between the layers.
_TAXON_REMOVED: Final[str] = "taxon_constraint_removed"
#: The layer of the full go.obo: the annotation pipelines read it.
_GO_LAYER: Final[int] = int(Layer.GO)


@dataclass(frozen=True)
class RuleEvent:
    """One ontology event rule 7 may name."""

    event_id: int
    kind: str
    subject: str
    target: str
    to_ordinal: int


@dataclass
class StepOntology:
    """The rule events of the GO steps inside one snapshot step, indexed by term."""

    on_term: dict[str, list[RuleEvent]] = field(default_factory=lambda: defaultdict(list))
    successors: dict[str, list[RuleEvent]] = field(default_factory=lambda: defaultdict(list))
    archive_gap: bool = False
    go_later: int = 0

    def loss_events(self, terms: set[str], electronic: bool) -> tuple[tuple[int, ...], bool]:
        """The rule events on ``terms`` a loss in a group of this kind can be attributed to,
        and whether a taxon constraint among them needs a lineage the store does not hold."""
        found: set[int] = set()
        lineage = False
        for term in terms:
            for event in self.on_term.get(term, ()):
                if event.kind == "subset" and event.target not in (
                    DO_NOT_ANNOTATE,
                    DO_NOT_MANUALLY_ANNOTATE,
                ):
                    continue
                if event.target == DO_NOT_MANUALLY_ANNOTATE and electronic:
                    continue
                if event.kind == "replaced_by":
                    continue
                lineage = lineage or event.kind == "taxon_constraint"
                found.add(event.event_id)
        return tuple(sorted(found)), lineage

    def gain_events(self, terms: set[str], lost: set[str]) -> tuple[int, ...]:
        """The merges and replacements whose successor is one of ``terms`` and whose term
        merged away or replaced is one of ``lost``, the ids of the keys the protein lost at
        the step: the gain half of a migration pair, never a new key on a merge target."""
        return tuple(
            sorted(
                {e.event_id for t in terms for e in self.successors.get(t, ()) if e.subject in lost}
            )
        )


def _rule_events(store: Store) -> list[RuleEvent]:
    """The events rule 7 names: subsets, obsoletions, merges and replacements of the ``go``
    layer, and taxon constraints added in either layer but not moved between them."""
    table = pq.read_table(
        store.folder / "ontology_events.parquet",
        columns=["to_ordinal", "event_id", "event", "subject", "object", "layer"],
        filters=[("event", "in", sorted({*RULE_EVENTS, _TAXON_REMOVED}))],
    )
    rows = table.to_pylist()
    taken = {
        (row["to_ordinal"], row["subject"], row["object"], row["layer"])
        for row in rows
        if row["event"] == _TAXON_REMOVED
    }
    found = []
    for row in rows:
        if row["event"] == _TAXON_REMOVED:
            continue
        if row["event"] == "taxon_constraint_added":
            other = int(Layer.PLUS) if row["layer"] == _GO_LAYER else _GO_LAYER
            if (row["to_ordinal"], row["subject"], row["object"], other) in taken:
                continue
        elif row["layer"] != _GO_LAYER:
            continue
        found.append(
            RuleEvent(
                int(row["event_id"]),
                RULE_EVENTS[row["event"]],
                str(row["subject"]),
                str(row["object"]),
                int(row["to_ordinal"]),
            )
        )
    return found


def _published(store: Store) -> dict[tuple[str, str], int]:
    table = pq.read_table(
        store.folder / "mapping_facts.parquet",
        columns=["external_id", "go_id", "presence_low", "presence_high"],
    )
    found: dict[tuple[str, str], int] = {}
    for row in table.to_pylist():
        key = (str(row["external_id"]), str(row["go_id"]))
        found[key] = found.get(key, 0) | int(row["presence_low"]) | int(row["presence_high"]) << 64
    return found


class OntologySteps:
    """The ontology history store as the attribution reads it, each part read once."""

    def __init__(self, folder: Path, expected_sha256: str | None = None) -> None:
        self.store = open_store(folder, expected_sha256)
        self.events = _rule_events(self.store)
        releases = pq.read_table(
            self.store.folder / "ontology_releases.parquet",
            columns=["ordinal", "external2go_present"],
        )
        self.without_mappings = {
            int(row["ordinal"]) for row in releases.to_pylist() if not row["external2go_present"]
        }
        self.published = _published(self.store)

    @property
    def manifest(self) -> dict[str, Any]:
        return self.store.manifest

    @property
    def manifest_sha256(self) -> str:
        return self.store.folder.name

    def go_ordinal(self, release: int) -> int:
        """``go(s)``: the ordinal of the GO release the snapshot ``release`` reads."""
        return ordinal_of(self.store, release)

    def step(self, earlier: int, later: int) -> StepOntology:
        """The rule events and the archive gap of the snapshot step ``earlier -> later``."""
        g0, g1 = self.go_ordinal(earlier), self.go_ordinal(later)
        found = StepOntology(go_later=g1)
        for event in self.events:
            if not g0 < event.to_ordinal <= g1:
                continue
            found.on_term[event.subject].append(event)
            if event.kind in ("merged", "replaced_by"):
                for target in event.target.split("|"):
                    if target:
                        found.successors[target].append(event)
        found.archive_gap = any(o in self.without_mappings for o in range(g0, g1 + 1))
        return found

    def _held(self, item: str, go_id: str, upto: int) -> int:
        return self.published.get((item, go_id), 0) & ((1 << (upto + 1)) - 1)

    def published_at(self, item: str, go_id: str, upto: int) -> int | None:
        """The first GO release of the latest run of releases publishing ``item -> go_id``
        at or before ``upto`` (a fact published, withdrawn and published again is measured
        from its latest publication), or None when none at or before ``upto`` does."""
        held = self._held(item, go_id, upto)
        if not held:
            return None
        start = held.bit_length() - 1
        while start > 0 and held >> (start - 1) & 1:
            start -= 1
        return start

    def withdrawn_at(self, item: str, go_id: str, upto: int) -> int | None:
        """The first GO release at or before ``upto`` from which ``item -> go_id`` is no
        longer published: the release after the last one at or before ``upto`` that
        published it. None while ``upto`` still publishes it, or when none ever did."""
        held = self._held(item, go_id, upto)
        if not held:
            return None
        last = held.bit_length() - 1
        return None if last == upto else last + 1

    def mapping_changes(self) -> list[dict[str, int]]:
        """Per GO step (index ``g`` is ``g -> g + 1``), the published mapping facts added and
        removed per source file, as ``<source file>|added`` and ``<source file>|removed``."""
        table = pq.read_table(
            self.store.folder / "mapping_facts.parquet",
            columns=["source_file", "presence_low", "presence_high"],
        )
        releases = len(self.manifest["releases"])
        found: list[dict[str, int]] = [{} for _ in range(max(releases - 1, 0))]
        for row in table.to_pylist():
            words = int(row["presence_low"]) | int(row["presence_high"]) << 64
            for step, counts in enumerate(found):
                was, now = words >> step & 1, words >> (step + 1) & 1
                if was != now:
                    name = f"{row['source_file']}|{'added' if now else 'removed'}"
                    counts[name] = counts.get(name, 0) + 1
        return found

    def first_with_fact(self, kind: int | Kind) -> int | None:
        """The first GO release whose ``go`` layer holds a fact of ``kind``."""
        table = pq.read_table(
            self.store.folder / "ontology_facts.parquet",
            columns=["presence_low", "presence_high"],
            filters=[("kind", "=", int(kind)), ("layer", "=", _GO_LAYER)],
        )
        words = 0
        for row in table.to_pylist():
            words |= int(row["presence_low"]) | int(row["presence_high"]) << 64
        return (words & -words).bit_length() - 1 if words else None


__all__ = [
    "DO_NOT_ANNOTATE",
    "DO_NOT_MANUALLY_ANNOTATE",
    "RULE_EVENTS",
    "OntologySteps",
    "RuleEvent",
    "StepOntology",
]
