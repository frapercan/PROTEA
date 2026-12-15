"""The ontology history of a mark, accumulated one release at a time.

:class:`History` takes the paired releases in axis order, one :class:`ReleaseRead` at a
time, and keeps:

* every distinct fact with its presence bits (the union over the releases read so far,
  with every string held once), never the releases' fact sets beyond the last one;
* the events of each step, derived from the last release's facts and the new one's only
  (invariant 32), with their ids given in step order;
* the release rows, the truth checks with their continuity, the mapping facts and files,
  the GO_REF facts, the dating records and the two go-plus readers' disagreements.

Memory is bounded by the distinct facts of the whole history (about 0.7-1.5 M by the
addendum's estimate, 2.8) and two releases' sets, not by the 106 releases: a release's own
facts are dropped once the next one has been differenced against them.

Standard library only.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from typing import Any

from protea.core._end_ontology import EndOntology
from protea.core.ontology_history.events import (
    FACT_LEVEL,
    Event,
    TermState,
    plus_comparison,
    step_events,
    term_state,
)
from protea.core.ontology_history.facts import Fact, Layer, kind_name
from protea.core.ontology_history.release import ReleaseRead
from protea.core.ontology_history.tables import TRUTH_COUNTS
from protea.core.ontology_history.truth import continuity
from protea.core.row_alignment import lookup_by


@dataclass
class _Last:
    """The release last read: its facts, per-layer term states, truth view and plus source."""

    ordinal: int
    facts: set[Fact]
    states: dict[int, TermState]
    view: EndOntology
    plus_source: str


@dataclass
class History:
    """Everything a store holds, accumulated in axis order."""

    strings: dict[str, str] = field(default_factory=dict)
    facts: dict[Fact, int] = field(default_factory=dict)
    mapping_facts: dict[tuple[str, str, str], int] = field(default_factory=dict)
    go_refs: dict[tuple[str, str, str, bool], int] = field(default_factory=dict)
    file_first_seen: dict[str, int] = field(default_factory=dict)
    file_names: list[set[str] | None] = field(default_factory=list)
    release_rows: list[dict[str, Any]] = field(default_factory=list)
    truth_rows: list[dict[str, Any]] = field(default_factory=list)
    mapping_file_rows: list[dict[str, Any]] = field(default_factory=list)
    events: list[tuple[int, int, Event]] = field(default_factory=list)
    steps: list[dict[str, Any]] = field(default_factory=list)
    release_records: list[dict[str, Any]] = field(default_factory=list)
    dating: list[dict[str, Any]] = field(default_factory=list)
    sources: list[dict[str, Any]] = field(default_factory=list)
    disagreements: list[dict[str, Any]] = field(default_factory=list)
    last: _Last | None = None

    def _intern(self, fact: Fact) -> Fact:
        strings = self.strings
        return Fact(
            fact.kind,
            strings.setdefault(fact.subject, fact.subject),
            strings.setdefault(fact.predicate, fact.predicate),
            strings.setdefault(fact.object, fact.object),
            fact.layer,
        )

    def add(self, read: ReleaseRead) -> None:
        """Take one release, the next on the axis."""
        ordinal = read.release.ordinal
        if ordinal != len(self.release_rows):
            raise ValueError(f"release {ordinal} read out of axis order")
        bit = 1 << ordinal
        facts = {self._intern(fact) for fact in read.facts}
        for fact in facts:
            self.facts[fact] = self.facts.get(fact, 0) | bit
        states = {layer: term_state(facts, layer) for layer in (int(Layer.GO), int(Layer.PLUS))}
        self._mappings(read, ordinal)
        self._release(read, facts)
        self._truth(read)
        if self.last is not None:
            self._step(read, facts, states)
        self.last = _Last(ordinal, facts, states, read.truth.view, read.plus_source)

    def _mappings(self, read: ReleaseRead, ordinal: int) -> None:
        bit = 1 << ordinal
        for reference in read.go_refs or ():
            self.go_refs[reference] = self.go_refs.get(reference, 0) | bit
        names = None if read.mappings is None else {m.name for m in read.mappings}
        self.file_names.append(names)
        held = {m.name: m for m in read.mappings or ()}
        for name in sorted(held):
            self.file_first_seen.setdefault(name, ordinal)
            for fact in held[name].facts:
                self.mapping_facts[fact] = self.mapping_facts.get(fact, 0) | bit
        for name in sorted(n for n, first in self.file_first_seen.items() if first <= ordinal):
            mapping = held.get(name)
            self.mapping_file_rows.append(
                {
                    "ordinal": ordinal,
                    "folder": read.release.folder,
                    "folder_present": names is not None,
                    "file": name,
                    "present": mapping is not None,
                    "bytes": mapping.size if mapping else 0,
                    "sha256": mapping.sha256 if mapping else "",
                    "version_lines": "\n".join(mapping.version_lines) if mapping else "",
                    "facts": len(mapping.facts) if mapping else 0,
                    "unreadable_lines": mapping.unreadable_lines if mapping else 0,
                }
            )

    def _release(self, read: ReleaseRead, facts: set[Fact]) -> None:
        release, files = read.release, read.files
        by_source = lookup_by(read.sources, lambda source: source["kind"], context="sources")

        def sha(kind: str) -> str:
            return str(by_source.get(kind, {}).get("sha256", ""))

        self.release_rows.append(
            {
                "ordinal": release.ordinal,
                "folder": release.folder,
                "snapshots": [s.release for s in release.snapshots],
                "go_obo_bytes": int(by_source["go_obo"]["bytes"]),
                "go_obo_sha256": sha("go_obo"),
                "data_version": read.header["data_version"],
                "date_header": read.header["date"],
                "format_version": read.header["format_version"],
                "go_basic_sha256": sha("go_basic"),
                "go_basic_data_version": read.header["go_basic_data_version"],
                "go_plus_file": read.plus_source,
                "go_plus_sha256": sha(f"go_plus_{read.plus_source}"),
                "go_plus_json_sha256": sha("go_plus_json"),
                "external2go_present": files.external2go.is_dir(),
                "go_references_sha256": sha("go_references"),
                "latest_datum_date": max(d.latest_datum_date for d in read.dating),
            }
        )
        counts: dict[str, Counter[str]] = {"go": Counter(), "plus": Counter()}
        for fact in facts:
            counts[Layer(fact.layer).name.lower()][kind_name(fact.kind)] += 1
        self.release_records.append(
            {
                "ordinal": release.ordinal,
                "folder": release.folder.isoformat(),
                "snapshots": [s.release for s in release.snapshots],
                "plus_source": read.plus_source,
                **self._plus_dates(read),
                "counts": {layer: dict(sorted(c.items())) for layer, c in counts.items()},
            }
        )
        self.dating.extend(d.record() for d in read.dating)
        self.sources.extend(read.sources)
        if read.reader_disagreements:
            self.disagreements.append(
                {"folder": release.folder.isoformat(), "kinds": read.reader_disagreements}
            )

    def _plus_dates(self, read: ReleaseRead) -> dict[str, Any]:
        """The go-plus files' own dates, and whether the plus source is stale.

        Stale: its own date is before the previous paired release's folder, so the file was
        not regenerated for its folder (go-plus.obo of 2017-04-01 .. 2018-02-01 says
        2017-03-31). Recorded, never refused: where the plus layer is read from is the
        addendum's choice (2.2).
        """
        dates = read.plus_file_dates
        source = dates.get(read.plus_source)
        previous = self.release_records[-1]["folder"] if self.release_records else ""
        stale = source is not None and bool(previous) and source < date.fromisoformat(previous)
        return {
            "plus_file_dates": {k: v.isoformat() if v else "" for k, v in sorted(dates.items())},
            "plus_source_lag_days": (read.release.folder - source).days if source else None,
            "plus_source_stale": stale,
        }

    def _truth(self, read: ReleaseRead) -> None:
        found = continuity(self.last.view if self.last else None, read.truth.view)
        row: dict[str, Any] = {name: 0 for name in TRUTH_COUNTS}
        row.update({"ordinal": read.release.ordinal, "folder": read.release.folder})
        row.update(read.truth.record)
        row.update({f"continuity_{name}": value for name, value in found.items()})
        self.truth_rows.append(row)

    def _step(self, read: ReleaseRead, facts: set[Fact], states: dict[int, TermState]) -> None:
        last = self.last
        assert last is not None
        comparison, plus_kinds = plus_comparison(last.plus_source, read.plus_source)
        found = step_events(last.facts, facts, (last.states, states), plus_kinds)
        ordinal = read.release.ordinal
        self.events.extend((last.ordinal, ordinal, event) for event in found.events)
        fact_counts: Counter[str] = Counter()
        kind_counts: Counter[str] = Counter()
        term_counts: Counter[str] = Counter()
        for event in found.events:
            if event.level == FACT_LEVEL:
                fact_counts[event.event] += 1
                kind_counts[kind_name(event.fact_kind)] += 1
            else:
                term_counts[event.event] += 1
        self.steps.append(
            {
                "from": last.ordinal,
                "to": ordinal,
                "fact_events": dict(sorted(fact_counts.items())),
                "fact_events_by_kind": dict(sorted(kind_counts.items())),
                "term_events": dict(sorted(term_counts.items())),
                "plus_comparison": comparison,
                "masked_plus_differences": found.masked_plus_differences,
            }
        )


__all__ = ["History"]
