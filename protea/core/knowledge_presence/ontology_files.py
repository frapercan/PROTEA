"""A GO release read from its obo file, the way the platform reads a loaded snapshot.

The store pairs every snapshot with a GO release (decision 8): the six photos keep their
pinned ontologies, every other snapshot takes the latest monthly release at or before its
GOA date. Only the photos' ontologies are loaded into the platform; the others exist as
obo files with their sha256 in the store's manifest, read here, on the cluster, for the
per-snapshot naming report and for own-axis reads.

:func:`end_ontology` builds the same :class:`protea.core._end_ontology.EndOntology`
:func:`protea.core._own_graph_frame_data.load_end_ontology` builds from the store: the
live terms with their aspect, the ``is_a`` and ``part_of`` edges between two live terms of
one aspect, and the two renamings, ``alt_id`` and ``replaced_by`` (``consider`` is never
followed). :func:`data_version` reads the release date the header declares, in both forms
GO has written it: ``releases/<date>`` and, before the release of 2014-03-01, the bare
date.

Standard library only.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable
from datetime import date
from pathlib import Path

from protea.core._end_ontology import EndOntology

#: The aspect of each GO namespace, as ``go_term.aspect`` stores it.
ASPECTS: dict[str, str] = {
    "biological_process": "P",
    "molecular_function": "F",
    "cellular_component": "C",
}

_DATA_VERSION = re.compile(r"^data-version:\s*(?:releases/)?(\d{4}-\d{2}-\d{2})\s*$")


class OboRefused(ValueError):
    """An obo file the store cannot pair with a snapshot."""


def data_version(lines: Iterable[str]) -> date:
    """The release date an obo header declares; a header that declares none is refused."""
    for raw in lines:
        line = raw.strip()
        if line.startswith("["):
            break
        found = _DATA_VERSION.match(line)
        if found:
            return date.fromisoformat(found.group(1))
    raise OboRefused("the obo header declares no data-version date")


def read_data_version(path: Path) -> date:
    with open(path, encoding="utf-8") as handle:
        return data_version(handle)


class _Terms:
    """The running state of one parse: the stanza being read and what was found."""

    def __init__(self) -> None:
        self.aspect: dict[str, str] = {}
        self.obsolete: set[str] = set()
        self.edges: list[tuple[str, str]] = []
        self.alt_ids: dict[str, str] = {}
        self.replaced_by: dict[str, str] = {}
        self.current: str | None = None

    def line(self, key: str, value: str) -> None:
        if key == "id":
            self.current = value
            return
        term = self.current
        if term is None:
            return
        if key == "namespace" and value in ASPECTS:
            self.aspect[term] = ASPECTS[value]
        elif key == "is_obsolete" and value == "true":
            self.obsolete.add(term)
        elif key == "is_a":
            self.edges.append((term, value.split()[0]))
        elif key == "relationship" and value.split()[0] == "part_of":
            self.edges.append((term, value.split()[1]))
        elif key == "alt_id":
            self.alt_ids[value.split()[0]] = term
        elif key == "replaced_by":
            self.replaced_by[term] = value.split()[0]


def _stanzas(lines: Iterable[str], terms: _Terms) -> None:
    in_term = False
    for raw in lines:
        line = raw.strip()
        if line.startswith("[") and line.endswith("]"):
            in_term = line == "[Term]"
            terms.current = None
            continue
        if not in_term or ":" not in line:
            continue
        key, _, value = line.partition(":")
        value = value.split("!", 1)[0].strip()
        terms.line(key.strip(), value)


def end_ontology(lines: Iterable[str]) -> EndOntology:
    """An obo file's terms as an :class:`EndOntology`."""
    terms = _Terms()
    _stanzas(lines, terms)
    live = {go_id: aspect for go_id, aspect in terms.aspect.items() if go_id not in terms.obsolete}
    if not live:
        raise OboRefused("the obo file holds no live term")
    parents: dict[str, set[str]] = defaultdict(set)
    for child, parent in terms.edges:
        if live.get(child) is not None and live.get(child) == live.get(parent):
            parents[child].add(parent)
    return EndOntology(
        live=dict(sorted(live.items())),
        parents={child: frozenset(found) for child, found in sorted(parents.items())},
        alt_ids=dict(sorted(terms.alt_ids.items())),
        replaced_by=dict(sorted(terms.replaced_by.items())),
    )


def read_end_ontology(path: Path) -> EndOntology:
    with open(path, encoding="utf-8") as handle:
        return end_ontology(handle)


__all__ = [
    "ASPECTS",
    "OboRefused",
    "data_version",
    "end_ontology",
    "read_data_version",
    "read_end_ontology",
]
