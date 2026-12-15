"""The facts of a GO release: their kinds, their layers and their key.

A fact's key is ``(kind, subject, predicate, object, layer)``, exact, with no hashing
(addendum 2.3). The kinds are numbered once and never renumbered: the number is what
``ontology_facts.parquet`` stores. ``predicate`` and ``object`` are empty strings where a
kind has none, so every key compares and sorts as five values.

**Two layers.** Layer ``go`` holds the facts of the release's full ``go.obo``; layer
``plus`` holds every fact of its go-plus file (obo up to 2018-02-01, obo-graph JSON after),
of every kind its reader gives, that ``go.obo`` does not state, so the two layers never
repeat a fact. Only the kinds both go-plus readers produce alike (:data:`PLUS_KINDS`) are
compared across a change of reader: a kind only one reader produces would make the reader
switch read as ontology edits (the critique, issue 7), so at such a step its differences
are counted as masked, never read as events, and the manifest lists the kinds masked there.

**Kept, never computed on.** The release header and provenance (``created_by``,
``creation_date``) are facts and their changes are events, but no computation reads them
(:data:`RECORD_ONLY_KINDS`, invariant 42): they enter neither the bulk-event categories
nor the text-burst denominators.

**Relations in their own form.** An edge keeps the relation as the file writes it
(``is_a``, ``part_of``, ``regulates``, ``occurs_in``, a go-plus relation into another
ontology), and the relations' own semantics are facts too: every ``[Typedef]`` tag is a
``typedef_property`` (``is_transitive``, ``transitive_over``, ``holds_over_chain``,
``inverse_of``, ``domain``, ``range``, ``is_metadata_tag`` and the rest).

Standard library only.
"""

from __future__ import annotations

from enum import IntEnum
from typing import Final, NamedTuple


class Kind(IntEnum):
    """The kind of a fact, as ``ontology_facts.parquet`` stores it (never renumbered)."""

    HEADER = 0
    TERM = 1
    NAMESPACE = 2
    NAME = 3
    DEFINITION = 4
    DEFINITION_REFERENCE = 5
    OBSOLETE = 6
    ALT_ID = 7
    REPLACED_BY = 8
    CONSIDER = 9
    EDGE = 10
    LOGICAL_DEFINITION = 11
    UNION_OF = 12
    DISJOINT_FROM = 13
    SUBSET = 14
    TAXON_CONSTRAINT = 15
    SYNONYM = 16
    XREF = 17
    COMMENT = 18
    PROVENANCE = 19
    TYPEDEF = 20
    SUBSETDEF = 21
    TYPEDEF_PROPERTY = 22
    PROPERTY_VALUE = 23
    OTHER_TAG = 24


class Layer(IntEnum):
    """Which file a fact was read from: the full ``go.obo`` or the go-plus file."""

    GO = 0
    PLUS = 1


class Fact(NamedTuple):
    """One fact of one release."""

    kind: int
    subject: str
    predicate: str
    object: str
    layer: int


#: The text kinds whose bursts are tested per GO step (addendum 2.5).
TEXT_KINDS: Final[frozenset[Kind]] = frozenset(
    {Kind.NAME, Kind.DEFINITION, Kind.SYNONYM, Kind.XREF, Kind.COMMENT}
)

#: The kinds both go-plus readers produce alike, the plus layer's kinds compared across a
#: change of reader. The header, provenance, free tags and the relations' own facts are
#: reader-specific: the obo-graph JSON writes the header as graph metadata, provenance
#: under other annotation properties, and no free tag.
PLUS_KINDS: Final[frozenset[Kind]] = frozenset(
    {
        Kind.TERM,
        Kind.NAMESPACE,
        Kind.NAME,
        Kind.DEFINITION,
        Kind.DEFINITION_REFERENCE,
        Kind.OBSOLETE,
        Kind.ALT_ID,
        Kind.REPLACED_BY,
        Kind.CONSIDER,
        Kind.EDGE,
        Kind.LOGICAL_DEFINITION,
        Kind.SUBSET,
        Kind.TAXON_CONSTRAINT,
        Kind.SYNONYM,
        Kind.XREF,
        Kind.COMMENT,
    }
)

#: The kinds kept in the store and its events that no computation reads (invariant 42).
RECORD_ONLY_KINDS: Final[frozenset[Kind]] = frozenset({Kind.HEADER, Kind.PROVENANCE})

#: The relations whose edges are taxon constraints, by the name a file writes them with.
TAXON_RELATIONS: Final[dict[str, str]] = {
    "only_in_taxon": "only_in",
    "RO:0002160": "only_in",
    "never_in_taxon": "never_in",
    "RO:0002161": "never_in",
}


def kind_name(kind: int) -> str:
    """The lower-case name of a kind, as events and manifests write it."""
    return Kind(kind).name.lower()


__all__ = [
    "PLUS_KINDS",
    "RECORD_ONLY_KINDS",
    "TAXON_RELATIONS",
    "TEXT_KINDS",
    "Fact",
    "Kind",
    "Layer",
    "kind_name",
]
