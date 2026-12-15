"""An obo file read into facts, every stanza and every tag, text made canonical.

:func:`read_obo` reads a whole release file (``go.obo``, ``go-basic.obo`` or
``go-plus.obo``) one line at a time and returns its facts as a set (addendum 2.3): one
``term`` fact per ``[Term]`` stanza, one fact per tag line, a ``logical_definition`` per
term for its ``intersection_of`` lines taken together, a ``union_of`` per term likewise,
and the header's lines as ``header`` facts (``subsetdef`` lines as ``subsetdef`` facts).
Nothing is dropped: a tag no rule names becomes an ``other_tag`` fact.

Taxon constraints keep one kind whatever the file writes: ``relationship: only_in_taxon``,
``relationship: never_in_taxon`` and ``property_value: RO:0002161`` are each a
``taxon_constraint`` with ``only_in`` or ``never_in`` as its predicate.

``created_by`` and ``creation_date`` are ``provenance`` facts: provenance only, never read by
a computation (invariant 42 of the addendum).

Standard library only.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

from protea.core.ontology_history.canonical import (
    canonical_obo,
    first_word,
    plain_value,
    split_value,
)
from protea.core.ontology_history.facts import TAXON_RELATIONS, Fact, Kind

#: The header tags whose values a release's dating reads (addendum 2.7).
DATING_HEADER_TAGS: Final[frozenset[str]] = frozenset({"data-version", "date", "import", "remark"})
_SIMPLE_TERM_TAGS: Final[dict[str, Kind]] = {
    "namespace": Kind.NAMESPACE,
    "replaced_by": Kind.REPLACED_BY,
    "consider": Kind.CONSIDER,
    "disjoint_from": Kind.DISJOINT_FROM,
    "subset": Kind.SUBSET,
}


@dataclass
class OboRead:
    """What one obo file says: its facts and its header as written."""

    facts: set[Fact] = field(default_factory=set)
    header: list[tuple[str, str]] = field(default_factory=list)

    def header_values(self, tag: str) -> list[str]:
        return [value for key, value in self.header if key == tag]


class _Stanza:
    """The stanza being read: its type, its id and the lines gathered for it."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.identifier = ""
        self.intersection: list[str] = []
        self.union: list[str] = []


class _Reader:
    def __init__(self, layer: int) -> None:
        self.layer = layer
        self.read = OboRead()
        self.stanza: _Stanza | None = None

    def add(self, kind: Kind, subject: str, predicate: str = "", obj: str = "") -> None:
        self.read.facts.add(Fact(int(kind), subject, predicate, obj, self.layer))

    def close(self) -> None:
        stanza = self.stanza
        if stanza is None or not stanza.identifier:
            return
        if stanza.intersection:
            joined = "|".join(sorted(set(stanza.intersection)))
            self.add(Kind.LOGICAL_DEFINITION, stanza.identifier, "", joined)
        if stanza.union:
            self.add(Kind.UNION_OF, stanza.identifier, "", "|".join(sorted(set(stanza.union))))

    def header_line(self, tag: str, value: str) -> None:
        if tag == "subsetdef":
            parsed = split_value(value)
            name = parsed.words.split(" ", 1)[0] if parsed.words else ""
            self.add(Kind.SUBSETDEF, name, "", parsed.quoted or "")
        else:
            self.add(Kind.HEADER, "", tag, plain_value(value))
        self.read.header.append((tag, value.strip()))

    def stanza_line(self, tag: str, value: str) -> None:
        stanza = self.stanza
        assert stanza is not None
        if tag == "id":
            stanza.identifier = first_word(value)
            if stanza.kind == "Term":
                self.add(Kind.TERM, stanza.identifier)
            elif stanza.kind == "Typedef":
                self.add(Kind.TYPEDEF, stanza.identifier)
            return
        if not stanza.identifier:
            return
        if stanza.kind == "Term":
            self.term_line(stanza, tag, value)
        elif stanza.kind == "Typedef":
            parsed = split_value(value)
            text = parsed.quoted if parsed.quoted is not None else plain_value(value)
            self.add(Kind.TYPEDEF_PROPERTY, stanza.identifier, tag, text)
        else:
            self.add(Kind.OTHER_TAG, stanza.identifier, f"{stanza.kind}:{tag}", plain_value(value))

    def term_line(self, stanza: _Stanza, tag: str, value: str) -> None:
        term = stanza.identifier
        simple = _SIMPLE_TERM_TAGS.get(tag)
        if simple is not None:
            self.add(simple, term, "", first_word(value))
        elif tag == "name":
            self.add(Kind.NAME, term, "", plain_value(value))
        elif tag == "comment":
            self.add(Kind.COMMENT, term, "", plain_value(value))
        elif tag == "def":
            parsed = split_value(value)
            self.add(Kind.DEFINITION, term, "", parsed.quoted or "")
            for reference in parsed.references:
                self.add(Kind.DEFINITION_REFERENCE, term, "", reference)
        elif tag == "is_obsolete":
            if first_word(value) == "true":
                self.add(Kind.OBSOLETE, term)
        elif tag == "alt_id":
            self.add(Kind.ALT_ID, first_word(value), "", term)
        else:
            self.relation_line(stanza, tag, value)

    def relation_line(self, stanza: _Stanza, tag: str, value: str) -> None:
        term = stanza.identifier
        words = split_value(value).words.split(" ")
        if tag == "is_a":
            self.add(Kind.EDGE, term, "is_a", words[0])
        elif tag == "relationship" and len(words) >= 2:
            taxon = TAXON_RELATIONS.get(words[0])
            if taxon is not None:
                self.add(Kind.TAXON_CONSTRAINT, term, taxon, words[1])
            else:
                self.add(Kind.EDGE, term, words[0], words[1])
        elif tag == "intersection_of":
            stanza.intersection.append(" ".join(words[:2]))
        elif tag == "union_of":
            stanza.union.append(words[0])
        else:
            self.other_line(term, tag, value)

    def other_line(self, term: str, tag: str, value: str) -> None:
        if tag == "synonym":
            parsed = split_value(value)
            self.add(Kind.SYNONYM, term, parsed.words, parsed.quoted or "")
        elif tag == "xref":
            # The id only: the obo-graph JSON writes no xref description, so one canonical
            # form per kind is the id (the critique, issue 7).
            self.add(Kind.XREF, term, "", first_word(value))
        elif tag in ("created_by", "creation_date"):
            self.add(Kind.PROVENANCE, term, tag, plain_value(value))
        elif tag == "property_value":
            parsed = split_value(value)
            words = parsed.words.split(" ", 1)
            taxon = TAXON_RELATIONS.get(words[0])
            if taxon == "never_in" and len(words) == 2:
                self.add(Kind.TAXON_CONSTRAINT, term, taxon, words[1].split(" ", 1)[0])
            else:
                rest = words[1] if len(words) == 2 else ""
                text = parsed.quoted if parsed.quoted is not None else rest
                self.add(Kind.PROPERTY_VALUE, term, words[0], canonical_obo(text))
        else:
            self.add(Kind.OTHER_TAG, term, tag, plain_value(value))

    def line(self, raw: str) -> None:
        line = raw.strip()
        if not line or line.startswith("!"):
            return
        if line.startswith("[") and line.endswith("]"):
            self.close()
            self.stanza = _Stanza(line[1:-1])
            return
        tag, separator, value = line.partition(":")
        if not separator:
            return
        if self.stanza is None:
            self.header_line(tag.strip(), value)
        else:
            self.stanza_line(tag.strip(), value)


def obo_facts(lines: Iterable[str], layer: int) -> OboRead:
    """The facts and header of an obo file's lines, under ``layer``."""
    reader = _Reader(layer)
    for raw in lines:
        reader.line(raw)
    reader.close()
    return reader.read


def read_obo(path: Path, layer: int) -> OboRead:
    """The facts and header of an obo file on disk, under ``layer``."""
    with open(path, encoding="utf-8", errors="replace") as handle:
        return obo_facts(handle, layer)


__all__ = ["DATING_HEADER_TAGS", "OboRead", "obo_facts", "read_obo"]
