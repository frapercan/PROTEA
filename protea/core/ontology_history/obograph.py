"""A go-plus obo-graph JSON file read into the same facts the obo reader gives.

From the folder of 2017-02-01 GO publishes ``extensions/go-plus.json``, and from 2018-03-06
it publishes no ``go-plus.obo``: the plus layer is read from the JSON from then on, a
declared seam (addendum 2.2, 6.3). The reader writes every fact in the obo reader's
canonical form, kind by kind, so that a release read both ways (the 13 folders that hold
both files) gives the same facts where the two serializations say the same thing:

* ids: an OBO PURL ``http://purl.obolibrary.org/obo/GO_0000001`` is written ``GO:0000001``;
  any other IRI is kept as written;
* relations: a property's ``oboInOwl#shorthand`` (``part_of``, ``regulates``) is the name
  the obo file writes; a property without one keeps its id (``RO:0002211``);
* ``RO:0002160`` and ``RO:0002161`` (only and never in taxon) are taxon constraints, as in
  the obo reader;
* synonyms: the scope (``hasExactSynonym`` is ``EXACT``) and, when written, the synonym
  type's local name, as the obo line writes them;
* subsets: the local name after ``#``.

Only the kinds of :data:`protea.core.ontology_history.facts.PLUS_KINDS` are produced; the
graph metadata is returned apart, for the file's dating (invariant 31).

Standard library only.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from protea.core.ontology_history.canonical import canonical_text
from protea.core.ontology_history.facts import TAXON_RELATIONS, Fact, Kind

_PURL: Final[str] = "http://purl.obolibrary.org/obo/"
_OBO_IN_OWL: Final[str] = "http://www.geneontology.org/formats/oboInOwl#"
_SCOPES: Final[dict[str, str]] = {
    "hasExactSynonym": "EXACT",
    "hasBroadSynonym": "BROAD",
    "hasNarrowSynonym": "NARROW",
    "hasRelatedSynonym": "RELATED",
}
#: Annotation properties that name one fact kind each, by their full IRI.
_PROPERTY_KINDS: Final[dict[str, Kind]] = {
    _OBO_IN_OWL + "hasOBONamespace": Kind.NAMESPACE,
    _OBO_IN_OWL + "consider": Kind.CONSIDER,
    _PURL + "IAO_0100001": Kind.REPLACED_BY,
}


def curie(iri: str) -> str:
    """An OBO PURL as a compact id (``GO:0000001``); any other IRI as written."""
    if iri.startswith(_PURL):
        local = iri[len(_PURL) :]
        prefix, separator, rest = local.partition("_")
        if separator and "/" not in local and "#" not in local:
            return f"{prefix}:{rest}"
    return iri


def _local_name(iri: str) -> str:
    for separator in ("#", "/"):
        if separator in iri:
            return iri.rsplit(separator, 1)[1]
    return iri


@dataclass
class GraphRead:
    """What one obo-graph JSON file says: its facts and each graph's metadata."""

    facts: set[Fact] = field(default_factory=set)
    metadata: list[dict[str, Any]] = field(default_factory=list)


def _graphs(document: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    for graph in document.get("graphs", []):
        if isinstance(graph, Mapping):
            yield graph


def _relation_names(document: Mapping[str, Any]) -> dict[str, str]:
    """Each property's name as the obo file writes it: its shorthand, else its id."""
    names: dict[str, str] = {}
    for graph in _graphs(document):
        for node in graph.get("nodes", []):
            if node.get("type") != "PROPERTY":
                continue
            for value in (node.get("meta") or {}).get("basicPropertyValues", []):
                if value.get("pred") == _OBO_IN_OWL + "shorthand":
                    names[str(node["id"])] = str(value.get("val", ""))
    return names


class _Reader:
    def __init__(self, layer: int, relations: Mapping[str, str]) -> None:
        self.layer = layer
        self.relations = relations
        self.read = GraphRead()

    def add(self, kind: Kind, subject: str, predicate: str = "", obj: str = "") -> None:
        self.read.facts.add(Fact(int(kind), subject, predicate, obj, self.layer))

    def relation(self, iri: str) -> str:
        if iri == "is_a":
            return iri
        return self.relations.get(iri) or curie(iri)

    def node(self, node: Mapping[str, Any]) -> None:
        if node.get("type") != "CLASS" or "id" not in node:
            return
        term = curie(str(node["id"]))
        self.add(Kind.TERM, term)
        if node.get("lbl") is not None:
            self.add(Kind.NAME, term, "", canonical_text(str(node["lbl"])))
        meta = node.get("meta") or {}
        if meta.get("deprecated"):
            self.add(Kind.OBSOLETE, term)
        definition = meta.get("definition")
        if definition:
            self.add(Kind.DEFINITION, term, "", canonical_text(str(definition.get("val", ""))))
            for reference in definition.get("xrefs", []) or []:
                self.add(Kind.DEFINITION_REFERENCE, term, "", canonical_text(str(reference)))
        for comment in meta.get("comments", []) or []:
            self.add(Kind.COMMENT, term, "", canonical_text(str(comment)))
        for subset in meta.get("subsets", []) or []:
            self.add(Kind.SUBSET, term, "", _local_name(str(subset)))
        for xref in meta.get("xrefs", []) or []:
            written = canonical_text(str(xref.get("val", "")))
            self.add(Kind.XREF, term, "", written.split(" ", 1)[0])
        for synonym in meta.get("synonyms", []) or []:
            self.synonym(term, synonym)
        for value in meta.get("basicPropertyValues", []) or []:
            self.property_value(term, value)

    def synonym(self, term: str, synonym: Mapping[str, Any]) -> None:
        scope = _SCOPES.get(str(synonym.get("pred", "")), str(synonym.get("pred", "")))
        kind = synonym.get("synonymType")
        if kind:
            scope = f"{scope} {_local_name(str(kind))}"
        self.add(Kind.SYNONYM, term, scope, canonical_text(str(synonym.get("val", ""))))

    def property_value(self, term: str, value: Mapping[str, Any]) -> None:
        predicate, written = str(value.get("pred", "")), str(value.get("val", ""))
        kind = _PROPERTY_KINDS.get(predicate)
        if kind is not None:
            self.add(kind, term, "", curie(written))
        elif predicate == _OBO_IN_OWL + "hasAlternativeId":
            self.add(Kind.ALT_ID, curie(written), "", term)
        elif TAXON_RELATIONS.get(curie(predicate)) == "never_in":
            self.add(Kind.TAXON_CONSTRAINT, term, "never_in", curie(written))

    def edge(self, edge: Mapping[str, Any]) -> None:
        subject, target = curie(str(edge.get("sub", ""))), curie(str(edge.get("obj", "")))
        relation = self.relation(str(edge.get("pred", "")))
        taxon = TAXON_RELATIONS.get(relation) or TAXON_RELATIONS.get(
            curie(str(edge.get("pred", "")))
        )
        if taxon is not None:
            self.add(Kind.TAXON_CONSTRAINT, subject, taxon, target)
        elif relation not in ("subPropertyOf", "inverseOf"):
            self.add(Kind.EDGE, subject, relation, target)

    def logical_definition(self, axiom: Mapping[str, Any]) -> None:
        elements = [curie(str(genus)) for genus in axiom.get("genusIds", []) or []]
        for restriction in axiom.get("restrictions", []) or []:
            if not isinstance(restriction, Mapping):
                continue
            relation = self.relation(str(restriction.get("propertyId", "")))
            elements.append(f"{relation} {curie(str(restriction.get('fillerId', '')))}")
        if elements:
            defined = curie(str(axiom.get("definedClassId", "")))
            self.add(Kind.LOGICAL_DEFINITION, defined, "", "|".join(sorted(set(elements))))


def graph_facts(document: Mapping[str, Any], layer: int) -> GraphRead:
    """The facts and graph metadata of a parsed obo-graph JSON document, under ``layer``."""
    reader = _Reader(layer, _relation_names(document))
    for graph in _graphs(document):
        meta = dict(graph.get("meta") or {})
        reader.read.metadata.append({"id": graph.get("id", ""), **meta})
        for node in graph.get("nodes", []) or []:
            reader.node(node)
        for edge in graph.get("edges", []) or []:
            reader.edge(edge)
        for axiom in graph.get("logicalDefinitionAxioms", []) or []:
            reader.logical_definition(axiom)
    return reader.read


def read_graph(path: Path, layer: int) -> GraphRead:
    """The facts and graph metadata of an obo-graph JSON file on disk, under ``layer``."""
    with open(path, encoding="utf-8") as handle:
        document = json.load(handle)
    return graph_facts(document, layer)


__all__ = ["GraphRead", "curie", "graph_facts", "read_graph"]
