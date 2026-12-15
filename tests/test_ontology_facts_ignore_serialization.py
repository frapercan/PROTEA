"""Invariant 49, first half: serialization makes no event.

Two files that differ only in obo escapes, whitespace runs, trailing spaces, comments,
qualifiers or the order of their lines and stanzas give the same facts, so a serializer
change cannot read as an ontology edit; and an obo file and an obo-graph JSON document that
say the same thing give the same facts of the plus layer's kinds.
"""

from __future__ import annotations

import json

from protea.core.ontology_history.canonical import canonical_obo, split_value
from protea.core.ontology_history.events import EVERY_KIND, step_events, term_state
from protea.core.ontology_history.facts import PLUS_KINDS, Layer
from protea.core.ontology_history.obo import obo_facts
from protea.core.ontology_history.obograph import graph_facts

ONE_STYLE = """format-version: 1.2
data-version: releases/2016-03-31

[Term]
id: GO:0000001
name: alpha  process
namespace: biological_process
def: "The \\"alpha\\" process,\\nwritten\\Wtwice." [GOC:a, PMID:1]
synonym: "alpha pathway" EXACT []
xref: Reactome:R-1 "alpha reaction"
comment: See also\\: beta.
is_a: GO:0008150 ! biological_process
relationship: part_of GO:0000002 {source="x"} ! beta

[Term]
id: GO:0000002
name: beta process
namespace: biological_process
"""

OTHER_STYLE = """format-version: 1.2
data-version: releases/2016-03-31

[Term]
id: GO:0000002
namespace: biological_process
name: beta process\t

[Term]
id: GO:0000001
namespace: biological_process
relationship: part_of GO:0000002
is_a: GO:0008150
xref: Reactome:R-1
comment: See also: beta.
synonym: "alpha  pathway"   EXACT []
def: "The \\"alpha\\"   process, written twice." [GOC:a,PMID:1]
name: alpha process
"""


def test_ontology_facts_ignore_serialization() -> None:
    one = obo_facts(ONE_STYLE.splitlines(), int(Layer.GO)).facts
    other = obo_facts(OTHER_STYLE.splitlines(), int(Layer.GO)).facts
    assert one == other
    states = {layer: term_state(one, layer) for layer in (0, 1)}
    found = step_events(one, other, (states, states), EVERY_KIND)
    assert found.events == ()


def test_both_escape_styles_read_as_one_text() -> None:
    assert canonical_obo('a\\"b\\Wc\\nd  e ') == 'a"b c d e'
    parsed = split_value('"The \\"x\\" y" EXACT [GOC:a, PMID:1] {q="v"} ! comment')
    assert parsed.quoted == 'The "x" y'
    assert parsed.words == "EXACT"
    assert parsed.references == ("GOC:a", "PMID:1")
    # Brackets in an unquoted name are text, not references.
    from protea.core.ontology_history.canonical import plain_value

    assert plain_value("[2Fe-2S] cluster assembly ! a name") == "[2Fe-2S] cluster assembly"


def _json(definition: str) -> str:
    def iri(identifier: str) -> str:
        prefix, local = identifier.split(":")
        return f"http://purl.obolibrary.org/obo/{prefix}_{local}"

    namespace = "http://www.geneontology.org/formats/oboInOwl#hasOBONamespace"
    return json.dumps(
        {
            "graphs": [
                {
                    "id": "go-plus",
                    "nodes": [
                        {
                            "id": iri("GO:0000001"),
                            "type": "CLASS",
                            "lbl": "alpha  process",
                            "meta": {
                                "definition": {"val": definition, "xrefs": ["GOC:a", "PMID:1"]},
                                "synonyms": [{"pred": "hasExactSynonym", "val": "alpha pathway"}],
                                "xrefs": [{"val": "Reactome:R-1"}],
                                "comments": ["See also: beta."],
                                "basicPropertyValues": [
                                    {"pred": namespace, "val": "biological_process"}
                                ],
                            },
                        },
                        {
                            "id": iri("GO:0000002"),
                            "type": "CLASS",
                            "lbl": "beta process",
                            "meta": {
                                "basicPropertyValues": [
                                    {"pred": namespace, "val": "biological_process"}
                                ]
                            },
                        },
                        {
                            "id": iri("BFO:0000050"),
                            "type": "PROPERTY",
                            "lbl": "part of",
                            "meta": {
                                "basicPropertyValues": [
                                    {
                                        "pred": "http://www.geneontology.org/formats/oboInOwl#shorthand",
                                        "val": "part_of",
                                    }
                                ]
                            },
                        },
                    ],
                    "edges": [
                        {"sub": iri("GO:0000001"), "pred": "is_a", "obj": iri("GO:0008150")},
                        {
                            "sub": iri("GO:0000001"),
                            "pred": iri("BFO:0000050"),
                            "obj": iri("GO:0000002"),
                        },
                    ],
                }
            ]
        }
    )


def test_an_obo_graph_says_what_the_obo_file_says() -> None:
    obo = {
        f for f in obo_facts(ONE_STYLE.splitlines(), int(Layer.PLUS)).facts if f.kind in PLUS_KINDS
    }
    graph = graph_facts(json.loads(_json('The "alpha" process, written twice.')), int(Layer.PLUS))
    assert graph.facts == obo
    changed = graph_facts(json.loads(_json("Another definition.")), int(Layer.PLUS))
    assert {f.kind for f in changed.facts ^ obo} == {4}
