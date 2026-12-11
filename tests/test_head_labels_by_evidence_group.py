"""The label rule by evidence group: every annotation, the evidence channel as a signal."""

from __future__ import annotations

import pytest

from protea.core._end_ontology import EndOntology
from protea.core.cut_photo.channels import CHANNELS
from protea.core.heads import definitions as d
from protea.core.heads.evidence_labels import (
    EVIDENCE_GROUPS,
    EVIDENCE_LABEL_RULE,
    cut_labels_by_group,
)
from protea.core.heads.labels import LabelsRefused, cut_labels, cut_vocabulary

P, F, C = d.ROOT_OF["P"], d.ROOT_OF["F"], d.ROOT_OF["C"]

#: The roots; GO:0000001 under the process root and GO:0000002 under it; GO:0000003 under
#: the function root; GO:0000004 under the component root. GO:0000009 is replaced by
#: GO:0000002.
_ONTOLOGY = EndOntology(
    live={
        **{root: aspect for aspect, root in d.ROOT_OF.items()},
        "GO:0000001": "P",
        "GO:0000002": "P",
        "GO:0000003": "F",
        "GO:0000004": "C",
    },
    parents={
        "GO:0000001": frozenset({P}),
        "GO:0000002": frozenset({"GO:0000001"}),
        "GO:0000003": frozenset({F}),
        "GO:0000004": frozenset({C}),
    },
    alt_ids={},
    replaced_by={"GO:0000009": "GO:0000002"},
)


def test_the_groups_are_every_channel_that_names_a_term() -> None:
    assert EVIDENCE_GROUPS == tuple(c for c in CHANNELS if c != "no_data")
    assert "signature_electronic" in EVIDENCE_GROUPS
    assert EVIDENCE_GROUPS[0] == "truth"


def test_each_group_is_closed_on_its_own_and_carries_its_own_mask() -> None:
    labels = cut_labels_by_group(
        _ONTOLOGY,
        {
            "truth": {"A1": {"GO:0000002"}},
            "orthology_electronic": {"A1": {"GO:0000003"}, "A2": {"GO:0000004"}},
        },
        {},
        ["A1", "A2", "A3"],
    )
    assert labels.triples == (
        ("A1", "GO:0000001", "truth"),
        ("A1", "GO:0000002", "truth"),
        ("A1", "GO:0000003", "orthology_electronic"),
        ("A1", F, "orthology_electronic"),
        ("A1", P, "truth"),
        ("A2", "GO:0000004", "orthology_electronic"),
        ("A2", C, "orthology_electronic"),
    )
    # A1's process is labelled in truth only; its function in orthology only: silence in a
    # group is a mask there, never a negative.
    groups = labels.record["groups"]
    assert groups["truth"]["labelled"] == {"P": 1, "F": 0, "C": 0}
    assert groups["orthology_electronic"]["labelled"] == {"P": 0, "F": 1, "C": 1}
    assert groups["curated"]["pairs"] == 0
    assert labels.record["labelled_in_no_group"] == 1
    assert labels.record["label_rule"] == EVIDENCE_LABEL_RULE


def test_the_vocabulary_counts_holders_per_group_in_the_groups_order() -> None:
    labels = cut_labels_by_group(
        _ONTOLOGY,
        {"truth": {"A1": {"GO:0000009"}}, "curated": {"A1": {"GO:0000001"}, "A2": {"GO:0000001"}}},
        {},
        ["A1", "A2"],
    )
    assert [t[:2] for t in labels.terms] == list(cut_vocabulary(_ONTOLOGY))
    by_term = {
        go_id: dict(zip(EVIDENCE_GROUPS, held, strict=True)) for go_id, _, held in labels.terms
    }
    # GO:0000009 is renamed to GO:0000002 and closed to GO:0000001 within truth only.
    assert by_term["GO:0000002"]["truth"] == 1
    assert by_term["GO:0000001"] == {**dict.fromkeys(EVIDENCE_GROUPS, 0), "truth": 1, "curated": 2}
    assert labels.record["groups"]["curated"]["terms_held"] == {"P": 1, "F": 0, "C": 0}


def test_a_not_of_any_channel_denies_in_every_group() -> None:
    labels = cut_labels_by_group(
        _ONTOLOGY,
        {"truth": {"A1": {"GO:0000002"}}, "phylogenetic": {"A1": {"GO:0000002", "GO:0000003"}}},
        {"A1": {"GO:0000002"}},
        ["A1"],
    )
    held = {(go_id, group) for _, go_id, group in labels.triples}
    assert ("GO:0000002", "truth") not in held
    assert ("GO:0000002", "phylogenetic") not in held
    assert ("GO:0000003", "phylogenetic") in held
    assert labels.record["members_denied_a_term"] == 1


def test_the_truth_group_is_the_experimental_rule_when_the_nots_are_experimental() -> None:
    positives = {"A1": {"GO:0000002", "GO:0000004"}, "A2": {"GO:0000003"}, "Z9": {"GO:0000001"}}
    negations = {"A2": {"GO:0000003"}}
    members = ["A1", "A2", "A3"]
    experimental = cut_labels(_ONTOLOGY, positives, negations, members)
    grouped = cut_labels_by_group(
        _ONTOLOGY,
        {"truth": positives, "signature_electronic": {"A3": {"GO:0000001"}}},
        negations,
        members,
    )
    truth = tuple((a, g) for a, g, group in grouped.triples if group == "truth")
    assert truth == experimental.pairs
    assert grouped.record["groups"]["truth"]["labelled"] == experimental.record["labelled"]


def test_refusals() -> None:
    with pytest.raises(LabelsRefused, match="no evidence group"):
        cut_labels_by_group(_ONTOLOGY, {"no_data": {"A1": {P}}}, {}, ["A1"])
    with pytest.raises(LabelsRefused, match="no member holds a term"):
        cut_labels_by_group(_ONTOLOGY, {"truth": {"Z9": {"GO:0000001"}}}, {}, ["A1"])
