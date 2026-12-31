"""Rules 4 to 13 of the addendum's 6.2, each read end to end from the stores.

The scenario of :mod:`tests.helpers.observation_rules` holds one event of each kind the
rules from 4 to 13 attribute. Each is read by the attribution pass from the presence store
and the ontology history store as they are built, and its primary class, first rule, every
matching rule and its flags are checked: the electronic gains and losses on new or gone
applied facts with the published lag in both directions (``unpublished_at_step`` when no
GO release gives it), the electronic changes on stable facts by sequence and by reference
kind, the inter-ontology, phylogenetic and curated inferences with their sources, the
ontology's annotation rules, a new key on a merge target, a scope step, a format seam and a
coarser step around a declared span. Rule 7's gain half is read only off the cut axis and
only with the key lost on the term merged away; a taxon constraint is read from either
layer and a constraint that moves between them is none. A gain no origin explains is
``unattributed``. Every lookup reads nothing after the step's later snapshot: the steps
up to 201 attribute the same when everything after 201 differs (invariant 46).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.store import Key
from protea.core.observation_model.attribute import (
    Request,
    at_declared_step,
    attributed_steps,
    holds_a_span,
    instance_of,
    make_pass,
)
from protea.core.observation_model.inputs import (
    CUT_AXIS,
    StepContext,
    applied_state,
    previous_change,
    rule_events,
)
from protea.core.observation_model.ontology_steps import (
    OntologySteps,
    RuleEvent,
    StepOntology,
    _rule_events,
)
from protea.core.observation_model.reading import observe
from protea.core.observation_model.rules import Attribution, EventInputs, attribute
from protea.core.observation_model.tally import AttributionTally
from protea.core.ontology_history.facts import Layer
from tests.helpers import observation_rules as scenario

#: One attributed event: (earlier, later, accession, group, event, term).
EventKey = tuple[int, int, str, str, str, str]


@dataclass
class Read:
    """Every event of the instance 205, attributed, and the tally of its steps."""

    events: dict[EventKey, Attribution]
    tally: AttributionTally
    ontology: OntologySteps


def _read(root: Path, later: bool) -> Read:
    store, ontology = scenario.stores(root, later)
    axis = read_end_ontology(root / "presence" / "obo" / f"{scenario.RELEASES[-1]}.obo")
    instance = instance_of(store, scenario.RELEASES[-1])
    run = make_pass(store, axis, instance, ontology)
    tally = AttributionTally()
    found: dict[EventKey, Attribution] = {}
    for step in attributed_steps(run, counts.ever_at_risk(store, instance.last), tally):
        for event, attribution, _block in step:
            key = (
                event["earlier"],
                event["later"],
                event["accession"],
                event["group"],
                event["event"],
                event["term"],
            )
            assert key not in found, key
            found[key] = attribution
    return Read(found, tally, ontology)


@pytest.fixture(scope="module")
def read(tmp_path_factory: pytest.TempPathFactory) -> Read:
    return _read(tmp_path_factory.mktemp("rules"), later=False)


S, SEAM, COARSE = scenario.STEP, scenario.SEAM_STEP, scenario.COARSE_STEP
SIGNATURE, FIELD, ORTHOLOGY = (
    "signature_electronic",
    "reviewed_field_electronic",
    "orthology_electronic",
)
H, C, N, X, T = (
    scenario.HYDROLASE,
    scenario.CATALYTIC,
    scenario.NUCLEUS,
    scenario.STRESS,
    scenario.TRANSLATION,
)

#: (step, accession, group, event, term) -> (class, first rule, matching rules, flags).
EXPECTED: list[tuple[tuple[int, int], str, str, str, str, str, int, tuple[int, ...], tuple]] = [
    (S, "E11111", SIGNATURE, "gain", H, "instrument:mapping", 8, (8, 15), ()),
    (S, "E1B111", SIGNATURE, "gain", H, "instrument:mapping", 8, (8, 15), ("unpublished_at_step",)),
    (S, "E22222", SIGNATURE, "loss", C, "instrument:mapping", 8, (8, 15), ()),
    (S, "E2B222", SIGNATURE, "loss", C, "instrument:mapping", 8, (8, 15), ("unpublished_at_step",)),
    (S, "E3S333", SIGNATURE, "gain", H, "instrument:signature_release", 10, (10, 15), ()),
    (S, "E3C333", SIGNATURE, "gain", H, "world:sequence_change", 10, (10, 15), ()),
    (S, "E3U333", SIGNATURE, "gain", H, "unresolved", 10, (10, 15), ("sequence_unknown",)),
    (S, "E44444", FIELD, "gain", C, "world:entry_curation", 10, (10, 15), ()),
    (S, "E55555", ORTHOLOGY, "gain", N, "instrument:orthology_pipeline", 10, (10, 15), ()),
    (S, "E6A666", SIGNATURE, "gain", X, "world:propagated", 9, (9, 10, 15), ()),
    (S, "E6B666", SIGNATURE, "gain", X, "instrument:ontology_inference", 9, (9, 10, 15), ()),
    (S, "X11111", "phylogenetic", "gain", H, "world:propagated", 11, (11, 15), ()),
    (S, "X22222", "phylogenetic", "gain", H, "instrument:phylogenetic_release", 11, (11, 15), ()),
    (
        S,
        "X33333",
        "phylogenetic",
        "gain",
        H,
        "instrument:phylogenetic_release",
        11,
        (11, 15),
        ("members_unresolved",),
    ),
    (S, "C11111", "curated", "gain", C, "world:propagated", 12, (12, 15), ("new_code",)),
    (S, "C22222", "curated", "gain", H, "world:new_assertion", 12, (12, 15), ("new_code",)),
    (
        S,
        "D11111",
        "truth",
        "loss",
        scenario.DO_NOT_ANNOTATE,
        "instrument:ontology_rule",
        7,
        (7, 13, 15),
        (),
    ),
    (
        S,
        "D22222",
        "truth",
        "loss",
        scenario.OBSOLETED,
        "instrument:ontology_rule",
        7,
        (7, 13, 15),
        (),
    ),
    (S, "G11111", "truth", "gain", scenario.MERGE_TARGET, "world:new_assertion", 13, (13, 15), ()),
    (S, "E6A666", "truth", "gain", T, "world:new_assertion", 13, (13, 15), ()),
    # Rule 12 also matches this curated retraction, and rule 4 still gives the class: the
    # extra match is what invariant 45 asks to be recorded, not hidden.
    (SEAM, "A99999", "curated", "loss", C, "instrument:scope", 4, (4, 12, 15), ()),
    (SEAM, "K11111", "truth", "recoded", C, "instrument:format", 5, (5, 6, 15), ()),
    (
        SEAM,
        "K33333",
        "truth",
        "relation_class_changed",
        C,
        "instrument:format",
        5,
        (5, 15),
        (),
    ),
    (COARSE, "A10000", "curated", "loss", C, "unattributed", 15, (15,), ("seam_inside_step",)),
    (
        COARSE,
        "K22222",
        "truth",
        "recoded",
        H,
        "instrument:recoding",
        6,
        (6, 15),
        ("seam_inside_step",),
    ),
]


@pytest.mark.parametrize(
    ("step", "accession", "group", "event", "term", "primary", "first", "rules", "flags"),
    EXPECTED,
    ids=[f"{row[1]}-{row[3]}-{row[5]}" for row in EXPECTED],
)
def test_each_event_gets_the_class_of_its_first_rule(
    read: Read,
    step: tuple[int, int],
    accession: str,
    group: str,
    event: str,
    term: str,
    primary: str,
    first: int,
    rules: tuple[int, ...],
    flags: tuple[str, ...],
) -> None:
    found = read.events[(*step, accession, group, event, term)]
    assert (found.primary, found.first_rule) == (primary, first)
    assert found.rule_orders() == rules
    assert set(found.flag_names()) == set(flags)


def _ontology_events(ontology: OntologySteps) -> dict[int, dict[str, Any]]:
    table = pq.read_table(ontology.store.folder / "ontology_events.parquet")
    return {int(row["event_id"]): row for row in table.to_pylist()}


def test_rule_seven_names_the_subset_and_the_obsoletion(read: Read) -> None:
    events = _ontology_events(read.ontology)
    subset = read.events[(*S, "D11111", "truth", "loss", scenario.DO_NOT_ANNOTATE)]
    ((named,),) = [subset.event_ids]
    assert events[named]["event"] == "subset_added"
    assert events[named]["object"] == "gocheck_do_not_annotate"
    obsoleted = read.events[(*S, "D22222", "truth", "loss", scenario.OBSOLETED)]
    ((named,),) = [obsoleted.event_ids]
    assert (events[named]["event"], events[named]["subject"]) == ("obsoleted", scenario.OBSOLETED)
    # The merge of the same GO step names no new key on its target.
    target = read.events[(*S, "G11111", "truth", "gain", scenario.MERGE_TARGET)]
    assert target.event_ids == () and 7 not in target.rule_orders()
    assert any(
        e["event"] == "merged" and e["object"] == scenario.MERGE_TARGET for e in events.values()
    )


def test_the_published_lag_is_counted_in_both_directions(read: Read) -> None:
    # A gain from the first release of the fact's latest publication (190: two releases
    # before 201); a loss from the first release that no longer publishes it (194: one
    # before). Each lag is counted once per event: the term and its two ancestors.
    assert dict(read.tally.mapping_lag) == {
        ("InterPro", "gain", 2): 3,
        ("InterPro", "gain", None): 3,
        ("InterPro", "loss", 1): 2,
        ("InterPro", "loss", None): 2,
    }


def test_a_relation_class_change_is_counted_with_its_change(tmp_path: Path) -> None:
    store, ontology = scenario.stores(tmp_path)
    axis = read_end_ontology(tmp_path / "presence" / "obo" / "205.obo")
    found = observe(Request(store, axis, 205, ontology), own=False)
    rows = [
        r
        for r in found.tables["attribution_counts.parquet"]
        if r["event"] == "relation_class_changed" and r["population"] == "at_risk"
    ]
    assert [(r["earlier"], r["later"], r["relation_change"]) for r in rows] == [
        (201, 202, "unqualified->contributes_to")
    ]
    assert rows[0]["primary_class"] == "instrument:format" and rows[0]["pairs"] == 1
    assert (rows[0]["block_assigner"], rows[0]["block_code"]) == ("UniProt", "IDA")


def test_the_steps_up_to_a_snapshot_read_nothing_after_it(read: Read, tmp_path: Path) -> None:
    # Everything after 201 differs: the gone fact is applied again at 202 and published
    # again at 205, the unpublished one is published from 202, and the source of the new
    # curated assertion first holds its term at 202.
    later = _read(tmp_path, later=True)
    up_to = {k: v for k, v in read.events.items() if k[1] <= scenario.STEP[1]}
    assert up_to == {k: v for k, v in later.events.items() if k[1] <= scenario.STEP[1]}
    assert later.events.keys() != read.events.keys()


# Unit reads of each lookup: a bit after the step's later end changes nothing.


def test_an_applied_fact_is_read_at_the_two_ends_only() -> None:
    # Gone at 3 for a loss, new at 3 for a gain, held at both: later bits change nothing.
    assert applied_state(0b0100, (2, 3), gain=False) == "changed"
    assert applied_state(0b1100100, (2, 3), gain=False) == "changed"
    assert applied_state(0b1000, (2, 3), gain=True) == "changed"
    assert applied_state(0b111000, (2, 3), gain=True) == "changed"
    assert applied_state(0b1100, (2, 3), gain=True) == "stable"
    assert applied_state(0b110000, (2, 3), gain=True) == "unknown"
    assert previous_change(0b0110, 2) == previous_change(0b110110, 2) == 1


def _published(bits: int) -> OntologySteps:
    ontology = OntologySteps.__new__(OntologySteps)
    ontology.published = {("InterPro:IPR1", "GO:1"): bits}
    return ontology


def test_the_published_evidence_reads_no_release_after_the_step() -> None:
    # Published at GO releases 1 and 2.
    for bits in (0b0110, 0b1100110):
        ontology = _published(bits)
        assert ontology.published_at("InterPro:IPR1", "GO:1", 3) == 1
        assert ontology.withdrawn_at("InterPro:IPR1", "GO:1", 3) == 3
        assert ontology.withdrawn_at("InterPro:IPR1", "GO:1", 2) is None
    # Published, withdrawn and published again: measured from the latest publication.
    assert _published(0b1011).published_at("InterPro:IPR1", "GO:1", 3) == 3
    assert _published(0b1011).published_at("InterPro:IPR1", "GO:1", 2) == 0
    assert _published(0b1000).published_at("InterPro:IPR1", "GO:1", 2) is None
    assert _published(0b1000).withdrawn_at("InterPro:IPR1", "GO:1", 2) is None


# Rule 7's gain half, and the taxon constraints of both layers.


def _key(go_id: str) -> Key:
    return Key("P1", go_id, "IDA", False, "UniProt", 0, 0b11)


def _merge_step() -> StepOntology:
    step = StepOntology()
    merge = RuleEvent(5, "merged", "GO:0000013", "GO:0000012", 3)
    step.on_term["GO:0000013"].append(merge)
    step.successors["GO:0000012"].append(merge)
    return step


@pytest.mark.parametrize(
    ("frame", "lost", "named"),
    [
        (CUT_AXIS, {"GO:0000013"}, ()),
        ("own_axis", set(), ()),
        ("own_axis", {"GO:0000099"}, ()),
        ("own_axis", {"GO:0000013"}, (5,)),
    ],
    ids=["cut-axis", "new-key-on-target", "other-key-lost", "migration-pair"],
)
def test_the_gain_half_of_a_migration_needs_the_key_lost_on_the_merged_term(
    frame: str, lost: set[str], named: tuple[int, ...]
) -> None:
    context = StepContext(2, 3, False, False, frozenset(), ontology=_merge_step(), frame=frame)
    gain = {"event": "gain", "group": "truth"}
    assert rule_events(context, gain, [_key("GO:0000012")], lost) == (named, False)
    # The loss half: a key on the term merged away.
    loss = {"event": "loss", "group": "truth"}
    assert rule_events(context, loss, [_key("GO:0000013")], set()) == ((5,), False)
    found = attribute(EventInputs("gain", group="truth", ontology_rule_event_ids=named))
    expected = "instrument:ontology_rule" if named else "world:new_assertion"
    assert found.primary == expected


def _events_table(folder: Path, rows: list[tuple[int, int, str, str, str, int]]) -> None:
    names = ("to_ordinal", "event_id", "event", "subject", "object", "layer")
    columns = list(zip(*rows, strict=True))
    types = (pa.int32(), pa.int64(), pa.string(), pa.string(), pa.string(), pa.int8())
    table = pa.table(
        {n: pa.array(list(c), t) for n, c, t in zip(names, columns, types, strict=True)}
    )
    pq.write_table(table, folder / "ontology_events.parquet")


def test_a_taxon_constraint_is_read_from_either_layer_unless_it_moved(tmp_path: Path) -> None:
    go, plus = int(Layer.GO), int(Layer.PLUS)
    _events_table(
        tmp_path,
        [
            (2, 1, "taxon_constraint_added", "GO:1", "NCBITaxon:1", plus),
            (3, 2, "taxon_constraint_removed", "GO:2", "NCBITaxon:2", plus),
            (3, 3, "taxon_constraint_added", "GO:2", "NCBITaxon:2", go),
            (3, 4, "taxon_constraint_added", "GO:3", "NCBITaxon:3", go),
            (2, 5, "subset_added", "GO:4", "gocheck_do_not_annotate", plus),
            (2, 6, "obsoleted", "GO:5", "", go),
        ],
    )
    found = _rule_events(SimpleNamespace(folder=tmp_path))  # type: ignore[arg-type]
    assert [(e.event_id, e.kind) for e in found] == [
        (1, "taxon_constraint"),
        (4, "taxon_constraint"),
        (6, "obsoleted"),
    ]


# The steps rules 4 and 5 read, and a gain no origin explains.


def test_only_a_declared_span_itself_is_a_scope_or_format_step() -> None:
    assert at_declared_step(((201, 202),), 201, 202)
    assert not at_declared_step(((201, 202),), 201, 203)
    assert not at_declared_step(((201, 202),), 194, 205)
    for step in ((194, 205), (201, 203), (202, 205)):
        assert holds_a_span(((201, 202), (202, 203)), *step), step
    assert not holds_a_span(((201, 202), (202, 203)), 201, 202)
    assert not holds_a_span(((201, 202),), 183, 194)


def test_a_gain_no_origin_explains_is_unattributed() -> None:
    found = attribute(EventInputs("gain", group="truth", origin="unexplained"))
    assert (found.primary, found.first_rule) == ("unattributed", 15)
    assert attribute(EventInputs("gain", group="truth", origin="first_appearance")).primary == (
        "world:new_assertion"
    )


def test_every_other_event_of_the_scenario_is_explained(read: Read) -> None:
    left = {k[2] for k, v in read.events.items() if v.primary == "unattributed"}
    assert left == {"A10000"}
