"""Invariant 45: every transition has exactly one attribution.

Every event of every atomic step gets one primary class, by the first rule of the table that
matches it (the addendum, 6.2; decision B10 (a)), with the bitmask of every rule that matched
and of its flags; the last rule matches every event, so none is left without a class. Over a
grid of every event, group, origin, cause, applied-fact state and sequence state, and over
the scenario's store: the attribution counts partition the measured counts (the same events,
each counted once), the masks decode, and the ``unattributed`` and ``unresolved`` pairs are
listed for review. Slices and processes add up to the same attribution.
"""

from __future__ import annotations

import itertools
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from protea.core.knowledge_presence import counts
from protea.core.knowledge_presence.store import Store
from protea.core.observation_model.attribute import Request
from protea.core.observation_model.reading import Observation, observe
from protea.core.observation_model.rules import (
    APPLIED_STATES,
    ELECTRONIC_GROUPS,
    EVENTS,
    FLAGS,
    PRIMARY_CLASSES,
    RULES,
    SEQUENCE_STATES,
    EventInputs,
    Support,
    attribute,
)
from protea.core.observation_model.tally import review_list
from tests.helpers import observation_model as scenario

GROUPS = ("truth", "curated", "phylogenetic", *sorted(ELECTRONIC_GROUPS))
ENDS = (
    (None, None),
    ("graph_only", None),
    ("merged_in", None),
    ("new_assertion", None),
    ("negation_lifted", None),
    (None, "ontology"),
    (None, "protein_left"),
    (None, "protein_merged"),
    (None, "retraction"),
    (None, "sequence_changed"),
    (None, "negation"),
)
APPLIED = ((), *((state,) for state in APPLIED_STATES), ("changed", "stable"))


def _grid() -> Iterator[EventInputs]:
    for event, group, (origin, cause) in itertools.product(EVENTS, GROUPS, ENDS):
        for applied, sequence, flag in itertools.product(APPLIED, SEQUENCE_STATES, (False, True)):
            yield EventInputs(
                event=event,
                group=group,
                origin=origin,
                cause=cause,
                left_membership=flag,
                merges_known=not flag,
                scope_step=flag,
                format_seam=flag,
                ontology_rule_event_ids=(7,) if flag else (),
                support=Support(
                    applied=applied,
                    sequence=sequence,
                    inter_ontology=flag,
                    member_propagated=flag,
                    source_gained=flag,
                ),
            )


def test_every_event_of_the_grid_has_exactly_one_class() -> None:
    last = RULES[-1].order
    for inputs in _grid():
        found = attribute(inputs)
        assert found.primary in PRIMARY_CLASSES
        orders = found.rule_orders()
        assert found.first_rule == min(orders) and last in orders
        assert found.primary in RULES[found.first_rule - 1].classes
        assert (found.primary == "unattributed") == (orders == (last,))
        assert found.flags < 1 << len(FLAGS)


def test_an_event_the_table_does_not_know_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown event"):
        attribute(EventInputs(event="appeared"))


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> tuple[Store, Path]:
    root = tmp_path_factory.mktemp("presence")
    return scenario.presence_store(root), root


@pytest.fixture(scope="module")
def observation(store: tuple[Store, Path]) -> Observation:
    return scenario.observed(store[0], scenario.cut_axis(store[1], 194), 194)


MEASURED = ("population", "earlier", "later", "group", "aspect", "event", "origin", "cause")


def _sums(rows: Sequence[Mapping[str, Any]]) -> Counter[tuple[Any, ...]]:
    found: Counter[tuple[Any, ...]] = Counter()
    for row in rows:
        found[tuple(row[name] for name in MEASURED)] += row["pairs"]
    return found


def test_the_attribution_counts_partition_the_measured_counts(
    store: tuple[Store, Path], observation: Observation
) -> None:
    measured = counts.counts_rows(counts.count_steps(store[0], scenario.cut_axis(store[1], 194)))
    rows = observation.tables["attribution_counts.parquet"]
    attributed = [r for r in rows if r["frame"] == "cut_axis"]
    assert _sums(attributed) == _sums(measured)
    assert sum(r["pairs"] for r in attributed) > 0
    assert {r["event"] for r in attributed} >= {"gain", "loss", "censored", "evidence_upgrade"}


def test_every_count_decodes_to_one_class_its_rules_and_its_flags(
    observation: Observation,
) -> None:
    for row in observation.tables["attribution_counts.parquet"]:
        first, mask = row["first_rule"], row["matching_rules"]
        assert mask >> (first - 1) & 1 and mask & ((1 << (first - 1)) - 1) == 0
        assert mask < 1 << len(RULES) and row["flags"] < 1 << len(FLAGS)
        assert row["primary_class"] in RULES[first - 1].classes


def test_the_unattributed_and_unresolved_pairs_are_listed_for_review(
    observation: Observation,
) -> None:
    rows = observation.tables["attribution_counts.parquet"]
    review = observation.record["review"]
    for name in ("unattributed", "unresolved"):
        held = sum(
            r["pairs"] for r in rows if r["primary_class"] == name and r["population"] == "at_risk"
        )
        assert review[f"{name}_pairs"] == held
        assert sum(c["pairs"] for c in review["cells"] if c["class"] == name) == held
    # After ADR-D77 and ADR-D78 the scenario has nothing left to review: its curated
    # retraction is a withdrawn inference and its evidence upgrades are tier moves. An empty
    # list agreeing with an empty table proves only that both are empty, so the mechanism is
    # tested with content of its own just below.
    assert (review["unattributed_pairs"], review["unresolved_pairs"]) == (0, 0)
    assert review["cells"] == []


def test_the_review_list_carries_an_event_that_no_rule_explains() -> None:
    """Invariant 45 with something in it. A flicker matches no rule of the table, so one has
    to reach the list, keyed by frame, step, group and event, and nothing else may: not an
    explained class, and not the reading population, which the list is not of."""
    assert attribute(EventInputs(event="flicker", group="truth")).primary == "unattributed"
    cell = {"frame": "cut_axis", "earlier": 183, "later": 194, "group": "truth"}
    rows = [
        {
            **cell,
            "population": "at_risk",
            "primary_class": "unattributed",
            "event": "flicker",
            "pairs": 7,
        },
        {
            **cell,
            "population": "at_risk",
            "primary_class": "unresolved",
            "event": "gain",
            "pairs": 3,
        },
        {
            **cell,
            "population": "at_risk",
            "primary_class": "world:retraction",
            "event": "loss",
            "pairs": 9,
        },
        {
            **cell,
            "population": "swissprot_same_sequence",
            "primary_class": "unattributed",
            "event": "flicker",
            "pairs": 5,
        },
    ]
    found = review_list(rows)
    assert (found["unattributed_pairs"], found["unresolved_pairs"]) == (7, 3)
    assert [(c["class"], c["event"], c["pairs"]) for c in found["cells"]] == [
        ("unattributed", "flicker", 7),
        ("unresolved", "gain", 3),
    ]


def test_without_the_ontology_history_every_event_says_so(observation: Observation) -> None:
    bit = 1 << FLAGS.index("ontology_history_unread")
    rows = observation.tables["attribution_counts.parquet"]
    assert rows and all(r["flags"] & bit for r in rows)
    assert observation.record["ontology_history_read"] is False


def test_with_the_ontology_history_no_event_says_it_is_unread(
    store: tuple[Store, Path], tmp_path_factory: pytest.TempPathFactory
) -> None:
    ontology = scenario.ontology_store(tmp_path_factory.mktemp("ontology"))
    found = scenario.observed(store[0], scenario.cut_axis(store[1], 194), 194, ontology)
    bit = 1 << FLAGS.index("ontology_history_unread")
    assert not any(r["flags"] & bit for r in found.tables["attribution_counts.parquet"])
    assert found.record["ontology_history_read"] is True


def test_slices_and_processes_add_up_to_the_same_attribution(
    store: tuple[Store, Path], observation: Observation
) -> None:
    axis = scenario.cut_axis(store[1], 194)
    for processes, slice_size in ((1, 2), (2, 2)):
        found = observe(Request(store[0], axis, 194, None, processes, slice_size))
        assert found.tables == observation.tables and found.record == observation.record
