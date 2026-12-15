"""Invariant 9, the store's half: a window's truth built from the store, compared and
attributed (the operation's half is ``tests/test_knowledge_presence_readings_pg.py``).

The rows of a snapshot read as the own-graph frame reads an end give the truth the frame
builds from the photo's own rows, bucket for bucket; the population rules read the member
runs; and a difference gets the first cause that holds of its protein.
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

import pytest

from protea.core.cut_photo.formats import TRUTH_CODES
from protea.core.evaluation import EvaluationData
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence import truth_check as check
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.own_graph_frame import OwnGraphInputs, own_graph_truth
from tests.helpers.presence_photos import (
    A0,
    O3,
    P1,
    P4,
    P5,
    Q2,
    R6,
    scenario_specs,
    scenario_store,
)


def _spec_rows(release: int) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """A snapshot's rows straight from its photo spec, as the frame reads an end."""
    (spec,) = (s for s in scenario_specs() if s.release == release)
    positives: dict[str, set[str]] = defaultdict(set)
    negations: dict[str, set[str]] = defaultdict(set)
    for accession, go_id, qualifier, code, *_rest in spec.rows:
        if "NOT" in qualifier and code in TRUTH_CODES:
            negations[accession].add(go_id)
        elif code in TRUTH_CODES and "NOT" not in qualifier:
            positives[accession].add(go_id)
    return dict(positives), dict(negations)


@pytest.fixture()
def scenario(tmp_path: Path) -> tuple[read.Store, Path]:
    folder, _manifest = scenario_store(tmp_path)
    return read.open_store(folder), tmp_path / "obo"


def test_an_end_read_from_the_store_is_the_photos_rows(scenario) -> None:
    store, _obo = scenario
    for ordinal, release in enumerate((160, 172, 183, 194)):
        rows = check.end_rows(store, ordinal, experimental_not_only=True)
        assert (rows.positives, rows.negations) == _spec_rows(release), release


def test_the_store_builds_the_frames_truth(scenario) -> None:
    store, obo = scenario
    t0, t1 = read_end_ontology(obo / "160.obo"), read_end_ontology(obo / "194.obo")
    start, end = check.end_rows(store, 0, True), check.end_rows(store, 3, True)
    negations = {**start.negations}
    for accession, go_ids in end.negations.items():
        negations.setdefault(accession, set()).update(go_ids)
    built, _ = own_graph_truth(OwnGraphInputs(t0, t1, start.positives, end.positives, negations))
    (p0, n0), (p1, n1) = _spec_rows(160), _spec_rows(194)
    direct = {**n0}
    for accession, go_ids in n1.items():
        direct.setdefault(accession, set()).update(go_ids)
    stored, _ = own_graph_truth(OwnGraphInputs(t0, t1, p0, p1, direct))
    comparison = check.compared(built, stored)
    assert comparison.differences == []
    assert sum(c["both"] for c in comparison.counts().values()) > 0


def test_the_populations_are_read_from_the_member_runs(scenario) -> None:
    store, _obo = scenario
    assert check.population(store, "every_protein", 0, 1) is None
    superset = check.population(store, "superset_at_t0", 0, 1)
    assert superset == frozenset({P1, Q2, O3, P4, P5})
    same = check.population(store, "swissprot_same_sequence", 0, 1)
    # P55555's sequence changed between the two ends and A0A000 is not in Swiss-Prot.
    assert same == frozenset({P1, Q2, O3, P4})
    assert A0 not in same and R6 not in same
    with pytest.raises(ValueError):
        check.population(store, "everyone", 0, 1)


def _evidence(**changes: object) -> check.Evidence:
    rows = check.EndRows({P1: {"GO:0006412"}}, {})
    base = {
        "held": frozenset({P1, Q2}),
        "store_population": frozenset({P1, Q2}),
        "platform_population": frozenset({P1, Q2}),
        "store_rows": (rows, rows),
        "platform_rows": (rows, rows),
    }
    return check.Evidence(**{**base, **changes})  # type: ignore[arg-type]


def test_each_difference_gets_the_first_cause_that_holds() -> None:
    other = check.EndRows({P1: {"GO:0006414"}}, {})
    rows = check.EndRows({P1: {"GO:0006412"}}, {})
    assert check.cause_of(A0, _evidence()) == "absent_from_the_store"
    assert check.cause_of(Q2, _evidence(platform_population=frozenset({P1}))) == "population"
    assert check.cause_of(P1, _evidence(platform_rows=(other, rows))) == "rows_at_t0"
    assert check.cause_of(P1, _evidence(platform_rows=(rows, other))) == "rows_at_t1"
    assert check.cause_of(P1, _evidence()) == "unattributed"


def test_the_comparison_counts_both_sides_and_attributes_every_difference() -> None:
    built = EvaluationData(nk={P1: {"GO:0006412", "GO:0006414"}}, known={Q2: {"GO:0005634"}})
    stored = EvaluationData(nk={P1: {"GO:0006412"}, A0: {"GO:0003824"}})
    comparison = check.compared(built, stored)
    counts = comparison.counts()
    assert counts["nk"] == {"both": 1, "store_only": 1, "stored_only": 1}
    assert counts["known"] == {"both": 0, "store_only": 1, "stored_only": 0}
    differences = check.attributed(comparison, _evidence())
    assert {(d["accession"], d["cause"]) for d in differences} == {
        (P1, "unattributed"),
        (A0, "absent_from_the_store"),
        (Q2, "unattributed"),
    }
    assert check.by_cause(differences) == {
        "absent_from_the_store": 1,
        "population": 0,
        "rows_at_t0": 0,
        "rows_at_t1": 0,
        "unattributed": 2,
    }
