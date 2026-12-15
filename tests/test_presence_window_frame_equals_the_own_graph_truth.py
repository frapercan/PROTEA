"""The window frame read from the store is the platform truth's, on the same rows.

The closure of one evidence group equals :func:`protea.core.own_graph_frame.end_state`;
a window's gains, by knowledge category, equal :func:`protea.core.own_graph_frame.own_graph_truth`'s
no, limited and partial knowledge; the aspects whose gains are all ``graph_only`` are the
frame's :func:`protea.core.own_graph_frame.graph_only_aspects`.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path

from protea.core import own_graph_frame
from protea.core.cut_photo.formats import TRUTH_CODES
from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.naming import Namer
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from protea.core.knowledge_presence.states import Graph, group_state
from protea.core.knowledge_presence.store import Store, present, read_slice
from protea.core.knowledge_presence.window import window_events
from tests.helpers.presence_photos import (
    A0,
    N7,
    O3,
    P1,
    P4,
    P5,
    Q2,
    R6,
    TERMS,
    scenario_store,
    write_obo,
)

ACCESSIONS = [P1, Q2, A0, O3, P4, P5, R6, N7]
#: A later ontology in which GO:0006414 also sits under a process live at both ends: a
#: partial-knowledge gain the ontology alone makes.
EDITED = tuple(
    {**t, "is_a": ["GO:0006412", "GO:0006950"]} if t["id"] == "GO:0006414" else t for t in TERMS
)


def _end_rows(store: Store, release: int) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """One end's experimental rows as the frame reads them: positives and ``NOT`` ids."""
    positives: dict[str, set[str]] = defaultdict(set)
    negations: dict[str, set[str]] = defaultdict(set)
    piece = read_slice(store, ACCESSIONS)
    ordinal = store.ordinal(release)
    for accession in piece.accessions:
        for key in piece.keys_of(accession):
            if present(key, ordinal) and key.code in TRUTH_CODES:
                (negations if key.negated else positives)[accession].add(key.go_id)
    return dict(positives), dict(negations)


def test_one_group_closes_as_the_frame_closes(tmp_path: Path) -> None:
    ontology = read_end_ontology(write_obo(tmp_path / "go.obo", "2016-10-29"))
    positives = {"P": {"GO:0006414", "GO:0006413", "GO:0005515", "GO:0000004"}}
    negations = {"P": {"GO:0006412"}}
    truth, denied = own_graph_frame.end_state(ontology, positives, negations, Counter(), "t0")
    state = group_state(
        Graph(ontology), Namer(ontology), list(enumerate(sorted(positives["P"]))), negations["P"]
    )
    assert state.closed == frozenset().union(*truth["P"].values())
    assert state.denied == frozenset(denied["P"])


def test_presence_window_frame_equals_the_own_graph_truth(tmp_path: Path) -> None:
    folder, _ = scenario_store(tmp_path)
    store = read.open_store(folder)
    early = read_end_ontology(tmp_path / "obo" / "183.obo")
    late = read_end_ontology(write_obo(tmp_path / "edited.obo", "2019-11-01", EDITED))
    for (earlier, later), ontologies in (
        ((160, 172), (early, early)),
        ((172, 183), (early, early)),
        ((183, 194), (early, late)),
    ):
        t0_positives, t0_negations = _end_rows(store, earlier)
        t1_positives, t1_negations = _end_rows(store, later)
        negations = defaultdict(set)
        for found in (t0_negations, t1_negations):
            for accession, ids in found.items():
                negations[accession] |= ids
        inputs = own_graph_frame.OwnGraphInputs(
            ontologies[0], ontologies[1], t0_positives, t1_positives, dict(negations)
        )
        data, _ = own_graph_frame.own_graph_truth(inputs)
        window = window_events(store, earlier, later, ACCESSIONS, ontologies)
        events = window["gains"]
        # Every bucket of the frame, not the gains alone (invariant 9 reads them all).
        for name, bucket in (
            ("known", data.known),
            ("partial_known", data.pk_known),
            ("removed", data.removed),
        ):
            mine_bucket: dict[str, set[str]] = defaultdict(set)
            for row in window[name]:
                mine_bucket[row["accession"]].add(row["term"])
            theirs = {p: set(t) for p, t in bucket.items() if p in ACCESSIONS and t}
            assert dict(mine_bucket) == theirs, (name, earlier, later)
        by_category: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
        for event in events:
            by_category[event["category_t0"]][event["accession"]].add(event["term"])
        assert dict(by_category["no_knowledge"]) == data.nk
        assert dict(by_category["limited_knowledge"]) == data.lk
        assert dict(by_category["partial_knowledge"]) == data.pk
        aspect_of = {**ontologies[1].live}
        gains = own_graph_frame.gains_by_aspect(data.pk, aspect_of)
        frame = own_graph_frame.graph_only_aspects(inputs, gains)
        mine: dict[str, set[str]] = defaultdict(set)
        every: dict[tuple[str, str], set[str]] = defaultdict(set)
        for event in events:
            if event["category_t0"] == "partial_knowledge":
                every[(event["accession"], event["aspect"])].add(event["origin"])
        for (accession, aspect), origins in every.items():
            if origins == {"graph_only"}:
                mine[accession].add(aspect)
        assert {p: set(a) for p, a in frame.items() if a} == dict(mine), (earlier, later)
    last = window_events(store, 183, 194, ACCESSIONS, (early, late))["gains"]
    assert {(e["term"], e["origin"], e["category_t0"]) for e in last if e["accession"] == P1} == {
        ("GO:0006950", "graph_only", "partial_knowledge")
    }
