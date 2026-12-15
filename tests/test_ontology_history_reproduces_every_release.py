"""Invariant 29: every release reproduced.

The facts with bit ``r`` set are exactly the parse of release ``r``'s files (go.obo, and the
go-plus layer's facts go.obo does not state), and the counts per layer and kind the
manifest records equal the facts read back.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from protea.core.ontology_history import read
from protea.core.ontology_history.axis import read_release_list
from protea.core.ontology_history.facts import Layer, kind_name
from protea.core.ontology_history.release import read_release
from tests.helpers.ontology_history import scenario_store


def test_ontology_history_reproduces_every_release(tmp_path: Path) -> None:
    code, folder = scenario_store(tmp_path)
    assert code == 0 and folder is not None
    store = read.open_store(folder)
    releases = read_release_list(tmp_path / "list.tsv", 154)
    assert [r["ordinal"] for r in store.manifest["releases"]] == [0, 1, 2, 3]
    for release in releases:
        parsed = read_release(tmp_path / "archive", release).facts
        stored = read.facts_at(store, release.ordinal)
        assert stored == parsed, release.folder
        counts: dict[str, Counter[str]] = {"go": Counter(), "plus": Counter()}
        for fact in stored:
            counts[Layer(fact.layer).name.lower()][kind_name(fact.kind)] += 1
        recorded = store.manifest["releases"][release.ordinal]["counts"]
        assert recorded == {layer: dict(c) for layer, c in counts.items()}


def test_a_snapshot_reads_the_release_it_pairs_with(tmp_path: Path) -> None:
    _, folder = scenario_store(tmp_path)
    assert folder is not None
    store = read.open_store(folder)
    assert [read.ordinal_of(store, s) for s in (150, 151, 152, 153, 154)] == [0, 1, 2, 2, 3]


def test_the_plus_layer_holds_only_what_go_obo_does_not_state(tmp_path: Path) -> None:
    _, folder = scenario_store(tmp_path)
    assert folder is not None
    store = read.open_store(folder)
    at_one = read.facts_at(store, 1)
    plus = {f[:4] for f in at_one if f.layer == Layer.PLUS}
    go = {f[:4] for f in at_one if f.layer == Layer.GO}
    assert plus and not plus & go
    assert (10, "GO:0000002", "has_participant", "CHEBI:15377") in plus
    # The first release holds no go-plus file: its plus layer is empty, masked, not read.
    assert not {f for f in read.facts_at(store, 0) if f.layer == Layer.PLUS}
    assert store.manifest["releases"][0]["plus_source"] == "none"
    assert [r["plus_source"] for r in store.manifest["releases"]] == ["none", "obo", "obo", "json"]


def test_a_rebuild_from_the_same_sources_is_the_same_store(tmp_path: Path) -> None:
    _, first = scenario_store(tmp_path / "a")
    _, second = scenario_store(tmp_path / "b")
    assert first is not None and second is not None
    one = read.open_store(first).manifest["files"]
    two = read.open_store(second).manifest["files"]
    assert one == two
