"""The world model's training-set readers and its apply over bundle files.

- :func:`protea.core.world_model.files.ontology` makes the cut's graph from ``terms.parquet``:
  the reflexive ancestors, the roots, the binding subtree, the parents of the term frame,
  and refuses an axis out of ascending GO id order;
- :func:`~protea.core.world_model.files.states` makes the members' state arrays: the closed
  state, its leaves with their evidence classes, the denials by information accretion and
  everything under them;
- :func:`~protea.core.world_model.files.neighbour_lists` ranks each query's donors per aspect;
- :func:`protea.core.world_model.cut_states.cut_states` names the rows, applies the binding
  rule and the ``NOT`` terms, and rebuilds the past from the rows' dates (an undated row
  counts as earlier), inside the cut's state;
- a bundle written and read back scores each target by the cross-fitting rule's model, the
  scores those of the model itself, and refuses another axis or a changed file.
"""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import date
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
import torch

from protea.core._end_ontology import EndOntology
from protea.core.count_map.reading import FLOOR_CUT
from protea.core.world_model import apply, files
from protea.core.world_model.cut_states import DatedRow, cut_states, earlier_date
from protea.core.world_model.definitions import DEFAULT_FRONTS
from protea.core.world_model.examples.batches import ExampleBuilder
from protea.core.world_model.fusion import FusionModel
from protea.core.world_model.network import WorldModel
from tests.helpers.world_model_toy import ToyCut, example_inputs, small_configs, toy_cut

#: A small ontology: the three roots, a binding chain in F, a two-parent term in P.
TERMS = {
    "GO:0003674": ("F", []),
    "GO:0005488": ("F", ["GO:0003674"]),
    "GO:0005515": ("F", ["GO:0005488"]),
    "GO:0005575": ("C", []),
    "GO:0005737": ("C", ["GO:0005575"]),
    "GO:0008150": ("P", []),
    "GO:0009987": ("P", ["GO:0008150"]),
    "GO:0050789": ("P", ["GO:0065007", "GO:0009987"]),
    "GO:0065007": ("P", ["GO:0008150"]),
}
INFORMATION = {"GO:0005737": 2.0, "GO:0050789": 3.0, "GO:0009987": 1.0, "GO:0065007": 0.5}


def _terms(order: list[str] | None = None) -> pa.Table:
    ids = order or sorted(TERMS)
    return pa.table(
        {
            "go_id": ids,
            "aspect": [TERMS[g][0] for g in ids],
            "parents": [TERMS[g][1] for g in ids],
            "information_accretion": [INFORMATION.get(g, 0.25) for g in ids],
        }
    )


class TestTheOntology:
    def test_the_graph_of_the_terms(self) -> None:
        go_ids, graph, frame = files.ontology(_terms())
        index = {g: i for i, g in enumerate(go_ids)}
        regulation = index["GO:0050789"]
        start, end = graph.ancestor_indptr[regulation], graph.ancestor_indptr[regulation + 1]
        expected = {"GO:0050789", "GO:0065007", "GO:0009987", "GO:0008150"}
        assert {go_ids[i] for i in graph.ancestor_indices[start:end]} == expected
        assert [go_ids[r] for r in graph.roots] == ["GO:0008150", "GO:0003674", "GO:0005575"]
        assert [go_ids[i] for i in np.flatnonzero(graph.binding)] == ["GO:0005515"]
        assert len(set(graph.component.tolist())) == len(go_ids)
        parents = frame.parent_indices[
            frame.parent_indptr[regulation] : frame.parent_indptr[regulation + 1]
        ]
        assert {go_ids[p] for p in parents} == {"GO:0065007", "GO:0009987"}
        assert frame.information[index["GO:0050789"]] == np.float32(3.0)

    def test_an_axis_out_of_order_is_refused(self) -> None:
        with pytest.raises(files.TrainingSetRefused, match="ascending"):
            files.ontology(_terms(sorted(TERMS, reverse=True)))


class TestTheStates:
    def test_the_members_states_leaves_classes_and_denials(self) -> None:
        go_ids, graph, frame = files.ontology(_terms())
        index = {g: i for i, g in enumerate(go_ids)}
        closed = {
            "P1": ["GO:0008150", "GO:0009987", "GO:0050789", "GO:0065007"],
            "P2": ["GO:0005575", "GO:0005737"],
        }
        inputs = files.StateInputs(
            members=pa.table({"accession": ["P1", "P2"], "binding_only_function": [False, True]}),
            states=pa.table(
                {
                    "accession": [a for a, ts in closed.items() for _ in ts],
                    "go_id": [t for ts in closed.values() for t in ts],
                }
            ),
            denials=pa.table({"accession": ["P2", "P2"], "go_id": ["GO:0009987", "GO:0065007"]}),
            dated_rows=pa.table(
                {
                    "accession": ["P1", "P1", "P2", "P9"],
                    "go_id": ["GO:0050789", "GO:0050789", "GO:0005737", "GO:0005737"],
                    "code": ["TAS", "HDA", "IDA", "IDA"],
                    "annotation_date": ["20200101", "20210101", "20190101", "20190101"],
                }
            ),
            go_ids=go_ids,
            graph=graph,
            information=frame.information,
        )
        accessions, arrays = files.states(inputs)
        assert accessions == ("P1", "P2")
        assert arrays.binding_only_function.tolist() == [False, True]
        held = arrays.closed_indices[arrays.closed_indptr[0] : arrays.closed_indptr[1]]
        assert sorted(go_ids[t] for t in held) == sorted(closed["P1"])
        assert [go_ids[t] for t in arrays.leaf_indices] == ["GO:0050789", "GO:0005737"]
        assert arrays.leaf_classes.tolist() == [1, 0]
        denied = arrays.denial_indices[arrays.denial_indptr[1] : arrays.denial_indptr[2]]
        assert [go_ids[t] for t in denied] == ["GO:0009987", "GO:0065007"]
        negated = arrays.negated_indices[arrays.negated_indptr[1] : arrays.negated_indptr[2]]
        assert {go_ids[t] for t in negated} == {"GO:0009987", "GO:0065007", "GO:0050789"}
        assert index["GO:0050789"] in negated


def _end_ontology() -> EndOntology:
    return EndOntology(
        live={g: aspect for g, (aspect, _) in TERMS.items()},
        parents={g: frozenset(parents) for g, (_, parents) in TERMS.items() if parents},
        alt_ids={"GO:0099999": "GO:0009987"},
        replaced_by={},
    )


class TestTheCutStates:
    def test_naming_binding_negation_and_the_rebuilt_past(self) -> None:
        rows = [
            DatedRow("P1", "GO:0099999", "IDA", "20150101"),  # an alternative id
            DatedRow("P1", "GO:0050789", "IMP", "20210101"),
            DatedRow("P1", "GO:0005515", "IPI", None),  # binding alone: its F side goes
            DatedRow("P2", "GO:0005737", "IDA", "20200101"),
            DatedRow("P2", "GO:0005515", "IPI", "20200101"),
            DatedRow("P2", "GO:0005488", "IDA", "20200101"),
            DatedRow("P2", "GO:0009987", "EXP", None),
        ]
        last = earlier_date(date(2022, 1, 1), 1096)
        assert last == "20190101"
        states = cut_states(_end_ontology(), rows, {"P2": {"GO:0009987"}}, last)
        assert states.binding_only_function == {"P1"}
        assert states.closed["P1"] == {"GO:0008150", "GO:0009987", "GO:0050789", "GO:0065007"}
        assert states.earlier["P1"] == {"GO:0008150", "GO:0009987"}
        assert "GO:0009987" not in states.closed["P2"]
        assert {"GO:0005515", "GO:0005488", "GO:0003674"} <= states.closed["P2"]
        assert "P2" not in states.earlier or states.earlier["P2"] <= states.closed["P2"]
        assert states.denials == {"P2": frozenset({"GO:0009987"})}
        assert states.counts["undated_rows"] == 2
        assert [r.go_id for r in states.rows if r.accession == "P1"][0] == "GO:0005515"
        assert "GO:0099999" not in {r.go_id for r in states.rows}


class TestTheNeighbourLists:
    def test_each_querys_donors_in_rank_order_per_aspect(self) -> None:
        table = pa.table(
            {
                "accession": ["Q1", "Q1", "Q1", "Q2"],
                "aspect": ["F", "P", "P", "C"],
                "rank": [1, 2, 1, 1],
                "donor_accession": ["D1", "D2", "D1", "D2"],
                "cosine_distance": [0.1, 0.4, 0.2, 0.0],
                "twin": [False, False, False, True],
            }
        )
        lists = files.neighbour_lists(table, ["Q1", "Q2"], ["D1", "D2"])
        assert lists["indptr"].tolist() == [0, 2, 3, 3, 3, 3, 4]
        assert lists["donor"].tolist() == [0, 1, 0, 1]
        assert np.allclose(lists["cosine"], [0.8, 0.6, 0.9, 1.0])
        assert lists["twin"].tolist() == [False, False, False, True]
        with pytest.raises(files.TrainingSetRefused, match="neither queries nor donors"):
            files.neighbour_lists(table, ["Q1"], ["D1", "D2"])


@pytest.fixture(scope="module")
def cut() -> ToyCut:
    return toy_cut()


def _go_ids(cut: ToyCut) -> list[str]:
    return [f"GO:{i:07d}" for i in range(cut.graph.n)]


def _bundle(cut: ToyCut, folder: Path) -> tuple[dict[str, WorldModel], dict]:
    fusion, world, examples = small_configs(DEFAULT_FRONTS)
    models = {}
    for seed, name in enumerate(("fold-0", "fold-1", "full")):
        torch.manual_seed(seed)
        codes = torch.as_tensor(cut.frame.codes)
        information = torch.as_tensor(cut.frame.information)
        models[name] = WorldModel(FusionModel(fusion, codes, information), cut.frame, world)
    record = {
        "axis_sha256": apply.axis_digest(_go_ids(cut)),
        "roots": [int(r) for r in cut.graph.roots],
        "examples": asdict(examples),
    }
    document = apply.write_bundle(folder, models, {"P000": 0, "P001": 1}, record)
    return models, document


def _accessions(cut: ToyCut) -> list[str]:
    return [f"P{i:03d}" for i in range(len(cut.vectors))]


class TestTheApply:
    def test_each_target_is_scored_by_the_rule_s_model(self, cut: ToyCut, tmp_path: Path) -> None:
        models, _ = _bundle(cut, tmp_path)
        bundle = apply.read_bundle(tmp_path, cut.frame, _go_ids(cut))
        assert bundle.example_configuration().compensate_relabel is False
        builder = ExampleBuilder(example_inputs(cut), bundle.example_configuration(), cut=211)
        accessions = _accessions(cut)
        found = {a: (m, s) for a, m, s in apply.scored(bundle, builder, accessions, size=16)}
        assert [found[a][0] for a in ("P000", "P001", "P002")] == ["fold-0", "fold-1", "full"]
        candidates = bundle.candidates()
        assert all(int(r) not in c for c, r in zip(candidates, cut.graph.roots, strict=True))
        # The first block of 16 targets: P000 alone under fold-0, P002 to P015 under the full model.
        for name, rows, accession in (("fold-0", [0], "P000"), ("full", range(2, 16), "P002")):
            (batch,) = builder.application_batches(np.asarray(rows), size=len(rows))
            model = models[name].eval()
            with torch.no_grad():
                slots = model(batch).slots.float()
                queries = model.query_vectors()
                for a, cols in enumerate(candidates):
                    logits = model.sets.block(slots[:, a], queries[torch.as_tensor(cols)])
                    expected = torch.sigmoid(logits).double().numpy()[0]
                    assert np.array_equal(found[accession][1][a], expected)

    def test_the_rows_at_the_floor(self, cut: ToyCut, tmp_path: Path) -> None:
        _bundle(cut, tmp_path)
        bundle = apply.read_bundle(tmp_path, cut.frame, _go_ids(cut))
        builder = ExampleBuilder(example_inputs(cut), bundle.example_configuration(), cut=211)
        rows = list(apply.floor_rows(bundle, builder, _accessions(cut)))
        assert rows and all(score >= FLOOR_CUT for *_, score, _ in rows)
        assert {model for *_, model in rows} == {"fold-0", "fold-1", "full"}

    def test_another_axis_or_a_changed_file_is_refused(self, cut: ToyCut, tmp_path: Path) -> None:
        _bundle(cut, tmp_path)
        with pytest.raises(apply.WorldModelRefused, match="term axis"):
            apply.read_bundle(tmp_path, cut.frame, list(reversed(_go_ids(cut))))
        (tmp_path / "fold-1.pt").write_bytes(b"changed")
        with pytest.raises(apply.WorldModelRefused, match="fold-1.pt"):
            apply.read_bundle(tmp_path, cut.frame, _go_ids(cut))

    def test_a_target_list_of_another_length_is_refused(self, cut: ToyCut, tmp_path: Path) -> None:
        _bundle(cut, tmp_path)
        bundle = apply.read_bundle(tmp_path, cut.frame, _go_ids(cut))
        config = replace(bundle.example_configuration())
        builder = ExampleBuilder(example_inputs(cut), config, cut=211)
        with pytest.raises(apply.WorldModelRefused, match="targets for"):
            list(apply.scored(bundle, builder, _accessions(cut)[:-1]))
