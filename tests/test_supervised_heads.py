"""Rung 10's supervised heads without a database (:mod:`protea.core.heads`).

What is held here, on the processor and on a tiny synthetic training set
(:mod:`tests.helpers.supervised_heads`):

- the definitions: the grids, the constants ``head.json`` records (an experimental head's
  pinned to the bytes every such head has recorded, a head by evidence group's naming its
  own label and vocabulary rules), the roots;
- the method codes: a training population and an embedding base that are not the canonical
  ones named in a head's code, the base before the cut, and a label rule or a configuration
  without a name refused;
- the vocabulary: every live term of the cut's ontology but the roots, whether or not a
  member holds it, read from the ontology alone;
- the files: a training set and a head's weights read back as written, and every table
  that does not hold refused, a vocabulary of another rule or digest among them;
- the nested selection of both heads on the shared folds: each outer fold ``f`` chooses on
  its inner fold ``g(f) = (f + 1) mod 5`` from models trained on the other three folds, its
  fold model trains on every fold but ``f``, and the full model uses the pooled choice; a
  choice whose own pick lies at an edge ranges past it, once (10a's grid gains one decade
  on that side, 10b's bound doubles in the same run). The nesting is exact: whatever fold
  ``f``'s labels are, its masks included, and even when they make the terms no member
  held held in fold ``f`` alone or send the pooled pick to an edge, ``S_f``, the
  candidates it ranged over, its curve and ``M_f`` with its scores of fold ``f`` come out
  bit-identical. A term no training protein holds is a column of negatives in 10b's
  training loss, is not fitted by 10a, and is no label of an inner curve's mean, which
  reads the terms the inner training folds hold. 10b's epochs are the argmin of the inner curve, a training of ``e``
  epochs is the first ``e`` epochs of the curve's run, and a curve grown again repeats the
  epochs read; 10a's L-BFGS is capped by the declared evaluations, so its iteration bound,
  not torch's default cap, ends it;
- the cluster stage end to end (``python -m protea.core.heads.train``), its refusals of a
  bank or a training set that does not hold, and of a label rule the head is not fitted on
  by its name, before anything else is read; the load's refusal of models whose vocabulary
  is not the training set's and its description by the head's label rule; and the apply,
  which reproduces the stage's own scores of its check within 1e-5 and scores a member by
  the fold model that excluded it.
"""

from __future__ import annotations

import hashlib
import json
import math
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
import torch

from protea.core import term_frequency
from protea.core._end_ontology import EndOntology
from protea.core.calibration.folds import assign_folds
from protea.core.calibration.nested import FoldLayout
from protea.core.contracts.method import Family, InstanceCut, MethodSpec, Pin
from protea.core.count_map.reading import FLOOR_CUT
from protea.core.heads import definitions as d
from protea.core.heads import fit as fitting
from protea.core.heads import train
from protea.core.heads.apply import Head, floor_rows, members_per_model, reproduce_check, scored
from protea.core.heads.files import (
    CHECK_FILE,
    FOLDS_FILE,
    HEAD_RECORD,
    MODELS_FILE,
    TRAINING_FILES,
    TRAINING_MANIFEST,
    HeadArrays,
    HeadInputsRefused,
    models_bytes,
    read_check,
    read_models,
    read_training_set,
    terms_digest,
    vocabulary_record,
    write_training_set,
)
from protea.core.heads.fit import (
    HeadData,
    HeadFit,
    HeadFitRefused,
    LogisticProblem,
    PerceptronProblem,
    compressed_rows,
    fit_logistic,
    fit_logistic_head,
    fit_perceptron_head,
    measure_head,
    selection_loss,
    terms_held_by,
    train_perceptron,
    widened_epochs,
    widened_penalties,
)
from protea.core.heads.labels import LabelsRefused, cut_labels, cut_vocabulary
from protea.core.heads.networks import MultilayerPerceptron, arrays_of, from_arrays, scores
from protea.core.operations._supervised_head_records import (
    SupervisedHeadRefused,
    refuse_other_member_folds,
)
from protea.core.operations.load_head_weights import refuse_another_head, weights_description
from protea.infrastructure.orm.models.method.method import method_short_name
from tests.helpers import supervised_heads as world

# The definitions --------------------------------------------------------------------------


def test_the_roots_are_the_ones_every_frame_closes_to() -> None:
    assert dict(d.ROOT_OF) == dict(term_frequency.ROOT_OF)
    assert d.ROOTS == frozenset(term_frequency.ROOT_OF.values())


def test_a_grid_gains_one_decade_on_each_side_asked_and_no_other() -> None:
    grid = d.PENALTY_GRID
    assert grid == (1e-6, 1e-5, 1e-4, 1e-3, 1e-2)
    assert d.extended_grid(grid, False, False) == grid
    assert d.extended_grid(grid, True, False) == (1e-7, *grid)
    assert d.extended_grid(grid, False, True) == (*grid, 1e-1)
    assert d.extended_grid(grid, True, True) == (1e-7, *grid, 1e-1)


def test_a_choice_ranges_past_an_edge_only_when_its_own_pick_lies_on_it() -> None:
    grid = d.PENALTY_GRID
    assert widened_penalties(grid, np.array([1.0, 0.5, 0.2, 0.4, 0.9])) == grid
    assert widened_penalties(grid, np.array([0.1, 0.5, 0.2, 0.4, 0.9])) == (1e-7, *grid)
    assert widened_penalties(grid, np.array([1.0, 0.5, 0.2, 0.4, 0.1])) == (*grid, 1e-1)
    epochs = (1, 2, 3)
    assert widened_epochs(epochs, np.array([0.9, 0.5, 0.7])) == epochs
    assert widened_epochs(epochs, np.array([0.9, 0.5, 0.4])) == (1, 2, 3, 4, 5, 6)
    # Ties go to the declared order: a flat curve picks its first point, at no edge but 10a's.
    assert widened_epochs(epochs, np.array([0.5, 0.5, 0.5])) == epochs


def test_the_record_names_every_constant_of_each_head() -> None:
    logistic = d.constants("per_term_logistic")
    assert logistic["penalty_grid"] == list(d.PENALTY_GRID)
    assert logistic["maximum_iterations"] == 500
    assert logistic["maximum_evaluations"] == d.MAXIMUM_EVALUATIONS == 25 * 500
    assert logistic["gradient_tolerance"] == 1e-6
    assert "bias is not penalised" in logistic["penalty"]
    perceptron = d.constants("multilayer_perceptron")
    assert perceptron["epoch_bound"] == 50
    # The record names the bound the fit grew its curves to, not the default.
    assert d.constants("multilayer_perceptron", epoch_bound=100)["epoch_bound"] == 100
    assert (perceptron["hidden_width"], perceptron["dropout"]) == (1024, 0.1)
    for record in (logistic, perceptron):
        assert record["seed"] == d.SEED
        assert record["label_rule"] == d.LABEL_RULE
        assert record["vocabulary_rule"] == d.VOCABULARY_RULE
        assert "the terms the inner fit's training folds hold" in record["selection_loss"]
    # A term no training protein holds: 10b trains its column on negatives, 10a fits it not.
    assert "a column of negatives" in perceptron["training_loss"]
    assert "is not fitted" in logistic["training_loss"]
    assert "a column of negatives" not in logistic["training_loss"]
    with pytest.raises(ValueError, match="unknown head"):
        d.constants("random_forest")


#: The sha256 of each head's constants under the experimental rule, serialized as
#: ``head.json`` serializes its record (sorted keys, indented by two): the bytes every
#: experimental head has recorded, whose ``head.json`` the development store pins by sha256.
EXPERIMENTAL_CONSTANTS_SHA256 = {
    "per_term_logistic": "ae408f1078abf8bed8c25c0e2e50e04e8fcf7ff4598013394dad75789fd5eff1",
    "multilayer_perceptron": "617768bd47bf42221007e74b1bf327e8a28d7ef1dd7acf3000aee33849fa8853",
}


@pytest.mark.parametrize("kind", d.HEAD_KINDS)
def test_an_experimental_heads_constants_keep_the_bytes_every_such_head_recorded(
    kind: str,
) -> None:
    for constants in (d.constants(kind), d.constants(kind, label_rule=d.LABEL_RULE)):
        text = json.dumps(constants, indent=2, sort_keys=True)
        assert hashlib.sha256(text.encode()).hexdigest() == EXPERIMENTAL_CONSTANTS_SHA256[kind]


def test_a_head_by_evidence_group_records_its_own_label_and_vocabulary_rules() -> None:
    rules = ("label_rule", "vocabulary_rule")
    experimental = d.constants("multilayer_perceptron", epoch_bound=7)
    grouped = d.constants("multilayer_perceptron", epoch_bound=7, label_rule=d.EVIDENCE_LABEL_RULE)
    assert (grouped["label_rule"], grouped["vocabulary_rule"]) == (
        d.EVIDENCE_LABEL_RULE,
        d.GROUPED_VOCABULARY_RULE,
    )
    # Every other constant is the experimental head's.
    assert {k: v for k, v in grouped.items() if k not in rules} == {
        k: v for k, v in experimental.items() if k not in rules
    }
    # The per-term logistic stays on the experimental rule; a rule of no head is refused.
    with pytest.raises(ValueError, match="fitted on own_graph_cut_state only"):
        d.constants("per_term_logistic", label_rule=d.EVIDENCE_LABEL_RULE)
    with pytest.raises(ValueError, match="not on 'another_rule'"):
        d.constants("multilayer_perceptron", label_rule="another_rule")


def test_a_head_keeps_five_fold_models_and_the_full_model() -> None:
    assert d.model_names(5) == ("fold-0", "fold-1", "fold-2", "fold-3", "fold-4", "full")


# The vocabulary ---------------------------------------------------------------------------

#: A cut's ontology: the three roots, two live terms of the biological process, one of each
#: other aspect; GO:0000009 is obsolete, so it is no live term, and is replaced by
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
        "GO:0000001": frozenset({d.ROOT_OF["P"]}),
        "GO:0000002": frozenset({"GO:0000001"}),
        "GO:0000003": frozenset({d.ROOT_OF["F"]}),
        "GO:0000004": frozenset({d.ROOT_OF["C"]}),
    },
    alt_ids={},
    replaced_by={"GO:0000009": "GO:0000002"},
)


def test_the_vocabulary_is_every_live_term_of_the_cut_ontology_but_the_roots() -> None:
    # The vocabulary reads the ontology alone: every live term but the roots, those no
    # member holds included, the same whatever the members hold.
    vocabulary = (
        ("GO:0000001", "P"),
        ("GO:0000002", "P"),
        ("GO:0000003", "F"),
        ("GO:0000004", "C"),
    )
    assert cut_vocabulary(_ONTOLOGY) == vocabulary
    labels = cut_labels(_ONTOLOGY, {"A1": {"GO:0000009"}}, {}, ["A1", "A2"])
    assert labels.terms == (
        ("GO:0000001", "P", 1),
        ("GO:0000002", "P", 1),
        ("GO:0000003", "F", 0),
        ("GO:0000004", "C", 0),
    )
    assert labels.record["terms"] == {"P": 2, "F": 1, "C": 1}
    assert labels.record["terms_held"] == {"P": 2, "F": 0, "C": 0}
    other = cut_labels(_ONTOLOGY, {"A2": {"GO:0000003"}}, {}, ["A1", "A2"])
    assert [term[:2] for term in other.terms] == list(vocabulary)
    strange = EndOntology({**_ONTOLOGY.live, "GO:0000005": "X"}, _ONTOLOGY.parents, {}, {})
    with pytest.raises(LabelsRefused, match="which no head reads"):
        cut_vocabulary(strange)


# The files --------------------------------------------------------------------------------


def _unheld_columns() -> list[int]:
    """The vocabulary's columns of the terms no member of the synthetic world holds."""
    return [j for j, term in enumerate(world.VOCABULARY) if term in world.UNHELD]


def test_a_training_set_reads_back_as_written(tmp_path: Path) -> None:
    data = world.synthetic()
    world.write_training(tmp_path, data, "0" * 64)
    _, training = read_training_set(tmp_path)
    assert training.accessions == tuple(sorted(a for a, _, _ in data.members))
    # The vocabulary is the ontology's, the terms no member holds included.
    assert training.terms == tuple(t for t, _ in world.VOCABULARY)
    assert not set(training.positive_columns.tolist()) & set(_unheld_columns())
    assert training.count == world.COUNT
    # The roots carry the mask and are no column of the vocabulary.
    assert training.labelled[:, 2].sum() == 0
    silent = [i for i, a in enumerate(training.accessions) if int(a[1:]) % 7 == 0]
    assert not training.labelled[silent, 0].any()
    assert training.positive_rows.size == len([p for p in data.labels if p[1] not in d.ROOTS])


def _rewritten(tmp_path: Path, members=None, labels=None, terms=None) -> Path:
    data = world.synthetic()
    folder = tmp_path / "training"
    world.write_training(folder, data, "0" * 64)
    manifest = json.loads((folder / TRAINING_MANIFEST).read_text())
    written = sorted(terms if terms is not None else [(t, a, 1) for t, a in world.VOCABULARY])
    files = write_training_set(
        folder,
        members if members is not None else data.members,
        labels if labels is not None else data.labels,
        written,
    )
    manifest["files"] = files
    manifest["vocabulary"] = vocabulary_record([t[0] for t in written], [t[1] for t in written])
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))
    return folder


@pytest.mark.parametrize(
    ("change", "said"),
    [
        pytest.param(
            {"members": [("P00000", "m" * 32, 7)]}, "fold outside", id="fold-out-of-range"
        ),
        pytest.param(
            {"terms": [("GO:0008150", "P", 3)]}, "holds a root", id="root-in-the-vocabulary"
        ),
        pytest.param({"labels": [("Q99999", "GO:0008150")]}, "which is no member", id="stranger"),
        pytest.param(
            {"labels": [("P00001", "GO:0000201")]},
            "whose root it does not hold",
            id="positive-without-its-root",
        ),
        pytest.param(
            {"labels": [("P00001", "GO:0000999")]}, "the vocabulary lacks", id="unknown-term"
        ),
    ],
)
def test_a_training_set_that_does_not_hold_is_refused(
    change: dict, said: str, tmp_path: Path
) -> None:
    folder = _rewritten(tmp_path, **change)
    with pytest.raises(HeadInputsRefused, match=said):
        read_training_set(folder)


def _manifest_changed(folder: Path, change: Any) -> None:
    manifest = json.loads((folder / TRAINING_MANIFEST).read_text())
    change(manifest)
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))


@pytest.mark.parametrize(
    ("change", "said"),
    [
        pytest.param(
            lambda m: m.pop("vocabulary"), "vocabulary rule is None", id="no-vocabulary-recorded"
        ),
        pytest.param(
            lambda m: m["vocabulary"].update(rule="terms_a_member_holds"),
            "vocabulary rule is 'terms_a_member_holds'",
            id="another-rule",
        ),
        pytest.param(
            lambda m: m["vocabulary"].update(sha256="0" * 64),
            "is not the vocabulary the manifest records",
            id="another-digest",
        ),
    ],
)
def test_a_training_set_of_another_vocabulary_is_refused(
    change: Any, said: str, tmp_path: Path
) -> None:
    # A training set exported before the vocabulary was the ontology's records none, and a
    # terms table that is not the vocabulary its manifest records is refused.
    world.write_training(tmp_path, world.synthetic(), "0" * 64)
    _manifest_changed(tmp_path, change)
    with pytest.raises(HeadInputsRefused, match=said):
        read_training_set(tmp_path)
    # The terms a member holds, without the others, are not the vocabulary recorded.
    folder = _rewritten(tmp_path / "held-only", terms=[(t, a, 1) for t, a in world.TERMS])
    _manifest_changed(
        folder,
        lambda m: m.update(
            vocabulary=vocabulary_record(
                [t for t, _ in world.VOCABULARY], [a for _, a in world.VOCABULARY]
            )
        ),
    )
    with pytest.raises(HeadInputsRefused, match="is not the vocabulary the manifest records"):
        read_training_set(folder)


def test_a_training_set_whose_table_changed_or_is_not_complete_is_refused(
    tmp_path: Path,
) -> None:
    data = world.synthetic()
    world.write_training(tmp_path / "measured", data, "0" * 64, status="measurement")
    with pytest.raises(HeadInputsRefused, match="status"):
        read_training_set(tmp_path / "measured")
    world.write_training(tmp_path / "changed", data, "0" * 64)
    table = pq.read_table(tmp_path / "changed" / FOLDS_FILE)
    pq.write_table(table.slice(1), tmp_path / "changed" / FOLDS_FILE)
    with pytest.raises(HeadInputsRefused, match="does not hash"):
        read_training_set(tmp_path / "changed")


def _arrays(count: int = 2) -> HeadArrays:
    rng = np.random.default_rng(1)
    terms = ("GO:0000101", "GO:0000201")
    models = {
        name: {
            "linear.weight": rng.normal(size=(2, 3)).astype(np.float32),
            "linear.bias": rng.normal(size=2).astype(np.float32),
        }
        for name in d.model_names(count)
    }
    return HeadArrays(
        document={"kind": "per_term_logistic", "count": count, "dimension": 3},
        terms=terms,
        aspects=("P", "F"),
        members=("A1", "A2"),
        member_folds=np.array([0, 1]),
        models=models,
    )


def test_a_heads_weights_read_back_as_written_and_others_are_refused() -> None:
    head = _arrays()
    blob = models_bytes(head)
    back = read_models(blob)
    assert back.document["format_version"] == 1
    assert back.terms == head.terms and back.members == head.members
    for name, parameters in head.models.items():
        for key, values in parameters.items():
            np.testing.assert_array_equal(back.models[name][key], values)
    one_short = HeadArrays(**{**head.__dict__, "models": dict(list(head.models.items())[:-1])})
    with pytest.raises(HeadInputsRefused, match="lack models"):
        read_models(models_bytes(one_short))
    other = HeadArrays(**{**head.__dict__, "document": {**head.document, "count": 1}})
    with pytest.raises(HeadInputsRefused, match="no head has"):
        read_models(models_bytes(other))


def test_a_member_in_another_fold_than_the_assignment_gives_is_refused() -> None:
    members = ("A1", "A2")
    assignment = assign_folds([(a, f"md5-{a}") for a in members], seed="ladder-folds-1", count=2)
    held = assignment.folds_of(list(members))
    head = HeadArrays(**{**_arrays().__dict__, "member_folds": held})
    assert refuse_other_member_folds(head, assignment) == 2
    moved = HeadArrays(**{**head.__dict__, "member_folds": 1 - held})
    with pytest.raises(SupervisedHeadRefused, match="sit in another fold"):
        refuse_other_member_folds(moved, assignment)


# The nested fit ---------------------------------------------------------------------------


def _data(folder: Path, **drawn: Any) -> HeadData:
    """The synthetic training set on the processor, read back from its files; ``drawn``
    asks :func:`tests.helpers.supervised_heads.synthetic` for another draw."""
    data = world.synthetic(**drawn)
    world.write_training(folder, data, "0" * 64)
    _, training = read_training_set(folder)
    vectors = np.stack([data.vectors[m] for m in training.md5s])
    return HeadData.of(training, vectors, "cpu")


def _held_to_the_shared_folds(record: dict, count: int = world.COUNT) -> None:
    """Each choice is the argmin of its own curve over the candidates it ranged over, and
    the pooled curve sums the fold curves on every candidate they all ranged over."""
    layout = FoldLayout(count)
    entries = record["outer_folds"]
    for entry in entries:
        fold = entry["fold"]
        assert entry["inner_fold"] == (fold + 1) % count == layout.inner(fold)
        assert entry["training_folds"] == [f for f in range(count) if f != fold]
        ranged = entry["candidates"]
        assert set(ranged) <= set(record["candidates"])
        assert len(entry["inner_curve"]) == len(ranged)
        assert entry["choice"] == ranged[int(np.argmin(entry["inner_curve"]))]
        assert entry["model"] == f"fold-{fold}"
    full = record["full"]
    assert full["choice"] == full["candidates"][int(np.argmin(full["pooled_curve"]))]
    for value, candidate in zip(full["pooled_curve"], full["candidates"], strict=True):
        if all(candidate in e["candidates"] for e in entries):
            summed = sum(e["inner_curve"][e["candidates"].index(candidate)] for e in entries)
            assert value == pytest.approx(summed, rel=1e-12)


def _other_labels(data: HeadData, fold: int) -> HeadData:
    """``data`` with every labelled pair of ``fold``'s members flipped, their masks kept."""
    rows = torch.from_numpy(np.flatnonzero(data.folds == fold))
    positives = data.dense_positives().clone()
    positives[rows] = positives[rows] ^ data.mask(rows)
    return data.with_positives(positives)


def _every_label_changed(data: HeadData, fold: int) -> HeadData:
    """``data`` with every label of ``fold``'s members changed: each member labelled in the
    aspects it was silent in and silent in the others, and holding, in the aspects it is now
    labelled in, every term it did not hold."""
    rows = torch.from_numpy(np.flatnonzero(data.folds == fold))
    labelled = data.labelled.clone()
    labelled[rows] = ~labelled[rows]
    changed = HeadData(**{**data.__dict__, "labelled": labelled})
    positives = changed.dense_positives().clone()
    positives[rows] = ~positives[rows] & changed.mask(rows)
    return changed.with_positives(positives)


def _fitted(kind: str, data: HeadData) -> HeadFit:
    """The nested fit of ``kind`` on ``data``; 10b's curves grown to two epochs."""
    if kind == "per_term_logistic":
        return fit_logistic_head(data, world.COUNT)
    return fit_perceptron_head(data, world.COUNT, bound=2)


def _inner_fits_of(record: dict, fold: int) -> dict[float, dict]:
    """One outer fold's inner fits by penalty, as 10a's record keeps them, without times."""
    return {
        fit["penalty"]: {key: value for key, value in fit.items() if key != "seconds"}
        for fit in record.get("inner_fits", [])
        if fit["fold"] == fold
    }


def _out_of_fold_scores(kind: str, fitted: HeadFit, data: HeadData, fold: int) -> np.ndarray:
    """The scores of ``fold``'s members by its fold model, from the arrays a head stores."""
    module = from_arrays(kind, arrays_of(kind, fitted.models[d.fold_model(fold)]))
    members = torch.from_numpy(np.flatnonzero(data.folds == fold))
    return scores(module, data.vectors[members].numpy())


def _own_choice(record: dict, fold: int) -> tuple:
    entry = record["outer_folds"][fold]
    return entry["choice"], entry["candidates"], entry["inner_curve"]


def test_the_logistic_head_chooses_its_penalty_nested_in_the_shared_folds(
    tmp_path: Path,
) -> None:
    fitted = fit_logistic_head(_data(tmp_path), world.COUNT)
    record = fitted.record
    _held_to_the_shared_folds(record)
    assert record["grid"] == list(d.PENALTY_GRID)
    extended = record["extended"]
    assert record["candidates"] == list(
        d.extended_grid(d.PENALTY_GRID, extended["low"], extended["high"])
    )
    for entry in [*record["outer_folds"], record["full"]]:
        sides = entry["extended"]
        assert entry["candidates"] == list(
            d.extended_grid(d.PENALTY_GRID, sides["low"], sides["high"])
        )
    assert sorted(fitted.models) == sorted(d.model_names(world.COUNT))
    assert all(model["converged"] for model in record["models"].values()), record["models"]
    # The inner fits each fold's choice read, on its inner fold, are recorded and dropped.
    fitted_on = {(fit["fold"], fit["penalty"]) for fit in record["inner_fits"]}
    assert len(fitted_on) == len(record["inner_fits"])
    for entry in record["outer_folds"]:
        assert {(entry["fold"], c) for c in entry["candidates"]} <= fitted_on


def test_a_penalty_picked_at_an_edge_extends_the_grid_once(tmp_path: Path) -> None:
    # Labels drawn at random: the strongest penalty is the best one, at the grid's top.
    record = fit_logistic_head(_data(tmp_path, noise=True), world.COUNT).record
    assert record["extended"] == {"low": False, "high": True}
    assert record["candidates"] == [*d.PENALTY_GRID, 0.1]
    for entry in [*record["outer_folds"], record["full"]]:
        assert entry["extended"] == {"low": False, "high": True}
        assert entry["candidates"] == [*d.PENALTY_GRID, 0.1]


@pytest.mark.parametrize("kind", d.HEAD_KINDS)
def test_the_labels_of_a_fold_move_neither_its_choice_nor_its_fold_models_scores(
    kind: str, tmp_path: Path
) -> None:
    # The provenance test of the heads, exact. Every label of fold f changes, its masks
    # included, and the terms no member held become held in fold f alone: the case in which
    # a term list read from the labels reached the fits behind S_f and M_f. The vocabulary
    # is the ontology's, so S_f's choice, the candidates it ranged over, its curve and its
    # inner fits, M_f's parameters and its scores of fold f on every term come out
    # bit-identical, while the choices and the full model, which read fold f, move.
    fold = 2
    data = _data(tmp_path)
    changed = _every_label_changed(data, fold)
    unheld = _unheld_columns()
    assert not terms_held_by(data, np.arange(data.folds.size))[unheld].any()
    assert terms_held_by(changed, np.flatnonzero(data.folds == fold))[unheld].all()
    assert not terms_held_by(changed, np.flatnonzero(data.folds != fold))[unheld].any()
    before, after = _fitted(kind, data), _fitted(kind, changed)
    assert after.record["outer_folds"][fold] == before.record["outer_folds"][fold]
    # 10a's inner fits of fold f: those behind S_f, and any other the pooled choice grew in
    # both runs (it may extend the grid in one run only), are the same fits.
    kept, grown = _inner_fits_of(before.record, fold), _inner_fits_of(after.record, fold)
    if kind == "per_term_logistic":
        assert set(before.record["outer_folds"][fold]["candidates"]) <= set(kept) & set(grown)
    assert all(kept[penalty] == grown[penalty] for penalty in set(kept) & set(grown))
    model = d.fold_model(fold)
    weights, weights_after = before.models[model].state_dict(), after.models[model].state_dict()
    assert all(torch.equal(weights[name], weights_after[name]) for name in weights)
    left_out = _out_of_fold_scores(kind, before, data, fold)
    assert left_out.shape == (int(np.sum(data.folds == fold)), len(world.VOCABULARY))
    assert np.array_equal(_out_of_fold_scores(kind, after, changed, fold), left_out)
    reading = [f for f in range(world.COUNT) if f != fold]
    assert any(_own_choice(before.record, f) != _own_choice(after.record, f) for f in reading)
    full, full_after = before.models[d.FULL_MODEL].state_dict(), after.models[d.FULL_MODEL]
    assert not all(torch.equal(full[name], full_after.state_dict()[name]) for name in full)


#: A draw of the synthetic world on which no choice of 10a lies at an edge of the grid.
_INTERIOR_DRAW = 4


def test_a_pooled_pick_sent_to_an_edge_by_a_folds_labels_leaves_that_folds_choice_alone(
    tmp_path: Path,
) -> None:
    # The provenance test with the widening at stake. On this draw no choice of 10a lies at
    # an edge; flipping every labelled pair of fold f sends the pooled pick to the grid's
    # top edge while S_f's own pick stays inside. The full choice ranges past the edge and
    # S_f does not: its choice and its inner curve stay as they were. A grid widened for
    # every choice once any pick reached an edge would have widened S_f here.
    fold = 2
    data = _data(tmp_path, seed=_INTERIOR_DRAW)
    before = fit_logistic_head(data, world.COUNT).record
    after = fit_logistic_head(_other_labels(data, fold), world.COUNT).record
    assert before["extended"] == {"low": False, "high": False}
    own, own_before = after["outer_folds"][fold], before["outer_folds"][fold]
    assert (own["choice"], own["inner_curve"]) == (own_before["choice"], own_before["inner_curve"])
    assert after["full"]["extended"] == {"low": False, "high": True}
    assert own["extended"] == {"low": False, "high": False}
    assert own["candidates"] == own_before["candidates"] == list(d.PENALTY_GRID)


def _mean_by_hand(
    module: torch.nn.Module, data: HeadData, rows: np.ndarray, columns: np.ndarray
) -> float:
    """The per-label mean binary cross-entropy of ``rows`` over ``columns``, in numpy: per
    term, the mean over the rows labelled in its aspect, then the mean over the terms."""
    index = torch.from_numpy(rows)
    dtype = next(module.parameters()).dtype
    module.eval()
    with torch.no_grad():
        logits = module(data.vectors[index].to(dtype)).to(torch.float64).numpy()
    labels = data.positives_of(index).numpy().astype(np.float64)
    mask = data.mask(index).numpy()
    loss = np.logaddexp(0.0, logits) - labels * logits
    return float(np.mean([loss[mask[:, j], j].mean() for j in columns if mask[:, j].any()]))


def _curve(kind: str, data: HeadData, fold: int) -> list[float]:
    """The inner curve of ``fold`` over the grid's candidates (10b's to two epochs)."""
    layout = FoldLayout(world.COUNT)
    if kind == "per_term_logistic":
        problem = LogisticProblem(data, layout)
        return [problem.inner_loss(fold, penalty) for penalty in d.PENALTY_GRID]
    perceptron = PerceptronProblem(data, layout, bound=2)
    return [perceptron.inner_loss(fold, epochs) for epochs in (1, 2)]


@pytest.mark.parametrize("kind", d.HEAD_KINDS)
def test_an_inner_curve_averages_over_the_terms_its_training_folds_hold(
    kind: str, tmp_path: Path
) -> None:
    # The selection mean reads the terms with a positive in the inner fit's training folds,
    # which never include fold f: the terms no member holds are left out of it. A label the
    # inner fold gains on such a term moves no curve; one on a term those folds hold does.
    fold = 0
    data = _data(tmp_path)
    layout = FoldLayout(world.COUNT)
    training = np.flatnonzero(np.isin(data.folds, layout.inner_training(fold)))
    inner = np.flatnonzero(data.folds == layout.inner(fold))
    columns = terms_held_by(data, training)
    unheld = _unheld_columns()
    assert int(columns.sum()) == len(world.TERMS) and not columns[unheld].any()
    if kind == "per_term_logistic":
        module: torch.nn.Module = fit_logistic(data, training, d.PENALTY_GRID[0]).module
    else:
        module = train_perceptron(data, training, 1)[0].module
    curve = _curve(kind, data, fold)
    read = np.flatnonzero(columns.numpy())
    assert curve[0] == pytest.approx(_mean_by_hand(module, data, inner, read), rel=1e-6)
    every = np.arange(len(world.VOCABULARY))
    assert curve[0] != pytest.approx(_mean_by_hand(module, data, inner, every), rel=1e-6)
    # One member of the inner fold, labelled in both aspects, gains the terms no member
    # holds: no curve moves. It then loses a term the training folds hold: the curve moves.
    member = next(int(i) for i in inner if bool(data.labelled[i, :2].all()))
    gained = data.dense_positives().clone()
    gained[member, unheld] = True
    assert _curve(kind, data.with_positives(gained), fold) == curve
    held = int(np.flatnonzero(gained[member].numpy() & columns.numpy())[0])
    gained[member, held] = False
    assert _curve(kind, data.with_positives(gained), fold) != curve


def test_a_term_no_training_protein_holds_is_left_at_its_start_by_10a(tmp_path: Path) -> None:
    # 10a fits only the terms its rows hold: a term none of them holds keeps zero weights and
    # the logit of 1e-6, so it scores 1e-6 for every protein, under the apply's floor. The
    # terms it fits come out exactly as a fit on the vocabulary without the unheld terms.
    data = _data(tmp_path)
    rows = np.flatnonzero(data.folds != 0)
    unheld = _unheld_columns()
    columns = terms_held_by(data, rows)
    assert not columns[unheld].any()
    model = fit_logistic(data, rows, d.PENALTY_GRID[0])
    assert model.terms_fitted == int(columns.sum()) and model.converged
    fitted = model.module
    assert bool((fitted.linear.weight[unheld] == 0).all())
    assert bool((fitted.linear.bias[unheld] == math.log(1e-6 / (1.0 - 1e-6))).all())
    vectors = data.vectors[torch.from_numpy(rows)].to(torch.float64)
    with torch.no_grad():
        scores = torch.sigmoid(fitted(vectors))[:, unheld]
    assert torch.allclose(scores, torch.full_like(scores, 1e-6), rtol=1e-9, atol=0.0)
    keep = torch.nonzero(columns).squeeze(1)
    narrowed = HeadData(
        **{**data.__dict__, "term_count": int(keep.numel()), "term_aspect": data.term_aspect[keep]}
    )
    without = narrowed.with_positives(data.dense_positives()[:, keep])
    alone = fit_logistic(without, rows, d.PENALTY_GRID[0])
    assert torch.equal(fitted.linear.weight[keep], alone.module.linear.weight)
    assert torch.equal(fitted.linear.bias[keep], alone.module.linear.bias)
    assert (model.iterations, model.evaluations) == (alone.iterations, alone.evaluations)


def test_a_term_no_training_protein_holds_is_trained_on_its_negatives_by_10b(
    tmp_path: Path,
) -> None:
    # 10b trains every output row: a term none of the fit's training proteins holds is a row
    # of negatives, which the training moves down from its random start, about one half.
    data = _data(tmp_path)
    rows = np.flatnonzero(data.folds != 0)
    unheld = _unheld_columns()
    assert not terms_held_by(data, rows)[unheld].any()
    vectors = data.vectors[torch.from_numpy(rows)]
    torch.manual_seed(d.SEED)
    start = MultilayerPerceptron(data.dimension, data.terms).eval()
    trained = train_perceptron(data, rows, 5)[0].module
    with torch.no_grad():
        before = torch.sigmoid(start(vectors))[:, unheld].mean(dim=0)
        after = torch.sigmoid(trained(vectors))[:, unheld].mean(dim=0)
    assert bool((before > 0.4).all()) and bool((after < before - 0.1).all()), (before, after)


def test_the_selection_reads_the_loss_of_an_inner_fit_only(tmp_path: Path) -> None:
    # A fold model's or the full model's loss is never read by the selection: it would have
    # no inner training folds whose terms the mean reads.
    data = _data(tmp_path)
    layout = FoldLayout(world.COUNT)
    rows = np.flatnonzero(data.folds != 0)
    logistic = LogisticProblem(data, layout)
    with pytest.raises(HeadFitRefused, match="an inner fit only"):
        logistic.loss(logistic.fit(rows, d.PENALTY_GRID[0]), rows)
    perceptron = PerceptronProblem(data, layout, bound=2)
    with pytest.raises(HeadFitRefused, match="an inner fit only"):
        perceptron.loss(perceptron.fit(rows, 1), rows)


def test_the_perceptron_chooses_its_epochs_on_the_inner_curve_and_doubles_a_bound_reached(
    tmp_path: Path,
) -> None:
    fitted = fit_perceptron_head(_data(tmp_path), world.COUNT, bound=2)
    record = fitted.record
    assert record["epoch_bound"] == 2
    _held_to_the_shared_folds(record)
    choices = [*record["outer_folds"], record["full"]]
    for entry in choices:
        curve = entry.get("inner_curve") or entry["pooled_curve"]
        # The bound doubles for this choice alone, when its own curve to the bound ends
        # on its least loss.
        reached = int(np.argmin(curve[:2])) == 1
        assert entry["argmin_at_the_bound"] is reached
        assert entry["candidates"] == ([1, 2, 3, 4] if reached else [1, 2])
    assert record["argmin_at_the_bound"] == any(e["argmin_at_the_bound"] for e in choices)
    assert record["candidates"] == ([1, 2, 3, 4] if record["argmin_at_the_bound"] else [1, 2])
    assert record["at_the_bound_after_doubling"] == any(
        e["argmin_at_the_bound"] and e["choice"] == 4 for e in choices
    )
    assert sorted(fitted.models) == sorted(d.model_names(world.COUNT))
    assert record["models"]["full"]["epochs"] == record["full"]["choice"]


def test_a_curve_grown_again_repeats_the_epochs_read_and_refuses_otherwise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = _data(tmp_path)
    layout = FoldLayout(world.COUNT)
    problem = PerceptronProblem(data, layout, bound=2)
    first = [problem.inner_loss(0, epochs) for epochs in (1, 2)]
    assert len(problem.curves[0]) == 2
    # Past the bound the curve is grown again, by one run to twice the bound, in this run.
    assert problem.inner_loss(0, 4) == problem.curves[0][3]
    assert problem.curves[0][:2] == first and len(problem.curves[0]) == 4
    inner = np.flatnonzero(np.isin(data.folds, layout.inner_training(0)))
    held = np.flatnonzero(data.folds == layout.inner(0))
    _, alone = train_perceptron(data, inner, 4, held)
    assert problem.curves[0] == pytest.approx(alone, abs=1e-6)
    with pytest.raises(HeadFitRefused, match="doubled once"):
        problem.inner_loss(0, 5)
    # A longer run that does not repeat the epochs read is refused.
    other = PerceptronProblem(data, layout, bound=2)
    other.inner_loss(1, 1)
    real = fitting.train_perceptron

    def drifted(*args, **kwargs):
        model, curve = real(*args, **kwargs)
        return model, [value + 1e-3 for value in curve]

    monkeypatch.setattr(fitting, "train_perceptron", drifted)
    with pytest.raises(HeadFitRefused, match="does not repeat"):
        other.inner_loss(1, 3)


def test_a_logistic_fit_is_capped_by_the_declared_evaluations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # torch's default cap, five evaluations for every four iterations, can end a fit whose
    # strong Wolfe line searches take several evaluations before its iteration bound does;
    # the fit passes the declared cap instead, twenty-five per iteration, so with no
    # tolerance in reach the iteration bound ends it, and a smaller cap would end it first.
    data = _data(tmp_path)
    rows = np.flatnonzero(data.folds != 0)
    monkeypatch.setattr(d, "MAXIMUM_ITERATIONS", 8)
    monkeypatch.setattr(d, "GRADIENT_TOLERANCE", 0.0)
    assert fit_logistic(data, rows, 1e-4).iterations == 8
    monkeypatch.setattr(d, "MAXIMUM_EVALUATIONS", 3)
    assert fit_logistic(data, rows, 1e-4).iterations < 8


def test_a_training_of_e_epochs_is_the_first_e_epochs_of_the_curve(tmp_path: Path) -> None:
    data = _data(tmp_path)
    rows = np.flatnonzero(data.folds != 0)
    held = np.flatnonzero(data.folds == 0)
    _, curve = train_perceptron(data, rows, 3, held)
    shorter, _ = train_perceptron(data, rows, 2)
    columns = terms_held_by(data, rows)
    assert selection_loss(shorter.module, data, held, torch.float32, columns) == pytest.approx(
        curve[1], abs=1e-6
    )


def test_a_fold_without_members_is_refused(tmp_path: Path) -> None:
    data = _data(tmp_path)
    empty = HeadData(**{**data.__dict__, "folds": np.where(data.folds == 4, 3, data.folds)})
    with pytest.raises(HeadFitRefused, match="hold no member"):
        fit_logistic_head(empty, world.COUNT)


def test_a_sample_measures_its_folds_and_projects_the_full_fit(tmp_path: Path) -> None:
    data = _data(tmp_path)
    record = measure_head("multilayer_perceptron", data, world.COUNT, 2, bound=2)
    assert record["outer_folds_measured"] == 2 and record["epoch_bound"] == 2
    assert [f["fold"] for f in record["folds"]] == [0, 1]
    assert record["projected_seconds"] >= 0
    # Each fold is measured as the full fit chooses it: past the bound only when its own
    # argmin is the bound, and with the same choice.
    full = fit_perceptron_head(data, world.COUNT, bound=2).record
    for measured, entry in zip(record["folds"], full["outer_folds"], strict=False):
        assert measured["candidates"] == entry["candidates"]
        assert measured["choice"] == entry["choice"]
        assert measured["inner_curve"] == pytest.approx(entry["inner_curve"], abs=1e-6)
        assert measured["argmin_at_the_bound"] == entry["argmin_at_the_bound"]
    logistic = measure_head("per_term_logistic", data, world.COUNT, 1)
    assert "epoch_bound" not in logistic
    assert set(d.PENALTY_GRID) <= set(logistic["folds"][0]["candidates"])
    # A sample records each measured fold's inner fits as the full fit does, so whether the
    # small penalties converged is read before the full fit is sized.
    sampled = logistic["folds"][0]["inner_fits"]
    assert [f["penalty"] for f in sampled] == logistic["folds"][0]["candidates"]
    full_inner = {
        f["penalty"]: f
        for f in fit_logistic_head(data, world.COUNT).record["inner_fits"]
        if f["fold"] == 0
    }
    for fit in sampled:
        kept = {k: v for k, v in fit.items() if k != "seconds"}
        assert kept == {
            k: v for k, v in full_inner[fit["penalty"]].items() if k not in ("fold", "seconds")
        }
    with pytest.raises(HeadFitRefused, match="unknown head"):
        measure_head("random_forest", data, world.COUNT, 1)


# The cluster stage and the apply ----------------------------------------------------------


@pytest.fixture
def deterministic(monkeypatch: pytest.MonkeyPatch):
    """The stage's deterministic mode, undone after the test."""
    monkeypatch.setenv("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    before = torch.are_deterministic_algorithms_enabled()
    yield
    torch.use_deterministic_algorithms(before)


def _stage(bank: Path, training: Path, out: Path, kind: str, *extra: str) -> int:
    return train.main(
        [
            "--training",
            str(training),
            "--bank",
            str(bank),
            "--kind",
            kind,
            "--out",
            str(out),
            "--revision",
            "0" * 40,
            "--device",
            "cpu",
            "--epoch-bound",
            "2",
            *extra,
        ]
    )


@pytest.mark.parametrize("kind", d.HEAD_KINDS)
def test_the_stage_writes_six_models_and_the_apply_reproduces_its_check(
    kind: str, tmp_path: Path, deterministic: None
) -> None:
    bank, training = world.write_inputs(tmp_path)
    out = tmp_path / "out" / "211" / kind
    assert _stage(bank, training, out, kind) == 0
    record = json.loads((out / HEAD_RECORD).read_text())
    assert record["status"] == "complete" and record["kind"] == kind
    # The stage grows its curves to the bound it is given (2 here), and records that one.
    assert record["constants"] == d.constants(kind, epoch_bound=2)
    for name in (MODELS_FILE, CHECK_FILE):
        digest = hashlib.sha256((out / name).read_bytes()).hexdigest()
        assert record["outputs"][name]["sha256"] == digest
    head = read_models(out / MODELS_FILE)
    assert head.kind == kind and sorted(head.models) == sorted(d.model_names(world.COUNT))
    assert head.document["terms_sha256"] == terms_digest(head.terms, head.aspects)
    # The head scores the training set's vocabulary, the terms no member holds included.
    vocabulary = json.loads((training / TRAINING_MANIFEST).read_text())["vocabulary"]
    assert head.terms == tuple(t for t, _ in world.VOCABULARY)
    assert record["terms"] == {
        "count": len(world.VOCABULARY),
        "held": len(world.TERMS),
        "sha256": vocabulary["sha256"],
    }
    assert record["constants"]["vocabulary_rule"] == vocabulary["rule"] == d.VOCABULARY_RULE
    assert head.document["embedding_config_id"] == world.CONFIG_ID
    check = read_check(out / CHECK_FILE)
    # Twenty members of each fold, at most: every member of this tiny set.
    assert len(check.accessions) == 60
    reproduced = reproduce_check(Head.of(head), check)
    assert reproduced["within"], reproduced
    assert reproduced["largest_difference_fold_models"] <= d.PARITY_TOLERANCE
    assert reproduced["largest_difference_full_model"] <= d.PARITY_TOLERANCE


def test_the_load_refuses_models_whose_vocabulary_is_not_the_training_sets(
    tmp_path: Path, deterministic: None
) -> None:
    # The load ties the models' vocabulary to their record's digest, and that digest to the
    # vocabulary the training set's manifest records: a head scores the vocabulary of the
    # training set it names, or it is not registered.
    bank, training = world.write_inputs(tmp_path)
    out = tmp_path / "out"
    assert _stage(bank, training, out, "per_term_logistic") == 0
    manifest = json.loads((training / TRAINING_MANIFEST).read_text())
    record = json.loads((out / HEAD_RECORD).read_text())
    head = read_models(out / MODELS_FILE)
    assignment: Any = SimpleNamespace(digest=head.document["fold_assignment_digest"])
    refuse_another_head(head, record, manifest, assignment)
    manifest["vocabulary"]["sha256"] = "0" * 64
    with pytest.raises(SupervisedHeadRefused, match="the training set's vocabulary"):
        refuse_another_head(head, record, manifest, assignment)


def test_the_apply_scores_a_member_by_the_fold_model_that_excluded_it(
    tmp_path: Path, deterministic: None
) -> None:
    bank, training = world.write_inputs(tmp_path)
    out = tmp_path / "out"
    assert _stage(bank, training, out, "per_term_logistic") == 0
    head = Head.of(read_models(out / MODELS_FILE))
    assert head.model_of("P00003") == "fold-3"
    assert head.model_of("Q00001") == "full"
    counts = members_per_model(head.arrays)
    assert counts["full"] == {"trained_on": 60, "left_out": 0}
    assert counts["fold-3"] == {"trained_on": 48, "left_out": 12}
    data = world.synthetic()
    member = next(m for a, m, _ in data.members if a == "P00003")
    vectors = np.stack([data.vectors[member], data.vectors[member]])
    rows = list(scored(head, ["P00003", "Q00001"], vectors))
    fold_model = from_arrays(head.kind, head.arrays.models["fold-3"])
    full_model = from_arrays(head.kind, head.arrays.models["full"])
    np.testing.assert_allclose(rows[0][2], scores(fold_model, vectors[:1])[0])
    np.testing.assert_allclose(rows[1][2], scores(full_model, vectors[:1])[0])
    assert [r[1] for r in rows] == ["fold-3", "full"]
    for accession, go_id, aspect, score, model in floor_rows(head, ["P00003"], vectors[:1]):
        assert (accession, model) == ("P00003", "fold-3")
        assert score >= FLOOR_CUT and dict(world.VOCABULARY)[go_id] == aspect


def test_a_sample_writes_a_measurement_and_no_weights(tmp_path: Path, deterministic: None) -> None:
    bank, training = world.write_inputs(tmp_path)
    out = tmp_path / "out"
    assert _stage(bank, training, out, "multilayer_perceptron", "--outer-folds", "1") == 0
    record = json.loads((out / HEAD_RECORD).read_text())
    assert record["status"] == "measurement"
    assert record["measurement"]["outer_folds_measured"] == 1
    assert not (out / MODELS_FILE).exists() and not (out / CHECK_FILE).exists()


def _tamper_bank_manifest(bank: Path) -> None:
    manifest = bank / f"bank-{world.CONFIG_ID}.json"
    manifest.write_text(manifest.read_text() + " ")


def _tamper_shard(bank: Path) -> None:
    shard = bank / "vectors" / world.CONFIG_ID / "shard-00000.parquet"
    table = pq.read_table(shard)
    pq.write_table(table.slice(1), shard)


def _incomplete_bank(bank: Path, training: Path) -> None:
    data = world.synthetic()
    sha = world.write_bank(bank, data.vectors, status="incomplete")
    world.write_training(training, data, sha)


def _member_without_a_vector(bank: Path, training: Path) -> None:
    data = world.synthetic()
    vectors = dict(list(data.vectors.items())[1:])
    sha = world.write_bank(bank, vectors)
    world.write_training(training, data, sha)


@pytest.mark.parametrize(
    ("spoil", "said"),
    [
        pytest.param(lambda b, t: _tamper_bank_manifest(b), "is not the bank", id="bank-manifest"),
        pytest.param(lambda b, t: _tamper_shard(b), "does not hash", id="bank-shard"),
        pytest.param(_incomplete_bank, "is not complete", id="bank-incomplete"),
        pytest.param(_member_without_a_vector, "have no vector", id="member-without-vector"),
        pytest.param(
            lambda b, t: world.write_training(t, world.synthetic(), "0" * 64, status="measurement"),
            "status",
            id="training-not-complete",
        ),
    ],
)
def test_the_stage_refuses_inputs_that_do_not_hold_and_writes_nothing(
    spoil, said: str, tmp_path: Path, deterministic: None, capsys: pytest.CaptureFixture[str]
) -> None:
    bank, training = world.write_inputs(tmp_path)
    spoil(bank, training)
    out = tmp_path / "out"
    assert _stage(bank, training, out, "per_term_logistic") == 2
    assert said in capsys.readouterr().err
    assert not (out / HEAD_RECORD).exists()


def test_a_heads_folder_is_written_once(
    tmp_path: Path, deterministic: None, capsys: pytest.CaptureFixture[str]
) -> None:
    bank, training = world.write_inputs(tmp_path)
    out = tmp_path / "out"
    out.mkdir()
    (out / HEAD_RECORD).write_text("{}")
    assert _stage(bank, training, out, "per_term_logistic") == 2
    assert "a head is written once" in capsys.readouterr().err
    assert (out / HEAD_RECORD).read_text() == "{}"


@pytest.mark.parametrize(
    ("kind", "change", "said"),
    [
        pytest.param(
            "per_term_logistic",
            {"label_rule": d.EVIDENCE_LABEL_RULE},
            "per_term_logistic is fitted on own_graph_cut_state only",
            id="the-logistic-on-the-evidence-rule",
        ),
        pytest.param(
            "multilayer_perceptron",
            {"label_rule": "another_rule"},
            "names the label rule 'another_rule'",
            id="a-rule-of-no-head",
        ),
        pytest.param(
            "multilayer_perceptron",
            {"label_rule": d.EVIDENCE_LABEL_RULE},
            "vocabulary rule is 'cut_ontology_live_terms', not 'evidence_group_held_terms'",
            id="the-vocabulary-of-another-rule",
        ),
    ],
)
def test_the_stage_refuses_a_label_rule_by_its_name_before_it_reads_anything(
    kind: str,
    change: dict[str, Any],
    said: str,
    tmp_path: Path,
    deterministic: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Only the manifest is left: a refusal that read a table or the bank would say so.
    bank, training = world.write_inputs(tmp_path)
    _manifest_changed(training, lambda manifest: manifest.update(change))
    for name in TRAINING_FILES:
        (training / name).unlink()
    shutil.rmtree(bank)
    out = tmp_path / "out" / "211" / kind
    assert _stage(bank, training, out, kind) == 2
    assert said in capsys.readouterr().err
    assert not out.exists()


def _verified(label_rule: str, terms: int, members: int) -> Any:
    """What the load's description reads of a verified head."""
    record = {"kind": "multilayer_perceptron", "terms": {"count": terms}}
    return SimpleNamespace(
        record={**record, "members": {"count": members}},
        training={"label_rule": label_rule},
        photo=SimpleNamespace(cut_release=211),
    )


def test_the_weights_description_names_the_labels_the_heads_rule_reads() -> None:
    # The experimental words are the ones every experimental head was registered with.
    assert weights_description(_verified(d.LABEL_RULE, 43555, 142502)) == (
        "The supervised head multilayer_perceptron (rung 10b) at cut 211: five fold models "
        "and the full model over 43,555 terms, fitted on 142,502 experimental members' labels "
        "at the cut, nested in the instance's shared folds, on the cluster."
    )
    assert weights_description(_verified(d.EVIDENCE_LABEL_RULE, 116970, 1507641)) == (
        "The supervised head multilayer_perceptron (rung 10b) at cut 211: five fold models "
        "and the full model over 116,970 columns, one block of terms per evidence group, "
        "fitted on 1,507,641 annotated members' labels by evidence group at the cut, nested "
        "in the instance's shared folds, on the cluster."
    )
    with pytest.raises(SupervisedHeadRefused, match="not a rule this revision loads"):
        weights_description(_verified("another_rule", 1, 1))


def test_the_bank_vectors_come_back_in_member_order(tmp_path: Path) -> None:
    data = world.synthetic()
    bank, training = world.write_inputs(tmp_path, data)
    manifest, training_set = read_training_set(training)
    vectors = train.bank_vectors(bank, manifest, training_set.md5s)
    expected = np.stack([data.vectors[m] for m in training_set.md5s])
    np.testing.assert_array_equal(vectors, expected)
    assert vectors.dtype == np.float16


def test_a_heads_code_names_a_population_and_a_label_rule_that_are_not_the_canonical_ones() -> None:
    rule = {"any_of": ["truth"], "sample": {"size": 20_000, "seed": "ladder-toy-heads-1"}}
    # The canonical rule is canonical whatever the counts; no other rule is, even when it
    # happens to choose every experimental member at one cut.
    assert d.population_name(120, 999, {"any_of": ["truth"]}) == d.CANONICAL_POPULATION
    narrower = {"any_of": ["truth"], "none_of": ["curated"]}
    assert d.population_name(120, 120, narrower) == d.population_name(110, 120, narrower)
    assert d.population_name(120, 120, narrower).startswith("members-")
    assert d.population_name(120, 120, rule) != d.CANONICAL_POPULATION
    # A set declared before its job was kept: canonical by its count, refused otherwise.
    assert d.population_name(120, 120, None) == d.CANONICAL_POPULATION
    with pytest.raises(ValueError, match="needs its declaration"):
        d.population_name(100, 120, None)
    one = d.population_name(20_000, 118_957, rule)
    digest = d.declaration_digest(rule)[:8]
    assert one == f"sample-20000-{digest}"
    # One rule names one population at every cut, whatever members it chose there; another
    # seed or another flag rule is another population.
    assert d.population_name(20_000, 142_502, {**rule, "output_name": "at-211"}) == one
    assert d.population_name(20_000, 118_957, {**rule, "any_of": ["truth", "superset"]}) != one
    other = {**rule, "sample": {"size": 20_000, "seed": "another"}}
    assert d.population_name(20_000, 118_957, other) != one
    assert d.population_name(500, 120, {"any_of": ["truth", "superset"]}).startswith("members-")
    # Under the evidence rule no declared set is the canonical population.
    assert d.population_name(120, 120, rule, canonical_possible=False) == f"sample-20000-{digest}"
    plain = d.population_name(120, 120, {"any_of": ["truth"]}, canonical_possible=False)
    assert plain.startswith("members-")
    base = d.CANONICAL_EMBEDDING_BASE
    canonical = d.method_code(
        "per_term_logistic", d.CANONICAL_POPULATION, d.LABEL_RULE, embedding_config_id=base
    )
    assert canonical == d.METHOD_CODE["per_term_logistic"]
    sampled = d.method_code("multilayer_perceptron", one, d.LABEL_RULE, embedding_config_id=base)
    assert sampled == f"multilayer-perceptron-sample-20000-{digest}"
    with pytest.raises(ValueError, match="has no method code"):
        d.method_code(
            "per_term_logistic",
            d.CANONICAL_POPULATION,
            "a-rule-of-no-code",
            embedding_config_id=base,
        )


#: Ankh base cut at 1,022 tokens, the one base besides the canonical one that has a name.
TRUNCATED_BASE = "e7ba37da-c18d-5261-b5b4-49a3093d9d4d"
#: The cuts of the ladder's fitting windows and the window that confirms them.
CUTS = (160, 177, 194, 211)


def _short_names(embedding_config_id: str) -> list[str]:
    """The short names (``Method.from_spec``) of both heads on every experimental member at
    each cut, fitted on ``embedding_config_id``."""
    return [
        method_short_name(
            MethodSpec(
                family=Family.EMBEDDING_RERANKER,
                code=d.method_code(
                    kind,
                    d.CANONICAL_POPULATION,
                    d.LABEL_RULE,
                    embedding_config_id=embedding_config_id,
                ),
                instance=InstanceCut(cut, uuid.UUID(int=cut)),
                recipe={},
                pins=(Pin(d.HEAD_PIN_ROLE, "a" * 64),),
                runtime="native",
                explains=False,
            )
        )
        for cut in CUTS
        for kind in d.HEAD_KINDS
    ]


def test_a_heads_code_names_an_embedding_base_that_is_not_the_canonical_one() -> None:
    # One accepted base adds nothing, the canonical one; every other names itself, and no
    # two bases share a name.
    named = d.EMBEDDING_BASE_CODE
    assert [base for base, part in named.items() if not part] == [d.CANONICAL_EMBEDDING_BASE]
    parts = [part for part in named.values() if part]
    assert len(parts) == len(set(parts))
    assert named[TRUNCATED_BASE] == "ankh-base-1022-tokens"
    # The heads on every experimental member fitted on the canonical base keep their plain
    # names; on Ankh base cut at 1,022 tokens their code names that base, before the cut,
    # where a method's short name ends (ADR-D58).
    assert _short_names(d.CANONICAL_EMBEDDING_BASE) == [
        f"{d.METHOD_CODE[kind]}-{cut}" for cut in CUTS for kind in d.HEAD_KINDS
    ]
    assert _short_names(TRUNCATED_BASE) == [
        "per-term-logistic-ankh-base-1022-tokens-160",
        "multilayer-perceptron-ankh-base-1022-tokens-160",
        "per-term-logistic-ankh-base-1022-tokens-177",
        "multilayer-perceptron-ankh-base-1022-tokens-177",
        "per-term-logistic-ankh-base-1022-tokens-194",
        "multilayer-perceptron-ankh-base-1022-tokens-194",
        "per-term-logistic-ankh-base-1022-tokens-211",
        "multilayer-perceptron-ankh-base-1022-tokens-211",
    ]
    # The base comes last in the code: after a population that is not the canonical one.
    sampled = d.method_code(
        "multilayer_perceptron",
        "sample-20000-1234abcd",
        d.LABEL_RULE,
        embedding_config_id=TRUNCATED_BASE,
    )
    assert sampled == "multilayer-perceptron-sample-20000-1234abcd-ankh-base-1022-tokens"
    # A configuration with no accepted name has no code: it is refused, never named ad hoc.
    with pytest.raises(ValueError, match="has no accepted base name"):
        d.method_code(
            "per_term_logistic",
            d.CANONICAL_POPULATION,
            d.LABEL_RULE,
            embedding_config_id=str(uuid.uuid4()),
        )


def test_the_sparse_positives_read_as_the_dense_matrix_they_replace() -> None:
    # Any batch, in any order, with members of no positive, reads the matrix a dense scatter
    # of the same pairs gives: every loss sees the same labels as before.
    generator = np.random.default_rng(7)
    members, terms = 40, 25
    held = generator.random((members, terms)) < 0.2
    held[[3, 17, 39]] = False
    rows, columns = np.nonzero(held)
    shuffled = generator.permutation(rows.size)
    starts, ordered = compressed_rows(rows[shuffled], columns[shuffled], members)
    data = HeadData(
        vectors=torch.zeros((members, 2)),
        positive_starts=torch.from_numpy(starts),
        positive_columns=torch.from_numpy(ordered),
        term_count=terms,
        labelled=torch.ones((members, len(d.ASPECTS)), dtype=torch.bool),
        term_aspect=torch.zeros(terms, dtype=torch.int64),
        folds=np.zeros(members, dtype=np.int64),
        device=torch.device("cpu"),
    )
    dense = torch.from_numpy(held)
    for batch in (np.arange(members), generator.permutation(members)[:13], np.array([17, 3])):
        index = torch.from_numpy(batch)
        assert torch.equal(data.positives_of(index), dense[index])
    assert torch.equal(data.with_positives(~dense).dense_positives(), ~dense)
