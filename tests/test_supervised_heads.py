"""Rung 10's supervised heads without a database (:mod:`protea.core.heads`).

What is held here, on the processor and on a tiny synthetic training set
(:mod:`tests.helpers.supervised_heads`):

- the definitions: the grids, the constants ``head.json`` records, the roots;
- the files: a training set and a head's weights read back as written, and every table
  that does not hold refused;
- the nested selection of both heads on the shared folds: each outer fold ``f`` chooses on
  its inner fold ``g(f) = (f + 1) mod 5`` from models trained on the other three folds, its
  fold model trains on every fold but ``f``, and the full model uses the pooled choice; 10a's
  grid gains one decade at an edge its pick fell on, once; 10b's epochs are the argmin of
  the inner curve, a training of ``e`` epochs is the first ``e`` epochs of the curve's run,
  and a choice at the bound doubles the next bound;
- the cluster stage end to end (``python -m protea.core.heads.train``), its refusals of a
  bank or a training set that does not hold, and the apply, which reproduces the stage's
  own scores of its check within 1e-5 and scores a member by the fold model that excluded
  it.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest
import torch

from protea.core import term_frequency
from protea.core.calibration.folds import assign_folds
from protea.core.calibration.nested import FoldLayout
from protea.core.count_map.reading import FLOOR_CUT
from protea.core.heads import definitions as d
from protea.core.heads import train
from protea.core.heads.apply import Head, floor_rows, members_per_model, reproduce_check, scored
from protea.core.heads.files import (
    CHECK_FILE,
    FOLDS_FILE,
    HEAD_RECORD,
    MODELS_FILE,
    TRAINING_MANIFEST,
    HeadArrays,
    HeadInputsRefused,
    models_bytes,
    read_check,
    read_models,
    read_training_set,
    terms_digest,
    write_training_set,
)
from protea.core.heads.fit import (
    HeadData,
    HeadFitRefused,
    fit_logistic_head,
    fit_perceptron_head,
    measure_head,
    selection_loss,
    train_perceptron,
)
from protea.core.heads.networks import from_arrays, scores
from protea.core.operations._supervised_head_records import (
    SupervisedHeadRefused,
    refuse_other_member_folds,
)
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


def test_the_epoch_bound_doubles_only_when_a_choice_reaches_it() -> None:
    assert d.next_epoch_bound(50, [12, 49, 3]) == 50
    assert d.next_epoch_bound(50, [12, 50]) == 100


def test_the_record_names_every_constant_of_each_head() -> None:
    logistic = d.constants("per_term_logistic")
    assert logistic["penalty_grid"] == list(d.PENALTY_GRID)
    assert logistic["maximum_iterations"] == 500
    assert logistic["gradient_tolerance"] == 1e-6
    assert "bias is not penalised" in logistic["penalty"]
    perceptron = d.constants("multilayer_perceptron")
    assert perceptron["epoch_bound"] == 50
    assert (perceptron["hidden_width"], perceptron["dropout"]) == (1024, 0.1)
    for record in (logistic, perceptron):
        assert record["seed"] == d.SEED
        assert record["label_rule"] == d.LABEL_RULE
    with pytest.raises(ValueError, match="unknown head"):
        d.constants("random_forest")


def test_a_head_keeps_five_fold_models_and_the_full_model() -> None:
    assert d.model_names(5) == ("fold-0", "fold-1", "fold-2", "fold-3", "fold-4", "full")


# The files --------------------------------------------------------------------------------


def test_a_training_set_reads_back_as_written(tmp_path: Path) -> None:
    data = world.synthetic()
    world.write_training(tmp_path, data, "0" * 64)
    _, training = read_training_set(tmp_path)
    assert training.accessions == tuple(sorted(a for a, _, _ in data.members))
    assert training.terms == tuple(t for t, _ in world.TERMS)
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
    default_terms = [(t, a, 1) for t, a in world.TERMS]
    files = write_training_set(
        folder,
        members if members is not None else data.members,
        labels if labels is not None else data.labels,
        terms if terms is not None else default_terms,
    )
    manifest["files"] = files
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


def _data(folder: Path, noise: bool = False) -> HeadData:
    """The synthetic training set on the processor, read back from its files."""
    data = world.synthetic(noise=noise)
    world.write_training(folder, data, "0" * 64)
    _, training = read_training_set(folder)
    vectors = np.stack([data.vectors[m] for m in training.md5s])
    return HeadData.of(training, vectors, "cpu")


def _held_to_the_shared_folds(record: dict, count: int = world.COUNT) -> None:
    layout = FoldLayout(count)
    candidates = record["candidates"]
    for entry in record["outer_folds"]:
        fold = entry["fold"]
        assert entry["inner_fold"] == (fold + 1) % count == layout.inner(fold)
        assert entry["training_folds"] == [f for f in range(count) if f != fold]
        assert entry["choice"] == candidates[int(np.argmin(entry["inner_curve"]))]
        assert entry["model"] == f"fold-{fold}"
    pooled = np.sum([e["inner_curve"] for e in record["outer_folds"]], axis=0)
    assert record["full"]["choice"] == candidates[int(np.argmin(pooled))]


def test_the_logistic_head_chooses_its_penalty_nested_in_the_shared_folds(
    tmp_path: Path,
) -> None:
    fitted = fit_logistic_head(_data(tmp_path), world.COUNT)
    record = fitted.record
    _held_to_the_shared_folds(record)
    extended = record["extended"]
    assert record["candidates"] == list(
        d.extended_grid(d.PENALTY_GRID, extended["low"], extended["high"])
    )
    assert sorted(fitted.models) == sorted(d.model_names(world.COUNT))
    assert all(model["converged"] for model in record["models"].values()), record["models"]
    # Five inner fits per candidate, read on the inner fold, are recorded and dropped.
    assert len(record["inner_fits"]) == world.COUNT * len(record["candidates"])


def test_a_penalty_picked_at_an_edge_extends_the_grid_once(tmp_path: Path) -> None:
    # Labels drawn at random: the strongest penalty is the best one, at the grid's top.
    record = fit_logistic_head(_data(tmp_path, noise=True), world.COUNT).record
    assert record["extended"] == {"low": False, "high": True}
    assert record["candidates"] == [*d.PENALTY_GRID, 0.1]


def test_the_perceptron_chooses_its_epochs_on_the_inner_curve_and_doubles_a_bound_reached(
    tmp_path: Path,
) -> None:
    fitted = fit_perceptron_head(_data(tmp_path), world.COUNT, bound=2)
    record = fitted.record
    assert record["candidates"] == [1, 2]
    _held_to_the_shared_folds(record)
    assert all(len(e["inner_curve"]) == 2 for e in record["outer_folds"])
    chosen = [e["choice"] for e in record["outer_folds"]] + [record["full"]["choice"]]
    assert record["argmin_at_the_bound"] == (2 in chosen)
    assert record["next_epoch_bound"] == (4 if 2 in chosen else 2)
    assert sorted(fitted.models) == sorted(d.model_names(world.COUNT))


def test_a_training_of_e_epochs_is_the_first_e_epochs_of_the_curve(tmp_path: Path) -> None:
    data = _data(tmp_path)
    rows = np.flatnonzero(data.folds != 0)
    held = np.flatnonzero(data.folds == 0)
    _, curve = train_perceptron(data, rows, 3, held)
    shorter, _ = train_perceptron(data, rows, 2)
    assert selection_loss(shorter.module, data, held, torch.float32) == pytest.approx(
        curve[1], abs=1e-6
    )


def test_a_fold_without_members_is_refused(tmp_path: Path) -> None:
    data = _data(tmp_path)
    empty = HeadData(**{**data.__dict__, "folds": np.where(data.folds == 4, 3, data.folds)})
    with pytest.raises(HeadFitRefused, match="hold no member"):
        fit_logistic_head(empty, world.COUNT)


def test_a_sample_measures_its_folds_and_projects_the_full_fit(tmp_path: Path) -> None:
    record = measure_head("multilayer_perceptron", _data(tmp_path), world.COUNT, 1, bound=2)
    assert record["outer_folds_measured"] == 1
    assert [f["fold"] for f in record["folds"]] == [0]
    assert record["projected_seconds"] >= 0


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
    assert record["constants"] == d.constants(kind)
    for name in (MODELS_FILE, CHECK_FILE):
        digest = hashlib.sha256((out / name).read_bytes()).hexdigest()
        assert record["outputs"][name]["sha256"] == digest
    head = read_models(out / MODELS_FILE)
    assert head.kind == kind and sorted(head.models) == sorted(d.model_names(world.COUNT))
    assert head.document["terms_sha256"] == terms_digest(head.terms, head.aspects)
    assert head.document["embedding_config_id"] == world.CONFIG_ID
    check = read_check(out / CHECK_FILE)
    # Twenty members of each fold, at most: every member of this tiny set.
    assert len(check.accessions) == 60
    reproduced = reproduce_check(Head.of(head), check)
    assert reproduced["within"], reproduced
    assert reproduced["largest_difference_fold_models"] <= d.PARITY_TOLERANCE
    assert reproduced["largest_difference_full_model"] <= d.PARITY_TOLERANCE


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
        assert score >= FLOOR_CUT and dict(world.TERMS)[go_id] == aspect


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


def test_the_bank_vectors_come_back_in_member_order(tmp_path: Path) -> None:
    data = world.synthetic()
    bank, training = world.write_inputs(tmp_path, data)
    manifest, training_set = read_training_set(training)
    vectors = train.bank_vectors(bank, manifest, training_set.md5s)
    expected = np.stack([data.vectors[m] for m in training_set.md5s])
    np.testing.assert_array_equal(vectors, expected)
    assert vectors.dtype == np.float16
