"""A head's training set grouped by evidence: labels in parts, one block of columns per group,
and the cluster stage's head fitted on it, whose record names its own label and vocabulary
rules."""

from __future__ import annotations

import json
import shutil
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import torch

from protea.core._end_ontology import EndOntology
from protea.core.file_stage import file_sha256
from protea.core.heads import definitions as d
from protea.core.heads import train
from protea.core.heads.evidence_labels import (
    EVIDENCE_GROUPS,
    EVIDENCE_LABEL_RULE,
    GroupedLabelsTally,
    cut_labels_by_group,
)
from protea.core.heads.files import (
    GROUP_COLUMN,
    HEAD_RECORD,
    LABELS_FILE,
    TERMS_FILE,
    TRAINING_FILES,
    TRAINING_MANIFEST,
    HeadInputsRefused,
    read_training_set,
    vocabulary_record,
    write_grouped_training_set,
)
from protea.core.heads.fit import HeadData, train_perceptron
from tests.helpers import supervised_heads as world

P, F, C = d.ROOT_OF["P"], d.ROOT_OF["F"], d.ROOT_OF["C"]

_ONTOLOGY = EndOntology(
    live={
        **{root: aspect for aspect, root in d.ROOT_OF.items()},
        "GO:0000001": "P",
        "GO:0000002": "P",
        "GO:0000003": "F",
        "GO:0000004": "C",
        "GO:0000005": "F",
    },
    parents={
        "GO:0000001": frozenset({P}),
        "GO:0000002": frozenset({"GO:0000001"}),
        "GO:0000003": frozenset({F}),
        "GO:0000004": frozenset({C}),
        "GO:0000005": frozenset({F}),
    },
    alt_ids={},
    replaced_by={},
)

#: Five members: A1 in truth and orthology, A2 in orthology, A3 in no group, A4 curated and
#: signature, A5 truth only (denied GO:0000002 by a NOT of any channel).
_POSITIVES = {
    "truth": {"A1": {"GO:0000002"}, "A5": {"GO:0000002", "GO:0000003"}},
    "curated": {"A4": {"GO:0000001"}},
    "orthology_electronic": {"A1": {"GO:0000003"}, "A2": {"GO:0000004", "GO:0000005"}},
    "signature_electronic": {"A4": {"GO:0000005"}},
}
_NEGATIONS = {"A5": {"GO:0000002"}}
_MEMBERS = ["A1", "A2", "A3", "A4", "A5"]


def _parts(size: int) -> list[Any]:
    out = []
    for start in range(0, len(_MEMBERS), size):
        part = _MEMBERS[start : start + size]
        out.append(cut_labels_by_group(_ONTOLOGY, _POSITIVES, _NEGATIONS, part, refuse_empty=False))
    return out


def _tally(size: int) -> GroupedLabelsTally:
    tally = GroupedLabelsTally.of(_ONTOLOGY)
    for part in _parts(size):
        tally.add(part)
    return tally


@pytest.mark.parametrize("size", [1, 2, 5])
def test_the_parts_add_up_to_the_labels_of_the_whole(size: int) -> None:
    whole = cut_labels_by_group(_ONTOLOGY, _POSITIVES, _NEGATIONS, _MEMBERS)
    tally = _tally(size)
    record = tally.closed()
    assert record["parts"] == -(-len(_MEMBERS) // size)
    for key in ("members", "labelled_in_no_group", "triples", "members_denied_a_term"):
        assert record[key] == whole.record[key], key
    assert record["groups"] == whole.record["groups"]
    held = np.asarray([counts for _, _, counts in whole.terms]).T
    assert np.array_equal(tally.held, held)
    assert tally.labelled == ["A1", "A2", "A4", "A5"]


def test_the_block_vocabulary_holds_each_groups_terms_in_the_groups_order() -> None:
    blocks = _tally(2).block_vocabulary()
    assert [b[0] for b in blocks] == sorted((b[0] for b in blocks), key=EVIDENCE_GROUPS.index)
    # A5's GO:0000002 is denied by a NOT, so truth holds it (and GO:0000001) through A1
    # alone; A5 keeps GO:0000003.
    assert blocks[:3] == (
        ("truth", "GO:0000001", "P", 1),
        ("truth", "GO:0000002", "P", 1),
        ("truth", "GO:0000003", "F", 1),
    )
    assert ("curated", "GO:0000002", "P", 0) not in blocks
    assert {b[0] for b in blocks} == {
        "truth",
        "curated",
        "orthology_electronic",
        "signature_electronic",
    }


def _write(folder: Path, size: int = 2, terms: Any = None) -> dict[str, Any]:
    tally = _tally(size)
    record = tally.closed()
    vocabulary = tally.block_vocabulary() if terms is None else terms
    members = [(a, f"md5-{a}", k % 2) for k, a in enumerate(sorted(tally.labelled))]
    files = write_grouped_training_set(
        folder, members, [part.triples for part in _parts(size)], vocabulary
    )
    manifest = {
        "status": "complete",
        "label_rule": EVIDENCE_LABEL_RULE,
        "labels": record,
        "vocabulary": vocabulary_record(
            [t[1] for t in vocabulary], [t[2] for t in vocabulary], [t[0] for t in vocabulary]
        ),
        "folds": {"count": 2},
        "files": files,
    }
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))
    return manifest


def test_a_grouped_set_reads_one_block_of_columns_per_group_each_with_its_own_mask(
    tmp_path: Path,
) -> None:
    manifest = _write(tmp_path)
    assert manifest["vocabulary"]["rule"] == d.GROUPED_VOCABULARY_RULE
    _, training = read_training_set(tmp_path)
    assert training.grouped and training.accessions == ("A1", "A2", "A4", "A5")
    assert training.mask_names == tuple(f"{g}:{a}" for g in EVIDENCE_GROUPS for a in d.ASPECTS)
    column = {
        (g, t): j for j, (g, t) in enumerate(zip(training.groups, training.terms, strict=True))
    }
    held = {
        (training.accessions[r], training.groups[c], training.terms[c])
        for r, c in zip(training.positive_rows, training.positive_columns, strict=True)
    }
    assert ("A1", "truth", "GO:0000002") in held
    assert ("A1", "orthology_electronic", "GO:0000003") in held
    assert ("A5", "truth", "GO:0000002") not in held
    assert len(held) == len(training.positive_rows)
    mask = dict(zip(training.mask_names, training.labelled[0], strict=True))
    # A1: labelled in truth's process and orthology's function, masked everywhere else.
    assert {name for name, on in mask.items() if on} == {"truth:P", "orthology_electronic:F"}
    data = HeadData.of(training, np.zeros((training.members, 3), np.float32), "cpu")
    a1 = data.mask(torch.tensor([0]))[0]
    assert bool(a1[column[("truth", "GO:0000001")]])
    assert not bool(a1[column[("curated", "GO:0000001")]])
    assert not bool(a1[column[("truth", "GO:0000003")]])
    assert data.mask_names == training.mask_names


def test_the_same_inputs_write_the_same_bytes_whatever_the_parts(tmp_path: Path) -> None:
    one, two = tmp_path / "one", tmp_path / "two"
    _write(one, size=1)
    _write(two, size=5)
    assert file_sha256(one / LABELS_FILE) != ""
    _, a = read_training_set(one)
    _, b = read_training_set(two)
    assert np.array_equal(a.positive_rows, b.positive_rows)
    assert np.array_equal(a.positive_columns, b.positive_columns)
    assert np.array_equal(a.labelled, b.labelled)
    for name in TRAINING_FILES:
        if name != LABELS_FILE:
            assert file_sha256(one / name) == file_sha256(two / name)


def test_a_perceptron_trains_on_every_block_at_once(tmp_path: Path) -> None:
    _write(tmp_path)
    _, training = read_training_set(tmp_path)
    vectors = np.random.default_rng(0).normal(size=(training.members, 4)).astype(np.float32)
    data = HeadData.of(training, vectors, "cpu")
    model, _ = train_perceptron(data, np.arange(training.members), 1)
    with torch.no_grad():
        out = model.module(data.vectors)
    assert out.shape == (training.members, len(training.terms))


def _rewrite_terms(folder: Path, table: pa.Table, manifest: dict[str, Any]) -> None:
    pq.write_table(table, folder / TERMS_FILE, compression="zstd")
    manifest["files"][TERMS_FILE]["sha256"] = file_sha256(folder / TERMS_FILE)
    groups = table.column(GROUP_COLUMN).to_pylist()
    terms = table.column("go_id").to_pylist()
    aspects = table.column("aspect").to_pylist()
    manifest["vocabulary"] = vocabulary_record(terms, aspects, groups)
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))


def test_refusals(tmp_path: Path) -> None:
    # Parts out of accession order.
    with pytest.raises(HeadInputsRefused, match="accession order"):
        write_grouped_training_set(
            tmp_path / "w",
            [],
            [[("A2", "GO:0000004", "orthology_electronic")], [("A1", P, "truth")]],
            [],
        )
    # A block whose term a member holds is gone from the vocabulary.
    folder = tmp_path / "missing"
    manifest = _write(folder)
    table = pq.read_table(folder / TERMS_FILE)
    keep = [
        not (g == "truth" and t == "GO:0000001")
        for g, t in zip(
            table.column(GROUP_COLUMN).to_pylist(), table.column("go_id").to_pylist(), strict=True
        )
    ]
    _rewrite_terms(folder, table.filter(pa.array(keep)), manifest)
    with pytest.raises(HeadInputsRefused, match="vocabulary lacks in its group"):
        read_training_set(folder)
    # Blocks out of the groups' order.
    folder = tmp_path / "order"
    manifest = _write(folder)
    table = pq.read_table(folder / TERMS_FILE)
    _rewrite_terms(folder, table.take(pa.array(list(range(table.num_rows))[::-1])), manifest)
    with pytest.raises(HeadInputsRefused, match="block by block"):
        read_training_set(folder)
    # A grouped set whose manifest names no groups.
    folder = tmp_path / "groups"
    manifest = _write(folder)
    manifest["labels"] = {}
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))
    with pytest.raises(HeadInputsRefused, match="names no evidence groups"):
        read_training_set(folder)
    # The ungrouped rule recorded for a grouped table.
    folder = tmp_path / "rule"
    manifest = _write(folder)
    manifest["vocabulary"]["rule"] = d.VOCABULARY_RULE
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest))
    with pytest.raises(HeadInputsRefused, match="export it again"):
        read_training_set(folder)


def test_a_grouped_head_s_weights_keep_each_column_s_group(tmp_path: Path) -> None:
    from protea.core.heads.files import (
        FORMAT_VERSION,
        GROUPED_FORMAT_VERSION,
        HeadArrays,
        models_bytes,
        read_models,
    )
    from protea.core.heads.fit import HeadFitRefused, fit_head

    _write(tmp_path)
    _, training = read_training_set(tmp_path)
    models = {name: {"w": np.zeros(1, np.float32)} for name in d.model_names(2)}
    head = HeadArrays(
        document={"kind": "multilayer_perceptron", "count": 2},
        terms=training.terms,
        aspects=training.aspects,
        members=training.accessions,
        member_folds=training.folds,
        models=models,
        groups=training.groups,
    )
    read = read_models(models_bytes(head))
    assert read.groups == training.groups
    assert read.document["format_version"] == GROUPED_FORMAT_VERSION
    plain = read_models(models_bytes(HeadArrays(**{**head.__dict__, "groups": ()})))
    assert plain.groups == () and plain.document["format_version"] == FORMAT_VERSION
    data = HeadData.of(training, np.zeros((training.members, 2), np.float32), "cpu")
    with pytest.raises(HeadFitRefused, match="experimental label rule only"):
        fit_head("per_term_logistic", data, 2)


def test_a_block_scores_what_the_whole_head_scores_in_its_columns() -> None:
    from protea.core.heads.apply import Head, block_columns, block_of, scored
    from protea.core.heads.files import HeadArrays, HeadInputsRefused
    from protea.core.heads.networks import arrays_of, build

    generator = torch.Generator().manual_seed(3)
    groups = ("truth",) * 3 + ("curated",) * 2 + ("signature_electronic",) * 4
    terms = tuple(f"GO:{k:07d}" for k in range(len(groups)))
    models = {}
    for name in d.model_names(2):
        module = build("multilayer_perceptron", 6, len(groups))
        with torch.no_grad():
            for parameter in module.parameters():
                parameter.copy_(torch.randn(parameter.shape, generator=generator))
        models[name] = arrays_of("multilayer_perceptron", module)
    whole = HeadArrays(
        document={"kind": "multilayer_perceptron", "count": 2, "dimension": 6},
        terms=terms,
        aspects=("P",) * len(groups),
        members=("A1", "A2"),
        member_folds=np.asarray([0, 1]),
        models=models,
        groups=groups,
    )
    vectors = np.random.default_rng(4).normal(size=(4, 6)).astype(np.float16)
    targets = ["A1", "A2", "B1", "B2"]
    full = np.stack([row for _, _, row in scored(Head.of(whole), targets, vectors)])
    for group in ("truth", "curated", "signature_electronic"):
        block = block_of(whole, group)
        columns = block_columns(whole, group)
        assert block.terms == tuple(terms[int(j)] for j in columns)
        assert set(block.groups) == {group}
        rows = np.stack([row for _, _, row in scored(Head.of(block), targets, vectors)])
        # The same arithmetic on fewer output rows: the linear algebra library may pick another
        # kernel, so the sums differ in the last bits (CI saw 1.1e-13 relative).
        np.testing.assert_allclose(rows, full[:, columns], rtol=1e-10, atol=1e-15)
    with pytest.raises(HeadInputsRefused, match="no block of the group"):
        block_of(whole, "phylogenetic")
    with pytest.raises(HeadInputsRefused, match="not grouped"):
        block_of(HeadArrays(**{**whole.__dict__, "groups": ()}), "truth")


def test_a_block_s_method_code_names_its_group_and_the_rule_s_canonical_population() -> None:
    every = d.EVERY_ANNOTATED_MEMBER
    rule = d.EVIDENCE_LABEL_RULE
    assert d.CANONICAL_POPULATION_OF[rule] == every

    def code(
        population: str,
        label_rule: str,
        group: str | None = None,
        base: str = d.CANONICAL_EMBEDDING_BASE,
    ) -> str:
        return d.method_code(
            "multilayer_perceptron", population, label_rule, group, embedding_config_id=base
        )

    # On the canonical base a block's code is the head's and its group's, for every group.
    for group in EVIDENCE_GROUPS:
        assert code(every, rule, group) == f"multilayer-perceptron-{group.replace('_', '-')}"
    assert (
        code("sample-9-abcdef12", rule, "truth") == "multilayer-perceptron-truth-sample-9-abcdef12"
    )
    # On another accepted base, Ankh base cut at 1,022 tokens, the base follows the group.
    truncated = "e7ba37da-c18d-5261-b5b4-49a3093d9d4d"
    assert (
        code(every, rule, "signature_electronic", truncated)
        == "multilayer-perceptron-signature-electronic-ankh-base-1022-tokens"
    )
    # The experimental rule's codes are unchanged, and the two rules never share one.
    assert code(d.CANONICAL_POPULATION, d.LABEL_RULE) == d.METHOD_CODE["multilayer_perceptron"]
    with pytest.raises(ValueError, match="one group's block at a time"):
        code(every, rule)
    with pytest.raises(ValueError, match="one group's block at a time"):
        code(d.CANONICAL_POPULATION, d.LABEL_RULE, "truth")


# The cluster stage on a set grouped by evidence ---------------------------------------------


@pytest.fixture
def deterministic(monkeypatch: pytest.MonkeyPatch):
    """The stage's deterministic mode, undone after the test."""
    monkeypatch.setenv("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    before = torch.are_deterministic_algorithms_enabled()
    yield
    torch.use_deterministic_algorithms(before)


def _grouped_inputs(root: Path) -> tuple[Path, Path]:
    """The synthetic world's bank and its training set grouped by evidence: every label in
    ``truth``, and the labels of every other member again in ``orthology_electronic``."""
    data = world.synthetic()
    bank, training = root / "bank", root / "training"
    manifest = world.write_training(training, data, world.write_bank(bank, data.vectors))
    again = {accession for accession, _, _ in data.members[::2]}
    triples = sorted(
        {(a, go_id, "truth") for a, go_id in data.labels}
        | {(a, go_id, "orthology_electronic") for a, go_id in data.labels if a in again}
    )
    aspect_of, order = dict(world.VOCABULARY), {g: k for k, g in enumerate(EVIDENCE_GROUPS)}
    held = Counter((g, go_id) for _, go_id, g in triples if go_id not in d.ROOTS)
    columns = sorted(held, key=lambda column: (order[column[0]], column[1]))
    vocabulary = [(g, go_id, aspect_of[go_id], held[(g, go_id)]) for g, go_id in columns]
    manifest.update(
        label_rule=EVIDENCE_LABEL_RULE,
        labels={"evidence_groups": list(EVIDENCE_GROUPS)},
        vocabulary=vocabulary_record(
            [c[1] for c in vocabulary], [c[2] for c in vocabulary], [c[0] for c in vocabulary]
        ),
        files=write_grouped_training_set(training, data.members, [triples], vocabulary),
    )
    (training / TRAINING_MANIFEST).write_text(json.dumps(manifest))
    return bank, training


def _stage(bank: Path, training: Path, out: Path, kind: str) -> int:
    arguments = ["--training", str(training), "--bank", str(bank), "--kind", kind]
    arguments += ["--out", str(out), "--revision", "0" * 40, "--device", "cpu"]
    return train.main([*arguments, "--epoch-bound", "2"])


def test_a_head_by_evidence_group_records_its_own_rules_and_10a_is_refused_before_reading(
    tmp_path: Path, deterministic: None, capsys: pytest.CaptureFixture[str]
) -> None:
    bank, training = _grouped_inputs(tmp_path)
    heads = tmp_path / "out" / "211"
    perceptron = heads / f"multilayer_perceptron-{EVIDENCE_LABEL_RULE}"
    assert _stage(bank, training, perceptron, "multilayer_perceptron") == 0
    record = json.loads((perceptron / HEAD_RECORD).read_text())
    assert record["status"] == "complete"
    assert record["training_set"]["label_rule"] == EVIDENCE_LABEL_RULE
    assert record["constants"]["label_rule"] == EVIDENCE_LABEL_RULE
    assert record["constants"]["vocabulary_rule"] == d.GROUPED_VOCABULARY_RULE
    assert record["constants"] == d.constants(
        "multilayer_perceptron", epoch_bound=2, label_rule=EVIDENCE_LABEL_RULE
    )
    # The per-term logistic is refused by the rule's name before it reads anything: with the
    # tables and the bank gone it says no more than that, and it makes no folder.
    for name in TRAINING_FILES:
        (training / name).unlink()
    shutil.rmtree(bank)
    logistic = heads / "per_term_logistic"
    assert _stage(bank, training, logistic, "per_term_logistic") == 2
    assert "per_term_logistic is fitted on own_graph_cut_state only" in capsys.readouterr().err
    assert not logistic.exists()
