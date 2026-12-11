"""Rung 9 through the image: the own-annotation ranker's predict path, run in-process by the verbs.

A bundle is built from synthetic files as the image's ``build`` verb builds one (a
booster trained here on the ranker's features, its inputs, a feature table and the
terms' ancestors) and run through ``verbs.predict`` as the image runs it:

- the rows are the apply's (:func:`protea.core.own_annotation_ranker.apply.ranked_rows`)
  on the same table, in the platform form, the queries in their order;
- a query the table does not name receives no row, and a query's rows depend on its own
  candidates alone: any subset of the queries gives the whole run's rows restricted;
- two runs write the same bytes;
- the inputs must name the booster's features, in its order;
- the method is named by its fit (the fit's code plus ``-container``), and the runtime
  declares every fit by the form of that code: two fits have two codes, and a code of
  another form is refused, the fixed code an earlier revision gave every fit among them,
  by a refusal that names the form.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.method_runtime import own_annotation_ranker as ranker
from protea.core.method_runtime import verbs
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import DECLARED, declaration
from protea.core.method_runtime.own_annotations import OwnTerm
from protea.core.method_runtime.parity import canonical_sha256
from protea.core.own_annotation_ranker.apply import ModelInputs, candidate_ancestry, ranked_rows
from protea.core.own_annotation_ranker.coannotation import coannotation_bound
from protea.core.own_annotation_ranker.features import (
    CATEGORICAL,
    CHANNEL_BIT,
    FEATURE_NAMES,
    CutStatistics,
    OwnRowCount,
    TargetState,
    feature_table,
)
from protea.core.own_annotation_ranker.fit import GridPoint, TrainingRows, train_booster

SNAPSHOT = "5c1a2b3c-0000-4000-8000-000000000211"
#: A fit's code (its weights kind and the first twelve characters of its content digest),
#: and the code of the method that applies it through the image.
FIT = "own-annotation-ranker-0123456789ab"
CODE = f"{FIT}-container"
PHOTO = "cut_photo:4f2c6f0e-8a5b-4b0e-9a3e-2d6f1c0b7a11"
PARENTS = {"B": {"A"}, "C": {"A"}, "D": {"B"}}
ASPECT_OF = {"A": "P", "B": "P", "C": "P", "D": "P", "E": "F"}
INPUTS = ModelInputs(
    features=tuple((n, n) for n in FEATURE_NAMES),
    categories={"t0_category": ("NK", "LK", "PK"), "aspect": ("P", "F", "C"), "organism": (9606,)},
)


def _table() -> pa.Table:
    """Forty targets, each with its own terms among A, B, D (P) and E (F)."""
    bound = coannotation_bound([{"A", "B"}, {"A", "C"}, {"A"}], ["A", "B", "C", "D", "E"])
    cut = CutStatistics(PARENTS, ASPECT_OF, {"A": 3, "B": 1, "C": 1}, {"A": 9, "E": 2}, bound)
    candidates, rows, states = {}, {}, {}
    for i in range(40):
        name = f"Q{i:02d}"
        terms = [OwnTerm("A", "P", ("IEA",), CHANNEL_BIT["orthology_electronic"])]
        if i % 2:
            terms.append(OwnTerm("B", "P", ("ISS",), CHANNEL_BIT["curated"]))
        if i % 3:
            terms.append(OwnTerm("D", "P", ("IBA",), CHANNEL_BIT["phylogenetic"]))
        if i % 5 == 0:
            terms.append(OwnTerm("E", "F", ("IEA",), CHANNEL_BIT["reviewed_field_electronic"]))
        candidates[name] = terms
        rows[name] = [OwnRowCount(t.go_id, t.codes[0], None, 1 + i % 4) for t in terms]
        states[name] = TargetState(
            {"P": frozenset({"A", "C"})} if i % 4 else {},
            {a: ("PK" if i % 4 and a == "P" else "LK" if i % 4 else "NK") for a in "PFC"},
            9606 if i % 7 else 10090,
        )
    return feature_table(candidates, rows, states, cut)


def _booster(path: Path) -> Path:
    rng = np.random.default_rng(3)
    n = 600
    matrix = rng.integers(0, 3, size=(n, len(FEATURE_NAMES))).astype(np.float64)
    labels = (rng.random(n) < 0.3 + 0.2 * matrix[:, FEATURE_NAMES.index("stated_directly")]).astype(
        float
    )
    data = TrainingRows(matrix, labels, np.arange(n) % 5, FEATURE_NAMES, CATEGORICAL)
    train_booster(data, np.arange(n), GridPoint(4, 10), 15).save_model(str(path))
    return path


def _bundle(folder: Path, table: pa.Table, inputs: ModelInputs = INPUTS) -> Path:
    """Build the ranker's bundle from these files, as the image's build verb does."""
    files = folder / "inputs"
    files.mkdir(parents=True)
    _booster(files / ranker.BOOSTER_FILE)
    ranker.write_model_inputs(files / ranker.MODEL_INPUTS_FILE, inputs, {"model_weights_id": "w"})
    pq.write_table(table, files / ranker.CANDIDATES_FILE)
    ranker.write_term_ancestors(
        files / ranker.TERM_ANCESTORS_FILE, [("A", []), ("B", ["A"]), ("D", ["B", "A"]), ("E", [])]
    )
    listed = []
    for name in ranker.FILES:
        blob = (files / name).read_bytes()
        listed.append(BundleInput(name, hashlib.sha256(blob).hexdigest(), len(blob), (PHOTO,)))
    manifest = write_inputs_manifest(files, InputsManifest(CODE, 211, SNAPSHOT, tuple(listed)))
    build_bundle(manifest, folder / "bundle", declaration(CODE))
    return folder / "bundle"


def _predict(bundle: Path, folder: Path, queries: list[str]) -> tuple[list[tuple], bytes]:
    folder.mkdir(parents=True, exist_ok=True)
    fasta = folder / "queries.fasta"
    fasta.write_text("".join(f">{a}\nMA\n" for a in queries))
    tsv = folder / "predictions.tsv"
    verbs.predict(bundle, fasta, tsv)
    lines = tsv.read_text().splitlines()[1:]
    return [
        (p, g, a, float(s)) for p, g, a, s in (line.split("\t") for line in lines)
    ], tsv.read_bytes()


def test_a_fit_is_declared_by_its_code_with_the_four_files() -> None:
    assert ranker.CODE.fullmatch(CODE)
    declared = declaration(CODE)
    assert (declared.code, declared.reproduces) == (CODE, FIT)
    assert [i.path for i in declared.inputs] == list(ranker.FILES)
    assert (declared.family, declared.device, declared.explains) == (
        "explainable-units",
        "cpu",
        False,
    )
    assert declared.applies_weights == "own_annotation_ranker"
    assert not [code for code in DECLARED if code.startswith("own-annotation-ranker")]


def test_two_fits_have_two_codes_and_a_code_of_another_form_is_refused() -> None:
    other = declaration("own-annotation-ranker-ba9876543210-container")
    assert other.code != CODE and other.reproduces == "own-annotation-ranker-ba9876543210"
    for code in (
        "own-annotation-ranker-container",
        FIT,
        "own-annotation-ranker-0123456789AB-container",
        "own-annotation-ranker-0123456789a-container",
        "own-annotation-ranker-0123456789abc-container",
        "regime-calibration-0123456789ab-container",
    ):
        with pytest.raises(BundleRefused, match="declares no method") as refused:
            declaration(code)
        assert ranker.CODE.pattern in str(refused.value)


def test_predict_writes_the_applys_rows_in_query_order(tmp_path: Path) -> None:
    table = _table()
    bundle = _bundle(tmp_path, table)
    queries = ["Q07", "Q00", "QXX", "Q12"]
    rows, _ = _predict(bundle, tmp_path / "run", queries)
    assert [p for p, *_ in rows] == sorted([p for p, *_ in rows], key=lambda p: queries.index(p))
    assert "QXX" not in {p for p, *_ in rows}
    booster, inputs = ranker.read_model(bundle)
    ancestry = candidate_ancestry([("A", []), ("B", ["A"]), ("D", ["B", "A"]), ("E", [])])
    asked = ranker.query_rows(bundle, {q: "" for q in queries})
    expected = [
        (p, g, a, float(f"{s:.9g}")) for p, g, a, s in ranked_rows(booster, inputs, asked, ancestry)
    ]
    assert rows == expected
    # each own term is at least as likely as its own terms below it
    for protein in ("Q07", "Q12"):
        mine = {g: s for p, g, _, s in rows if p == protein}
        assert mine["A"] >= max(mine.get("B", 0.0), mine.get("D", 0.0))


def test_a_querys_rows_are_its_own_and_two_runs_are_the_same_bytes(tmp_path: Path) -> None:
    bundle = _bundle(tmp_path, _table())
    queries = [f"Q{i:02d}" for i in range(40)]
    rows, first = _predict(bundle, tmp_path / "all", queries)
    _, again = _predict(bundle, tmp_path / "again", queries)
    assert first == again
    for name, part in (("head", queries[:13]), ("odd", queries[1::2])):
        alone, _ = _predict(bundle, tmp_path / name, part)
        assert canonical_sha256(alone) == canonical_sha256(rows, set(part))


def test_inputs_that_misname_the_boosters_features_are_refused(tmp_path: Path) -> None:
    swapped = ModelInputs(tuple(reversed(INPUTS.features)), INPUTS.categories)
    bundle = _bundle(tmp_path, _table(), swapped)
    with pytest.raises(ValueError, match="read one column as another"):
        _predict(bundle, tmp_path / "run", ["Q00"])


def test_describe_names_the_files_and_the_resources(tmp_path: Path) -> None:
    document = verbs.describe_document(CODE, _bundle(tmp_path, _table()))
    assert document["method"]["code"] == CODE
    assert [i["path"] for i in document["inputs"]] == list(ranker.FILES)
    assert document["resources"] == {"device": "cpu", "memory_gb": 8}
    stored = json.loads((tmp_path / "bundle" / ranker.MODEL_INPUTS_FILE).read_text())
    assert stored["record"] == {"model_weights_id": "w"}
    with pytest.raises(BundleRefused, match="was built for"):
        verbs.describe_document("own-annotations-nonexp-own-graph-container", tmp_path / "bundle")
