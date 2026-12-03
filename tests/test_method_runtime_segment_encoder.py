"""Rung 12b through the image: the nearest donor in the encoder's space equals the native arm.

The native arm is protea-method's ``pipeline.predict`` over the photo's donors in accession
order, normalised as the platform's reference cache normalises them, searched aspect by
aspect at depth 30 with the target's own accession out, then read by
``score_prediction_set`` at depth 1 with the ``embedding_only`` arithmetic, the denied
terms out. Here that chain runs over every donor of a small cut; the image's predict path,
which searches each aspect's bank first and transfers over the donors it found, must give
the same rows: a donor among the targets does not find itself, a twin of a donor finds the
twin first (the lowest accession among equals), a denied term is out, and a query whose
sequence the bundle holds no vector for receives no row.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from protea_method.pipeline import PredictConfig
from protea_method.pipeline import predict as transfer

from protea.core.disk_cache import _derive_reference_views
from protea.core.file_stage import file_sha256
from protea.core.method_runtime import segment_encoder
from protea.core.method_runtime.bundle import (
    BundleInput,
    InputsManifest,
    build_bundle,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused, score_text
from protea.core.method_runtime.methods import DECLARED
from protea.core.method_runtime.verbs import predict as predict_verb
from protea.core.operations._candidate_scoring import vectorized_scores

CODE = "jepa-segments-6ef9e94010ae-211-every-member-recipe-container"
CONFIGURATION = "jepa-segments/6ef9e94010ae" + "0" * 52
ASPECTS = ("P", "F", "C")
TERMS = {f"GO:{i:07d}": ASPECTS[i % 3] for i in range(1, 19)}

Row = tuple[str, str, str, float]


def _md5(residues: str) -> str:
    return hashlib.md5(residues.encode()).hexdigest()


def _cut(seed: int = 7) -> dict:
    """Twenty donors (D02 and D11 share a sequence), their rows, and five targets.

    T1 and T2 are donors, T3 is D11's twin, T4 is a new sequence, T5 has no vector."""
    rng = np.random.default_rng(seed)
    residues = {f"D{i:02d}": "M" + "ACDEFGHIKLMNPQRSTVWY"[i] * (10 + i) for i in range(20)}
    residues["D11"] = residues["D02"]
    residues |= {"T1": residues["D05"], "T2": residues["D07"], "T3": residues["D11"]}
    residues |= {"T4": "MWWWWYYYY", "T5": "MKKKKKKKK"}
    vectors = {
        _md5(r): rng.normal(size=segment_encoder.WIDTH).astype(np.float16)
        for a, r in residues.items()
        if a != "T5"
    }
    terms = sorted(TERMS)
    donors = []
    for i in range(20):
        accession = f"D{i:02d}"
        for go_id in rng.choice(terms, size=int(rng.integers(1, 6)), replace=False):
            code = str(rng.choice(["IDA", "IEA", "IBA"]))
            donors.append(
                (_md5(residues[accession]), accession, str(go_id), TERMS[go_id], code, "")
            )
    targets = {"T1": "D05", "T2": "D07", "T3": None, "T4": None, "T5": None}
    denied = [("T3", terms[1], TERMS[terms[1]]), ("T4", terms[4], TERMS[terms[4]])]
    return {
        "residues": residues,
        "vectors": vectors,
        "donors": donors,
        "targets": targets,
        "denied": denied,
    }


def _native(cut: dict, depth: int = 30) -> list[Row]:
    """The native arm over every donor: the transfer, then the depth-1 embedding_only reading."""
    donors = sorted({r[1] for r in cut["donors"]})
    md5_of = {r[1]: r[0] for r in cut["donors"]}
    views = _derive_reference_views(
        donors, np.stack([cut["vectors"][md5_of[a]] for a in donors]), need_plain=False
    )
    term_ids = {g: i for i, g in enumerate(sorted(TERMS))}
    annotations: dict[str, list[dict]] = {}
    for _, accession, go_id, _, code, qualifier in sorted(
        cut["donors"], key=lambda r: (r[1], term_ids[r[2]], r[4], r[5])
    ):
        annotations.setdefault(accession, []).append(
            {"go_term_id": term_ids[go_id], "evidence_code": code, "qualifier": qualifier}
        )
    asked = [a for a in sorted(cut["targets"]) if _md5(cut["residues"][a]) in cut["vectors"]]
    rows = transfer(
        query_accessions=asked,
        query_embeddings=np.stack([cut["vectors"][_md5(cut["residues"][a])] for a in asked]).astype(
            np.float32
        ),
        reference_accessions=donors,
        reference_embeddings=views["embeddings_f32_cos"],
        annotations=annotations,
        go_id_map={i: g for g, i in term_ids.items()},
        go_aspect_map={i: TERMS[g] for g, i in term_ids.items()},
        config=PredictConfig(
            k=depth,
            aspect_separated=True,
            compute_v6_features=False,
            pre_normalized=True,
            exclude_self_neighbour=True,
            self_exclusion="accession",
        ),
    )
    denied = {(a, g) for a, g, _ in cut["denied"]}
    kept = [
        r
        for r in rows
        if r["k_position"] <= 1 and (r["protein_accession"], r["go_id"]) not in denied
    ]
    frame = pd.DataFrame(
        {
            "distance": [r["distance"] for r in kept],
            "evidence_code": [r["evidence_code"] for r in kept],
            "taxonomic_distance": np.nan,
            "identity_nw": np.nan,
            "identity_sw": np.nan,
            "neighbor_vote_fraction": [r["neighbor_vote_fraction"] for r in kept],
        }
    )
    embedding_only = SimpleNamespace(
        formula="linear",
        weights={"embedding_similarity": 1.0},
        evidence_weights=None,
        params=None,
    )
    scores = vectorized_scores(frame, embedding_only) if kept else []
    return [
        (r["protein_accession"], r["go_id"], r["aspect"], float(s))
        for r, s in zip(kept, scores, strict=True)
    ]


def _bundle_folder(folder: Path, cut: dict, configuration: str = CONFIGURATION) -> None:
    held = {r[0] for r in cut["donors"]} | {_md5(cut["residues"][a]) for a in cut["targets"]}
    vectors = {m: v for m, v in cut["vectors"].items() if m in held}
    segment_encoder.write_segment_encoder_inputs(
        folder,
        segment_encoder.Retrieval(configuration, 30),
        vectors,
        cut["donors"],
        cut["denied"],
    )


def _lines(rows: Iterable[Row]) -> list[str]:
    return sorted(f"{p}\t{g}\t{a}\t{score_text(s)}" for p, g, a, s in rows)


def _queries(cut: dict, accessions: Iterable[str]) -> dict[str, str]:
    return {a: cut["residues"][a] for a in accessions}


def _predict(folder: Path, queries: dict[str, str]) -> list[Row]:
    return list(
        segment_encoder.predict(folder, queries, configuration="jepa-segments/6ef9e94010ae")
    )


@pytest.mark.parametrize("seed", [7, 11, 23])
def test_the_image_reads_every_target_as_the_native_arm(tmp_path: Path, seed: int) -> None:
    cut = _cut(seed)
    _bundle_folder(tmp_path / "bundle", cut)
    native = _native(cut)
    image = _predict(tmp_path / "bundle", _queries(cut, sorted(cut["targets"])))
    assert native and _lines(image) == _lines(native)


def test_a_donor_does_not_find_itself_and_a_twin_finds_its_twin(tmp_path: Path) -> None:
    """Under the exclusion by accession a query leaves out its own accession only: D05 does
    not find itself, while T1, D05's sequence under another accession, finds D05 at distance
    zero, and D02 finds D11, its twin among the donors."""
    cut = _cut()
    _bundle_folder(tmp_path / "bundle", cut)
    queries = {a: cut["residues"][a] for a in ("D05", "D02", "T1")}
    rows = _predict(tmp_path / "bundle", queries)
    d05_aspects = {r[3] for r in cut["donors"] if r[1] == "D05"}
    d11_aspects = {r[3] for r in cut["donors"] if r[1] == "D11"}
    same = 1.0 - 1e-6  # a distance of zero, up to the float32 normalisation
    assert all(s < same for p, _, _, s in rows if p == "D05")
    assert {a for p, _, a, s in rows if p == "T1" and s > same} == d05_aspects
    assert {a for p, _, a, s in rows if p == "D02" and s > same} == d11_aspects


def test_a_query_reads_alike_alone_and_among_others(tmp_path: Path) -> None:
    cut = _cut()
    _bundle_folder(tmp_path / "bundle", cut)
    every = _predict(tmp_path / "bundle", _queries(cut, sorted(cut["targets"])))
    for target in sorted(cut["targets"]):
        alone = _predict(tmp_path / "bundle", _queries(cut, [target]))
        assert _lines(alone) == _lines(r for r in every if r[0] == target)


def test_a_query_without_a_vector_receives_no_row(tmp_path: Path) -> None:
    cut = _cut()
    _bundle_folder(tmp_path / "bundle", cut)
    rows = _predict(
        tmp_path / "bundle", {"T5": cut["residues"]["T5"], "X9": "", "T4": cut["residues"]["T4"]}
    )
    assert rows and {r[0] for r in rows} == {"T4"}


def test_another_encoder_s_bundle_is_refused(tmp_path: Path) -> None:
    cut = _cut()
    _bundle_folder(tmp_path / "bundle", cut, configuration="jepa-segments/" + "a" * 64)
    with pytest.raises(BundleRefused, match="holds the encoder its code names"):
        _predict(tmp_path / "bundle", _queries(cut, ["T4"]))


def test_a_reading_this_revision_does_not_take_is_refused() -> None:
    with pytest.raises(BundleRefused):
        segment_encoder.Retrieval(CONFIGURATION, 30, depth_read=5)
    with pytest.raises(BundleRefused):
        segment_encoder.Retrieval(CONFIGURATION, 30, self_exclusion="sequence")
    with pytest.raises(BundleRefused):
        segment_encoder.Retrieval(CONFIGURATION, 0)


def test_the_normalisation_and_the_score_are_the_platform_s() -> None:
    rng = np.random.default_rng(3)
    vectors = rng.normal(size=(17, segment_encoder.WIDTH)).astype(np.float16)
    views = _derive_reference_views([str(i) for i in range(17)], vectors, need_plain=False)
    assert np.array_equal(segment_encoder.normalised(vectors), views["embeddings_f32_cos"])
    distances = [-1e-8, 0.0, 0.3, 1.0, 1.7, 2.0, 2.0000002]
    frame = pd.DataFrame(
        {
            "distance": distances,
            "evidence_code": "IDA",
            "taxonomic_distance": np.nan,
            "identity_nw": np.nan,
            "identity_sw": np.nan,
            "neighbor_vote_fraction": 1.0,
        }
    )
    config = SimpleNamespace(
        formula="linear", weights={"embedding_similarity": 1.0}, evidence_weights=None, params=None
    )
    assert [segment_encoder.depth_one_score(d) for d in distances] == list(
        vectorized_scores(frame, config)
    )


def test_the_declared_method_runs_through_the_predict_verb(tmp_path: Path) -> None:
    cut = _cut()
    _bundle_folder(tmp_path / "inputs", cut)
    inputs = tuple(
        BundleInput(
            name,
            file_sha256(tmp_path / "inputs" / name),
            (tmp_path / "inputs" / name).stat().st_size,
        )
        for name in segment_encoder.FILES
    )
    manifest = write_inputs_manifest(
        tmp_path / "inputs", InputsManifest(CODE, 211, "snapshot", inputs)
    )
    build_bundle(manifest, tmp_path / "bundle", DECLARED[CODE])
    fasta = tmp_path / "queries.fasta"
    fasta.write_text("".join(f">{a}\n{cut['residues'][a]}\n" for a in sorted(cut["targets"])))
    record = predict_verb(tmp_path / "bundle", fasta, tmp_path / "out" / "predictions.tsv")
    body = (tmp_path / "out" / "predictions.tsv").read_text().splitlines()[1:]
    assert sorted(body) == _lines(_native(cut))
    assert record["queries"]["read"] == 5 and record["queries"]["with_rows"] == 4
    again = predict_verb(tmp_path / "bundle", fasta, tmp_path / "again" / "predictions.tsv")
    assert again["predictions"] == record["predictions"]


def test_the_declared_code_fits_a_compartment_and_its_short_name() -> None:
    declared = DECLARED[CODE]
    assert declared.family == "world-model" and len(CODE) <= 64 and len(f"{CODE}-211") <= 77
