"""The segment encoder's summary variants (``protea.core.own_encoder.summary``, ``.homologous_pairs``).

The learned summary starts as the mean and never reads a segment it does not keep; a
protein's runs of 64 are joined before its summary; a summary variant fine-tunes from a
trained ``segments-with-residues`` encoder (and from no other variant), states its variant
and gives a bank of summaries; the pairs are filtered, deduplicated, banded and capped as
declared, drawn evenly over the bands and read by the variant with pairs, whose record and
identity name them. The earlier variants state none of it. Everything runs on the CPU.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import torch

from protea.core import own_encoder
from protea.core.own_encoder import homologous_pairs, residues, summary, train, vectors
from protea.core.own_encoder.corpus import CorpusRefused, checked_lexicon_cut, read_corpus
from protea.core.own_encoder.model import WIDTH
from protea.core.own_encoder.variants import (
    SEGMENTS,
    SEGMENTS_WITH_RESIDUES,
    SEGMENTS_WITH_RESIDUES_AND_SPREAD,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_FULL_WEIGHT,
    variant_of_record,
)
from tests.test_own_encoder_bank import LEXICON, LONG, SEQUENCES, _bank, _md5, _quiet, _run

SUMMARY = SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY
PAIRS = SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS
FULL_WEIGHT = SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_FULL_WEIGHT
HITS = ("query_md5", "target_md5", "fident", "alnlen", "qcov", "tcov", "evalue", "bits")


def _hits(path: Path, rows: list[tuple]) -> Path:
    columns = list(zip(*rows, strict=True))
    pq.write_table(pa.table({name: list(c) for name, c in zip(HITS, columns, strict=True)}), path)
    return path


def test_the_earlier_variants_state_no_summary_no_pairs_and_no_start() -> None:
    for variant in (SEGMENTS, SEGMENTS_WITH_RESIDUES, SEGMENTS_WITH_RESIDUES_AND_SPREAD):
        assert not {"summary", "pairs", "starts_from"} & set(variant.declared())
    stated = json.loads(json.dumps(PAIRS.declared()))
    assert variant_of_record({"plan": {"variant": stated}}) == PAIRS
    assert stated["starts_from"] == [SEGMENTS_WITH_RESIDUES.name]


def test_the_summary_starts_as_the_mean_and_never_reads_a_segment_it_does_not_keep() -> None:
    torch.manual_seed(0)
    pooling = summary.AttentionPooling(4)
    outputs = torch.randn(3, 5, WIDTH)
    keep = torch.tensor([[1, 1, 1, 0, 0], [1, 0, 1, 0, 1], [1, 1, 1, 1, 1]], dtype=torch.bool)
    with torch.no_grad():
        pooling.queries.zero_()
        mean = (outputs * keep[..., None]).sum(1) / keep.sum(1, keepdim=True)
        assert torch.allclose(pooling(outputs, keep), mean, atol=1e-5)
        pooling.queries.normal_()
        changed = outputs.clone()
        changed[~keep] = torch.randn(int((~keep).sum()), WIDTH)
        assert torch.equal(pooling(outputs, keep), pooling(changed, keep))


def test_a_summary_variants_bank_joins_a_long_proteins_runs(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    cut = checked_lexicon_cut(bank, LEXICON)
    sequences = bank / "sequences.parquet"
    corpus = read_corpus(cut, sorted(cut.shards), None, _quiet, sequences)
    long = corpus.md5.index(LONG)
    model = residues.build_variant(3, SUMMARY)
    with torch.no_grad():
        for parameter in model.target.pooling.parameters():
            parameter.add_(0.01 * torch.randn_like(parameter))
    both = summary.encode_summaries(model.target, corpus, "cpu", 256, SUMMARY, np.array([0, long]))
    alone = summary.encode_summaries(model.target, corpus, "cpu", 256, SUMMARY, np.array([0]))
    assert np.allclose(both[0], alone[0], atol=1e-5)
    start, end, theme = corpus.segments(long)
    codes = corpus.residues_of(long)
    rng = np.random.default_rng(0)
    outputs = []
    with torch.no_grad():
        for run in residues.runs_of(len(theme)):
            item = residues.residue_item(
                (start[run], end[run], theme[run]), codes, rng, SUMMARY, False
            )
            outputs.append(model.target(residues.collate_residues([item], "cpu"))[0])
        joined = torch.cat(outputs)[None]
        expected = model.target.summarize(joined, torch.ones(joined.shape[:2], dtype=torch.bool))
    assert len(theme) == 70 and np.allclose(both[1], expected[0].numpy(), atol=1e-5)


def test_a_summary_variant_fine_tunes_from_the_residue_variant_and_no_other(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    base = train.train_pass(
        _run(tmp_path, bank, "base", plan_steps=1, variant=SEGMENTS_WITH_RESIDUES.name), _quiet
    )
    run = _run(tmp_path, bank, "tuned", plan_steps=2, variant=SUMMARY.name)
    record = train.train_pass(replace_start(run, tmp_path / "base"), _quiet)
    assert record["status"] == "complete" and variant_of_record(record) == SUMMARY
    assert record["initial_encoder"]["model_name"] == base["model_name"]
    assert all("summary_loss" in point for point in record["held_out_curve"])
    started = np.load(tmp_path / "tuned" / "initial-encoder.npz")
    trained = np.load(tmp_path / "base" / "encoder.npz")
    new = set(started.files) - set(trained.files)
    assert new and all(name.startswith("pooling.") for name in new)
    for name in trained.files:
        assert np.array_equal(started[name], trained[name])
    vectors.vectors_pass(
        vectors.VectorsRun(
            bank, LEXICON, run.out, record["encoder"]["sha256"], 0, 999, device="cpu"
        )
    )
    manifest = vectors.manifest_pass(bank, LEXICON, run.out, "rev")
    assert manifest["own_encoder"]["reading"].startswith("the target encoder's learned summary")
    body = own_encoder.configuration(record["encoder"]["sha256"], record)
    assert "learned summary" in body["description"]
    laboratory = train.train_pass(_run(tmp_path, bank, "laboratory", plan_steps=1), _quiet)
    assert laboratory["status"] == "complete"
    refused = _run(tmp_path, bank, "refused", plan_steps=1, variant=SUMMARY.name)
    with pytest.raises(CorpusRefused, match="of the variant segments"):
        train.train_pass(replace_start(refused, tmp_path / "laboratory"), _quiet)


def replace_start(run: train.TrainRun, folder: Path) -> train.TrainRun:
    from dataclasses import replace

    return replace(run, initial_encoder=folder)


def test_the_pairs_are_filtered_deduplicated_banded_and_capped(tmp_path: Path) -> None:
    a, b, c, d = (_md5(SEQUENCES[f"P{i:02d}"]) for i in range(4))
    rows = [
        (a, b, 0.95, 120, 0.9, 0.9, 1e-30, 300.0),
        (b, a, 0.95, 120, 0.9, 0.9, 1e-30, 310.0),  # the same pair, more bits: kept
        (a, c, 0.40, 60, 0.3, 0.2, 1e-8, 80.0),  # long enough
        (a, d, 0.97, 11, 1.0, 1.0, 1e-3, 25.0),  # the e-value bound drops it
        (b, c, 0.25, 30, 0.6, 0.7, 1e-6, 40.0),  # short, but it covers both
        (c, d, 0.80, 30, 0.6, 0.3, 1e-9, 50.0),  # short and covers one side only
        (c, c, 1.00, 200, 1.0, 1.0, 1e-90, 500.0),  # a sequence and itself
    ]
    members = tmp_path / "members.md5"
    members.write_text(f"{a}\n{b}\n{c}\n", encoding="ascii")
    rule = {
        "max_evalue": 1e-5,
        "min_length": 50,
        "min_coverage": 0.5,
        "per_band": 1,
        "band_edges": [0.3, 0.5, 0.7, 0.9],
    }
    out = tmp_path / "pairs.parquet"
    source = ("photo-211", _hits(tmp_path / "hits.parquet", rows), members)
    record = homologous_pairs.prepare([source], out, rule, seed=0)
    counts = record["sources"]["photo-211"]
    assert counts["rows"] == 7 and counts["passing"] == 4 and counts["distinct_pairs"] == 3
    assert counts["distinct_pairs_by_band"] == [1, 1, 0, 0, 1]
    table = pq.read_table(out).to_pylist()
    assert {(r["md5_a"], r["md5_b"], r["band"]) for r in table} == {
        (min(a, b), max(a, b), 4),
        (min(a, c), max(a, c), 1),
        (min(b, c), max(b, c), 0),
    }
    assert next(r["bits"] for r in table if r["band"] == 4) == 310.0
    assert record["sha256"] == homologous_pairs.declared(out)["homologous_pairs"]["sha256"]


def test_a_pair_set_draws_evenly_over_the_bands_that_have_pairs() -> None:
    bands = (np.arange(10), np.array([], dtype=np.int64), np.arange(10, 12))
    pair_set = homologous_pairs.PairSet((), np.zeros((12, 2)), np.zeros((12, 2)), bands)
    drawn = pair_set.draw(np.random.default_rng(0), 9)
    assert len(drawn) == 9 and int((drawn >= 10).sum()) == 4


def test_the_pairs_variant_reads_its_pairs_and_names_them(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    md5s = [_md5(SEQUENCES[f"P{i:02d}"]) for i in range(12)]
    rows = [
        (md5s[i], md5s[i + 1], 0.2 + 0.07 * i, 100, 0.9, 0.9, 1e-20, 100.0 + i) for i in range(11)
    ]
    out = tmp_path / "pairs.parquet"
    rule = {"max_evalue": 1e-5, "min_length": 50, "min_coverage": 0.5, "per_band": 100}
    rule["band_edges"] = [0.3, 0.5, 0.7, 0.9]
    homologous_pairs.prepare([("test", _hits(tmp_path / "h.parquet", rows), None)], out, rule, 0)
    train.train_pass(
        _run(tmp_path, bank, "base", plan_steps=1, variant=SEGMENTS_WITH_RESIDUES.name), _quiet
    )
    run = _run(tmp_path, bank, "paired", plan_steps=2, variant=PAIRS.name, pairs=out)
    with pytest.raises(CorpusRefused, match="homologous pairs"):
        train.train_pass(_run(tmp_path, bank, "unpaired", variant=PAIRS.name), _quiet)
    record = train.train_pass(replace_start(run, tmp_path / "base"), _quiet)
    read = record["homologous_pairs"]["read"]
    assert record["status"] == "complete" and read["pairs"] == 11
    assert read["usable"] + read["sequences_not_found"] <= 11 and read["usable"] >= 9
    state = torch.load(run.out / "state.pt", weights_only=False)
    assert state["identity"]["pairs_sha256"] == record["homologous_pairs"]["sha256"]


def _pairs(tmp_path: Path) -> Path:
    md5s = [_md5(SEQUENCES[f"P{i:02d}"]) for i in range(12)]
    rows = [
        (md5s[i], md5s[i + 1], 0.2 + 0.07 * i, 100, 0.9, 0.9, 1e-20, 100.0 + i) for i in range(11)
    ]
    out = tmp_path / "pairs.parquet"
    rule = {"max_evalue": 1e-5, "min_length": 50, "min_coverage": 0.5, "per_band": 100}
    rule["band_edges"] = [0.3, 0.5, 0.7, 0.9]
    homologous_pairs.prepare([("test", _hits(tmp_path / "h.parquet", rows), None)], out, rule, 0)
    return out


def test_the_full_weight_pairs_variant_continues_a_pairs_encoder_with_every_weight(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    pairs = _pairs(tmp_path)
    train.train_pass(
        _run(tmp_path, bank, "base", plan_steps=1, variant=SEGMENTS_WITH_RESIDUES.name), _quiet
    )
    paired = _run(tmp_path, bank, "paired", plan_steps=1, variant=PAIRS.name, pairs=pairs)
    before = train.train_pass(replace_start(paired, tmp_path / "base"), _quiet)
    run = _run(tmp_path, bank, "full", plan_steps=1, variant=FULL_WEIGHT.name, pairs=pairs)
    record = train.train_pass(replace_start(run, tmp_path / "paired"), _quiet)
    assert record["status"] == "complete" and variant_of_record(record) == FULL_WEIGHT
    assert record["plan"]["variant"]["pairs"]["weight"] == 1.0
    assert record["plan"]["variant"]["starts_from"] == [SEGMENTS_WITH_RESIDUES.name, PAIRS.name]
    assert record["initial_encoder"]["model_name"] == before["model_name"]
    started = np.load(tmp_path / "full" / "initial-encoder.npz")
    trained = np.load(tmp_path / "paired" / "encoder.npz")
    assert set(started.files) == set(trained.files)
    for name in trained.files:
        assert np.array_equal(started[name], trained[name])
