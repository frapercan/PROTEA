"""The segment encoder's residue variants (``protea.core.own_encoder.residues`` and ``.variants``).

A segment's token adds a summary of its own residues; the context side never reads a
hidden residue nor another segment's; every protein trains, a one-segment protein too;
the spread terms and the probe's statistics measure what they say; a residue variant's
record and bank state the variant, and its bank reads every segment; the laboratory's
arm states no variant and keeps its schedule. Everything runs on the CPU.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest
import torch

from protea.core import own_encoder
from protea.core.file_stage import read_record
from protea.core.own_encoder import residues, steps, train, vectors
from protea.core.own_encoder.corpus import (
    CorpusRefused,
    checked_lexicon_cut,
    checked_sequences,
    read_corpus,
)
from protea.core.own_encoder.model import MAX_SEGMENTS, WIDTH, encoder_from_bytes
from protea.core.own_encoder.variants import (
    RESIDUE_GAP,
    SEGMENTS,
    SEGMENTS_WITH_RESIDUES,
    SEGMENTS_WITH_RESIDUES_AND_SPREAD,
    VariantRefused,
    variant_of_record,
)
from tests.test_own_encoder_bank import LEXICON, LONG, SEQUENCES, _bank, _md5, _quiet, _run

WITH_RESIDUES = SEGMENTS_WITH_RESIDUES.name


def _protein(lengths: list[int], seed: int = 0) -> tuple[tuple[np.ndarray, ...], np.ndarray]:
    """Segments tiling a random sequence of ``sum(lengths)`` residues, and its codes."""
    rng = np.random.default_rng(seed)
    edges = np.concatenate([[0], np.cumsum(lengths)]).astype(np.int64)
    themes = rng.integers(0, 32_768, size=len(lengths)).astype(np.int64)
    codes = rng.integers(1, 22, size=int(edges[-1])).astype(np.uint8)
    return (edges[:-1], edges[1:], themes), codes


# ---------------------------------------------------------------- codes and items


def test_a_residue_letter_has_its_code_and_any_other_letter_one_code() -> None:
    assert residues.residue_codes("ACDEFGHIKLMNPQRSTVWY").tolist() == list(range(1, 21))
    assert residues.residue_codes("acdy").tolist() == [1, 2, 3, 20]
    assert residues.residue_codes("XBZUO*").tolist() == [21] * 6


def test_a_one_segment_protein_trains_on_one_hidden_span_of_its_residues() -> None:
    segments, codes = _protein([200])
    for seed in range(20):
        item = residues.residue_item(
            segments, codes, np.random.default_rng(seed), SEGMENTS_WITH_RESIDUES
        )
        assert not item["hidden"].any() and item["spanned"].tolist() == [True]
        unseen = np.flatnonzero(~item["residue_seen"])
        assert 0.3 * 200 - 1 <= len(unseen) <= 0.5 * 200 + 1
        assert np.array_equal(unseen, np.arange(unseen[0], unseen[0] + len(unseen)))  # one span
    assert np.array_equal(item["residues"], codes)


def test_a_hidden_segment_hides_all_its_residues_and_a_visible_one_at_most_one_span() -> None:
    segments, codes = _protein([40, 60, 50, 30, 80, 20, 70, 45, 55, 35])
    item = residues.residue_item(segments, codes, np.random.default_rng(1), SEGMENTS_WITH_RESIDUES)
    assert item["hidden"].sum() == 3 and not (item["hidden"] & item["spanned"]).any()
    offsets = np.concatenate([[0], np.cumsum(item["residue_lengths"])])
    for token in range(10):
        seen = item["residue_seen"][offsets[token] : offsets[token + 1]]
        if item["hidden"][token]:
            assert not seen.any()
        elif item["spanned"][token]:
            unseen = np.flatnonzero(~seen)
            assert len(unseen) and np.array_equal(unseen, np.arange(unseen[0], unseen[-1] + 1))
        else:
            assert seen.all()
    unhidden = residues.residue_item(
        segments, codes, np.random.default_rng(1), SEGMENTS_WITH_RESIDUES, hide=False
    )
    assert unhidden["residue_seen"].all() and not unhidden["spanned"].any()


def test_the_layout_keeps_a_gap_between_two_segments_residues() -> None:
    items = [
        residues.residue_item(
            *_protein(lengths, seed), np.random.default_rng(seed), SEGMENTS_WITH_RESIDUES
        )
        for seed, lengths in enumerate(([30, 20], [50], [10, 10, 10]))
    ]
    arrays = residues.collate_residue_arrays(items)
    width = arrays["padding"].shape[1]
    present = arrays["residues"] > 0
    assert int(present.sum()) == sum(int(item["residue_lengths"].sum()) for item in items)
    starts = np.flatnonzero(np.diff(np.concatenate([[False], present]).astype(int)) == 1)
    gaps = starts[1:] - np.flatnonzero(np.diff(present.astype(int)) == -1)[:-1] - 1
    assert gaps.min() >= RESIDUE_GAP
    runs = arrays["residue_runs"].reshape(len(items), width)
    assert runs.sum() == len(present) and runs[arrays["padding"]].sum() == 0
    for row, item in enumerate(items):  # each slot's run: its residues, then the gap
        assert (
            runs[row, : len(item["order"])].tolist()
            == (item["residue_lengths"] + RESIDUE_GAP).tolist()
        )


# ---------------------------------------------------------------- the summary


def test_the_context_never_reads_a_hidden_residue_nor_another_segments_residues() -> None:
    model = residues.build_variant(3, SEGMENTS_WITH_RESIDUES)
    items = [
        residues.residue_item(
            *_protein(lengths, seed), np.random.default_rng(seed), SEGMENTS_WITH_RESIDUES
        )
        for seed, lengths in enumerate(([30, 20, 25], [50], [10, 12, 9, 40]))
    ]
    batch = residues.collate_residues(items, "cpu")
    hidden = batch["hidden"] & ~batch["padding"]
    with torch.no_grad():
        before = model.encoder(batch, hidden, batch["residue_seen"])
        changed = dict(batch)
        unseen = (batch["residues"] > 0) & ~batch["residue_seen"]
        assert unseen.any()
        changed["residues"] = torch.where(
            unseen, (batch["residues"] % 21) + 1, batch["residues"]
        ).to(torch.uint8)
        after = model.encoder(changed, hidden, batch["residue_seen"])
    assert torch.equal(before, after)
    # Each token's summary, read in the batch, is the summary of its residues alone.
    with torch.no_grad():
        together = model.encoder.residues(
            batch["residues"], batch["residue_runs"], batch["residues"] > 0
        )
        for row, item in enumerate(items):
            for place in range(len(item["order"])):
                lone = {key: item[key][place : place + 1] for key in residues.TOKEN_KEYS}
                offsets = np.concatenate([[0], np.cumsum(item["residue_lengths"])])
                span = slice(offsets[place], offsets[place + 1])
                lone.update(
                    residues=item["residues"][span],
                    residue_lengths=item["residue_lengths"][place : place + 1],
                    residue_seen=item["residue_seen"][span],
                )
                single = residues.collate_residues([lone], "cpu")
                alone = model.encoder.residues(
                    single["residues"], single["residue_runs"], single["residues"] > 0
                )
                token = row * batch["padding"].shape[1] + place
                assert torch.allclose(together[token], alone[0], atol=1e-5)


def test_the_loss_reads_hidden_and_spanned_tokens_and_the_update_moves_every_part() -> None:
    model = residues.build_variant(0, SEGMENTS_WITH_RESIDUES_AND_SPREAD)
    pool_items = [
        residues.residue_item(
            *_protein(lengths, seed), np.random.default_rng(seed), SEGMENTS_WITH_RESIDUES
        )
        for seed, lengths in enumerate(([30, 20, 25], [50], [10, 12, 9, 40], [64], [5, 70]))
    ]
    arrays = residues.collate_residue_arrays(pool_items)
    count = int((arrays["hidden"] | arrays["spanned"]).sum())
    drawn = steps.DrawnStep(0, (arrays,), (int((~arrays["padding"]).sum()),), (count,))
    optimizer = steps.adamw(model, 1e-3)
    before = {k: v.clone() for k, v in model.encoder.state_dict().items()}
    loss, terms = residues.update_with_residues(
        model, optimizer, drawn, (1e-3, 0.99), "cpu", SEGMENTS_WITH_RESIDUES_AND_SPREAD
    )
    assert float(loss) > 0 and set(terms) == {"variance_term", "covariance_term"}
    moved = [k for k, v in model.encoder.state_dict().items() if not torch.equal(v, before[k])]
    assert any(k.startswith("residues.convolutions") for k in moved)
    assert any(k.startswith("residues.embedding") for k in moved)


def test_the_spread_terms_vanish_for_spread_uncorrelated_vectors_and_not_for_one_vector() -> None:
    generator = torch.Generator().manual_seed(0)
    spread = torch.randn(20_000, 8, generator=generator) * 2
    variance, covariance = residues.spread_terms(spread)
    assert float(variance) == 0.0 and float(covariance) < 0.01
    same = torch.ones(50, 8)
    variance, covariance = residues.spread_terms(same)
    assert float(variance) == pytest.approx(0.99) and float(covariance) == 0.0
    tied = torch.randn(5_000, 1, generator=generator).repeat(1, 8)
    assert float(residues.spread_terms(tied)[1]) > 1.0


def test_the_vector_statistics_say_spread_rank_direction_and_repeats() -> None:
    rng = np.random.default_rng(0)
    isotropic = rng.normal(size=(20_000, 16)).astype(np.float32)
    stats = residues.vector_statistics(isotropic)
    assert stats["participation_ratio"] > 15 and stats["mean_unit_vector_norm"] < 0.05
    assert stats["duplicate_share"] == 0.0 and stats["largest_duplicate_group"] == 1
    cone = isotropic * 0.01 + 1
    assert residues.vector_statistics(cone)["mean_unit_vector_norm"] > 0.99
    line = np.outer(rng.normal(size=1_000), np.arange(1, 17)).astype(np.float32)
    assert residues.vector_statistics(line)["participation_ratio"] == pytest.approx(1.0)
    repeated = np.concatenate([isotropic[:90], np.repeat(isotropic[90:91], 10, axis=0)])
    stats = residues.vector_statistics(repeated)
    assert stats["duplicate_share"] == pytest.approx(0.1) and stats["largest_duplicate_group"] == 10


# ---------------------------------------------------------------- the schedule


def test_the_laboratorys_momentum_is_kept_and_a_variant_ends_where_it_says() -> None:
    for fraction in (0.0, 0.03, 0.4, 0.99, 1.0):
        assert steps.schedule(5e-4, fraction) == steps.schedule(5e-4, fraction, SEGMENTS.momentum)
    assert steps.schedule(5e-4, 1.0, SEGMENTS_WITH_RESIDUES_AND_SPREAD.momentum)[1] == 0.999
    assert steps.schedule(5e-4, 0.0, SEGMENTS_WITH_RESIDUES_AND_SPREAD.momentum)[1] == 0.996


# ---------------------------------------------------------------- the corpus


def test_a_corpus_reads_each_proteins_residues_from_its_population(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    cut = checked_lexicon_cut(bank, LEXICON)
    sequences = checked_sequences(cut)
    wanted = {_md5(SEQUENCES[a]) for a in ("P03", "P07", "P11")}
    corpus = read_corpus(cut, sorted(cut.shards), wanted, sequences=sequences)
    by_md5 = {_md5(s): s for s in SEQUENCES.values()}
    for protein, md5 in enumerate(corpus.md5):
        assert np.array_equal(corpus.residues_of(protein), residues.residue_codes(by_md5[md5]))
    plain = read_corpus(cut, sorted(cut.shards), wanted)
    assert plain.md5 == corpus.md5 and np.array_equal(plain.theme, corpus.theme)
    with pytest.raises(CorpusRefused, match="without its residues"):
        plain.residues_of(0)
    table = pq.read_table(bank / "sequences.parquet")
    pq.write_table(table.slice(1), bank / "sequences.parquet")
    with pytest.raises(CorpusRefused, match="does not hash"):
        checked_sequences(cut)


# ---------------------------------------------------------------- training and bank


def test_a_residue_variant_trains_every_protein_and_states_its_variant(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder", plan_steps=2, variant=WITH_RESIDUES)
    record = train.train_pass(run, _quiet)
    assert record["status"] == "complete"
    assert record["plan"]["variant"] == SEGMENTS_WITH_RESIDUES.declared()
    assert variant_of_record(record) == SEGMENTS_WITH_RESIDUES
    corpus = record["corpus"]
    assert corpus["pool"] + corpus["held_out"] == corpus["proteins"] == 39  # one segment trains
    assert corpus["residues"] == sum(len(s) for a, s in SEQUENCES.items() if a != "P39")
    assert record["arm"].startswith(WITH_RESIDUES)
    held = [json.loads(line) for line in (run.out / "metrics.jsonl").read_text().splitlines()]
    probes = [point["probe"] for point in held if point["kind"] == "held"]
    assert len(probes) == 2 and all(p["vectors"] == corpus["probe"] for p in probes)
    assert {"participation_ratio", "mean_unit_vector_norm", "duplicate_share"} <= set(probes[0])
    body = own_encoder.configuration(record["encoder"]["sha256"], record)
    assert body["display_name"].startswith(f"jepa-segments {WITH_RESIDUES} ")
    assert "all of a protein's segments" in body["description"]


def test_the_laboratorys_arm_states_no_variant_and_a_fine_tune_keeps_its_variant(
    tmp_path: Path,
) -> None:
    bank = _bank(tmp_path)
    record = train.train_pass(_run(tmp_path, bank, "laboratory", plan_steps=1), _quiet)
    assert "variant" not in record["plan"] and record["plan"]["momentum"] == [0.996, 1.0]
    assert record["held_out_curve"][-1]["probe"]["vectors"] == record["corpus"]["probe"]
    body = own_encoder.configuration(record["encoder"]["sha256"], record)
    assert body["display_name"] == f"jepa-segments {record['encoder']['sha256'][:12]}"
    tune = _run(
        tmp_path,
        bank,
        "tuned",
        plan_steps=1,
        variant=WITH_RESIDUES,
        initial_encoder=tmp_path / "laboratory",
    )
    with pytest.raises(CorpusRefused, match="of the variant segments"):
        train.train_pass(tune, _quiet)
    with pytest.raises(VariantRefused, match="no variant"):
        train.train_pass(_run(tmp_path, bank, "unknown", variant="residues"), _quiet)


def test_a_residue_variants_bank_reads_every_segment(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder", plan_steps=1, variant=WITH_RESIDUES)
    record = train.train_pass(run, _quiet)
    sha = record["encoder"]["sha256"]
    vectors.vectors_pass(vectors.VectorsRun(bank, LEXICON, run.out, sha, 0, 999, device="cpu"))
    manifest = vectors.manifest_pass(bank, LEXICON, run.out, "rev")
    assert manifest["status"] == "complete"
    own = manifest["own_encoder"]
    assert own["variant"] == WITH_RESIDUES and own["centred"] is False
    assert own["reading"].startswith("the target encoder's mean over all of a protein's segments")
    encoder = encoder_from_bytes(
        (run.out / "encoder.npz").read_bytes(), residues.encoder_for(SEGMENTS_WITH_RESIDUES)
    )
    cut = checked_lexicon_cut(bank, LEXICON)
    long = read_corpus(cut, sorted(cut.shards), {LONG}, sequences=checked_sequences(cut))
    assert long.counts()[0] == 70 > MAX_SEGMENTS
    start, end, theme = long.segments(0)
    sums, rng = torch.zeros(WIDTH), np.random.default_rng(0)
    for run_of in (slice(0, MAX_SEGMENTS), slice(MAX_SEGMENTS, 70)):
        item = residues.residue_item(
            (start[run_of], end[run_of], theme[run_of]),
            long.residues_of(0),
            rng,
            SEGMENTS_WITH_RESIDUES,
            hide=False,
        )
        with torch.no_grad():
            sums += encoder(residues.collate_residues([item], "cpu"))[0].sum(0)
    stored = {}
    for shard in sorted(cut.shards):
        table = pq.read_table(
            bank / "vectors" / str(own_encoder.configuration_id(sha)) / f"shard-{shard:05d}.parquet"
        )
        rows = (
            table.column("vector").combine_chunks().flatten().to_numpy().reshape(table.num_rows, -1)
        )
        stored |= dict(zip(table.column("md5").to_pylist(), rows, strict=True))
    assert np.allclose(stored[LONG].astype(np.float32), (sums / 70).numpy(), atol=2e-2, rtol=1e-2)
    first = vectors.encode(encoder, long, "cpu", variant=SEGMENTS_WITH_RESIDUES)[0]
    assert np.allclose(first, (sums / 70).numpy(), atol=1e-5)
    assert read_record(run.out / "own-encoder.json")["plan"]["variant"]["all_segments"] is True


def test_a_dilated_convolution_is_the_one_dimensional_convolution_of_its_taps() -> None:
    torch.manual_seed(0)
    layer = residues.DilatedConvolution(6, 5, 2)
    rows = torch.randn(40, 6)
    reference = torch.nn.functional.conv1d(
        rows.T.unsqueeze(0), layer.weight.permute(1, 2, 0), layer.bias, padding=4, dilation=2
    )
    assert torch.allclose(layer(rows), reference.squeeze(0).T, atol=1e-5)
