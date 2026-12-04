"""Hard negatives for the homologous pairs (``protea.core.own_encoder.hard_negatives``).

A small population is cut so that groups of unrelated sequences share their theme sequence;
one group also holds a near copy of its first sequence, a declared pair and a further
search's hit. Mining keeps only same-cut sequences that are neither a declared homologue nor
at the identity ceiling, counts each refusal, and writes the same file whichever number of
processes aligns. The loss with hard negatives is the pairs' InfoNCE when a step has none,
and steps on it bring each pair together and push its own negatives away. A step's
negatives are a function of its seed. The variant continues a pairs encoder, reads the
negatives mined for its own pairs (and refuses any others), names them in its record, its
identity and its configuration's description, and trains to the same weights twice; the
earlier variants state none of it. Everything runs on the CPU.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest
import torch
import torch.nn.functional as F

from protea.core import own_encoder
from protea.core.embedding_bank.build import prepare_pass
from protea.core.file_stage import file_sha256
from protea.core.own_encoder import (
    hard_negative_mining,
    hard_negatives,
    homologous_pairs,
    summary,
    train,
)
from protea.core.own_encoder.corpus import CorpusRefused
from protea.core.own_encoder.hard_negative_mining import MiningRule, MiningRun
from protea.core.own_encoder.variants import (
    SEGMENTS,
    SEGMENTS_WITH_RESIDUES,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_AND_HARD_NEGATIVES,
    SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_FULL_WEIGHT,
    variant_of_record,
)
from tests.test_embedding_bank_build import _photo
from tests.test_own_encoder_bank import (
    ALPHABET,
    LEXICON,
    SEQUENCES,
    _md5,
    _quiet,
    _run,
    write_lexicon_cut,
)
from tests.test_own_encoder_summary import _hits, _pairs

PAIRS = SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS
HARD = SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_AND_HARD_NEGATIVES
RULE = {"max_evalue": 1e-5, "min_length": 50, "min_coverage": 0.5, "per_band": 100}
RULE["band_edges"] = [0.3, 0.5, 0.7, 0.9]


def _random(rng: np.random.Generator, length: int) -> str:
    return "".join(rng.choice(ALPHABET, size=length))


def _population() -> tuple[dict[str, str], dict[str, int]]:
    """Three groups of eight unrelated sequences, a near copy of G00 in group 0, four loners."""
    rng = np.random.default_rng(7)
    sequences: dict[str, str] = {}
    group: dict[str, int] = {}
    for g in range(3):
        for k in range(8):
            sequences[f"G{g}{k}"] = _random(rng, int(rng.integers(120, 200)))
            group[f"G{g}{k}"] = g
    copy = list(sequences["G00"])
    for at in rng.choice(len(copy), size=len(copy) // 20, replace=False):
        copy[at] = "W" if copy[at] != "W" else "C"
    sequences["G0C"], group["G0C"] = "".join(copy), 0
    for k in range(4):
        sequences[f"L{k}"], group[f"L{k}"] = _random(rng, 150), 10 + k
    return sequences, group


def _grouped_bank(root: Path, sequences: dict[str, str], group_of: dict[str, int]) -> Path:
    """A photo-211 population whose cut gives every protein of a group one theme sequence."""
    accessions = sorted(sequences)
    spec = {
        "sequences": {a: sequences[a] for a in accessions[:-2]},
        "unreviewed_sequences": {a: sequences[a] for a in accessions[-2:]},
        "members": accessions,
    }
    photo = _photo(root, 211, spec)
    bank = root / "bank"
    prepare_pass([photo], bank, 2_000)
    by_md5 = {_md5(sequences[a]): group_of[a] for a in accessions}

    def segments(md5: str, length: int) -> list[tuple[int, int, int]]:
        g, half = by_md5[md5], length // 2
        return [(0, half, 100 + g), (half, length, 200 + g)]

    write_lexicon_cut(bank, segments=segments)
    return bank


def _hit(a: str, b: str, identity: float) -> tuple[Any, ...]:
    return (a, b, identity, 120, 0.9, 0.9, 1e-30, 200.0)


def _mined_population(tmp_path: Path) -> tuple[dict[str, str], dict[str, int], Path, Path, Path]:
    sequences, group = _population()
    bank = _grouped_bank(tmp_path, sequences, group)
    md5 = {a: _md5(s) for a, s in sequences.items()}
    rows = [
        _hit(md5["G00"], md5["G01"], 0.95),  # band 4: both sides anchor
        _hit(md5["G10"], md5["G11"], 0.60),  # band 2: both sides anchor
        _hit(md5["G20"], md5["G21"], 0.35),  # band 1: below the anchors' bands
    ]
    pairs = tmp_path / "pairs.parquet"
    homologous_pairs.prepare([("test", _hits(tmp_path / "h.parquet", rows), None)], pairs, RULE, 0)
    further = _hits(tmp_path / "further.parquet", [_hit(md5["G02"], md5["G00"], 0.25)])
    return sequences, group, bank, pairs, further


def test_mining_keeps_same_cut_sequences_that_are_neither_homologues_nor_too_close(
    tmp_path: Path,
) -> None:
    sequences, group, bank, pairs, further = _mined_population(tmp_path)
    accession = {_md5(s): a for a, s in sequences.items()}
    out = tmp_path / "negatives.parquet"
    rule = MiningRule(per_anchor=16, candidates=16)  # every member of a group is aligned
    record = hard_negative_mining.mine(MiningRun(pairs, bank, LEXICON, out, None, (further,), rule))
    rows = [
        (accession[r["md5_anchor"]], accession[r["md5_negative"]], r["identity"], r["rank"])
        for r in pq.read_table(out).to_pylist()
    ]
    assert {anchor for anchor, *_ in rows} == {"G00", "G01", "G10", "G11"}
    assert all(group[a] == group[n] and a != n for a, n, *_ in rows)
    kept = {(a, n) for a, n, *_ in rows}
    assert not kept & {("G00", "G01"), ("G01", "G00"), ("G10", "G11"), ("G11", "G10")}
    assert ("G00", "G02") not in kept and ("G01", "G02") in kept  # the further search's hit
    assert ("G00", "G0C") not in kept and ("G01", "G0C") in kept  # the near copy of G00
    assert all(identity < rule.max_identity for *_, identity, _ in rows)
    for anchor in ("G00", "G01", "G10", "G11"):
        ranks = [rank for a, *_, rank in rows if a == anchor]
        assert ranks == list(range(len(ranks)))
    counts = record["counts"]
    assert counts["anchors"] == 4 and counts["eligible_pairs"] == 2
    assert counts["known_homologues"] == 5  # G00: G01, G02; G01: G00; G10: G11; G11: G10
    assert counts["at_or_above_max_identity"] >= 1 and counts["kept"] == len(rows)
    assert counts["aligned"] == counts["kept"] + counts["at_or_above_max_identity"]
    assert (
        record["pairs"]["sha256"] == homologous_pairs.declared(pairs)["homologous_pairs"]["sha256"]
    )
    assert record["homologs"] == [{"file": further.name, "sha256": file_sha256(further)}]
    assert json.loads(out.with_suffix(".json").read_text())["sha256"] == record["sha256"]


def test_mining_writes_the_same_file_whichever_number_of_processes_aligns(tmp_path: Path) -> None:
    _, _, bank, pairs, further = _mined_population(tmp_path)
    run = MiningRun(pairs, bank, LEXICON, tmp_path / "one.parquet", homologs=(further,))
    one = hard_negative_mining.mine(run)
    two = hard_negative_mining.mine(replace(run, out=tmp_path / "two.parquet", workers=2))
    assert one["sha256"] == two["sha256"] and one["counts"] == two["counts"]
    other = hard_negative_mining.mine(
        replace(run, out=tmp_path / "seed.parquet", rule=replace(run.rule, seed=1))
    )
    assert other["counts"]["anchors"] == one["counts"]["anchors"]
    listed = tmp_path / "members.md5"
    listed.write_text("0" * 32 + "\n", encoding="ascii")
    with pytest.raises(CorpusRefused, match="no side of an eligible pair"):
        hard_negative_mining.mine(replace(run, out=tmp_path / "none.parquet", members=listed))


def test_a_pair_draws_its_sides_negatives_and_the_draw_is_a_function_of_the_seed() -> None:
    # Names 0 to 5; name 0 has three negatives (rows 10 to 12), name 1 one (row 13).
    offsets = np.array([0, 3, 4, 4, 4, 4, 4])
    rows = np.array([[0, 10], [0, 11], [0, 12], [0, 13]])
    first, second = np.array([0, 2, 4]), np.array([1, 3, 5])
    eligible = np.array([True, True, False])
    negatives = hard_negatives.NegativeSet(offsets, rows, first, second, eligible)
    chosen = np.array([0, 2, 1, 0])  # pair 2 is of a band that draws none, pair 1 has none
    drawn, owners = negatives.draw(np.random.default_rng(3), chosen, 2)
    again, owners_again = negatives.draw(np.random.default_rng(3), chosen, 2)
    assert np.array_equal(drawn, again) and np.array_equal(owners, owners_again)
    assert owners.tolist() == [0, 0, 3, 3]
    for slot in (0, 3):
        picked = {int(r) for r in drawn[owners == slot][:, 1]}
        assert len(picked) == 2 and picked <= {10, 11, 12, 13}
    every, _ = negatives.draw(np.random.default_rng(0), np.array([0]), 9)
    assert sorted(every[:, 1].tolist()) == [10, 11, 12, 13]
    none, nobody = negatives.draw(np.random.default_rng(0), np.array([1, 2]), 2)
    assert none.shape == (0, 2) and nobody.shape == (0,)


def _reference(summaries: torch.Tensor, temperature: float) -> torch.Tensor:
    """The pairs' InfoNCE as the variant with pairs takes it."""
    count = summaries.shape[0] // 2
    unit = F.normalize(summaries, dim=-1)
    logits = unit[:count] @ unit[count:].T / temperature
    labels = torch.arange(count)
    return (F.cross_entropy(logits, labels) + F.cross_entropy(logits.T, labels)) / 2


def test_without_hard_negatives_the_loss_is_the_pairs_infonce() -> None:
    torch.manual_seed(0)
    summaries = torch.randn(12, 16)
    owners = torch.full((12,), -1, dtype=torch.int64)
    loss, terms = summary.contrast_with_hard_negatives(summaries, owners, 0.1)
    assert torch.allclose(loss, _reference(summaries, 0.1), atol=1e-6)
    assert float(terms["hard_negatives"]) == 0.0 and float(terms["hard_negative_gap"]) == 0.0


def test_steps_on_the_loss_bring_pairs_together_and_push_their_own_negatives_away() -> None:
    torch.manual_seed(0)
    count, width = 6, 16
    first = torch.randn(count, width)
    second = first + 0.8 * torch.randn(count, width)
    owners_of = torch.arange(count).repeat_interleave(2)
    negatives = first[owners_of] + 0.5 * torch.randn(2 * count, width)  # closer than the pair
    summaries = torch.cat([first, second, negatives]).requires_grad_()
    owners = torch.cat([torch.full((2 * count,), -1), owners_of])

    def cosines(values: torch.Tensor) -> tuple[float, float]:
        unit = F.normalize(values.detach(), dim=-1)
        a, b, n = unit[:count], unit[count : 2 * count], unit[2 * count :]
        return float((a * b).sum(-1).mean()), float((a[owners_of] * n).sum(-1).mean())

    pair_before, negative_before = cosines(summaries)
    loss, terms = summary.contrast_with_hard_negatives(summaries, owners, 0.1)
    gap_before = float(terms["hard_negative_gap"])
    # Each negative's gradient points toward its own pair: a step moves it away from both sides.
    loss.backward()
    grad = summaries.grad[2 * count :]
    unit = F.normalize(summaries.detach(), dim=-1)
    toward = unit[:count][owners_of] + unit[count : 2 * count][owners_of]
    assert bool(((grad * toward).sum(-1) > 0).all())
    optimizer = torch.optim.SGD([summaries], lr=0.05)
    for _ in range(20):
        optimizer.zero_grad()
        loss, terms = summary.contrast_with_hard_negatives(summaries, owners, 0.1)
        loss.backward()
        optimizer.step()
    pair_after, negative_after = cosines(summaries)
    assert pair_after > pair_before and negative_after < negative_before
    assert float(terms["hard_negative_gap"]) > gap_before
    assert float(terms["hard_negatives"]) == 2 * count


def test_the_earlier_variants_state_no_hard_negatives_and_the_new_one_continues_pairs() -> None:
    for variant in (SEGMENTS, SEGMENTS_WITH_RESIDUES, PAIRS):
        assert "hard_negatives" not in variant.declared()
    assert "hard_negatives" not in (
        SEGMENTS_WITH_RESIDUES_LEARNED_SUMMARY_AND_HOMOLOGOUS_PAIRS_FULL_WEIGHT.declared()
    )
    stated = json.loads(json.dumps(HARD.declared()))
    assert stated["hard_negatives"] == {"per_pair": 2, "least_pair_identity": 0.5}
    assert stated["starts_from"] == [PAIRS.name] and stated["pairs"] == PAIRS.declared()["pairs"]
    assert variant_of_record({"plan": {"variant": stated}}) == HARD
    assert hard_negatives.anchor_bands(0.5) == [2, 3, 4]


def _four_cuts(md5: str, length: int) -> list[tuple[int, int, int]]:
    """Two segments whose themes are one of four pairs, by the md5: four same-cut groups."""
    group, half = int(md5[:2], 16) % 4, length // 2
    return [(0, half, 10 + group), (half, length, 20 + group)]


def _training_bank(root: Path) -> Path:
    spec = {
        "sequences": {a: s for a, s in SEQUENCES.items() if int(a[1:]) < 36},
        "unreviewed_sequences": {a: s for a, s in SEQUENCES.items() if int(a[1:]) >= 36},
        "members": sorted(SEQUENCES),
    }
    photo = _photo(root, 211, spec)
    bank = root / "bank"
    prepare_pass([photo], bank, 2_000)
    write_lexicon_cut(bank, segments=_four_cuts)
    return bank


def _steps(folder: Path) -> list[dict[str, Any]]:
    lines = (folder / "metrics.jsonl").read_text(encoding="utf-8").splitlines()
    return [point for point in map(json.loads, lines) if point["kind"] == "train"]


def test_the_variant_reads_the_negatives_mined_for_its_pairs_and_names_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(train, "LOG_EVERY", 1)  # every step's line, its terms included
    bank = _training_bank(tmp_path)
    pairs = _pairs(tmp_path)
    mined = tmp_path / "negatives.parquet"
    record = hard_negative_mining.mine(MiningRun(pairs, bank, LEXICON, mined))
    assert record["counts"]["kept"] > 0
    train.train_pass(
        _run(tmp_path, bank, "base", plan_steps=1, variant=SEGMENTS_WITH_RESIDUES.name), _quiet
    )
    paired = _run(tmp_path, bank, "paired", plan_steps=1, variant=PAIRS.name, pairs=pairs)
    before = train.train_pass(replace(paired, initial_encoder=tmp_path / "base"), _quiet)
    settings = {"plan_steps": 2, "variant": HARD.name, "pairs": pairs, "hard_negatives": mined}
    runs = [
        replace(_run(tmp_path, bank, out, **settings), initial_encoder=tmp_path / "paired")
        for out in ("hard", "again")
    ]
    hard, again = (train.train_pass(run, _quiet) for run in runs)
    assert hard["status"] == "complete" and variant_of_record(hard) == HARD
    assert hard["initial_encoder"]["model_name"] == before["model_name"]
    assert hard["encoder"]["sha256"] == again["encoder"]["sha256"]
    block = hard["hard_negatives"]
    assert block["sha256"] == record["sha256"] and block["record"]["counts"] == record["counts"]
    assert block["read"]["rows"] == record["counts"]["kept"] >= block["read"]["usable"] >= 1
    assert block["read"]["eligible_pairs_with_a_negative"] >= 1
    state = torch.load(tmp_path / "hard" / "state.pt", weights_only=False)
    assert state["identity"]["hard_negatives_sha256"] == record["sha256"]
    drawn = [point["hard_negatives"] for point in _steps(tmp_path / "hard")]
    assert len(drawn) == 2 and all(count >= 1 for count in drawn)
    assert all("hard_negative_gap" in point for point in _steps(tmp_path / "hard"))
    assert not any("hard_negatives" in point for point in _steps(tmp_path / "paired"))
    body = own_encoder.configuration(hard["encoder"]["sha256"], hard)
    assert "hard negatives" in body["description"]
    assert (
        "hard negatives"
        not in own_encoder.configuration(before["encoder"]["sha256"], before)["description"]
    )


def test_the_variant_refuses_missing_negatives_and_negatives_of_other_pairs(tmp_path: Path) -> None:
    bank = _training_bank(tmp_path)
    pairs = _pairs(tmp_path)
    mined = tmp_path / "negatives.parquet"
    hard_negative_mining.mine(MiningRun(pairs, bank, LEXICON, mined))
    with pytest.raises(CorpusRefused, match="hard negatives"):
        train.train_pass(_run(tmp_path, bank, "none", variant=HARD.name, pairs=pairs), _quiet)
    with pytest.raises(CorpusRefused, match="hard negatives"):
        paired = {"variant": PAIRS.name, "pairs": pairs, "hard_negatives": mined}
        train.train_pass(_run(tmp_path, bank, "paired", **paired), _quiet)
    md5s = [_md5(SEQUENCES[f"P{i:02d}"]) for i in range(20, 24)]
    rows = [_hit(md5s[0], md5s[1], 0.95), _hit(md5s[2], md5s[3], 0.75)]
    other = tmp_path / "other-pairs.parquet"
    homologous_pairs.prepare([("other", _hits(tmp_path / "o.parquet", rows), None)], other, RULE, 0)
    settings = {"variant": HARD.name, "pairs": other, "hard_negatives": mined}
    with pytest.raises(CorpusRefused, match="mined for another pairs file"):
        train.train_pass(_run(tmp_path, bank, "other", **settings), _quiet)
    alone = tmp_path / "alone.parquet"
    alone.write_bytes(mined.read_bytes())
    with pytest.raises(CorpusRefused, match="are both needed"):
        settings = {"variant": HARD.name, "pairs": pairs, "hard_negatives": alone}
        train.train_pass(_run(tmp_path, bank, "alone", **settings), _quiet)


def test_the_pairs_variant_draws_its_pairs_as_before(tmp_path: Path) -> None:
    # Without hard negatives a step's pairs carry no owners, so the loss is the pairs' alone.
    bank = _training_bank(tmp_path)
    pairs = _pairs(tmp_path)
    run = _run(tmp_path, bank, "paired", plan_steps=1, variant=PAIRS.name, pairs=pairs)
    from protea.core.own_encoder.corpus import checked_lexicon_cut, read_corpus

    cut = checked_lexicon_cut(bank, LEXICON)
    corpus = read_corpus(cut, sorted(cut.shards), None, _quiet, bank / "sequences.parquet")
    sources = homologous_pairs.PairSources(cut, corpus)
    pair_set, _ = homologous_pairs.read_pair_set(pairs, sources, set(), _quiet)
    batches = summary.draw_pairs(pair_set, np.random.default_rng(0), PAIRS, run.budget)
    assert batches and not any("negative_of" in arrays for arrays in batches)
    nothing = (np.zeros(0, "S32"), np.zeros(0, "S32"), 0.5)
    with_negatives = homologous_pairs.read_pair_set(pairs, sources, set(), _quiet, nothing)[0]
    assert with_negatives.negatives is not None and pair_set.negatives is None
    again = summary.draw_pairs(with_negatives, np.random.default_rng(0), PAIRS, run.budget)
    for one, two in zip(batches, again, strict=True):
        assert all(np.array_equal(one[k], two[k]) for k in one)
