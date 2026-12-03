"""Retrieval with one vector per segment (``protea.core.own_encoder.multi_vector_retrieval``).

The sum of best segment matches is the sum, over the query's segments, of the best cosine
against the other protein's segments; the job reads the segment outputs as a bank reads
them (their mean is the bank's vector), leaves each target's own sequence out and keeps the
listed part of the pool apart. Everything runs on the CPU.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import torch
import torch.nn.functional as F

from protea.core.own_encoder import multi_vector_retrieval as retrieval
from protea.core.own_encoder import train
from protea.core.own_encoder.corpus import checked_lexicon_cut, read_corpus
from protea.core.own_encoder.variants import SEGMENTS_WITH_RESIDUES
from protea.core.own_encoder.vectors import checked_encoder, encode
from tests.test_own_encoder_bank import LEXICON, SEQUENCES, _bank, _md5, _quiet, _run


def test_the_sum_of_best_segment_matches_is_what_it_says() -> None:
    torch.manual_seed(0)
    queries = F.normalize(torch.randn(5, 8), dim=-1)
    owners = torch.tensor([0, 0, 1, 1, 1])
    pool = F.normalize(torch.randn(7, 8), dim=-1)
    lengths = torch.tensor([2, 1, 4])
    got, symmetric = retrieval.best_match_scores(queries, owners, pool, lengths)
    parts = torch.split(pool, lengths.tolist())
    for target in range(2):
        mine = queries[owners == target]
        for protein, segments in enumerate(parts):
            expected = (mine @ segments.T).max(dim=1).values.sum()
            assert torch.allclose(got[target, protein], expected, atol=1e-5)
            back = (segments @ mine.T).max(dim=1).values.mean()
            both = (expected / len(mine) + back) / 2
            assert torch.allclose(symmetric[target, protein], both, atol=1e-5)


def test_the_job_reads_segments_as_the_bank_and_leaves_each_target_out(tmp_path: Path) -> None:
    bank = _bank(tmp_path)
    run = _run(tmp_path, bank, "encoder", plan_steps=1, variant=SEGMENTS_WITH_RESIDUES.name)
    record = train.train_pass(run, _quiet)
    md5s = sorted(_md5(s) for s in SEQUENCES.values())
    (tmp_path / "targets.md5").write_text("\n".join(md5s[:3]) + "\n", encoding="ascii")
    (tmp_path / "pool.md5").write_text("\n".join(md5s) + "\n", encoding="ascii")
    (tmp_path / "members.md5").write_text("\n".join(md5s[::2]) + "\n", encoding="ascii")
    argv = ["--bank", str(bank), "--lexicon", LEXICON, "--encoder", str(run.out)]
    argv += ["--encoder-sha256", record["encoder"]["sha256"], "--device", "cpu", "--top", "5"]
    for name in ("targets", "pool", "members"):
        argv += [f"--{name}", str(tmp_path / f"{name}.md5")]
    assert retrieval.main([*argv, "--out", str(tmp_path / "out")]) == 0
    rows = pq.read_table(tmp_path / "out" / "neighbours.parquet").to_pylist()
    assert {(r["method"], r["pool"]) for r in rows} == {
        (m, p)
        for m in (
            retrieval.MEAN,
            retrieval.BEST_SEGMENT_MATCH_SUM,
            retrieval.SYMMETRIC_BEST_SEGMENT_MATCH,
        )
        for p in ("all", "members")
    }
    assert all(r["target"] != r["neighbour"] for r in rows)
    assert all(r["neighbour"] in md5s[::2] for r in rows if r["pool"] == "members")
    cut = checked_lexicon_cut(bank, LEXICON)
    corpus = read_corpus(cut, sorted(cut.shards), None, _quiet, bank / "sequences.parquet")
    encoder, _ = checked_encoder(run.out, record["encoder"]["sha256"])
    out, offsets = retrieval.segment_outputs(encoder, corpus, "cpu", 256, SEGMENTS_WITH_RESIDUES)
    means = np.add.reduceat(out.astype(np.float32), offsets[:-1], axis=0)
    means /= np.diff(offsets)[:, None]
    bank_vectors = encode(encoder, corpus, "cpu", variant=SEGMENTS_WITH_RESIDUES)
    assert np.allclose(means, bank_vectors, atol=2e-3)
