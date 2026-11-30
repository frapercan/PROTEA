"""A UniRef50 sample read through the cut of a parent sample it is nested in.

Two samples are declared from one small UniRef50 stream the way the cluster declares
them: a parent (4 held out, the 26 other entries for training) with its lexicon cut,
and a sample nested in it (the same 4 held out, the first 10 of the others) without a
cut of its own. The encoder trains on the nested sample from the parent's cut; the
corpus, and the weights, are those a cut of the nested population gives when the
parent's rows are the same bytes, and every way a sample can fail to be nested is
refused: by its declaration before the encoder's folder is touched, by its sequences
once the parent's cut is read.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core import own_encoder
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.own_encoder import train, uniref50, vectors
from protea.core.own_encoder.corpus import (
    CorpusRefused,
    checked_lexicon_cut,
    read_corpus,
    uniref50_sample,
)
from tests.test_own_encoder_bank import (
    LEXICON,
    ROOT,
    _bank,
    _quiet,
    _run,
    _stage,
    _uniref_run,
    _vectors_run,
    write_lexicon_cut,
)
from tests.test_own_encoder_uniref50 import ENTRIES, SAMPLE, _filtered, _ranked


def _samples(root: Path, entries: dict[str, str] = ENTRIES) -> tuple[Path, Path]:
    """A parent sample with its lexicon cut, and a sample nested in it without one.

    The nested one is declared from ``entries``: the parent's own, or the same accessions
    with a sequence changed.
    """
    parent, nested = root / "parent", root / "nested"
    declared = {**SAMPLE, "held_out": 4, "training": None}
    uniref50.prepare_pass(_filtered(), parent, declared, shard_tokens=2_000)
    write_lexicon_cut(parent)
    declared = {**SAMPLE, "held_out": 4, "training": 10}
    uniref50.prepare_pass(_filtered(entries), nested, declared, shard_tokens=2_000)
    return parent, nested


def _declare(folder: Path, **change: Any) -> None:
    """The sample's block with ``change``, written back over its prepare.json."""
    prepare = read_record(folder / "prepare.json")
    write_record(
        folder / "prepare.json", {**prepare, "uniref50": {**prepare["uniref50"], **change}}
    )


def _relist(folder: Path, part: str, accessions: list[str]) -> None:
    """One of the sample's lists rewritten, with its declaration following it."""
    prepare = read_record(folder / "prepare.json")
    block = prepare["uniref50"][part]
    path = folder / block["file"]
    path.write_text("".join(f"{a}\n" for a in sorted(accessions)), encoding="ascii")
    block.update(accessions=len(accessions), sha256=file_sha256(path))
    write_record(folder / "prepare.json", prepare)


def _listed(folder: Path, part: str) -> list[str]:
    block = read_record(folder / "prepare.json")["uniref50"][part]
    return (folder / block["file"]).read_text(encoding="ascii").split()


def _never_read(*_: Any) -> None:
    raise AssertionError("the corpus was read before a refusal that needs none")


@pytest.fixture(scope="module")
def through_parent(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, Path, dict]:
    """The nested sample trained through its parent's cut: (parent, nested, encoder, record)."""
    root = tmp_path_factory.mktemp("nested-sample")
    parent, nested = _samples(root)
    run = _uniref_run(root, nested, "encoder", parent_bank=parent, plan_steps=1)
    return parent, nested, run.out, train.train_pass(run, _quiet)


# ---------------------------------------------------------------- the lists


def test_a_list_is_held_only_where_the_holder_lists_it(tmp_path: Path) -> None:
    holder, listed = tmp_path / "holder.txt", tmp_path / "listed.txt"
    holder.write_text("UniRef50_A1\nUniRef50_A10\nUniRef50_B\n", encoding="ascii")
    listed.write_text("UniRef50_A10\nUniRef50_B\n", encoding="ascii")
    assert uniref50.missing_accessions(listed, holder) == (0, None)
    listed.write_text("UniRef50_A1\nUniRef50_A2\nUniRef50_C\n", encoding="ascii")
    assert uniref50.missing_accessions(listed, holder) == (2, "UniRef50_A2")
    # A holder out of order can only add to the missing: the absent accession still counts.
    holder.write_text("UniRef50_B\nUniRef50_A1\nUniRef50_A10\n", encoding="ascii")
    listed.write_text("UniRef50_A10\nUniRef50_Z\n", encoding="ascii")
    missing, _ = uniref50.missing_accessions(listed, holder)
    assert missing >= 1


# ---------------------------------------------------------------- what is read


def test_through_the_parents_cut_the_corpus_is_the_one_its_own_cut_gives(tmp_path: Path) -> None:
    parent, nested = _samples(tmp_path)
    cut = checked_lexicon_cut(parent, LEXICON)
    declared, held, md5s = uniref50_sample(nested, cut, parent)
    run = _uniref_run(tmp_path, nested, "unused", parent_bank=parent)
    through = train._read_declared(run, cut, {"uniref50": declared}, md5s, _quiet)
    write_lexicon_cut(nested)  # a cut of the nested population: the parent's rows, md5 by md5
    own = checked_lexicon_cut(nested, LEXICON)
    direct = read_corpus(own, sorted(own.shards))
    assert len(cut.shards) > len(own.shards) > 1  # two populations, sharded otherwise
    assert len(read_corpus(cut, sorted(cut.shards))) == 30 and len(direct) == 14
    assert through.md5 == direct.md5 == md5s
    for name in ("offsets", "start", "end", "theme"):
        assert np.array_equal(getattr(through, name), getattr(direct, name)), name
    pools = [train.split_declared(corpus, held) for corpus in (through, direct)]
    assert all(np.array_equal(a, b) for a, b in zip(*pools, strict=True))
    assert len(held) == 4 and {direct.md5[p] for p in pools[1][1]} <= held


def test_the_encoder_trained_through_the_parent_is_the_one_its_own_cut_trains(
    through_parent: tuple[Path, Path, Path, dict], tmp_path: Path
) -> None:
    _, nested, _, record = through_parent
    own = tmp_path / "nested"
    shutil.copytree(nested, own)
    write_lexicon_cut(own)
    direct = train.train_pass(_uniref_run(tmp_path, own, "encoder", plan_steps=1), _quiet)
    assert direct["encoder"]["sha256"] == record["encoder"]["sha256"]
    assert direct["corpus"] == record["corpus"]
    assert [p["loss"] for p in direct["held_out_curve"]] == [
        p["loss"] for p in record["held_out_curve"]
    ]
    assert "parent_cut" not in direct["uniref50"]
    assert direct["lexicon"]["bank_manifest_sha256"] != record["lexicon"]["bank_manifest_sha256"]


def test_the_record_names_the_parents_cut_and_the_nested_sample(
    through_parent: tuple[Path, Path, Path, dict], tmp_path: Path
) -> None:
    parent, nested, out, record = through_parent
    cut = checked_lexicon_cut(parent, LEXICON)
    declared = read_record(nested / "prepare.json")["uniref50"]
    assert record["status"] == "complete" and record["corpus"]["source"] == "uniref50"
    assert record["corpus"]["proteins"] == record["uniref50"]["sequences"] == 14
    assert record["uniref50"]["prepare_sha256"] == file_sha256(nested / "prepare.json")
    assert record["uniref50"]["training"] == declared["training"]
    assert record["uniref50"]["held_out"] == declared["held_out"]
    assert record["uniref50"]["parent_cut"] == {
        "folder": str(cut.folder.absolute()),
        "bank_manifest_sha256": cut.manifest_sha256,
        "prepare_sha256": file_sha256(parent / "prepare.json"),
        "sequences": 30,
    }
    assert record["lexicon"]["bank_manifest_sha256"] == cut.manifest_sha256
    body = own_encoder.configuration(record["encoder"]["sha256"], record)
    assert "lexico-test's cut of 10 UniRef50 2022_03 representatives" in body["description"]
    # The photos' bank this encoder writes carries the same names.
    photos = _bank(tmp_path / "photos")
    vectors.vectors_pass(_vectors_run(photos, out, record["encoder"]["sha256"]))
    manifest = vectors.manifest_pass(photos, LEXICON, out, "rev")
    assert manifest["status"] == "complete", manifest["refusals"]
    assert manifest["own_encoder"]["uniref50"] == record["uniref50"]


# ---------------------------------------------------------------- what is refused


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"release": "2022_02"}, "release"),
        ({"lines": {**SAMPLE["lines"], "sha256": "2" * 64}}, "lines"),
        ({"rule": "every entry in the order read"}, "rule"),
        ({"seed": 1}, "seed"),
    ],
)
def test_a_sample_declared_otherwise_is_not_nested_and_is_refused_before_its_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, Any], says: str
) -> None:
    parent, nested = _samples(tmp_path)
    _declare(nested, **change)
    monkeypatch.setattr(train, "read_corpus", _never_read)
    run = _uniref_run(tmp_path, nested, "encoder", parent_bank=parent)
    with pytest.raises(
        CorpusRefused, match=f"not nested in .*: they do not declare the same {says}$"
    ):
        train.train_pass(run, _quiet)
    assert not run.out.exists()


def test_a_key_neither_sample_declares_is_not_taken_as_shared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent, nested = _samples(tmp_path)
    for folder in (parent, nested):
        prepare = read_record(folder / "prepare.json")
        del prepare["uniref50"]["rule"]
        write_record(folder / "prepare.json", prepare)
    monkeypatch.setattr(train, "read_corpus", _never_read)
    run = _uniref_run(tmp_path, nested, "encoder", parent_bank=parent)
    with pytest.raises(CorpusRefused, match="they do not declare the same rule$"):
        train.train_pass(run, _quiet)
    assert not run.out.exists()


def test_another_held_out_sample_or_a_training_accession_the_parent_lacks_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent, nested = _samples(tmp_path)
    monkeypatch.setattr(train, "read_corpus", _never_read)
    run = _uniref_run(tmp_path, nested, "encoder", parent_bank=parent)
    held_out = _listed(nested, "held_out")
    _relist(nested, "held_out", held_out[:-1])
    with pytest.raises(CorpusRefused, match="they do not declare the same held_out$"):
        train.train_pass(run, _quiet)
    _relist(nested, "held_out", held_out)
    _relist(nested, "training", [*_listed(nested, "training"), "UniRef50_Z99999"])
    with pytest.raises(CorpusRefused, match=r"lacks 1 of the training .*first: UniRef50_Z99999"):
        train.train_pass(run, _quiet)
    assert not run.out.exists()


def test_a_nested_sequence_without_a_row_in_the_parents_cut_is_refused(tmp_path: Path) -> None:
    # The same accessions, one training entry's sequence changed: the declarations agree.
    entries = {**ENTRIES, _ranked()[5]: ENTRIES[_ranked()[5]] + "W"}
    parent, nested = _samples(tmp_path, entries)
    assert _listed(nested, "held_out") == _listed(parent, "held_out")
    run = _uniref_run(tmp_path, nested, "encoder", parent_bank=parent, plan_steps=1)
    with pytest.raises(CorpusRefused, match="has no row for 1 of the sample's 14 sequences"):
        train.train_pass(run, _quiet)
    assert not (run.out / "own-encoder.json").exists() and not (run.out / "state.pt").exists()


def test_a_parents_cut_that_holds_the_sample_in_another_order_is_refused(tmp_path: Path) -> None:
    parent, nested = _samples(tmp_path)
    md5s = set(pq.read_table(nested / "sequences.parquet", columns=["md5"])["md5"].to_pylist())
    folder = parent / "lexicon" / LEXICON
    manifest = read_record(folder / "lexicon-bank.json")
    shards = manifest["passes"]["cut"]["shards"]
    paths = [folder / "cut" / f"shard-{s['shard']:05d}.parquet" for s in shards]
    kept = [len(md5s & set(pq.read_table(p)["md5"].to_pylist())) for p in paths]
    most = int(np.argmax(kept))
    assert kept[most] >= 2
    table = pq.read_table(paths[most])
    pq.write_table(table.take(list(reversed(range(table.num_rows)))), paths[most])
    shards[most]["sha256"] = file_sha256(paths[most])
    write_record(folder / "lexicon-bank.json", manifest)
    run = _uniref_run(tmp_path, nested, "encoder", parent_bank=parent, plan_steps=1)
    with pytest.raises(CorpusRefused, match="does not hold the sample's sequences once each"):
        train.train_pass(run, _quiet)


def test_a_parent_that_is_not_one_is_refused_before_the_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent, nested = _samples(tmp_path)
    photos = _bank(tmp_path / "photos")
    monkeypatch.setattr(train, "read_corpus", _never_read)
    refusals = [
        (_uniref_run(tmp_path, nested, "a", parent_bank=photos), "holds no UniRef50 sample"),
        (_run(tmp_path, photos, "b", parent_bank=parent), "only a uniref50 sample is read"),
    ]
    for run, says in refusals:
        with pytest.raises(CorpusRefused, match=says):
            train.train_pass(run, _quiet)
        assert not run.out.exists()
    write_lexicon_cut(nested)  # the sample's own folder, cut: no parent of itself
    run = _uniref_run(tmp_path, nested, "c", parent_bank=nested)
    with pytest.raises(CorpusRefused, match="holds the sample's own population, not a parent"):
        train.train_pass(run, _quiet)
    manifest = parent / "lexicon" / LEXICON / "lexicon-bank.json"
    write_record(manifest, {**read_record(manifest), "sequences_parquet_sha256": "0" * 64})
    run = _uniref_run(tmp_path, nested, "d", parent_bank=parent)
    with pytest.raises(CorpusRefused, match="the cut of another population"):
        train.train_pass(run, _quiet)
    write_lexicon_cut(parent)
    sequences = nested / "sequences.parquet"
    pq.write_table(pq.read_table(sequences).slice(1), sequences)
    run = _uniref_run(tmp_path, nested, "e", parent_bank=parent)
    with pytest.raises(CorpusRefused, match="does not hash to its population's declaration"):
        train.train_pass(run, _quiet)
    assert not any((tmp_path / name).exists() for name in "cde")


# ---------------------------------------------------------------- the job script


def test_the_stage_takes_the_parents_folder_apart_from_the_samples(tmp_path: Path) -> None:
    parent, nested = _samples(tmp_path)
    common = (sys.executable, str(ROOT), str(nested), LEXICON, str(tmp_path / "encoder"), "rev")
    # Without a parent, the sample's own folder must hold the lexicon's cut.
    done = _stage(*common, "train", "uniref50", "1", "1")
    assert done.returncode == 1 and f"MISSING the lexicon bank {LEXICON} in {nested}" in done.stdout
    nowhere = tmp_path / "nowhere"
    done = _stage(*common, "train", "uniref50", "1", "1", "none", str(nowhere))
    assert (
        done.returncode == 1 and f"MISSING the lexicon bank {LEXICON} in {nowhere}" in done.stdout
    )
    # With one, the training is given it (and none is no pretrained start): a seed that
    # differs from the parent's is the training's refusal, exit 2.
    _declare(nested, seed=1)
    for mode in ("train", "sample"):
        done = _stage(*common, mode, "uniref50", "1", "1", "none", str(parent))
        assert done.returncode == 2 and "do not declare the same seed" in done.stderr, done.stderr
        assert f"the cut of {LEXICON} is the parent population's, in {parent}" in done.stdout
        assert f"OWN_ENCODER_{mode.upper()}_EXIT 2" in done.stdout
    members = tmp_path / "members.txt"
    members.write_text("0" * 32 + "\n", encoding="ascii")
    done = _stage(*common, "train", str(members), "1", "1", "none", str(parent))
    assert done.returncode == 2 and "only a uniref50 sample is read" in done.stderr
