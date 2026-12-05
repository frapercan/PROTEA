"""The residue word fingerprint: its words, its folding, its configuration and its bank.

A small photo is written on disk the way the photo builder writes it and its population
prepared by the embedding bank's own pass. The fingerprint's bank is then written for it on
the processors and checked the way the platform's loader checks a bank: the manifest, the
shards, the recipe the configuration's id derives from, and the descriptors it is stored
under.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import uuid
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

from protea.core import residue_word_fingerprint as fingerprint
from protea.core._evaluation_leakage import FITTED_BACKENDS
from protea.core.embedding_bank.build import prepare_pass
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record
from protea.core.operations import load_embedding_bank as loader
from protea.infrastructure.orm.models.embedding.embedding_config import (
    RESIDUE_WORD_FINGERPRINT_BACKEND,
    VALID_BACKENDS,
)
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from tests.test_embedding_bank_build import _photo

#: The digest of the folding the bank uses (1,024 dimensions, seed 0). Pinned: a numpy
#: whose generator drew another table would give other vectors under the same name.
FOLDING_1024_SEED_0 = "a1b1a5cdfd741bce625dd5ec71a7584c90cc067e401d7b8f6f42502d5c9cbdde"
#: The configuration the triples' bank is loaded under (1,024 dimensions, seed 0), and the
#: sha256 of the half-precision vectors (what a bank stores) the code before words of other
#: lengths were counted gave this module's sequences at 64 and 1,024 dimensions.
TRIPLES_CONFIGURATION = uuid.UUID("1a2bae80-06f0-5ce6-93ab-75126a9f0b19")
TRIPLES_HALF_VECTORS = {
    64: "2eb18427e3f734e075170cc31fb95ad4305d3a7bdac07a66db968986bf89181a",
    1024: "a240a1e0720d90342890c86b5a5544972db0bc6729236a7fdd4d074a50f93ca9",
}


def _words(sequence: str) -> dict[str, int]:
    """The words of three residues of the 20, counted directly."""
    counts: dict[str, int] = {}
    for start in range(len(sequence) - 2):
        word = sequence[start : start + 3]
        if all(letter in fingerprint.ALPHABET for letter in word):
            counts[word] = counts.get(word, 0) + 1
    return counts


def _code(word: str) -> int:
    code = 0
    for letter in word:
        code = code * 20 + fingerprint.ALPHABET.index(letter)
    return code


def _word(code: int) -> str:
    """The word of three residues a code reads, first residue first."""
    return "".join(fingerprint.ALPHABET[(code // 20**place) % 20] for place in (2, 1, 0))


def _cancelling(width: int, seed: int) -> str:
    """A protein of two words that the folding sends to one dimension with opposite signs."""
    dimension, sign = fingerprint.folding_table(width, seed)
    for first in range(fingerprint.WORDS):
        twins = np.flatnonzero((dimension == dimension[first]) & (sign != sign[first]))
        if len(twins):
            return f"{_word(first)}X{_word(int(twins[0]))}"
    raise AssertionError("no two words of this folding cancel")


def _direct(sequence: str, width: int, seed: int) -> np.ndarray:
    """One protein's folded fingerprint, word by word, from the folding table."""
    dimension, sign = fingerprint.folding_table(width, seed)
    folded = np.zeros(width)
    for word, count in _words(sequence).items():
        folded[dimension[_code(word)]] += sign[_code(word)] * count
    norm = np.linalg.norm(folded)
    return folded / norm if norm else folded


def _sequences() -> dict[str, str]:
    rng = np.random.default_rng(3)
    letters = np.array(list(fingerprint.ALPHABET))
    found = {
        f"P{i:02d}": "".join(rng.choice(letters, size=int(rng.integers(30, 200))))
        for i in range(24)
    }
    found["Q01"] = "MQ"  # no word of three
    found["Q02"] = "MKXLLBZW"  # words with another letter do not count
    found["Q03"] = "XXXXXX"  # no word of the 20
    return found


SEQUENCES = _sequences()


def _bank(root: Path) -> Path:
    spec = {
        "sequences": {a: s for a, s in SEQUENCES.items() if a.startswith("P")},
        "unreviewed_sequences": {a: s for a, s in SEQUENCES.items() if a.startswith("Q")},
        "members": sorted(SEQUENCES),
    }
    photo = _photo(root, 211, spec)
    bank = root / "bank"
    prepare_pass([photo], bank, 600)
    return bank


def _run(bank: Path, *extra: str) -> int:
    return fingerprint.main(
        ["--bank", str(bank), "--width", "64", "--run-id", "job-1", "--revision", "r", *extra]
    )


class TestTheWords:
    def test_every_word_of_the_twenty_is_counted_and_no_other(self) -> None:
        sequences = ["ACDACD", "XAC", "MKXLLBZW", "AC", "CDA"]
        protein, word, count = fingerprint.word_counts(sequences)
        found = {(int(p), int(w)): int(c) for p, w, c in zip(protein, word, count, strict=True)}
        expected = {(p, _code(w)): c for p, s in enumerate(sequences) for w, c in _words(s).items()}
        assert found == expected
        assert (0, _code("ACD")) in found and found[(0, _code("ACD"))] == 2

    def test_a_word_never_spans_two_proteins(self) -> None:
        protein, word, _ = fingerprint.word_counts(["AC", "D", "ACD"])
        assert protein.tolist() == [2] and word.tolist() == [_code("ACD")]

    def test_no_sequence_or_only_short_ones_count_nothing(self) -> None:
        for sequences in ([], ["A"], ["AC", "D"]):
            protein, word, count = fingerprint.word_counts(sequences)
            assert len(protein) == len(word) == len(count) == 0


class TestTheFolding:
    def test_the_table_is_fixed_by_the_width_and_the_seed(self) -> None:
        dimension, sign = fingerprint.folding_table(64, 0)
        again, again_sign = fingerprint.folding_table(64, 0)
        other, _ = fingerprint.folding_table(64, 1)
        assert len(dimension) == len(sign) == fingerprint.WORDS == 8000
        assert np.array_equal(dimension, again) and np.array_equal(sign, again_sign)
        assert not np.array_equal(dimension, other)
        assert dimension.min() >= 0 and dimension.max() < 64
        assert set(sign.tolist()) == {-1.0, 1.0}

    def test_the_folding_the_bank_uses_hashes_as_pinned(self) -> None:
        assert fingerprint.folding_sha256() == FOLDING_1024_SEED_0
        assert fingerprint.folding_sha256(1024, 1) != FOLDING_1024_SEED_0
        assert fingerprint.folding_sha256(512, 0) != FOLDING_1024_SEED_0

    def test_a_fingerprint_is_the_folded_counts_at_unit_length(self) -> None:
        sequences = list(SEQUENCES.values())
        found = fingerprint.fingerprints(sequences, 64, 0)
        for row, sequence in zip(found, sequences, strict=True):
            assert np.allclose(row, _direct(sequence, 64, 0), atol=1e-6)
        norms = np.linalg.norm(found, axis=1)
        empty = [not _words(s) for s in sequences]
        assert np.allclose(norms[~np.array(empty)], 1.0, atol=1e-6)
        assert np.all(norms[np.array(empty)] == 0.0)

    def test_the_folded_cosine_approximates_the_cosine_of_the_counts(self) -> None:
        sequences = list(SEQUENCES.values())[:24]
        folded = fingerprint.fingerprints(sequences, 1024, 0)
        counts = np.zeros((len(sequences), fingerprint.WORDS))
        for i, sequence in enumerate(sequences):
            for word, count in _words(sequence).items():
                counts[i, _code(word)] = count
        counts /= np.linalg.norm(counts, axis=1, keepdims=True)
        gaps = np.array(
            [
                abs(float(folded[i] @ folded[j]) - float(counts[i] @ counts[j]))
                for i, j in itertools.combinations(range(len(sequences)), 2)
            ]
        )
        # Signed hashing keeps an inner product unbiased with a spread of about sqrt(2 / width)
        # for unit vectors; the bounds leave room for the extremes of 276 pairs.
        spread = np.sqrt(2 / 1024)
        assert gaps.mean() < spread and gaps.max() < 4 * spread

    def test_a_batch_boundary_changes_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sequences = list(SEQUENCES.values())
        whole = fingerprint.fingerprints(sequences, 64, 0)
        monkeypatch.setattr(fingerprint, "BATCH_ROWS", 4)
        assert np.array_equal(fingerprint.fingerprints(sequences, 64, 0), whole)

    def test_a_folding_needs_a_dimension(self) -> None:
        with pytest.raises(ValueError, match="at least one dimension"):
            fingerprint.folding_table(0, 0)

    def test_the_words_of_three_keep_their_configuration_their_folding_and_their_vectors(
        self,
    ) -> None:
        """Counting words of other lengths changed nothing of the triples' configuration 1a2bae80."""
        assert fingerprint.configuration_id() == TRIPLES_CONFIGURATION
        assert fingerprint.folding_sha256() == FOLDING_1024_SEED_0
        sequences = list(SEQUENCES.values())
        for default, three in zip(
            fingerprint.word_counts(sequences), fingerprint.word_counts(sequences, 3), strict=True
        ):
            assert np.array_equal(default, three)
        for width, digest in TRIPLES_HALF_VECTORS.items():
            half = fingerprint.fingerprints(sequences, width, 0).astype(np.float16)
            assert hashlib.sha256(half.tobytes()).hexdigest() == digest


class TestTheConfiguration:
    def test_the_configuration_is_named_after_its_folding(self) -> None:
        digest = fingerprint.folding_sha256()
        recipe = fingerprint.configuration_recipe(digest)
        assert recipe["model_name"] == f"residue-word-fingerprint/{digest}"
        assert recipe["model_backend"] == RESIDUE_WORD_FINGERPRINT_BACKEND
        assert derive_embedding_config_id(recipe) == fingerprint.configuration_id()
        assert fingerprint.configuration_id(1024, 1) != fingerprint.configuration_id()

    def test_the_tag_is_a_producer_the_platform_accepts_and_not_a_fitted_one(self) -> None:
        assert fingerprint.BACKEND in VALID_BACKENDS
        assert fingerprint.BACKEND not in FITTED_BACKENDS

    def test_the_body_passes_the_configuration_endpoints_validation(self) -> None:
        body = fingerprint.configuration()
        validated = validate_embedding_config_body(body)
        assert validated["kind"] == "pretrained"
        assert validated["trained_on_annotation_set_id"] is None
        assert derive_embedding_config_id(validated) == fingerprint.configuration_id()
        assert fingerprint.folding_sha256() in body["description"]

    def test_a_name_needs_a_sha256(self) -> None:
        with pytest.raises(ValueError, match="not a sha256"):
            fingerprint.model_name("1024-0")


class TestTheBank:
    def test_the_bank_is_one_the_loader_reads(self, tmp_path: Path) -> None:
        bank = _bank(tmp_path)
        assert _run(bank) == 0
        config = fingerprint.configuration_id(64, 0)
        manifest = read_record(bank / f"bank-{config}.json")
        assert manifest["status"] == "complete", manifest["refusals"]
        assert manifest["config_id"] == str(config) and manifest["dim"] == 64
        assert manifest["model_revision"] == fingerprint.folding_sha256(64, 0)
        assert manifest["card"] == "cpu" and manifest["token_budgets"] == []
        block = manifest[fingerprint.BLOCK]
        assert set(block) == set(fingerprint.BLOCK_KEYS)
        wordless = sum(1 for sequence in SEQUENCES.values() if not _words(sequence))
        assert wordless == 3
        assert block["without_words"] == wordless and block["width"] == 64 and block["seed"] == 0
        assert block["folded_to_zero"] == 0 and block["folded_to_zero_examples"] == []
        assert block["words_counted"] == sum(sum(_words(s).values()) for s in SEQUENCES.values())
        assert len(manifest["shards"]) > 1
        sha = file_sha256(bank / f"bank-{config}.json")
        assert loader.read_bank_manifest(bank, config, sha)["sequences"] == len(SEQUENCES)
        loader.check_shards(bank, manifest)
        short, long = loader.descriptors(manifest)
        assert short == f"bank-residue-word-fingerprint-{manifest['model_revision'][:12]}-cuts-211"
        assert "words of 3 consecutive residues" in long and "64 dimensions" in long
        assert "3 sequences without any word have a zero vector" in long

    def test_each_vector_is_its_sequences_fingerprint_in_half_precision(
        self, tmp_path: Path
    ) -> None:
        bank = _bank(tmp_path)
        assert _run(bank) == 0
        config = fingerprint.configuration_id(64, 0)
        by_md5 = {hashlib.md5(s.encode()).hexdigest(): s for s in SEQUENCES.values()}
        rows = 0
        for path in sorted((bank / "vectors" / str(config)).glob("shard-*.parquet")):
            table = pq.read_table(path)
            vectors = table.column("vector").combine_chunks().flatten().to_numpy()
            vectors = vectors.reshape(table.num_rows, 64)
            for md5, vector in zip(table.column("md5").to_pylist(), vectors, strict=True):
                expected = _direct(by_md5[md5], 64, 0).astype(np.float16)
                assert np.array_equal(vector, expected)
                rows += 1
        assert rows == len(SEQUENCES)

    def test_a_pilot_range_leaves_the_manifest_for_the_last_job(self, tmp_path: Path) -> None:
        bank = _bank(tmp_path)
        assert _run(bank, "--first", "0", "--last", "0") == 0
        config = fingerprint.configuration_id(64, 0)
        assert not (bank / f"bank-{config}.json").exists()
        assert _run(bank) == 0
        manifest = read_record(bank / f"bank-{config}.json")
        assert manifest["status"] == "complete"
        assert manifest["runs"] == ["job-1"]

    def test_a_population_that_changed_is_refused_before_anything_is_written(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank = _bank(tmp_path)
        recorded = (bank / "prepare.json").read_text()
        prepare = json.loads(recorded)
        prepare["sequences_parquet_sha256"] = "0" * 64
        (bank / "prepare.json").write_text(json.dumps(prepare))
        assert _run(bank) == 2
        assert "sequences.parquet is missing or does not hash" in capsys.readouterr().err
        assert not (bank / "vectors").exists()
        (bank / "prepare.json").write_text(recorded)
        (bank / "shards.json").unlink()
        assert _run(bank) == 2
        assert "shards.json is missing" in capsys.readouterr().err

    def test_a_protein_whose_words_cancel_is_counted_apart_from_one_without_words(
        self, tmp_path: Path
    ) -> None:
        cancelling = _cancelling(64, 0)
        protein, _, count = fingerprint.word_counts([cancelling])
        assert protein.tolist() == [0, 0] and count.sum() == 2
        assert not fingerprint.fingerprints([cancelling], 64, 0).any()
        sequences = {"P01": SEQUENCES["P01"], "P02": cancelling, "P03": "MQ"}
        spec = {
            "sequences": {a: sequences[a] for a in ("P01", "P02")},
            "unreviewed_sequences": {"P03": sequences["P03"]},
            "members": sorted(sequences),
        }
        photo = _photo(tmp_path, 211, spec)
        bank = tmp_path / "bank"
        prepare_pass([photo], bank, 600)
        assert _run(bank) == 0
        manifest = read_record(bank / f"bank-{fingerprint.configuration_id(64, 0)}.json")
        assert manifest["status"] == "complete", manifest["refusals"]
        block = manifest[fingerprint.BLOCK]
        md5 = {a: hashlib.md5(s.encode()).hexdigest() for a, s in sequences.items()}
        assert block["without_words"] == 1 and block["without_words_examples"] == [md5["P03"]]
        assert block["folded_to_zero"] == 1 and block["folded_to_zero_examples"] == [md5["P02"]]
        _, long = loader.descriptors(manifest)
        assert (
            "1 sequences without any word and 1 whose words cancel in the folding have a zero "
            "vector" in long
        )

    def test_a_shard_record_that_does_not_count_its_rows_folded_to_zero_refuses_the_manifest(
        self, tmp_path: Path
    ) -> None:
        bank = _bank(tmp_path)
        assert _run(bank) == 0
        config = fingerprint.configuration_id(64, 0)
        path = bank / "vectors" / str(config) / "shard-00000.json"
        record = read_record(path)
        del record["folded_to_zero"]
        path.write_text(json.dumps(record))
        manifest = fingerprint.manifest_pass(bank, 64, 0, "r")
        assert manifest["status"] == "refused"
        assert "does not count its rows folded to zero" in " ".join(manifest["refusals"])

    def test_shards_of_another_folding_refuse_the_manifest(self, tmp_path: Path) -> None:
        bank = _bank(tmp_path)
        assert _run(bank) == 0
        config = fingerprint.configuration_id(64, 0)
        run = bank / "vectors" / str(config) / "runs" / "job-1.json"
        record = read_record(run)
        record["model_revision"] = fingerprint.folding_sha256(64, 1)
        run.write_text(json.dumps(record))
        manifest = fingerprint.manifest_pass(bank, 64, 0, "r")
        assert manifest["status"] == "refused"
        assert "another folding table" in " ".join(manifest["refusals"])
