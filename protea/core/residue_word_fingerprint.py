"""The residue word fingerprint: a protein's counts of its words of three residues, as an embedding bank.

A representation with no model and no label: the counts of a protein's words of three
consecutive residues of the 20 standard amino acids (its 3-mer spectrum), compared by cosine.
A word with any other letter (X, B, Z, U, O) does not count. Beside the segment encoder
(rung 12b) the counts are the sequence-level signal that the encoder's near-identical misses
lacked, and :mod:`protea.core.weighted_cosine_fusion` fuses the two into one configuration.

THE FOLDING. The 8,000 words are folded into ``width`` dimensions by signed feature hashing:
each word goes to one dimension with a sign, both drawn once from numpy's generator seeded with
``seed`` (:data:`GENERATOR`). A fingerprint is then a fixed linear map of the counts, scaled to
unit length, and the cosine of two folded fingerprints approximates the cosine of their counts.
The seed, 0 (:data:`SEED`), was fixed before the width was picked; the width, 1,024
(:data:`WIDTH`), was picked label-free on the toy's three fitting windows as the smallest
width whose nearest donor kept the exact counts' mean global identity within 0.002 (ADR-D67,
decision 10). A protein without any word (shorter than three residues, or with no run of
three of the 20) keeps a zero vector, which the search's cosine reads as similar to nothing.
So does a protein whose words' signed counts cancel in every dimension of the folding. Its
bank counts and names the two apart (``without_words`` and ``folded_to_zero``).
:func:`word_counts` takes a word length, three unless another is named: the word statistics
(:mod:`protea.core.residue_word_statistics`) and the standardised residue words
(:mod:`protea.core.standardised_residue_words`) count words of five with it.

ONE CONFIGURATION PER FOLDING. The configuration's ``model_name`` is
``residue-word-fingerprint/<sha256 of the folding table>`` (:func:`folding_sha256`: the
alphabet, the word length, the width, the seed and every word's dimension and sign, as canonical
JSON), so two foldings get two content-derived ids. Its backend, ``residue-word-fingerprint``,
is a producer tag in ``VALID_BACKENDS`` that only this module's banks carry. It is not in the
leakage guard's ``FITTED_BACKENDS``: nothing is fitted, so the configuration declares no
training release. The recipe's layer and pooling fields describe no model: layer 0, no
aggregation over layers, and one vector per protein (``mean``: the folded counts divided by the
number of words point the same way), stored at unit length.

THE BANK (ADR-D62). ``python -m protea.core.residue_word_fingerprint`` reads a bank folder's
population, the embedding bank's ``prepare`` pass (``sequences.parquet`` and ``shards.json``,
each checked against the sha256 its record, ``prepare.json``, names:
:func:`protea.core.embedding_bank.build.checked_population`), writes every shard's vectors as
``vectors/<config>/shard-NNNNN.parquet`` with its record, and, once no shard is missing,
``bank-<config>.json`` through the embedding bank's own writer with the fingerprint's block: the
manifest ``load_embedding_bank`` verifies. It runs on the processors of a machine with PROTEA
installed (no card, no model, no download); it is not among the files
``deploy/cluster/builder_files.txt`` ships to a cluster node.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq

from protea.core import file_stage
from protea.core.embedding_bank.build import (
    BankRefused,
    checked_population,
    write_bank_manifest,
    write_shard,
)
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record, write_record

__all__ = [
    "ALPHABET",
    "BACKEND",
    "BLOCK",
    "BLOCK_KEYS",
    "FingerprintRefused",
    "FingerprintRun",
    "GENERATOR",
    "SEED",
    "WIDTH",
    "WORDS",
    "WORD_LENGTH",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "fingerprints",
    "folding_sha256",
    "folding_table",
    "main",
    "manifest_pass",
    "model_name",
    "vectors_pass",
    "word_counts",
]

#: The producer tag of the configuration, its lineage and the first half of its ``model_name``.
BACKEND = "residue-word-fingerprint"
#: The 20 standard amino acids, in the order a word's code reads them.
ALPHABET = "ACDEFGHIKLMNPQRSTVWY"
WORD_LENGTH = 3
WORDS = len(ALPHABET) ** WORD_LENGTH
#: The folding: the width picked label-free on the fitting windows (ADR-D67, decision 10),
#: the seed fixed before the pick.
WIDTH = 1024
SEED = 0
#: How the folding table is drawn, in the words the bank's block records.
GENERATOR = (
    "numpy.random.default_rng(seed): integers(0, width, words) gives each word's dimension, "
    "then choice([-1.0, 1.0], words) its sign"
)
#: The manifest key of the fingerprint's block in ``bank-<config>.json``, and the block's keys.
BLOCK = "residue_word_fingerprint"
BLOCK_KEYS = (
    "name",
    "alphabet",
    "word_length",
    "words",
    "width",
    "seed",
    "generator",
    "folding_sha256",
    "words_counted",
    "without_words",
    "without_words_examples",
    "folded_to_zero",
    "folded_to_zero_examples",
)
#: Rows folded at once, so a shard's dense rows stay small (16,384 x 1,024 doubles: 128 MiB).
BATCH_ROWS = 16_384
_SOFTWARE = ("numpy", "pyarrow")
_EXAMPLES = 5


class FingerprintRefused(RuntimeError):
    """The inputs cannot make a fingerprint bank; nothing is written past the refusal."""


def _letter_codes() -> np.ndarray:
    """Each byte's code: its place in :data:`ALPHABET`, or 20 for any other letter.

    Built in one call, with no item assignment: the documentation's build imports this module
    with numpy mocked, and a mock takes a call but not an assignment.
    """
    return np.array(
        [ALPHABET.index(chr(b)) if chr(b) in ALPHABET else len(ALPHABET) for b in range(256)],
        dtype=np.int64,
    )


_CODES = _letter_codes()


def _words_of_length(word_length: int) -> int:
    """How many words of ``word_length`` residues of the 20 there are."""
    if word_length < 1:
        raise ValueError(f"a word holds at least one residue, not {word_length}")
    return len(ALPHABET) ** word_length


def folding_table(width: int = WIDTH, seed: int = SEED) -> tuple[np.ndarray, np.ndarray]:
    """Each word's dimension (int64) and sign (float32), drawn once from the seeded generator."""
    if width < 1:
        raise ValueError(f"a folding needs at least one dimension, not {width}")
    rng = np.random.default_rng(seed)
    dimension = rng.integers(0, width, WORDS)
    sign = rng.choice(np.array([-1.0, 1.0], dtype=np.float32), WORDS)
    return dimension, sign


def folding_sha256(width: int = WIDTH, seed: int = SEED) -> str:
    """The sha256 of the folding table as canonical JSON: what names the configuration."""
    dimension, sign = folding_table(width, seed)
    document = {
        "alphabet": ALPHABET,
        "word_length": WORD_LENGTH,
        "width": width,
        "seed": seed,
        "dimension": [int(d) for d in dimension],
        "sign": [int(s) for s in sign],
    }
    text = json.dumps(document, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def word_counts(
    sequences: Sequence[str], word_length: int = WORD_LENGTH
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Every (protein, word, count) with a count above zero, words of the 20 residues only.

    A word is ``word_length`` consecutive residues, three unless another length is named.
    Its code reads its residues as digits in base 20, first residue first. A word never
    spans two proteins, and one with a letter outside :data:`ALPHABET` is skipped.
    """
    words = _words_of_length(word_length)
    lengths = np.fromiter((len(s) for s in sequences), np.int64, len(sequences))
    text = "".join(sequences).encode("ascii", errors="replace")
    letters = _CODES[np.frombuffer(text, np.uint8)]
    starts = len(letters) - word_length + 1
    if starts <= 0:
        empty = np.zeros(0, np.int64)
        return empty, empty, np.zeros(0, np.float64)
    protein = np.repeat(np.arange(len(sequences)), lengths)
    whole = protein[:starts] == protein[word_length - 1 :]
    code = np.zeros(starts, np.int64)
    for offset in range(word_length):
        part = letters[offset : offset + starts]
        whole &= part < len(ALPHABET)
        code = code * len(ALPHABET) + part
    key = protein[:starts][whole] * words + code[whole]
    found, counts = np.unique(key, return_counts=True)
    return found // words, found % words, counts.astype(np.float64)


def _folded(sequences: Sequence[str], width: int, seed: int) -> tuple[np.ndarray, np.ndarray]:
    """The proteins' unit fingerprints (float32, in their order) and each one's words counted."""
    dimension, sign = folding_table(width, seed)
    out = np.zeros((len(sequences), width), dtype=np.float32)
    counted = np.zeros(len(sequences), dtype=np.int64)
    for start in range(0, len(sequences), BATCH_ROWS):
        batch = sequences[start : start + BATCH_ROWS]
        protein, word, count = word_counts(batch)
        counted[start : start + len(batch)] = np.bincount(
            protein, weights=count, minlength=len(batch)
        ).astype(np.int64)
        flat = np.bincount(
            protein * width + dimension[word],
            weights=count * sign[word],
            minlength=len(batch) * width,
        )
        # A batch without any word gives integer zeros: the division below needs floats.
        folded = flat.astype(np.float64, copy=False).reshape(len(batch), width)
        norms = np.linalg.norm(folded, axis=1, keepdims=True)
        np.divide(folded, norms, out=folded, where=norms > 0)
        out[start : start + len(batch)] = folded
    return out, counted


def fingerprints(sequences: Sequence[str], width: int = WIDTH, seed: int = SEED) -> np.ndarray:
    """The proteins' folded fingerprints at unit length, float32, in their order.

    A protein without any word keeps a zero row.
    """
    return _folded(sequences, width, seed)[0]


# The configuration ---------------------------------------------------------------


def model_name(folding_digest: str) -> str:
    """``residue-word-fingerprint/<sha256>``: the name of the configuration of one folding."""
    digest = folding_digest.strip().lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError(f"{folding_digest!r} is not a sha256 of a folding table")
    return f"{BACKEND}/{digest}"


def configuration_recipe(folding_digest: str) -> dict[str, Any]:
    """The identity fields of the configuration of one folding, every one stated."""
    return {
        "model_name": model_name(folding_digest),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "none",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": True,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(width: int = WIDTH, seed: int = SEED) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one folding."""
    return derive_embedding_config_id(configuration_recipe(folding_sha256(width, seed)))


def configuration(width: int = WIDTH, seed: int = SEED) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one folding.

    Not fitted on annotations, so the body declares no training release and the kind
    ``pretrained``; its lineage is its own.
    """
    digest = folding_sha256(width, seed)
    return {
        **configuration_recipe(digest),
        "kind": "pretrained",
        "family": BACKEND,
        "display_name": f"residue word fingerprint, words of {WORD_LENGTH} folded to {width}",
        "description": (
            f"The residue word fingerprint, label-free and free of any model: the counts of a "
            f"protein's words of {WORD_LENGTH} consecutive residues of the 20 standard amino "
            f"acids ({WORDS:,} words; a word with any other letter does not count), folded into "
            f"{width:,} dimensions by signed feature hashing (seed {seed}, folding table sha256 "
            f"{digest}) and scaled to unit length, so the search's cosine approximates the "
            "cosine of the counts. A protein without any word has a zero vector."
        ),
    }


# The bank ------------------------------------------------------------------------


@dataclass(frozen=True)
class FingerprintRun:
    """One vectors job: the bank's population, the folding and the shards it may do."""

    bank: Path
    first: int
    last: int
    width: int = WIDTH
    seed: int = SEED
    run_id: str = "local"


def _shard_rows(bank: Path, shard: int) -> tuple[list[str], list[str]]:
    table = pq.ParquetFile(bank / "sequences.parquet").read_row_group(
        shard, columns=["md5", "sequence"]
    )
    return table.column("md5").to_pylist(), table.column("sequence").to_pylist()


def _vectors_shard(run: FingerprintRun, out: Path, shard: dict[str, Any]) -> dict[str, Any]:
    started = time.monotonic()
    md5s, sequences = _shard_rows(run.bank, int(shard["shard"]))
    if len(md5s) != int(shard["rows"]):
        raise FingerprintRefused(
            f"shard {shard['shard']} holds {len(md5s)} rows, shards.json {shard['rows']}"
        )
    vectors, counted = _folded(sequences, run.width, run.seed)
    half = vectors.astype(np.float16)
    # A protein without any word is zero, and so is one whose words' signed counts cancel.
    wordless = np.asarray(counted == 0, dtype=bool)
    folded_to_zero = np.asarray(~half.astype(np.float32).any(axis=1), dtype=bool) & ~wordless
    finite = np.asarray(np.isfinite(half.astype(np.float32)).all(axis=1), dtype=bool)
    path = write_shard(out, int(shard["shard"]), md5s, half)
    record = {
        "shard": int(shard["shard"]),
        "rows": len(md5s),
        "dim": int(half.shape[1]),
        "residues": sum(len(s) for s in sequences),
        "words_counted": int(counted.sum()),
        "without_words": int(wordless.sum()),
        "without_words_examples": [m for m, e in zip(md5s, wordless.tolist(), strict=True) if e][
            :_EXAMPLES
        ],
        "folded_to_zero": int(folded_to_zero.sum()),
        "folded_to_zero_examples": [
            m for m, z in zip(md5s, folded_to_zero.tolist(), strict=True) if z
        ][:_EXAMPLES],
        "not_finite": int((~finite).sum()),
        "not_finite_examples": [m for m, ok in zip(md5s, finite.tolist(), strict=True) if not ok][
            :_EXAMPLES
        ],
        "sha256": file_sha256(path),
        "seconds": round(time.monotonic() - started, 1),
        "run": run.run_id,
    }
    write_record(path.with_suffix(".json"), record)
    return record


def vectors_pass(run: FingerprintRun) -> dict[str, Any]:
    """The shards ``first`` to ``last`` that have no record yet, one after the other."""
    started = time.monotonic()
    try:
        checked_population(run.bank)
    except BankRefused as refused:
        raise FingerprintRefused(str(refused)) from refused
    digest = folding_sha256(run.width, run.seed)
    config = str(derive_embedding_config_id(configuration_recipe(digest)))
    out = run.bank / "vectors" / config
    out.mkdir(parents=True, exist_ok=True)
    shards = read_record(run.bank / "shards.json")["shards"]
    todo = [
        s
        for s in shards
        if run.first <= int(s["shard"]) <= run.last
        and not (out / f"shard-{int(s['shard']):05d}.json").exists()
    ]
    done = []
    for shard in todo:
        done.append(_vectors_shard(run, out, shard))
        print(
            f"{time.strftime('%H:%M:%S')} shard {shard['shard']} rows {done[-1]['rows']} {done[-1]['seconds']} s",
            flush=True,
        )
    record = {
        "pass": "vectors",
        "config_id": config,
        "run_id": run.run_id,
        "range": [run.first, run.last],
        # A fingerprint has no padded pass, so no token budget.
        "token_budget": None,
        "model_revision": digest,
        "environment": file_stage.environment("cpu", _SOFTWARE),
        "shards_done": [r["shard"] for r in done],
        "seconds": round(time.monotonic() - started),
    }
    if done:
        (out / "runs").mkdir(exist_ok=True)
        write_record(out / "runs" / f"{run.run_id}.json", record)
    return record


def _block(digest: str, width: int, seed: int, records: list[dict[str, Any]]) -> dict[str, Any]:
    """The fingerprint's block: the folding, the words the shards counted and the zero rows."""
    examples = [m for r in records for m in r.get("without_words_examples", [])]
    folded = [m for r in records for m in r.get("folded_to_zero_examples", [])]
    block = {
        "name": BACKEND,
        "alphabet": ALPHABET,
        "word_length": WORD_LENGTH,
        "words": WORDS,
        "width": width,
        "seed": seed,
        "generator": GENERATOR,
        "folding_sha256": digest,
        "words_counted": sum(int(r["words_counted"]) for r in records),
        "without_words": sum(int(r["without_words"]) for r in records),
        "without_words_examples": examples[:_EXAMPLES],
        "folded_to_zero": sum(int(r.get("folded_to_zero", 0)) for r in records),
        "folded_to_zero_examples": folded[:_EXAMPLES],
    }
    return block


def manifest_pass(bank: Path, width: int, seed: int, revision: str) -> dict[str, Any]:
    """Write ``bank-<config>.json``: ``complete``, or ``refused`` with every reason.

    The embedding bank's own writer with this folding's recipe, its refusals (shards
    computed with another folding, vectors of another width, or a shard record that does
    not count its rows folded to zero) and its block. The folding table's sha256 is the
    model's revision.
    """
    digest = folding_sha256(width, seed)

    def own(
        records: list[dict[str, Any]], runs: list[dict[str, Any]]
    ) -> tuple[list[str], dict[str, Any]]:
        problems = []
        if runs and {str(r["model_revision"]) for r in runs} != {digest}:
            problems.append("the shards were computed with another folding table")
        if any(int(r["dim"]) != width for r in records):
            problems.append(f"a shard's vectors do not have {width} dimensions")
        if any("folded_to_zero" not in r for r in records):
            problems.append("a shard's record does not count its rows folded to zero")
        block = _block(digest, width, seed, records)
        # A fingerprint has no padded pass: its bank names no token budget.
        return problems, {"model_revision": digest, "token_budgets": [], BLOCK: block}

    return write_bank_manifest(bank, configuration_recipe(digest), revision, own)


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.residue_word_fingerprint")
    parser.add_argument("--bank", type=Path, required=True)
    parser.add_argument("--width", type=int, default=WIDTH)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--first", type=int, default=0)
    parser.add_argument("--last", type=int, default=None)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--revision", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """0 done, 2 refused, 3 manifest refused.

    The manifest is written as soon as no shard of the bank is missing; a range that
    leaves shards for other jobs ends without one.
    """
    args = _parser().parse_args(argv)
    try:
        checked_population(args.bank)
        shards = read_record(args.bank / "shards.json")["shards"]
        last = args.last if args.last is not None else max(int(s["shard"]) for s in shards)
        run = FingerprintRun(args.bank, args.first, last, args.width, args.seed, args.run_id)
        record = vectors_pass(run)
        out = args.bank / "vectors" / record["config_id"]
        missing = [s for s in shards if not (out / f"shard-{int(s['shard']):05d}.json").exists()]
        if missing:
            print(f"the manifest waits for {len(missing)} shards of the bank", flush=True)
            return 0
        manifest = manifest_pass(args.bank, args.width, args.seed, args.revision)
    except (FingerprintRefused, BankRefused) as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    return 0 if manifest["status"] == "complete" else 3


if __name__ == "__main__":
    raise SystemExit(main())
