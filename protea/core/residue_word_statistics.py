"""The word statistics of a population of proteins: each word's mean and standard deviation of its frequency.

What the standardised residue words (:mod:`protea.core.standardised_residue_words`) standardise a
protein's words by, label-free: the laboratory's recipe (``huella_dispersa.py`` at a fixed word
length). The population is the member sequences of one photo, each distinct sequence once, in the
order of their length and then their md5 (a reading of a window is standardised on the photo of
its t0, and no annotation is read). A population protein's frequency of a word is the word's count
over the protein's words counted, words of the 20 standard amino acids only. Over the population's
n proteins (one without any word counts as all zeros), a word's mean is the sum of its frequencies
over n and its standard deviation is sqrt(max(sum of its squared frequencies / n - mean^2, 0)) +
1e-6 (:data:`STANDARD_DEVIATION_OFFSET`, the laboratory's). Only the words some population protein
holds are kept, the population words, in the order of their codes: any other word can match
nothing, so a protein's frequencies are taken over the population words it holds
(:func:`population_frequencies`; the laboratory dropped the words its bank did not hold first).

ONE DEFINITION, IN BOUNDED MEMORY. :class:`WordStatisticsSums` is the only arithmetic of the
statistics. It sums the population in its order, in batches of :data:`STATISTICS_BATCH_ROWS`
proteins, and adds each batch's sums to the running ones: the statistics are sums in this order and
these batches, and another batch size can move their last bits and with them their sha256. A batch
is counted in slices of at most :data:`COUNTING_RESIDUES` residues (:func:`counting_slices`), whose
frequencies are added word by word into the batch's sums in the batch's protein order, one addition
at a time: the same additions, in the same order, as one count of the whole batch, so the slices
change no bit and a batch of the longest proteins needs a few hundred megabytes rather than
gigabytes. A slice is never smaller than one protein, so a protein longer than the budget is
counted whole.

THE SHA256 (:func:`statistics_sha256`) covers the population's record (the photo's cut, kind and
manifest sha256, its members, its member sequences and the sha256 of their md5s, sorted, one per
line), the word length and the offset, then every population word's code, holders, mean and
standard deviation. It names the statistics: in the store they live under it
(``residue-word-statistics/<sha256>/``, :func:`statistics_key` and :func:`record_key`, written by
the operation ``compute_residue_word_statistics``), and :func:`read_statistics` refuses statistics
the store does not hold or whose values do not hash to their name.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from typing import Any, NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.residue_word_fingerprint import ALPHABET, word_counts

__all__ = [
    "COUNTING_RESIDUES",
    "STANDARD_DEVIATION_OFFSET",
    "STATISTICS_BATCH_ROWS",
    "STATISTICS_COLUMNS",
    "STATISTICS_FOLDER",
    "PopulationFrequencies",
    "WordStatistics",
    "WordStatisticsRefused",
    "WordStatisticsSums",
    "canonical_json",
    "checked_sha256",
    "counting_slices",
    "population_batches",
    "population_frequencies",
    "read_statistics",
    "record_key",
    "statistics_key",
    "statistics_parquet",
    "statistics_sha256",
    "word_statistics",
]

#: Added to every word's standard deviation, as the laboratory added it: a word only a few
#: population proteins hold weighs most, and the offset bounds its weight.
STANDARD_DEVIATION_OFFSET = 1e-6
#: The store's folder of word statistics, one folder per sha256, and their columns.
STATISTICS_FOLDER = "residue-word-statistics"
STATISTICS_COLUMNS = ("word", "holders", "mean", "standard_deviation")
#: Population proteins whose words are summed at once. The statistics are sums in this order
#: and these batches: another batch size can move their last bits, and with them their sha256.
STATISTICS_BATCH_ROWS = 16_384
#: Residues counted at once. Counting holds about 60 bytes per residue (the codes, their keys
#: and a sorted copy), so a slice needs about 250 MB; the slices change no bit of any result.
COUNTING_RESIDUES = 1 << 22
_BYTES = (
    "word and holders as int64, then mean and standard deviation as float64, little-endian, "
    "each column whole in that order"
)
_SHA256 = re.compile(r"[0-9a-f]{64}")


class WordStatisticsRefused(RuntimeError):
    """The inputs cannot make, name or read the word statistics; nothing is written past the refusal."""


def checked_sha256(text: str, what: str) -> str:
    """``text`` as a sha256 in lower case, refused unless it is one."""
    digest = str(text).strip().lower()
    if not _SHA256.fullmatch(digest):
        raise WordStatisticsRefused(f"{text!r} is not the sha256 of {what}")
    return digest


def canonical_json(declaration: Mapping[str, Any]) -> bytes:
    """A declaration as canonical JSON and a newline, the first bytes a sha256 here reads."""
    return (json.dumps(declaration, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")


@dataclass(frozen=True, eq=False)
class WordStatistics:
    """A population's words: every word it holds, by code, with its holders, mean and standard deviation.

    ``proteins`` is the population's size, the n of every mean; ``words`` ascend.
    """

    word_length: int
    proteins: int
    words: np.ndarray
    holders: np.ndarray
    mean: np.ndarray
    standard_deviation: np.ndarray

    @cached_property
    def places(self) -> np.ndarray:
        """Each word code's column among the population words, -1 for a word no protein holds.

        Built once and kept (4 bytes per word of the length: 12.8 MB for words of five), so a
        word's column is a lookup and not a search over the population words.
        """
        table = np.full(len(ALPHABET) ** self.word_length, -1, dtype=np.int32)
        table[self.words] = np.arange(len(self.words), dtype=np.int32)
        return table


def counting_slices(lengths: Sequence[int], budget: int = COUNTING_RESIDUES) -> list[slice]:
    """Consecutive slices of the proteins, each of at most ``budget`` residues or one protein."""
    slices: list[slice] = []
    first, residues = 0, 0
    for index, length in enumerate(lengths):
        if residues and residues + length > budget:
            slices.append(slice(first, index))
            first, residues = index, 0
        residues += length
    if first < len(lengths):
        slices.append(slice(first, len(lengths)))
    return slices


class WordStatisticsSums:
    """The running sums of the statistics over a population given in its order, batch by batch.

    :meth:`add_batch` takes the next batch of :data:`STATISTICS_BATCH_ROWS` proteins (the last
    may be shorter); :meth:`statistics` gives the statistics of every protein added. The
    module's docstring says why the slices change no bit.
    """

    def __init__(self, word_length: int, budget: int = COUNTING_RESIDUES) -> None:
        if not 1 <= word_length <= 6:
            raise ValueError(f"words of 1 to 6 residues have dense statistics, not {word_length}")
        self.word_length = word_length
        self.budget = budget
        self.size = len(ALPHABET) ** word_length
        self.sums = np.zeros(self.size)
        self.squares = np.zeros(self.size)
        self.holders = np.zeros(self.size, np.int64)
        self.proteins = 0

    def add_batch(self, batch: Sequence[str]) -> None:
        """Add one batch's frequencies, its proteins in the population's order."""
        if len(batch) > STATISTICS_BATCH_ROWS:
            raise ValueError(
                f"a batch holds at most {STATISTICS_BATCH_ROWS} proteins, not {len(batch)}"
            )
        batch_sums, batch_squares = np.zeros(self.size), np.zeros(self.size)
        for part in counting_slices([len(sequence) for sequence in batch], self.budget):
            proteins = batch[part]
            protein, word, count = word_counts(proteins, self.word_length)
            total = np.bincount(protein, weights=count, minlength=len(proteins))
            frequency = count / total[protein]
            # One addition at a time, in the batch's protein order: what np.bincount does over
            # the whole batch, so the batch's sums are its bits exactly.
            np.add.at(batch_sums, word, frequency)
            np.add.at(batch_squares, word, frequency * frequency)
            self.holders += np.bincount(word, minlength=self.size)
        self.sums += batch_sums
        self.squares += batch_squares
        self.proteins += len(batch)

    def statistics(self) -> WordStatistics:
        """The statistics of every protein added, over the words they hold."""
        held = np.flatnonzero(self.holders)
        proteins = max(self.proteins, 1)
        mean = self.sums[held] / proteins
        spread = np.sqrt(np.maximum(self.squares[held] / proteins - mean * mean, 0.0))
        return WordStatistics(
            word_length=self.word_length,
            proteins=self.proteins,
            words=held.astype(np.int64),
            holders=self.holders[held],
            mean=mean,
            standard_deviation=spread + STANDARD_DEVIATION_OFFSET,
        )


def population_batches(
    sequences: Iterable[str], rows: int = STATISTICS_BATCH_ROWS
) -> Iterator[list[str]]:
    """``sequences`` in consecutive lists of ``rows``, the last one shorter: the sums' batches."""
    batch: list[str] = []
    for sequence in sequences:
        batch.append(sequence)
        if len(batch) == rows:
            yield batch
            batch = []
    if batch:
        yield batch


def word_statistics(sequences: Iterable[str], word_length: int) -> WordStatistics:
    """The statistics of a population's words, its proteins in the order given.

    Each protein's frequencies are its words' counts over its words counted; a word's mean
    and standard deviation are taken over all the proteins, one without any word as zeros.
    The sequences may be streamed: only one batch is held at a time.
    """
    sums = WordStatisticsSums(word_length)
    for batch in population_batches(sequences):
        sums.add_batch(batch)
    return sums.statistics()


def statistics_sha256(statistics: WordStatistics, population: Mapping[str, Any]) -> str:
    """The sha256 that names the statistics: their declaration, then their values.

    The declaration (the alphabet, the word length, the population's size and record, the
    offset and the layout of the bytes) as canonical JSON and a newline, followed by the
    population words' codes and holders as little-endian int64, then their means and standard
    deviations as little-endian float64, each column whole.
    """
    declaration = {
        "alphabet": ALPHABET,
        "word_length": int(statistics.word_length),
        "proteins": int(statistics.proteins),
        "population": dict(population),
        "standard_deviation_offset": STANDARD_DEVIATION_OFFSET,
        "bytes": _BYTES,
    }
    digest = hashlib.sha256(canonical_json(declaration))
    for values, layout in (
        (statistics.words, "<i8"),
        (statistics.holders, "<i8"),
        (statistics.mean, "<f8"),
        (statistics.standard_deviation, "<f8"),
    ):
        digest.update(np.ascontiguousarray(values, dtype=layout).tobytes())
    return digest.hexdigest()


def statistics_key(digest: str) -> str:
    """Where the statistics named ``digest`` live in the store: the one spelling."""
    named = checked_sha256(digest, "word statistics")
    return f"{STATISTICS_FOLDER}/{named}/word-statistics.parquet"


def record_key(digest: str) -> str:
    """Where the record of the statistics named ``digest`` lives in the store."""
    named = checked_sha256(digest, "word statistics")
    return f"{STATISTICS_FOLDER}/{named}/word-statistics.json"


def statistics_parquet(statistics: WordStatistics) -> bytes:
    """The statistics' columns as the bytes of a parquet file (zstd)."""
    table = pa.table(
        {
            "word": pa.array(statistics.words, pa.int64()),
            "holders": pa.array(statistics.holders, pa.int64()),
            "mean": pa.array(statistics.mean, pa.float64()),
            "standard_deviation": pa.array(statistics.standard_deviation, pa.float64()),
        }
    )
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="zstd")
    return sink.getvalue()


def read_statistics(store: Any, digest: str) -> tuple[WordStatistics, dict[str, Any]]:
    """The word statistics named by their sha256 and their record, from the store.

    Refused when the name is not a sha256, when the store holds no statistics under it, and
    when their values and their record's population do not hash to it.
    """
    named = checked_sha256(digest, "word statistics")
    keys = (record_key(named), statistics_key(named))
    if not all(store.exists(key) for key in keys):
        raise WordStatisticsRefused(
            f"the store holds no word statistics {named} (compute_residue_word_statistics "
            "writes a photo's)"
        )
    record = json.loads(store.get(keys[0]))
    table = pq.read_table(io.BytesIO(store.get(keys[1])), columns=list(STATISTICS_COLUMNS))
    columns = [np.asarray(table.column(name).to_numpy()) for name in STATISTICS_COLUMNS]
    statistics = WordStatistics(
        word_length=int(record["word_length"]),
        proteins=int(record["proteins"]),
        words=columns[0].astype(np.int64),
        holders=columns[1].astype(np.int64),
        mean=columns[2].astype(np.float64),
        standard_deviation=columns[3].astype(np.float64),
    )
    if statistics_sha256(statistics, record["population"]) != named:
        raise WordStatisticsRefused(f"the word statistics {named} do not hash to their name")
    return statistics, record


class PopulationFrequencies(NamedTuple):
    """Some proteins' frequencies of the population words they hold.

    One entry per (protein, population word) with a count above zero, by protein and then by
    word: the protein's index, the word's place among the population words and its frequency,
    its count over the protein's population words counted. Per protein: its words of the 20
    counted, and how many of them the population holds.
    """

    protein: np.ndarray
    place: np.ndarray
    frequency: np.ndarray
    words_counted: np.ndarray
    population_words_counted: np.ndarray


def population_frequencies(
    sequences: Sequence[str], statistics: WordStatistics
) -> PopulationFrequencies:
    """The proteins' frequencies over the population words they hold.

    A word the population does not hold is dropped before the frequencies are taken, as the
    laboratory dropped a word its bank did not hold.
    """
    protein, word, count = word_counts(sequences, statistics.word_length)
    counted = np.bincount(protein, weights=count, minlength=len(sequences))
    place = statistics.places[word]
    held = place >= 0
    protein, place, count = protein[held], place[held], count[held]
    total = np.bincount(protein, weights=count, minlength=len(sequences))
    return PopulationFrequencies(
        protein=protein,
        place=place,
        frequency=count / total[protein],
        words_counted=counted.astype(np.int64),
        population_words_counted=total.astype(np.int64),
    )
