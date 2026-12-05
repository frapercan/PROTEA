"""The standardised residue words: a protein's words of five residues, standardised on a photo and searched exactly.

A representation with no model and no label, the laboratory's five-letter words: a protein's
frequencies of its words of five consecutive residues of the 20 standard amino acids (3,200,000
words; a word with any other letter does not count), each word standardised by its mean and
standard deviation over the member sequences of one photo, the window's t0 (the word statistics,
:mod:`protea.core.residue_word_statistics`). Two proteins are as near as the cosine of their
standardised vectors ``z = (f - mean) / sd``.

NO STORED VECTOR (ADR-D71). ``z`` has a value on every population word, so it is dense even
when a protein holds a few hundred words; no folding of it kept the exact cosine's nearest donor
within 0.002 of mean global identity on the fitting windows, so the author chose the exact cosine
("Coseno exacto", 2026-12-04) computed from the sequences at search time ("Calcular al buscar",
2026-12-05). The search counts each protein's words into a row of frequencies over the population
words, in their column order and by their frequency definition (:func:`frequency_rows`,
:class:`FrequencyRows`), and ``protea_method.fused_cosine.StandardisedSparseCosine`` expands the
cosine of the standardised rows into sparse products, exactly. A protein without any word the
population holds is a zero row: its distance to every protein is 1.

ONE CONFIGURATION PER STATISTICS, SO ONE PER PHOTO. The configuration's ``model_name`` is
``standardised-residue-words/<sha256 of its declaration>`` (:func:`declaration`: the alphabet,
the word length, the offset, the statistics' sha256 and the photo's cut and manifest sha256, as
canonical JSON and a newline), so two photos get two content-derived ids and the configuration
names its statistics without a table: the declaration lives in the store under its sha256
(:func:`declaration_key`), and the statistics under theirs. :func:`resolve` reads both and
refuses either when it is missing or does not hash to its name. Its backend,
``standardised-residue-words``, is a producer tag in ``VALID_BACKENDS`` that only these
configurations carry. It is not in the leakage guard's ``FITTED_BACKENDS``: the statistics are
label-free and fitted on no annotation, so the configuration declares no training release. The
recipe's layer and pooling fields describe no model, as the residue word fingerprint's do.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, NamedTuple

import numpy as np

from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.residue_word_fingerprint import ALPHABET
from protea.core.residue_word_statistics import (
    STANDARD_DEVIATION_OFFSET,
    WordStatistics,
    WordStatisticsRefused,
    canonical_json,
    checked_sha256,
    population_frequencies,
    read_statistics,
)

if TYPE_CHECKING:
    from scipy import sparse

__all__ = [
    "BACKEND",
    "DECLARATION_FOLDER",
    "INT32_ENTRIES",
    "WORD_LENGTH",
    "FrequencyRows",
    "ResidueWords",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "declaration",
    "declaration_key",
    "declaration_sha256",
    "frequency_rows",
    "index_type",
    "model_name",
    "read_declaration",
    "resolve",
    "word_bound",
]

#: The producer tag of these configurations, in ``VALID_BACKENDS``.
BACKEND = "standardised-residue-words"
#: The words are of five residues: the laboratory's five-letter words.
WORD_LENGTH = 5
#: The store's folder of declarations, one folder per sha256.
DECLARATION_FOLDER = BACKEND


def declaration(statistics_sha256: str, population: Mapping[str, Any]) -> dict[str, Any]:
    """What one configuration declares: the words, the offset, the statistics and their photo."""
    return {
        "alphabet": ALPHABET,
        "word_length": WORD_LENGTH,
        "standard_deviation_offset": STANDARD_DEVIATION_OFFSET,
        "statistics_sha256": checked_sha256(statistics_sha256, "word statistics"),
        "cut_release": int(population["cut_release"]),
        "photo_manifest_sha256": checked_sha256(
            population["photo_manifest_sha256"], "a photo's manifest"
        ),
    }


def declaration_sha256(declared: Mapping[str, Any]) -> str:
    """The sha256 of a declaration as canonical JSON and a newline: what names the configuration."""
    return hashlib.sha256(canonical_json(declared)).hexdigest()


def declaration_key(digest: str) -> str:
    """Where the declaration named ``digest`` lives in the store: the one spelling."""
    named = checked_sha256(digest, "a declaration of standardised residue words")
    return f"{DECLARATION_FOLDER}/{named}/declaration.json"


def model_name(digest: str) -> str:
    """The configuration's ``model_name``: the tag and the sha256 of its declaration."""
    return f"{BACKEND}/{checked_sha256(digest, 'a declaration of standardised residue words')}"


def configuration_recipe(digest: str) -> dict[str, Any]:
    """The identity fields of the configuration of one declaration, every one stated."""
    return {
        "model_name": model_name(digest),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "none",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": False,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(digest: str) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one declaration."""
    return derive_embedding_config_id(configuration_recipe(digest))


def configuration(declared: Mapping[str, Any], population_words: int) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one declaration.

    Not fitted on annotations, so the body declares no training release and the kind
    ``pretrained``; its lineage is its own.
    """
    digest = declaration_sha256(declared)
    words = len(ALPHABET) ** int(declared["word_length"])
    return {
        **configuration_recipe(digest),
        "kind": "pretrained",
        "family": BACKEND,
        "display_name": (
            f"standardised residue words of {declared['word_length']}, "
            f"photo of cut {declared['cut_release']}"
        ),
        "description": (
            f"The standardised residue words, label-free and free of any model: the frequencies "
            f"of a protein's words of {declared['word_length']} consecutive residues of the 20 "
            f"standard amino acids ({words:,} words; a word with any other letter does not "
            f"count), each of the {population_words:,} words the photo of cut "
            f"{declared['cut_release']} holds standardised by its mean and standard deviation "
            f"over the photo's member sequences (word statistics sha256 "
            f"{declared['statistics_sha256']}, declaration sha256 {digest}). Nothing is stored "
            "per protein: the search counts the words of each sequence and ranks by the exact "
            "cosine of the standardised frequencies. A protein without any word the photo holds "
            "is similar to nothing."
        ),
    }


def read_declaration(store: Any, digest: str) -> dict[str, Any]:
    """The declaration named ``digest``, from the store, refused unless it hashes to its name."""
    key = declaration_key(digest)
    if not store.exists(key):
        raise WordStatisticsRefused(
            f"the store holds no declaration of standardised residue words {digest} "
            "(compute_residue_word_statistics writes it with a photo's statistics)"
        )
    blob = store.get(key)
    if hashlib.sha256(blob).hexdigest() != digest:
        raise WordStatisticsRefused(
            f"the declaration of standardised residue words {digest} does not hash to its name"
        )
    declared: dict[str, Any] = json.loads(blob)
    return declared


class ResidueWords(NamedTuple):
    """One configuration's words, read and verified: its declaration and its statistics."""

    declaration_sha256: str
    declaration: dict[str, Any]
    statistics: WordStatistics
    record: dict[str, Any]

    @property
    def statistics_sha256(self) -> str:
        return str(self.declaration["statistics_sha256"])

    def receipt(self) -> dict[str, Any]:
        """What a prediction set records of the words it searched with."""
        return {
            "declaration_sha256": self.declaration_sha256,
            "statistics_sha256": self.statistics_sha256,
            "word_length": int(self.statistics.word_length),
            "population_words": len(self.statistics.words),
            "proteins": int(self.statistics.proteins),
            "cut_release": int(self.declaration["cut_release"]),
            "photo_manifest_sha256": self.declaration["photo_manifest_sha256"],
        }


def resolve(store: Any, name: str) -> ResidueWords:
    """The words a configuration's ``model_name`` declares, verified.

    Refused unless the name is this tag's, the store holds the declaration and the statistics
    it names, each hashes to its name, and the statistics are of the declared words, offset
    and photo.
    """
    tag, _, digest = str(name).partition("/")
    if tag != BACKEND:
        raise WordStatisticsRefused(f"{name!r} is not a configuration of {BACKEND}")
    declared = read_declaration(store, checked_sha256(digest, "a declaration"))
    statistics, record = read_statistics(store, declared["statistics_sha256"])
    population = record["population"]
    stated = (
        declared["alphabet"],
        int(declared["word_length"]),
        float(declared["standard_deviation_offset"]),
        int(declared["cut_release"]),
        declared["photo_manifest_sha256"],
    )
    found = (
        record["alphabet"],
        int(statistics.word_length),
        float(record["standard_deviation_offset"]),
        int(population["cut_release"]),
        population["photo_manifest_sha256"],
    )
    if stated != found:
        raise WordStatisticsRefused(
            f"the declaration {digest} states {stated} and its statistics are of {found}"
        )
    return ResidueWords(digest, declared, statistics, record)


def word_bound(lengths: Sequence[int], word_length: int = WORD_LENGTH) -> int:
    """At most how many (protein, word) entries proteins of these lengths hold: their windows."""
    return int(sum(max(length - word_length + 1, 0) for length in lengths))


#: The most entries int32 columns and row pointers can hold (int32's largest value): about 4
#: million proteins of the photo of cut 211's mean length. Past it both are int64.
INT32_ENTRIES = 2**31 - 1


def index_type(bound: int) -> type[np.signedinteger[Any]]:
    """The columns' and row pointers' type for at most ``bound`` entries: int32 while it fits."""
    return np.int32 if bound <= INT32_ENTRIES else np.int64


class FrequencyRows:
    """Rows of frequencies over the population words, filled in order, of a known number of proteins.

    ``rows`` proteins and at most ``bound`` entries (:func:`word_bound`) are allocated once,
    without being written, so only the entries filled take memory: 12 bytes per entry, the
    frequency in float64 and the column in int32. The row pointers take the columns' type,
    as scipy's CSR arrays keep one index type for both: with int64 pointers it converts the
    columns to int64, a copy of 8 more bytes per entry (measured at the photo of cut 211).
    So the matrix takes the arrays as they are, unless less than half the bound was filled,
    when scipy compacts them.
    """

    def __init__(self, statistics: WordStatistics, rows: int, bound: int) -> None:
        self.statistics = statistics
        self.rows = rows
        self.index_type = index_type(bound)
        self.data = np.empty(bound, dtype=np.float64)
        self.indices = np.empty(bound, dtype=self.index_type)
        self.per_row = np.zeros(rows, dtype=np.int64)
        self.filled_rows = 0
        self.filled = 0

    def add(self, sequences: Sequence[str]) -> None:
        """Count the next proteins' words into their rows."""
        found = population_frequencies(sequences, self.statistics)
        stop = self.filled + len(found.place)
        if self.filled_rows + len(sequences) > self.rows or stop > len(self.data):
            raise ValueError(
                f"{self.filled_rows + len(sequences):,} rows of {stop:,} entries exceed the "
                f"{self.rows:,} rows and {len(self.data):,} entries allocated"
            )
        self.data[self.filled : stop] = found.frequency
        self.indices[self.filled : stop] = found.place
        rows = slice(self.filled_rows, self.filled_rows + len(sequences))
        self.per_row[rows] = np.bincount(found.protein, minlength=len(sequences))
        self.filled, self.filled_rows = stop, rows.stop

    def matrix(self) -> sparse.csr_array:
        """The rows filled, as a CSR array over the population words; refused unless all are."""
        from scipy import sparse  # here, so the ORM, which reads BACKEND, does not load scipy

        if self.filled_rows != self.rows:
            raise ValueError(f"{self.filled_rows:,} of {self.rows:,} rows were filled")
        indptr = np.zeros(self.rows + 1, dtype=self.index_type)
        indptr[1:] = np.cumsum(self.per_row)
        shape = (self.rows, len(self.statistics.words))
        data, indices = self.data[: self.filled], self.indices[: self.filled]
        return sparse.csr_array((data, indices, indptr), shape=shape, copy=False)


def frequency_rows(sequences: Sequence[str], statistics: WordStatistics) -> sparse.csr_array:
    """The proteins' rows of frequencies over the population words, one per sequence, in order."""
    lengths = [len(sequence) for sequence in sequences]
    rows = FrequencyRows(statistics, len(sequences), word_bound(lengths, statistics.word_length))
    rows.add(sequences)
    return rows.matrix()
