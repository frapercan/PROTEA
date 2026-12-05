"""The standardised residue words: their statistics in the store, their configuration and their exact search.

The word statistics of a population are checked against a direct computation, word by word, and
against the arithmetic of the file stage they replace (#1401's ``statistics_pass``), bit for bit,
for every budget the counting is sliced by. A photo is written on disk the way the photo builder
writes it and loaded in Postgres with the same members: the operation that computes the
statistics in the platform, from the store's member sequences, must write the statistics and the
sha256 the file stage computed from the photo's files. The rows the search counts are checked
against a direct count. A predict run with the words' configuration must return, for every
query, the neighbours and the distances a dense float64 computation of the standardised cosine
gives, with the same self exclusion and the same k; and every refusal is checked before a
prediction set exists: statistics missing from the store or not hashing to their name, a cut
whose photo is not the statistics', an aspect-separated run and a set no photo loaded.
"""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import FITTED_BACKENDS
from protea.core.embedding_bank.build import _members_sequences, checked_photo
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256
from protea.core.method_seal import METHOD_IDENTITY_FIELDS
from protea.core.operations import compute_residue_word_statistics as statistics_operation
from protea.core.operations.compute_residue_word_statistics import (
    ComputeResidueWordStatisticsOperation,
)
from protea.core.operations.predict_go_terms import _residue_words as words_path
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._coordinator import PredictGOTermsOperation
from protea.core.operations.predict_go_terms._sequence_identity import forget_photo_identities
from protea.core.residue_word_fingerprint import ALPHABET, word_counts
from protea.core.residue_word_statistics import (
    COUNTING_RESIDUES,
    STANDARD_DEVIATION_OFFSET,
    STATISTICS_BATCH_ROWS,
    WordStatistics,
    WordStatisticsRefused,
    WordStatisticsSums,
    canonical_json,
    population_batches,
    population_frequencies,
    read_statistics,
    statistics_key,
    statistics_parquet,
    statistics_sha256,
    word_statistics,
)
from protea.core.standardised_residue_words import (
    BACKEND,
    INT32_ENTRIES,
    FrequencyRows,
    configuration,
    configuration_id,
    configuration_recipe,
    declaration,
    declaration_key,
    declaration_sha256,
    frequency_rows,
    index_type,
    model_name,
    resolve,
    word_bound,
)
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.embedding_config import (
    VALID_BACKENDS,
    EmbeddingConfig,
)
from protea.infrastructure.orm.models.embedding.prediction_neighbourhood import (
    PredictionNeighbourhood,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.storage.local import LocalFsArtifactStore
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from tests.helpers.cut_photos import make_job, make_photo, member
from tests.test_embedding_bank_build import _photo

#: The sha256 of the statistics :func:`_pinned_statistics` builds, as #1401 pinned it: the name
#: of a photo's statistics is the one the file stage gave them.
PINNED_STATISTICS = "6e4479379258555c30d7709e2c6d8ad411db57b4a75d7ea301c3159322ca52ec"
#: Neighbours per query in the predict runs.
K = 3


def _members() -> dict[str, str | None]:
    """The photo's members: six families of four variants, a twin, and members without words.

    Each family is a random sequence and three copies of it with more and more residues
    replaced, so a protein's nearest neighbours are its family's. ``P99`` holds ``P12``'s
    sequence, ``Q01`` a word with a letter outside the twenty, ``Q02`` and ``Q03`` no word of
    the twenty at all, and ``N01`` no sequence.
    """
    rng = np.random.default_rng(5)
    letters = np.array(list(ALPHABET))
    found: dict[str, str | None] = {}
    for family in range(6):
        seed = rng.choice(letters, size=int(rng.integers(60, 200)))
        for variant in range(4):
            sequence = seed.copy()
            changed = rng.random(len(sequence)) < 0.06 * variant
            sequence[changed] = rng.choice(letters, size=int(changed.sum()))
            found[f"P{family}{variant}"] = "".join(sequence)
    found["P99"] = found["P12"]
    found["Q01"] = "MKX" + str(found["P23"])[3:]
    found["Q02"] = "XXXXXXXXXXXX"
    found["Q03"] = "MKV"
    found["N01"] = None
    return found


MEMBERS = _members()


def _md5(sequence: str) -> str:
    return hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()


def _population() -> list[str]:
    """The photo's member sequences, each once, by length and then md5."""
    distinct = {sequence for sequence in MEMBERS.values() if sequence is not None}
    return sorted(distinct, key=lambda sequence: (len(sequence), _md5(sequence)))


def _words(sequence: str, length: int = 5) -> dict[str, int]:
    """The words of ``length`` residues of the twenty, counted directly."""
    counts: dict[str, int] = {}
    for start in range(len(sequence) - length + 1):
        word = sequence[start : start + length]
        if all(letter in ALPHABET for letter in word):
            counts[word] = counts.get(word, 0) + 1
    return counts


def _code(word: str) -> int:
    code = 0
    for letter in word:
        code = code * 20 + ALPHABET.index(letter)
    return code


def _direct_statistics(sequences: list[str]) -> dict[int, tuple[int, float, float]]:
    """Each population word's holders, mean and standard deviation, protein by protein."""
    sums: dict[int, float] = {}
    squares: dict[int, float] = {}
    holders: dict[int, int] = {}
    for sequence in sequences:
        counts = _words(sequence)
        total = sum(counts.values())
        for word, count in counts.items():
            frequency, code = count / total, _code(word)
            sums[code] = sums.get(code, 0.0) + frequency
            squares[code] = squares.get(code, 0.0) + frequency * frequency
            holders[code] = holders.get(code, 0) + 1
    n = len(sequences)
    return {
        code: (
            holders[code],
            sums[code] / n,
            math.sqrt(max(squares[code] / n - (sums[code] / n) ** 2, 0.0))
            + STANDARD_DEVIATION_OFFSET,
        )
        for code in sums
    }


def _standardised(sequence: str, table: dict[int, tuple[int, float, float]]) -> np.ndarray:
    """One protein's standardised frequencies over the population words, dense, in float64.

    Its frequencies are taken over the population words it holds; a protein without any is
    the zero vector, as the search's rule makes it.
    """
    codes = sorted(table)
    mean = np.array([table[code][1] for code in codes])
    deviation = np.array([table[code][2] for code in codes])
    held = {_code(w): n for w, n in _words(sequence).items() if _code(w) in table}
    total = sum(held.values())
    if not total:
        return np.zeros(len(codes))
    frequency = np.array([held.get(code, 0) / total for code in codes])
    return (frequency - mean) / deviation


def _whole_batches(sequences: list[str], word_length: int) -> WordStatistics:
    """The statistics as #1401's file stage summed them: each batch counted whole, by np.bincount."""
    words = len(ALPHABET) ** word_length
    sums, squares = np.zeros(words), np.zeros(words)
    holders = np.zeros(words, np.int64)
    for start in range(0, len(sequences), STATISTICS_BATCH_ROWS):
        batch = sequences[start : start + STATISTICS_BATCH_ROWS]
        protein, word, count = word_counts(batch, word_length)
        frequency = count / np.bincount(protein, weights=count, minlength=len(batch))[protein]
        sums += np.bincount(word, weights=frequency, minlength=words)
        squares += np.bincount(word, weights=frequency * frequency, minlength=words)
        holders += np.bincount(word, minlength=words)
    held = np.flatnonzero(holders)
    proteins = max(len(sequences), 1)
    mean = sums[held] / proteins
    spread = np.sqrt(np.maximum(squares[held] / proteins - mean * mean, 0.0))
    return WordStatistics(
        word_length=word_length,
        proteins=len(sequences),
        words=held.astype(np.int64),
        holders=holders[held],
        mean=mean,
        standard_deviation=spread + STANDARD_DEVIATION_OFFSET,
    )


def _file_stage(photo: Path) -> tuple[str, dict[str, Any], WordStatistics]:
    """What #1401's file-stage statistics pass computed on a photo folder: sha256, population, statistics.

    Its population (``photo_population``: the photo checked, its members' sequences each once,
    by length and then md5, and the record naming them) and its arithmetic
    (:func:`_whole_batches`), as they were before the statistics moved into the store.
    """
    source = checked_photo(photo)
    sequence_of: dict[str, str] = {}
    md5s, counts = _members_sequences(photo, source["kind"], sequence_of)
    ordered = sorted(md5s, key=lambda md5: (len(sequence_of[md5]), md5))
    listing = "".join(f"{md5}\n" for md5 in sorted(md5s)).encode("ascii")
    population = {
        "cut_release": int(source["cut_release"]),
        "kind": source["kind"],
        "photo_manifest_sha256": source["manifest_sha256"],
        "members": int(counts["members"]),
        "member_sequences": int(counts["member_sequences"]),
        "member_sequences_sha256": hashlib.sha256(listing).hexdigest(),
    }
    statistics = _whole_batches([sequence_of[md5] for md5 in ordered], 5)
    return statistics_sha256(statistics, population), population, statistics


def _pinned_statistics() -> tuple[WordStatistics, dict[str, Any]]:
    statistics = WordStatistics(
        word_length=5,
        proteins=3,
        words=np.array([0, 7, 3_199_999], np.int64),
        holders=np.array([1, 2, 3], np.int64),
        mean=np.array([0.25, 0.5, 0.75]),
        standard_deviation=np.array([0.125, 0.0625, 1e-6]),
    )
    population = {
        "cut_release": 211,
        "kind": "full",
        "photo_manifest_sha256": "a" * 64,
        "members": 4,
        "member_sequences": 3,
        "member_sequences_sha256": "b" * 64,
    }
    return statistics, population


def _same_bits(found: WordStatistics, expected: WordStatistics) -> bool:
    return all(
        getattr(found, column).dtype == getattr(expected, column).dtype
        and np.array_equal(getattr(found, column), getattr(expected, column))
        for column in ("words", "holders", "mean", "standard_deviation")
    ) and (found.proteins, found.word_length) == (expected.proteins, expected.word_length)


def _stored_statistics(store: LocalFsArtifactStore) -> tuple[str, dict[str, Any], WordStatistics]:
    """The photo's statistics and their declaration, written by the operation's own writer."""
    statistics = word_statistics(_population(), 5)
    population = _pinned_statistics()[1]
    digest, _record, written = statistics_operation._write(store, statistics, population, None)
    assert written
    declared = declaration(digest, population)
    store.put(declaration_key(declaration_sha256(declared)), canonical_json(declared))
    return digest, declared, statistics


class TestTheStatistics:
    def test_the_statistics_are_each_population_words_mean_and_standard_deviation(self) -> None:
        population = _population()
        found = word_statistics(population, 5)
        table = _direct_statistics(population)
        assert found.proteins == len(population) == 27
        assert found.words.tolist() == sorted(table)
        assert found.holders.tolist() == [table[code][0] for code in sorted(table)]
        mean = [table[code][1] for code in sorted(table)]
        deviation = [table[code][2] for code in sorted(table)]
        assert np.allclose(found.mean, mean, rtol=1e-12, atol=0)
        assert np.allclose(found.standard_deviation, deviation, rtol=1e-12, atol=0)

    @pytest.mark.parametrize("word_length", [3, 5])
    def test_the_slices_change_no_bit_of_the_file_stages_arithmetic(self, word_length: int) -> None:
        """However the counting is sliced, the sums are #1401's, bit for bit, and so is the sha256."""
        population = _population()
        expected = _whole_batches(population, word_length)
        named = statistics_sha256(expected, _pinned_statistics()[1])
        for budget in (1, 50, 777, COUNTING_RESIDUES):
            sums = WordStatisticsSums(word_length, budget)
            for batch in population_batches(population):
                sums.add_batch(batch)
            found = sums.statistics()
            assert _same_bits(found, expected), budget
            assert statistics_sha256(found, _pinned_statistics()[1]) == named
        streamed = word_statistics(iter(population), word_length)
        assert _same_bits(streamed, expected)

    def test_other_batches_move_no_word_and_the_sums_by_rounding_only(self) -> None:
        population = _population()
        whole = word_statistics(population, 5)
        sums = WordStatisticsSums(5)
        for batch in population_batches(population, rows=4):
            sums.add_batch(batch)
        batched = sums.statistics()
        assert np.array_equal(batched.words, whole.words)
        assert np.array_equal(batched.holders, whole.holders)
        assert np.allclose(batched.mean, whole.mean, rtol=1e-12, atol=0)
        assert np.allclose(batched.standard_deviation, whole.standard_deviation, rtol=1e-9, atol=0)
        with pytest.raises(ValueError, match="at most 16384 proteins"):
            WordStatisticsSums(5).add_batch(["ACDEFG"] * (STATISTICS_BATCH_ROWS + 1))

    def test_frequencies_are_taken_over_the_population_words_a_protein_holds(self) -> None:
        statistics = word_statistics(["ACDEFGHIK", "ACDEFWWWW"], 5)
        held = population_frequencies(["ACDEFYYYYY", "YYYYYY", "AC"], statistics)
        assert held.words_counted.tolist() == [6, 2, 0]
        assert held.population_words_counted.tolist() == [1, 0, 0]
        assert held.protein.tolist() == [0] and held.frequency.tolist() == [1.0]
        assert statistics.words[held.place].tolist() == [_code("ACDEF")]

    def test_the_statistics_sha256_covers_the_population_and_every_column(self) -> None:
        statistics, population = _pinned_statistics()
        digest = statistics_sha256(statistics, population)
        assert digest == PINNED_STATISTICS
        assert statistics_sha256(statistics, {**population, "members": 5}) != digest
        for column in ("words", "holders", "mean", "standard_deviation"):
            values = getattr(statistics, column).copy()
            values[1] += 1
            changed = WordStatistics(**{**statistics.__dict__, column: values})
            assert statistics_sha256(changed, population) != digest

    def test_dense_statistics_need_words_of_one_to_six_residues(self) -> None:
        with pytest.raises(ValueError, match="1 to 6 residues"):
            word_statistics(["ACDEFGHIK"], 7)


class TestTheStore:
    def test_the_statistics_are_written_once_under_their_sha256(self, tmp_path: Path) -> None:
        store = LocalFsArtifactStore(tmp_path)
        statistics = word_statistics(_population(), 5)
        population = _pinned_statistics()[1]
        digest, record, written = statistics_operation._write(store, statistics, population, None)
        assert written and digest == statistics_sha256(statistics, population)
        read, kept = read_statistics(store, digest)
        assert _same_bits(read, statistics) and kept == record
        assert (
            record["parquet_sha256"]
            == hashlib.sha256(store.get(statistics_key(digest))).hexdigest()
        )
        assert statistics_operation._write(store, statistics, population, None) == (
            digest,
            record,
            False,
        )

    def test_statistics_missing_or_not_hashing_to_their_name_are_refused(
        self, tmp_path: Path
    ) -> None:
        store = LocalFsArtifactStore(tmp_path)
        digest, _, statistics = _stored_statistics(store)
        with pytest.raises(WordStatisticsRefused, match="is not the sha256"):
            read_statistics(store, "1024-0")
        with pytest.raises(WordStatisticsRefused, match="holds no word statistics"):
            read_statistics(store, "0" * 64)
        table = pq.read_table(pa.BufferReader(statistics_parquet(statistics)))
        mean = table.column("mean").to_numpy().copy()
        mean[0] *= 2
        tampered = pa.BufferOutputStream()
        pq.write_table(table.set_column(2, "mean", pa.array(mean)), tampered)
        store.put(statistics_key(digest), tampered.getvalue().to_pybytes())
        with pytest.raises(WordStatisticsRefused, match="do not hash to their name"):
            read_statistics(store, digest)


class TestTheSearchTimeCounts:
    QUERIES = ("P01", "Q01", "Q02", "Q03")

    def _queries(self) -> list[str]:
        return [str(MEMBERS[a]) for a in self.QUERIES] + ["ACDEFGHIKLMNPQRSTVWY" * 3]

    def test_the_rows_are_the_direct_counts_over_the_population_words(self) -> None:
        statistics = word_statistics(_population(), 5)
        table = _direct_statistics(_population())
        place = {code: column for column, code in enumerate(sorted(table))}
        queries = self._queries()
        rows = frequency_rows(queries, statistics)
        assert rows.shape == (len(queries), len(table)) and rows.has_canonical_format
        for row, sequence in enumerate(queries):
            held = {_code(w): n for w, n in _words(sequence).items() if _code(w) in table}
            total = sum(held.values())
            expected = {place[code]: count / total for code, count in held.items()}
            span = slice(rows.indptr[row], rows.indptr[row + 1])
            found = dict(zip(rows.indices[span].tolist(), rows.data[span].tolist(), strict=True))
            assert found == expected, sequence
        assert rows.indptr[2] == rows.indptr[3] == rows.indptr[4], "no word, no entry: zero rows"

    def test_the_rows_filled_in_parts_are_the_rows_counted_at_once(self) -> None:
        statistics = word_statistics(_population(), 5)
        queries = self._queries()
        bound = word_bound([len(sequence) for sequence in queries])
        parts = FrequencyRows(statistics, len(queries), bound)
        parts.add(queries[:2])
        with pytest.raises(ValueError, match="2 of 5 rows were filled"):
            parts.matrix()
        parts.add(queries[2:])
        whole = frequency_rows(queries, statistics)
        assert (parts.matrix() != whole).nnz == 0
        with pytest.raises(ValueError, match="exceed"):
            parts.add(queries[:1])

    def test_the_matrix_takes_the_arrays_it_was_counted_into(self) -> None:
        """No copy: int32 columns and row pointers, the allocation's own data, 12 bytes an entry."""
        statistics = word_statistics(_population(), 5)
        queries = self._queries()
        counted = FrequencyRows(statistics, len(queries), word_bound([len(q) for q in queries]))
        counted.add(queries)
        rows = counted.matrix()
        assert rows.indices.dtype == rows.indptr.dtype == np.int32
        assert np.shares_memory(rows.data, counted.data)
        assert np.shares_memory(rows.indices, counted.indices)
        assert INT32_ENTRIES == np.iinfo(np.int32).max
        assert index_type(INT32_ENTRIES) is np.int32 and index_type(INT32_ENTRIES + 1) is np.int64


class TestTheConfiguration:
    def test_the_declaration_names_the_configuration(self) -> None:
        statistics, population = _pinned_statistics()
        digest = statistics_sha256(statistics, population)
        declared = declaration(digest, population)
        assert declared == {
            "alphabet": ALPHABET,
            "word_length": 5,
            "standard_deviation_offset": STANDARD_DEVIATION_OFFSET,
            "statistics_sha256": digest,
            "cut_release": 211,
            "photo_manifest_sha256": "a" * 64,
        }
        named = declaration_sha256(declared)
        assert named == hashlib.sha256(canonical_json(declared)).hexdigest()
        assert model_name(named) == f"standardised-residue-words/{named}"
        recipe = configuration_recipe(named)
        assert recipe["model_backend"] == BACKEND == "standardised-residue-words"
        assert derive_embedding_config_id(recipe) == configuration_id(named)
        other = declaration(digest, {**population, "photo_manifest_sha256": "c" * 64})
        assert configuration_id(declaration_sha256(other)) != configuration_id(named)

    def test_the_body_passes_the_configuration_endpoints_validation(self) -> None:
        statistics, population = _pinned_statistics()
        declared = declaration(statistics_sha256(statistics, population), population)
        body = configuration(declared, len(statistics.words))
        validated = validate_embedding_config_body(body)
        assert validated["kind"] == "pretrained"
        assert validated["trained_on_annotation_set_id"] is None
        assert derive_embedding_config_id(validated) == configuration_id(
            declaration_sha256(declared)
        )
        assert declared["statistics_sha256"] in body["description"]

    def test_the_tag_is_a_producer_the_platform_accepts_and_not_a_fitted_one(self) -> None:
        assert BACKEND in VALID_BACKENDS
        assert BACKEND not in FITTED_BACKENDS
        assert words_path.RECEIPT_KEY in METHOD_IDENTITY_FIELDS

    def test_a_name_needs_a_sha256(self) -> None:
        with pytest.raises(WordStatisticsRefused, match="not the sha256"):
            model_name("1024-0")

    def test_the_words_resolve_from_the_store_or_are_refused(self, tmp_path: Path) -> None:
        store = LocalFsArtifactStore(tmp_path)
        digest, declared, statistics = _stored_statistics(store)
        named = declaration_sha256(declared)
        words = resolve(store, model_name(named))
        assert _same_bits(words.statistics, statistics)
        assert words.receipt()["statistics_sha256"] == digest
        with pytest.raises(WordStatisticsRefused, match="is not a configuration of"):
            resolve(store, f"residue-word-fingerprint/{named}")
        with pytest.raises(WordStatisticsRefused, match="holds no declaration"):
            resolve(store, model_name("0" * 64))
        elsewhere = {**declared, "photo_manifest_sha256": "c" * 64}
        other = declaration_sha256(elsewhere)
        store.put(declaration_key(other), canonical_json(elsewhere))
        with pytest.raises(WordStatisticsRefused, match="its statistics are of"):
            resolve(store, model_name(other))
        store.put(declaration_key(named), canonical_json(elsewhere))
        with pytest.raises(WordStatisticsRefused, match="does not hash to its name"):
            resolve(store, model_name(named))


# On Postgres ---------------------------------------------------------------------------------


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    engine.dispose()
    factory = build_session_factory(postgres_url)
    with factory() as session:
        yield session
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalFsArtifactStore:
    """A store of this test's own, and empty process caches."""
    store = LocalFsArtifactStore(tmp_path / "store")
    monkeypatch.setattr(statistics_operation, "_store", lambda: store)
    monkeypatch.setattr(words_path, "_store", lambda: store)
    monkeypatch.setattr(words_path, "_WORDS", {})
    monkeypatch.setattr(words_path, "_REF_CACHE", {})
    forget_photo_identities()
    return store


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    return None


class _Scene(NamedTuple):
    photo: CutPhoto
    folder: Path
    config: uuid.UUID
    result: dict[str, Any]


def _spec(members: dict[str, str | None]) -> dict[str, Any]:
    return {
        "sequences": {a: s for a, s in members.items() if a.startswith("P") and s},
        "unreviewed_sequences": {a: s for a, s in members.items() if a.startswith("Q") and s},
        "members": sorted(members),
    }


def _annotated_photo(pg: Session) -> CutPhoto:
    """The photo of cut 211 in the store: its members, their proteins and one positive row each."""
    photo = make_photo(pg, [member(a, "ts", residues=s) for a, s in MEMBERS.items()])
    snapshot = photo.ontology_snapshot_id
    terms = [
        GOTerm(go_id=f"GO:000{i}211", aspect="FPC"[i % 3], ontology_snapshot_id=snapshot)
        for i in range(4)
    ]
    pg.add_all(terms)
    pg.flush()
    for index, accession in enumerate(sorted(MEMBERS)):
        pg.add(Protein(accession=accession, canonical_accession=accession))
        pg.add(
            ProteinGOAnnotation(
                annotation_set_id=photo.annotation_set_id,
                protein_accession=accession,
                go_term_id=terms[index % 4].id,
                evidence_code="EXP",
            )
        )
    pg.flush()
    return photo


def _compute(pg: Session, photo: CutPhoto) -> dict[str, Any]:
    payload = {
        "cut_photo_id": str(photo.id),
        "_job_id": str(make_job(pg, "compute_residue_word_statistics")),
    }
    return ComputeResidueWordStatisticsOperation().execute(pg, payload, emit=_quiet).result


def _scene(pg: Session, tmp_path: Path) -> _Scene:
    """The photo on disk and in the store, its statistics computed and its configuration registered."""
    folder = _photo(tmp_path / "photos", 211, _spec(MEMBERS))
    photo = _annotated_photo(pg)
    photo.manifest_sha256 = file_sha256(folder / "photo.json")
    pg.flush()
    result = _compute(pg, photo)
    pg.add(EmbeddingConfig(**validate_embedding_config_body(result["configuration"])))
    pg.flush()
    return _Scene(photo, folder, uuid.UUID(result["embedding_config_id"]), result)


def _payload(pg: Session, scene: _Scene, **options: Any) -> dict[str, Any]:
    return {
        "embedding_config_id": str(scene.config),
        "annotation_set_id": str(scene.photo.annotation_set_id),
        "ontology_snapshot_id": str(scene.photo.ontology_snapshot_id),
        "aspect_separated_knn": False,
        "compute_alignments": False,
        "compute_taxonomy": False,
        "limit_per_entry": K,
        "batch_size": 8,
        **options,
        "_job_id": str(make_job(pg, "predict_go_terms")),
    }


def _expected_neighbours(rule: str) -> dict[str, list[tuple[str, float]]]:
    """Every query's k nearest donors by a dense float64 standardised cosine, after the exclusion."""
    table = _direct_statistics(_population())
    searched = sorted(a for a, s in MEMBERS.items() if s is not None)
    vectors = {a: _standardised(str(MEMBERS[a]), table) for a in searched}
    expected: dict[str, list[tuple[str, float]]] = {}
    for query in searched:
        distances = []
        for position, donor in enumerate(searched):
            norms = np.linalg.norm(vectors[query]) * np.linalg.norm(vectors[donor])
            cosine = float(vectors[query] @ vectors[donor]) / norms if norms > 0 else 0.0
            excluded = donor == query if rule == "accession" else MEMBERS[donor] == MEMBERS[query]
            if not excluded:
                distances.append((1.0 - cosine, position, donor))
        expected[query] = [(donor, d) for d, _, donor in sorted(distances)[:K]]
    return expected


def _run_batches(pg: Session, result: Any) -> list[dict[str, Any]]:
    done = []
    for _queue, message in result.publish_operations:
        batch = PredictGOTermsBatchOperation().execute(pg, message["payload"], emit=_quiet)
        done.append(batch.result)
    return done


@pytest.mark.parametrize(
    "rule",
    [
        {"exclude_self_neighbour": True},
        {"exclude_self_neighbour": True, "self_exclusion": "accession"},
    ],
    ids=["by-sequence", "by-accession"],
)
def test_a_predict_run_returns_the_dense_standardised_cosine_neighbours(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path, rule: dict[str, Any]
) -> None:
    scene = _scene(pg, tmp_path)
    result = PredictGOTermsOperation().execute(pg, _payload(pg, scene, **rule), emit=_quiet)
    prediction_set = pg.get(PredictionSet, uuid.UUID(result.result["prediction_set_id"]))
    assert prediction_set is not None
    block = prediction_set.meta[words_path.RECEIPT_KEY]
    assert block["statistics_sha256"] == scene.result["statistics_sha256"]
    assert block["declaration_sha256"] == scene.result["declaration_sha256"]
    assert scene.result["statistics_sha256"] in (prediction_set.description or "")
    assert result.result["queries"] == len([s for s in MEMBERS.values() if s is not None])

    batches = _run_batches(pg, result)

    assert sum(batch["predictions"] for batch in batches) > 0
    recorded = {
        row.protein_accession: list(
            zip(row.neighbour_accessions, row.neighbour_distances, strict=True)
        )
        for row in pg.query(PredictionNeighbourhood).filter_by(prediction_set_id=prediction_set.id)
    }
    expected = _expected_neighbours(rule.get("self_exclusion") or "sequence")
    assert sorted(recorded) == sorted(expected)
    for query, neighbours in expected.items():
        assert [a for a, _ in recorded[query]] == [a for a, _ in neighbours], query
        assert np.allclose(
            [d for _, d in recorded[query]], [d for _, d in neighbours], rtol=0, atol=1e-12
        ), query
    twin_kept = "P99" in [accession for accession, _ in recorded["P12"]]
    assert twin_kept == (rule.get("self_exclusion") == "accession")


def test_the_operation_stores_the_statistics_the_photos_files_give(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    digest, population, expected = _file_stage(scene.folder)

    assert scene.result["statistics_sha256"] == digest
    assert scene.result["population"] == population
    statistics, record = read_statistics(isolated, digest)
    assert _same_bits(statistics, expected)
    assert record["population"] == population and record["proteins"] == len(_population())
    declared = json.loads(isolated.get(scene.result["declaration_key"]))
    assert declared == declaration(digest, population)
    assert scene.result["model_name"] == model_name(declaration_sha256(declared))
    config = pg.get(EmbeddingConfig, scene.config)
    assert config is not None and config.model_name == scene.result["model_name"]
    assert scene.config == configuration_id(declaration_sha256(declared))

    again = _compute(pg, scene.photo)
    assert (again["statistics_sha256"], again["written"]) == (digest, False)


def test_a_sequence_that_does_not_hash_to_its_md5_is_refused(
    pg: Session, isolated: LocalFsArtifactStore
) -> None:
    photo = _annotated_photo(pg)
    row = pg.query(Sequence).filter_by(sequence_hash=_md5(str(MEMBERS["P00"]))).one()
    row.sequence = "MKV"
    pg.flush()
    with pytest.raises(WordStatisticsRefused, match="does not hash to it"):
        _compute(pg, photo)


def _refused(pg: Session, payload: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        PredictGOTermsOperation().execute(pg, payload, emit=_quiet)
    assert pg.query(PredictionSet).count() == 0


def test_a_predict_run_is_refused_before_its_set_exists(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = _scene(pg, tmp_path)
    _refused(pg, _payload(pg, scene, aspect_separated_knn=True), "aspect_separated_knn=True")
    _refused(pg, _payload(pg, scene, metric="l2"), "ranked by their exact cosine")

    later = make_photo(pg, [member(a, "ts", residues=s) for a, s in MEMBERS.items()], cut=227)
    other_cut = _payload(pg, scene)
    other_cut["annotation_set_id"] = str(later.annotation_set_id)
    other_cut["ontology_snapshot_id"] = str(later.ontology_snapshot_id)
    _refused(pg, other_cut, "each window is standardised on its own t0 photo")

    unphotographed = AnnotationSet(
        source="goa", source_version="none", ontology_snapshot_id=scene.photo.ontology_snapshot_id
    )
    pg.add(unphotographed)
    pg.flush()
    _refused(
        pg,
        {**_payload(pg, scene), "annotation_set_id": str(unphotographed.id)},
        "was loaded by no cut photo",
    )

    key = statistics_key(scene.result["statistics_sha256"])
    statistics = read_statistics(isolated, scene.result["statistics_sha256"])[0]
    table = pq.read_table(pa.BufferReader(statistics_parquet(statistics)))
    mean = table.column("mean").to_numpy().copy()
    mean[0] *= 2
    tampered = pa.BufferOutputStream()
    pq.write_table(table.set_column(2, "mean", pa.array(mean)), tampered)
    isolated.put(key, tampered.getvalue().to_pybytes())
    monkeypatch.setattr(words_path, "_WORDS", {})
    _refused(pg, _payload(pg, scene), "do not hash to their name")

    isolated.delete(key)
    monkeypatch.setattr(words_path, "_WORDS", {})
    _refused(pg, _payload(pg, scene), "holds no word statistics")
