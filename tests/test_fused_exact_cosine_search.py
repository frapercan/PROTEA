"""The fused exact cosine in ``predict_go_terms``, held to a direct float64 computation of its weighted sum (ADR-D73).

The photo of the standardised words' tests (six families of four variants, a twin, members
without words), its words statistics and configuration, and two stored configurations over the
same member sequences: a dense one (16 dimensions in half precision, by family, one member a
zero vector) and the theme mass of the stored sparse tests (stored sparse, two members without
mass). Every fused run is compared with a direct float64 computation of
``sum_i w_i * cosine_i`` over the same proteins, the self exclusion applied and ties broken by
the pool's order: the same neighbours, the distances within 1e-12. A fused configuration of one
component of weight 1 returns the rows of that component's own path: exactly for the words and
the theme mass, whose own paths are exact; within 1e-6 for the dense one, whose own path ranks
by a float32 cosine with 1e-9 added to each norm. The rows of a fused run are protea-method's
public ``predict_from_neighbours`` on the fused lists. Every refusal is checked by its message
before the set exists, and each batch counts each component's queries with a zero vector.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from pgvector import HalfVector, SparseVector
from protea_method import pipeline
from sqlalchemy import create_engine, delete
from sqlalchemy.orm import Session

from protea.config.tuning import get_tuning
from protea.core import disk_cache
from protea.core import fused_exact_cosine as fused
from protea.core import lexicon_theme_mass as mass
from protea.core.operations import compute_residue_word_statistics as statistics_operation
from protea.core.operations._predict_go_terms_adapter import _build_predict_config
from protea.core.operations.predict_go_terms import _fused_cosine as fused_path
from protea.core.operations.predict_go_terms import _residue_words as words_path
from protea.core.operations.predict_go_terms import _stored_sparse as stored_path
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._coordinator import PredictGOTermsOperation
from protea.core.operations.predict_go_terms._sequence_identity import (
    forget_photo_identities,
    load_sequence_identities,
)
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.storage.local import LocalFsArtifactStore
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from tests.helpers.cut_photos import make_job
from tests.test_standardised_residue_words import (
    MEMBERS,
    K,
    _direct_statistics,
    _population,
    _quiet,
    _scene,
    _standardised,
)
from tests.test_standardised_residue_words_search import _context, _Events, _same_rows
from tests.test_stored_sparse_search import LEXICON_SHA, MASSES, THEME_COUNT, _dense_mass

#: The members a search reads: those with a sequence, by accession in byte order, the pool's.
SEARCHED = sorted(a for a, s in MEMBERS.items() if s is not None)
#: The dense component's width, and the member whose dense vector is zero.
DENSE_DIMENSIONS = 16
DENSE_ZERO = "Q02"
#: Each kind's zero rows among the searched members: no word, no mass, a zero dense vector.
ZERO_ROWS = {fused.DENSE: 1, fused.WORDS: 2, fused.STORED_SPARSE: 2}
#: Rows besides the photo's one per member: two donors in a second aspect, and a NOT row.
SECOND_ROWS = (("P10", "C", None), ("P31", "F", None), ("P20", "C", "NOT"))
#: A process term two members hold under several (evidence code, qualifier), stored in this
#: order: neither stores its first by code and then qualifier first, ``P10`` as in the stage's
#: case (IEA stored before IDA) and ``P11`` by qualifier.
SEVERAL_ROWS = {
    "P10": (("IEA", "involved_in"), ("IDA", "involved_in"), ("IDA", "acts_upstream_of_or_within")),
    "P11": (("IDA", "involved_in"), ("IDA", "acts_upstream_of_or_within"), ("IEA", "involved_in")),
}
#: The row of ``SEVERAL_ROWS`` every path shows: the first by evidence code, then qualifier.
FIRST_ROW = ("IDA", "acts_upstream_of_or_within")
#: The twins: one sequence, so every component puts them at one distance from any query.
TWINS = ("P12", "P99")


def _dense_vectors() -> dict[str, np.ndarray]:
    """Each member sequence's dense vector in half precision: its family's, moved by its variant."""
    rng = np.random.default_rng(29)
    base = {family: rng.normal(size=DENSE_DIMENSIONS) for family in range(6)}
    found: dict[str, np.ndarray] = {}
    for accession in SEARCHED:
        sequence = str(MEMBERS[accession])
        if sequence in found:
            continue
        if accession.startswith("P"):
            family, variant = int(accession[1]), int(accession[2])
            vector = base[family] + 0.3 * variant * rng.normal(size=DENSE_DIMENSIONS)
        else:
            vector = rng.normal(size=DENSE_DIMENSIONS)
        found[sequence] = vector.astype(np.float16)
    found[str(MEMBERS[DENSE_ZERO])] = np.zeros(DENSE_DIMENSIONS, dtype=np.float16)
    return found


DENSE = _dense_vectors()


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
    """A store of this test's own, empty process caches and a disk cache of the test's own."""
    store = LocalFsArtifactStore(tmp_path / "store")
    for module in (statistics_operation, words_path, fused):
        monkeypatch.setattr(module, "_store", lambda: store)
    monkeypatch.setattr(words_path, "_WORDS", {})
    for module in (words_path, stored_path, fused_path):
        monkeypatch.setattr(module, "_REF_CACHE", {})
    monkeypatch.setattr(fused_path, "_DECLARATIONS", {})
    monkeypatch.setattr(fused_path, "_WORDS_DECLARATIONS", {})
    monkeypatch.setattr(disk_cache, "_DISK_CACHE_DIR", tmp_path / "ref_cache")
    forget_photo_identities()
    return store


class _Fixture:
    """The photo with its words, and a dense and a stored sparse configuration over its sequences."""

    def __init__(self, pg: Session, tmp_path: Path, store: LocalFsArtifactStore) -> None:
        scene = _scene(pg, tmp_path)
        self.pg, self.store, self.photo = pg, store, scene.photo
        self.words = scene.config
        self._second_aspects()
        self.dense = self._stored(
            EmbeddingConfig(model_name="dense-fixture", model_backend="esm", layer_indices=[0]),
            {s: HalfVector(v.tolist()) for s, v in DENSE.items()},
        )
        body = validate_embedding_config_body(mass.configuration(LEXICON_SHA, THEME_COUNT))
        self.mass = self._stored(
            EmbeddingConfig(**body),
            {
                s: SparseVector(dict(zip(themes, shares, strict=True)), THEME_COUNT)
                for s, (themes, shares) in MASSES.items()
            },
        )

    def _second_aspects(self) -> None:
        """Rows that put donors in a second aspect, and a NOT row that must not.

        The photo gives each member one positive row; here two members also hold a term of
        another aspect and one holds a NOT row of a third, which admits it to no aspect.
        """
        snapshot = self.photo.ontology_snapshot_id
        terms = {
            term.aspect: term.id
            for term in self.pg.query(GOTerm).filter_by(ontology_snapshot_id=snapshot)
        }
        for accession, aspect, qualifier in SECOND_ROWS:
            self.pg.add(
                ProteinGOAnnotation(
                    annotation_set_id=self.photo.annotation_set_id,
                    protein_accession=accession,
                    go_term_id=terms[aspect],
                    evidence_code="EXP",
                    qualifier=qualifier,
                )
            )
        self.pg.flush()

    def _stored(self, config: EmbeddingConfig, vectors: dict[str, Any]) -> uuid.UUID:
        self.pg.add(config)
        self.pg.flush()
        sparse = isinstance(next(iter(vectors.values())), SparseVector)
        for sequence, vector in vectors.items():
            row = self.pg.query(Sequence).filter_by(sequence_hash=Sequence.compute_hash(sequence))
            column = "sparse_embedding" if sparse else "embedding"
            self.pg.add(
                SequenceEmbedding(
                    sequence_id=row.one().id,
                    embedding_config_id=config.id,
                    embedding_dim=THEME_COUNT if sparse else DENSE_DIMENSIONS,
                    **{column: vector},
                )
            )
        self.pg.flush()
        return config.id

    def ids(self) -> dict[str, uuid.UUID]:
        return {fused.DENSE: self.dense, fused.STORED_SPARSE: self.mass}

    def fused(self, weights: dict[str, float], pick: dict[str, Any] | None = None) -> uuid.UUID:
        """A fused configuration of ``weights`` by kind, its declaration in the store, registered."""
        ids = self.ids()
        declared = fused.declaration(
            [fused.component(kind, w, ids.get(kind)) for kind, w in weights.items()], pick
        )
        fused.write_declaration(self.store, declared)
        body = fused.configuration(declared, {})
        config = EmbeddingConfig(**validate_embedding_config_body(body))
        self.pg.add(config)
        self.pg.flush()
        assert config.id == fused.configuration_id(fused.declaration_sha256(declared))
        return config.id

    def payload(self, config: uuid.UUID, **options: Any) -> dict[str, Any]:
        return {
            "embedding_config_id": str(config),
            "annotation_set_id": str(self.photo.annotation_set_id),
            "ontology_snapshot_id": str(self.photo.ontology_snapshot_id),
            "aspect_separated_knn": False,
            "compute_alignments": False,
            "compute_taxonomy": False,
            "limit_per_entry": K,
            "batch_size": 8,
            "exclude_self_neighbour": True,
            **options,
            "_job_id": str(make_job(self.pg, "predict_go_terms")),
        }

    def batches(self, config: uuid.UUID, **options: Any) -> list[dict[str, Any]]:
        result = PredictGOTermsOperation().execute(
            self.pg, self.payload(config, **options), emit=_quiet
        )
        return [message["payload"] for _queue, message in result.publish_operations]


@pytest.fixture()
def scene(pg: Session, tmp_path: Path, isolated: LocalFsArtifactStore) -> _Fixture:
    return _Fixture(pg, tmp_path, isolated)


Lists = dict[str, list[tuple[str, float]]]


def _run(
    pg: Session, payloads: list[dict[str, Any]], path: Any, emit: Any = _quiet
) -> tuple[list[dict[str, Any]], Lists]:
    """The rows and the neighbour lists one path finds, batch by batch.

    A list is keyed by its query, or by ``aspect:query`` when the run searched each aspect.
    """
    op = PredictGOTermsBatchOperation()
    rows: list[dict[str, Any]] = []
    lists: Lists = {}
    for payload in payloads:
        if path is None:
            _ref, found, _started = op._search(pg, _context(payload), emit)
        else:
            found, _started = path(op, pg, _context(payload), emit)
        if found is None:
            continue
        rows += found.prediction_dicts
        for record in found.neighbourhoods:
            pairs = zip(record["neighbour_accessions"], record["neighbour_distances"], strict=True)
            query = record["protein_accession"]
            separated = record["aspect"] in ("F", "P", "C")
            lists[f"{record['aspect']}:{query}" if separated else query] = list(pairs)
    return rows, lists


def _cosine(left: np.ndarray, right: np.ndarray) -> float:
    norms = float(np.linalg.norm(left)) * float(np.linalg.norm(right))
    return float(left @ right) / norms if norms > 0 else 0.0


def _vectors(kind: str) -> dict[str, np.ndarray]:
    """Each searched member's float64 vector of one kind, as the component's exact cosine reads it."""
    if kind == fused.DENSE:
        return {a: DENSE[str(MEMBERS[a])].astype(np.float64) for a in SEARCHED}
    if kind == fused.STORED_SPARSE:
        return {a: _dense_mass(str(MEMBERS[a])) for a in SEARCHED}
    table = _direct_statistics(_population())
    return {a: _standardised(str(MEMBERS[a]), table) for a in SEARCHED}


def _expected(
    weights: dict[str, float], rule: str = "sequence", donors: frozenset[str] | None = None
) -> Lists:
    """Every query's k nearest donors by a direct float64 weighted sum of cosines, after the exclusion.

    Among ``donors`` alone when given, in the pool's order; a query left without a donor has no list.
    """
    vectors = {kind: _vectors(kind) for kind in weights}
    found: Lists = {}
    for query in SEARCHED:
        distances = []
        for position, donor in enumerate(SEARCHED):
            if donors is not None and donor not in donors:
                continue
            excluded = donor == query if rule == "accession" else MEMBERS[donor] == MEMBERS[query]
            if excluded:
                continue
            similarity = sum(
                w * _cosine(vectors[kind][query], vectors[kind][donor])
                for kind, w in weights.items()
            )
            distances.append((1.0 - similarity, position, donor))
        if distances or donors is None:
            found[query] = [(donor, d) for d, _, donor in sorted(distances)[:K]]
    return found


def _aspect_donors(pg: Session) -> dict[str, frozenset[str]]:
    """Each aspect's donors, read here: the searched members with a positive row of its terms."""
    rows = (
        pg.query(
            ProteinGOAnnotation.protein_accession, GOTerm.aspect, ProteinGOAnnotation.qualifier
        )
        .join(ProteinGOAnnotation.go_term)
        .all()
    )
    held: dict[str, set[str]] = {"F": set(), "P": set(), "C": set()}
    for accession, aspect, qualifier in rows:
        if accession in SEARCHED and "NOT" not in (qualifier or ""):
            held[aspect].add(accession)
    return {aspect: frozenset(donors) for aspect, donors in held.items()}


def _expected_by_aspect(pg: Session, weights: dict[str, float], rule: str = "sequence") -> Lists:
    """Each aspect's lists by the direct float64 sum, among that aspect's donors, keyed ``aspect:query``."""
    found: Lists = {}
    for aspect, donors in _aspect_donors(pg).items():
        for query, hits in _expected(weights, rule, donors).items():
            if hits:
                found[f"{aspect}:{query}"] = hits
    return found


def _same_lists(found: Lists, expected: Lists, atol: float = 1e-12) -> None:
    assert sorted(found) == sorted(expected)
    for query, hits in expected.items():
        assert [a for a, _ in found[query]] == [a for a, _ in hits], query
        assert np.allclose([d for _, d in found[query]], [d for _, d in hits], rtol=0, atol=atol)


def _without_set(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The rows sorted, without the set they were written into (each run opens its own)."""
    kept = [{k: v for k, v in row.items() if k != "prediction_set_id"} for row in rows]
    return sorted(kept, key=lambda row: (row["protein_accession"], int(row["go_term_id"])))


@pytest.mark.integration
@pytest.mark.parametrize(
    "weights",
    [
        {fused.DENSE: 1.0},
        {fused.STORED_SPARSE: 1.0},
        {fused.WORDS: 1.0},
        {fused.DENSE: 0.6, fused.STORED_SPARSE: 0.4},
        {fused.DENSE: 0.25, fused.WORDS: 0.75},
        {fused.WORDS: 0.5, fused.STORED_SPARSE: 0.5},
        {fused.DENSE: 0.5, fused.WORDS: 0.3, fused.STORED_SPARSE: 0.2},
    ],
    ids=["dense", "stored-sparse", "words", "dense+mass", "dense+words", "words+mass", "all-three"],
)
@pytest.mark.parametrize("rule", ["sequence", "accession"])
def test_the_neighbours_are_a_direct_float64_weighted_sum_of_cosines(
    scene: _Fixture, weights: dict[str, float], rule: str
) -> None:
    config = scene.fused(weights)
    payloads = scene.batches(config, self_exclusion=rule)
    _rows, lists = _run(scene.pg, payloads, fused_path.run_fused_path)

    _same_lists(lists, _expected(weights, rule))


@pytest.mark.integration
@pytest.mark.parametrize(
    ("kind", "own"),
    [
        (fused.WORDS, words_path.run_residue_words_path),
        (fused.STORED_SPARSE, stored_path.run_stored_sparse_path),
    ],
    ids=["words", "theme-mass"],
)
def test_one_exact_component_of_weight_one_gives_its_own_paths_rows_exactly(
    scene: _Fixture, kind: str, own: Any
) -> None:
    alone = scene.fused({kind: 1.0})
    config = scene.words if kind == fused.WORDS else scene.mass
    rows, lists = _run(scene.pg, scene.batches(alone), fused_path.run_fused_path)
    own_rows, own_lists = _run(scene.pg, scene.batches(config), own)

    assert lists == own_lists
    assert _without_set(rows) == _without_set(own_rows)
    assert len(rows) > 0


@pytest.mark.integration
def test_one_dense_component_of_weight_one_gives_the_dense_paths_rows(scene: _Fixture) -> None:
    """The dense path's float32 cosine adds 1e-9 to each norm: the same rows, floats within 1e-6."""
    alone = scene.fused({fused.DENSE: 1.0})
    rows, lists = _run(scene.pg, scene.batches(alone), fused_path.run_fused_path)
    dense_rows, dense_lists = _run(scene.pg, scene.batches(scene.dense), None)

    _same_lists(lists, dense_lists, atol=1e-6)
    _same_rows(_without_set(rows), _without_set(dense_rows))


@pytest.mark.integration
@pytest.mark.parametrize(
    "weights",
    [
        {fused.DENSE: 1.0},
        {fused.STORED_SPARSE: 1.0},
        {fused.WORDS: 1.0},
        {fused.DENSE: 0.5, fused.WORDS: 0.3, fused.STORED_SPARSE: 0.2},
    ],
    ids=["dense", "stored-sparse", "words", "all-three"],
)
@pytest.mark.parametrize("rule", ["sequence", "accession"])
def test_each_aspect_is_a_direct_float64_weighted_sum_among_its_own_donors(
    scene: _Fixture, weights: dict[str, float], rule: str
) -> None:
    """Aspect-separated retrieval: per aspect, only the donors with a positive row of its terms."""
    payloads = scene.batches(scene.fused(weights), self_exclusion=rule, aspect_separated_knn=True)
    rows, lists = _run(scene.pg, payloads, fused_path.run_fused_path)

    aspects = _aspect_donors(scene.pg)
    assert "P10" in aspects["C"] and "P31" in aspects["F"] and "P20" not in aspects["C"]
    _same_lists(lists, _expected_by_aspect(scene.pg, weights, rule))
    assert len(rows) > 0


@pytest.mark.integration
@pytest.mark.parametrize(
    ("kind", "own"),
    [
        (fused.WORDS, words_path.run_residue_words_path),
        (fused.STORED_SPARSE, stored_path.run_stored_sparse_path),
    ],
    ids=["words", "theme-mass"],
)
def test_the_words_and_the_theme_mass_search_each_aspect_among_its_own_donors(
    scene: _Fixture, kind: str, own: Any
) -> None:
    """Their own paths, aspect by aspect: the direct float64 lists, and the fused path's rows."""
    config = scene.words if kind == fused.WORDS else scene.mass
    rows, lists = _run(scene.pg, scene.batches(config, aspect_separated_knn=True), own)
    alone = scene.fused({kind: 1.0})
    fused_rows, fused_lists = _run(
        scene.pg, scene.batches(alone, aspect_separated_knn=True), fused_path.run_fused_path
    )

    _same_lists(lists, _expected_by_aspect(scene.pg, {kind: 1.0}))
    assert lists == fused_lists
    assert _without_set(rows) == _without_set(fused_rows)
    assert len(rows) > 0


@pytest.mark.integration
def test_one_dense_component_gives_the_dense_paths_aspect_separated_rows(scene: _Fixture) -> None:
    """The dense path's aspect-separated retrieval and votes: the same lists and rows, floats within 1e-6."""
    alone = scene.fused({fused.DENSE: 1.0})
    rows, lists = _run(
        scene.pg, scene.batches(alone, aspect_separated_knn=True), fused_path.run_fused_path
    )
    dense_rows, dense_lists = _run(
        scene.pg, scene.batches(scene.dense, aspect_separated_knn=True), None
    )

    assert any(key.startswith("C:") for key in lists)
    _same_lists(lists, dense_lists, atol=1e-6)
    _same_rows(_without_set(rows), _without_set(dense_rows))


@pytest.mark.integration
def test_the_rows_are_the_public_predict_from_neighbours_on_the_fused_lists(
    scene: _Fixture,
) -> None:
    """protea-method's public entry, given the lists, the donors' annotations and the votes' configuration."""
    weights = {fused.DENSE: 0.5, fused.WORDS: 0.3, fused.STORED_SPARSE: 0.2}
    payloads = scene.batches(scene.fused(weights))
    rows, lists = _run(scene.pg, payloads, fused_path.run_fused_path)
    op = PredictGOTermsBatchOperation()

    expected: list[dict[str, Any]] = []
    for payload in payloads:
        p = _context(payload).p
        queries = [a for a in p.query_accessions if a in lists]
        neighbours = {"": [lists[a] for a in queries]}
        donors = {donor for hits in neighbours[""] for donor, _ in hits}
        annotation_set = uuid.UUID(p.annotation_set_id)
        identities = load_sequence_identities(scene.pg, set(queries) | donors, annotation_set)
        annotations = op._load_annotations_for(scene.pg, annotation_set, donors)
        go_id_map, go_aspect_map = op._load_go_term_metadata(scene.pg, annotations)
        expected += pipeline.predict_from_neighbours(
            query_accessions=queries,
            neighbors_by_aspect=neighbours,
            go_map_by_aspect={"": {donor: annotations.get(donor, []) for donor in donors}},
            annotations=annotations,
            go_id_map=go_id_map,
            go_aspect_map=go_aspect_map,
            config=_build_predict_config(
                p,
                use_cos=True,
                aspect_separated=False,
                prediction_set_id=uuid.UUID(p.prediction_set_id),
                sequence_keys=identities,
            ),
            pair_features={
                (query, donor): {}
                for query, hits in zip(queries, neighbours[""], strict=True)
                for donor, _ in hits
            },
        )
    _same_lists(lists, _expected(weights))
    assert len(rows) > 0
    assert _without_set(rows) == _without_set(expected)


def _several_rows(scene: _Fixture) -> int:
    """The term of ``SEVERAL_ROWS``, its rows stored one by one in the order given; its id."""
    term = GOTerm(
        go_id="GO:0004211", aspect="P", ontology_snapshot_id=scene.photo.ontology_snapshot_id
    )
    scene.pg.add(term)
    scene.pg.flush()
    for accession, rows in SEVERAL_ROWS.items():
        for code, qualifier in rows:
            scene.pg.add(
                ProteinGOAnnotation(
                    annotation_set_id=scene.photo.annotation_set_id,
                    protein_accession=accession,
                    go_term_id=term.id,
                    evidence_code=code,
                    qualifier=qualifier,
                )
            )
            scene.pg.flush()
    return int(term.id)


def _every_path(scene: _Fixture, **options: Any) -> dict[str, tuple[list[dict[str, Any]], Lists]]:
    """The rows and lists of each component's own path, and of the fused path on it alone."""
    found = {
        fused.DENSE: _run(scene.pg, scene.batches(scene.dense, **options), None),
        fused.WORDS: _run(
            scene.pg, scene.batches(scene.words, **options), words_path.run_residue_words_path
        ),
        fused.STORED_SPARSE: _run(
            scene.pg, scene.batches(scene.mass, **options), stored_path.run_stored_sparse_path
        ),
    }
    for kind in (fused.DENSE, fused.WORDS, fused.STORED_SPARSE):
        alone = scene.fused({kind: 1.0})
        found[f"fused {kind}"] = _run(
            scene.pg, scene.batches(alone, **options), fused_path.run_fused_path
        )
    return found


@pytest.mark.integration
@pytest.mark.parametrize("separated", [False, True], ids=["unified", "aspect-separated"])
def test_every_path_shows_the_first_of_a_donors_rows_of_a_term_by_code_then_qualifier(
    scene: _Fixture, separated: bool
) -> None:
    """A vote shows its nearest donor's first row of the term, and every path reads a donor's
    rows in one order: by term, evidence code and qualifier, whatever order they were stored in."""
    term = _several_rows(scene)
    found = _every_path(scene, aspect_separated_knn=separated)

    for name, (rows, _lists) in found.items():
        shown = {
            (row["evidence_code"], row["qualifier"]) for row in rows if row["go_term_id"] == term
        }
        assert shown == {FIRST_ROW}, name
    for kind in (fused.WORDS, fused.STORED_SPARSE):
        assert _without_set(found[f"fused {kind}"][0]) == _without_set(found[kind][0]), kind
    _same_rows(_without_set(found[f"fused {fused.DENSE}"][0]), _without_set(found[fused.DENSE][0]))


@pytest.mark.integration
def test_donors_at_one_distance_are_listed_by_accession_on_every_path(scene: _Fixture) -> None:
    """The twins are at one distance from every other query on every component: each path lists
    them by accession, the pool's order, and the fused path as each component's own path does."""
    found = _every_path(scene)
    weights = {fused.DENSE: 0.5, fused.WORDS: 0.3, fused.STORED_SPARSE: 0.2}
    found["fused, all three"] = _run(
        scene.pg, scene.batches(scene.fused(weights)), fused_path.run_fused_path
    )

    for name, (_rows, lists) in found.items():
        both = [hits for hits in lists.values() if set(TWINS) <= {a for a, _ in hits}]
        assert both, name
        for hits in both:
            order = [a for a, _ in hits]
            first = order.index(TWINS[0])
            assert order[first + 1] == TWINS[1], (name, order)
            assert hits[first][1] == hits[first + 1][1], (name, hits)


@pytest.mark.integration
def test_each_batch_counts_each_components_queries_with_a_zero_vector(scene: _Fixture) -> None:
    weights = {fused.DENSE: 0.5, fused.WORDS: 0.3, fused.STORED_SPARSE: 0.2}
    events = _Events()
    payloads = scene.batches(scene.fused(weights))
    _run(scene.pg, payloads, fused_path.run_fused_path, events)

    batches = events.named(fused_path.BATCH_EVENT)
    assert len(batches) == len(payloads)
    assert sum(batch["queries"] for batch in batches) == len(SEARCHED)
    assert [batch["pool_read"] for batch in batches] == [True] + [False] * (len(batches) - 1)
    ids = {fused.WORDS: str(scene.words), **{k: str(v) for k, v in scene.ids().items()}}
    for kind, zero in ZERO_ROWS.items():
        counted = sum(batch["queries_with_a_zero_vector"][ids[kind]] for batch in batches)
        assert counted == zero, kind
    (pool,) = events.named(fused_path.POOL_EVENT)
    assert pool["references"] == len(SEARCHED)
    assert [c["kind"] for c in pool["components"]] == [
        fused.DENSE,
        fused.WORDS,
        fused.STORED_SPARSE,
    ]


@pytest.mark.integration
def test_the_receipt_names_every_component_and_the_words_of_the_photo(scene: _Fixture) -> None:
    pick = {"record_sha256": "a" * 64, "last_release_read": 211}
    config = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5}, pick)
    scene.batches(config)

    (made,) = scene.pg.query(PredictionSet).all()
    block = made.meta[fused_path.RECEIPT_KEY]
    assert block["weights_pick"] == pick
    assert [part["embedding_config_id"] for part in block["components"]] == [
        str(scene.dense),
        str(scene.words),
    ]
    assert block["components"][1]["standardised_residue_words"]["cut_release"] == 211
    assert "fused exact cosine" in made.description


def _refused(scene: _Fixture, config: uuid.UUID, message: str, **options: Any) -> None:
    with pytest.raises(ValueError, match=message):
        scene.batches(config, **options)
    assert scene.pg.query(PredictionSet).count() == 0


@pytest.mark.integration
@pytest.mark.parametrize(
    "options",
    [
        {"search_backend": "faiss"},
        {"compute_v6_features": True},
        {"embedding_transform": "whiten"},
        {"metric": "l2"},
    ],
    ids=["faiss", "v6", "space", "l2"],
)
def test_what_an_exact_search_cannot_run_is_refused_by_name(
    scene: _Fixture, options: dict[str, Any]
) -> None:
    config = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5})
    (field,) = options
    _refused(
        scene, config, f"^{field}=.* cannot run with a configuration of {fused.BACKEND}", **options
    )


@pytest.mark.integration
def test_a_component_that_is_fused_fitted_or_stored_otherwise_is_refused(
    scene: _Fixture,
) -> None:
    inner = scene.fused({fused.DENSE: 1.0})
    learned = EmbeddingConfig(model_name="codes", model_backend="learned-code", layer_indices=[0])
    chunked = EmbeddingConfig(
        model_name="dense-in-chunks", model_backend="esm", layer_indices=[0], use_chunking=True
    )
    scene.pg.add_all([learned, chunked])
    scene.pg.flush()
    cases = {
        "is itself fused": (fused.DENSE, inner),
        "is fitted": (fused.DENSE, learned.id),
        "embeds its sequences in chunks": (fused.DENSE, chunked.id),
        "stores its vectors sparse": (fused.DENSE, scene.mass),
        "stores its vectors dense": (fused.STORED_SPARSE, scene.dense),
        "name them by kind": (fused.DENSE, scene.words),
        "does not exist": (fused.DENSE, uuid.uuid4()),
    }
    for message, (kind, named) in cases.items():
        declared = fused.declaration(
            [fused.component(kind, 0.5, named), fused.component(fused.WORDS, 0.5)]
        )
        fused.write_declaration(scene.store, declared)
        body = validate_embedding_config_body(fused.configuration(declared, {}))
        config = EmbeddingConfig(**body)
        scene.pg.add(config)
        scene.pg.flush()
        _refused(scene, config.id, message)


@pytest.mark.integration
def test_a_component_that_misses_a_donor_of_the_pool_is_refused(scene: _Fixture) -> None:
    """The feature coverage parity rule: the theme mass without one donor's row."""
    config = scene.fused({fused.DENSE: 0.5, fused.STORED_SPARSE: 0.5})
    sequence = scene.pg.query(Sequence).filter_by(
        sequence_hash=Sequence.compute_hash(MEMBERS["P31"])
    )
    scene.pg.execute(
        delete(SequenceEmbedding).where(
            SequenceEmbedding.embedding_config_id == scene.mass,
            SequenceEmbedding.sequence_id == sequence.one().id,
        )
    )
    scene.pg.flush()
    _refused(scene, config, "has no row for 1 of the donors .*the first: P31.* coverage parity")

    # The other way: the theme mass is now the pool, and the words hold P31 beyond it.
    other = scene.fused({fused.STORED_SPARSE: 0.5, fused.WORDS: 0.5})
    _refused(scene, other, "holds 1 admitted donors that the stored-sparse .*the first: P31")


@pytest.mark.integration
def test_a_component_that_holds_a_donor_the_pool_lacks_is_refused_in_the_batch_too(
    scene: _Fixture,
) -> None:
    """Past the coordinator (its sets dispatched), the batch reading the pools refuses it again."""
    config = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5})
    payloads = scene.batches(config)
    sequence = scene.pg.query(Sequence).filter_by(
        sequence_hash=Sequence.compute_hash(MEMBERS["P31"])
    )
    scene.pg.execute(
        delete(SequenceEmbedding).where(
            SequenceEmbedding.embedding_config_id == scene.dense,
            SequenceEmbedding.sequence_id == sequence.one().id,
        )
    )
    scene.pg.flush()
    with pytest.raises(ValueError, match="holds 1 admitted donors that the dense .*: P31"):
        _run(scene.pg, payloads, fused_path.run_fused_path)


@pytest.fixture()
def small_worker(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A batch worker of 64 kB, its pools' share at one half."""
    monkeypatch.setenv("PROTEA_TUNING__operation__batch_worker_memory_gigabytes", str(64 / 2**20))
    monkeypatch.setenv("PROTEA_TUNING__operation__exact_pool_memory_share", "0.5")
    get_tuning.cache_clear()
    yield
    monkeypatch.delenv("PROTEA_TUNING__operation__batch_worker_memory_gigabytes", raising=False)
    monkeypatch.delenv("PROTEA_TUNING__operation__exact_pool_memory_share", raising=False)
    get_tuning.cache_clear()


@pytest.mark.integration
def test_pools_that_would_not_fit_the_batch_worker_are_refused(
    scene: _Fixture, small_worker: None
) -> None:
    """The estimate: 32 bytes per dense donor, 12 per word window, the mass's stored entries.

    The fixture's words are above the 32 kB the share leaves (their windows at 12 bytes); the
    dense rows are far below it (about 30 donors at 32 bytes), unified or twice over.
    """
    words = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5})
    _refused(scene, words, "would take about .* GB at their peak .*exact_pool_memory_share")
    dense = scene.fused({fused.DENSE: 1.0})
    scene.batches(dense)
    scene.batches(dense, aspect_separated_knn=True)


@pytest.mark.integration
def test_words_without_a_configuration_of_the_runs_photo_are_refused(scene: _Fixture) -> None:
    config = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5})
    scene.pg.execute(delete(EmbeddingConfig).where(EmbeddingConfig.id == scene.words))
    scene.pg.flush()
    _refused(scene, config, "one words configuration standardised on the photo of cut 211")


@pytest.mark.integration
def test_a_declaration_the_store_lacks_or_that_was_changed_is_refused(scene: _Fixture) -> None:
    config = scene.fused({fused.DENSE: 0.5, fused.WORDS: 0.5})
    digest = scene.pg.get(EmbeddingConfig, config).model_name.partition("/")[2]
    scene.store.put(fused.declaration_key(digest), b"{}\n")
    _refused(scene, config, "does not hash to its name")


@pytest.mark.integration
def test_the_description_names_each_stored_component_by_its_model_name(scene: _Fixture) -> None:
    """Read by id from ``embedding_config``: only an id it does not hold is described as unnamed."""
    absent = str(uuid.uuid4())
    declared = fused.declaration(
        [
            fused.component(fused.DENSE, 0.4, scene.dense),
            fused.component(fused.STORED_SPARSE, 0.2, scene.mass),
            fused.component(fused.DENSE, 0.2, absent),
            fused.component(fused.WORDS, 0.2),
        ]
    )
    mass = scene.pg.get(EmbeddingConfig, scene.mass)
    assert mass is not None

    names = fused.stored_names(scene.pg, declared)
    assert names == {str(scene.dense): "dense-fixture", str(scene.mass): mass.model_name}
    described = fused.configuration(declared, names)["description"]
    assert f"dense configuration {scene.dense} (dense-fixture)" in described
    assert f"stored-sparse configuration {scene.mass} ({mass.model_name})" in described
    assert f"dense configuration {absent} (unnamed)" in described
    assert described.count("unnamed") == 1
