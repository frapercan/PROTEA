"""A configuration stored sparse in ``predict_go_terms``, held to the dense computation of its vectors (ADR-D72).

The lexicon theme mass's configuration holds each protein's mass in
``sequence_embedding.sparse_embedding``: a few of 64 themes here, in families, with twins, a
pair of different sequences holding the same mass, and proteins without mass (a vector with no
entry). Every run is compared with protea-method's public ``pipeline.predict`` over the dense
float64 masses of the same proteins (:func:`_dense`): the same neighbour lists and the same
rows, every integer and categorical field equal and every float within 1e-6, since the dense
cosine adds 1e-9 to each norm. The runs cover the distance threshold, every self-exclusion rule,
a donor policy and a query set; the refusals are checked by name before the set exists; each
batch counts its queries without mass; the pool is read once per process, from the binary
values, bit for bit; the coordinator's run records the exact cosine's neighbours; the quick
annotation path never picks the configuration; and the counts of rows count its rows.
"""

from __future__ import annotations

import hashlib
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import replace
from typing import Any

import numpy as np
import pytest
from pgvector import SparseVector
from protea_method import pipeline
from sqlalchemy import create_engine, update
from sqlalchemy.orm import Session

from protea.api.routers import annotate
from protea.core import lexicon_theme_mass as mass
from protea.core.operations._predict_go_terms_adapter import _build_predict_config
from protea.core.operations.predict_go_terms import _exact_cosine as exact
from protea.core.operations.predict_go_terms import _residue_words as words_path
from protea.core.operations.predict_go_terms import _stored_sparse as stored_path
from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._coordinator import PredictGOTermsOperation
from protea.core.operations.predict_go_terms._sequence_identity import (
    forget_photo_identities,
    load_sequence_identities,
)
from protea.core.vector_storage import SparseVectorsRefused, refuse_sparse_configuration
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_neighbourhood import (
    PredictionNeighbourhood,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.session import build_session_factory
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from tests.helpers.cut_photos import make_job
from tests.test_standardised_residue_words import MEMBERS, K, _annotated_photo, _quiet
from tests.test_standardised_residue_words_search import (
    _context,
    _Events,
    _same_lists,
    _same_rows,
)

LEXICON_SHA = hashlib.sha256(b"a lexicon").hexdigest()
THEME_COUNT = 64
#: The members a search reads: those with a sequence, by accession in byte order, the pool's.
SEARCHED = sorted(a for a, s in MEMBERS.items() if s is not None)
#: The members without mass: a stored vector with no entry.
WITHOUT_MASS = ("Q02", "Q03")
#: A member whose sequence is its own and whose mass is ``P23``'s, entry for entry.
SAME_MASS = ("Q01", "P23")


def _masses() -> dict[str, tuple[list[int], list[float]]]:
    """Each member sequence's mass: its themes and single-precision shares, half-precision values.

    A family ``P<f><v>`` holds four themes of its own and, from the second variant on, one
    more; its shares move with the variant. ``P99`` holds ``P12``'s sequence and so its row.
    """
    rng = np.random.default_rng(13)
    base = {family: rng.uniform(0.1, 0.9, size=4) for family in range(6)}
    found: dict[str, tuple[list[int], list[float]]] = {}
    for accession in sorted(MEMBERS):
        sequence = MEMBERS[accession]
        if sequence is None or sequence in found or accession in WITHOUT_MASS + SAME_MASS[:1]:
            continue
        family, variant = int(accession[1]), int(accession[2])
        themes = [8 * family + j for j in range(4)]
        shares = base[family] * (1 + 0.15 * variant * rng.uniform(-1, 1, size=4))
        if variant >= 2:
            themes.append(8 * family + 3 + variant)
            shares = np.append(shares, rng.uniform(0.05, 0.3))
        half = np.asarray(shares, dtype=np.float16).astype(np.float32)
        found[sequence] = (themes, half.tolist())
    for accession in WITHOUT_MASS:
        found[str(MEMBERS[accession])] = ([], [])
    found[str(MEMBERS[SAME_MASS[0]])] = found[str(MEMBERS[SAME_MASS[1]])]
    return found


MASSES = _masses()


def _dense_mass(sequence: str) -> np.ndarray:
    themes, shares = MASSES[sequence]
    vector = np.zeros(THEME_COUNT)
    vector[themes] = np.asarray(shares, dtype=np.float32).astype(np.float64)
    return vector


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
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Empty process caches."""
    monkeypatch.setattr(stored_path, "_REF_CACHE", {})
    forget_photo_identities()


class _Scene:
    def __init__(self, pg: Session) -> None:
        self.photo = _annotated_photo(pg)
        body = validate_embedding_config_body(mass.configuration(LEXICON_SHA, THEME_COUNT))
        config = EmbeddingConfig(**body)
        pg.add(config)
        pg.flush()
        self.config = config.id
        for sequence, (themes, shares) in MASSES.items():
            row = pg.query(Sequence).filter_by(sequence_hash=Sequence.compute_hash(sequence)).one()
            pg.add(
                SequenceEmbedding(
                    sequence_id=row.id,
                    embedding_config_id=config.id,
                    sparse_embedding=SparseVector(
                        dict(zip(themes, shares, strict=True)), THEME_COUNT
                    ),
                    embedding_dim=THEME_COUNT,
                )
            )
        pg.flush()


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


def _batches(pg: Session, scene: _Scene, **options: Any) -> list[dict[str, Any]]:
    """The coordinator's run: the payload of each batch it dispatches."""
    result = PredictGOTermsOperation().execute(pg, _payload(pg, scene, **options), emit=_quiet)
    return [message["payload"] for _queue, message in result.publish_operations]


Lists = dict[str, list[tuple[str, float]]]


def _stored(pg: Session, payloads: list[dict[str, Any]], emit: Any = _quiet) -> tuple[list, Lists]:
    """The rows and the neighbour lists the stored sparse path finds, batch by batch."""
    op = PredictGOTermsBatchOperation()
    rows: list[dict[str, Any]] = []
    lists: Lists = {}
    for payload in payloads:
        found, _started = stored_path.run_stored_sparse_path(op, pg, _context(payload), emit)
        if found is None:
            continue
        rows += found.prediction_dicts
        for record in found.neighbourhoods:
            pairs = zip(record["neighbour_accessions"], record["neighbour_distances"], strict=True)
            lists[record["protein_accession"]] = list(pairs)
    return rows, lists


def _dense(
    pg: Session, payloads: list[dict[str, Any]], queries: dict[str, str], donors: list[str]
) -> tuple[list, Lists]:
    """protea-method's public ``predict`` over the dense float64 masses, batch by batch.

    Each batch's own configuration, the vectors left for the method to normalise, run twice as
    the dense path runs it: once for the lists, then with the donors' annotations.
    """
    references = np.array([_dense_mass(str(MEMBERS[a])) for a in donors])
    op = PredictGOTermsBatchOperation()
    rows: list[dict[str, Any]] = []
    lists: Lists = {}
    for payload in payloads:
        p = _context(payload).p
        accessions = [a for a in p.query_accessions if a in queries]
        annotation_set = uuid.UUID(p.annotation_set_id)
        identities = load_sequence_identities(pg, set(accessions) | set(donors), annotation_set)
        config = _build_predict_config(
            p,
            use_cos=True,
            aspect_separated=False,
            prediction_set_id=uuid.UUID(p.prediction_set_id),
            sequence_keys=identities,
        )
        searched: dict[str, Any] = {
            "query_accessions": accessions,
            "query_embeddings": np.array([_dense_mass(queries[a]) for a in accessions]),
            "reference_accessions": donors,
            "reference_embeddings": references,
            "config": replace(config, pre_normalized=False),
            "return_diagnostics": True,
        }
        empty: dict[str, Any] = {"annotations": {}, "go_id_map": {}, "go_aspect_map": {}}
        first = pipeline.predict(**searched, **empty)[1].neighbors_by_aspect[""]
        found = {
            query: [(str(a), float(d)) for a, d in hits]
            for query, hits in zip(accessions, first, strict=True)
            if hits
        }
        held = {donor for hits in found.values() for donor, _ in hits}
        annotations = op._load_annotations_for(
            pg, annotation_set, held, donor_policy=p.donor_policy
        )
        go_id_map, go_aspect_map = op._load_go_term_metadata(pg, annotations)
        predicted, _again = pipeline.predict(
            **searched,
            annotations=annotations,
            go_id_map=go_id_map,
            go_aspect_map=go_aspect_map,
            pair_features={(q, d): {} for q, hits in found.items() for d, _ in hits},
        )
        rows += predicted
        lists.update(found)
    return rows, lists


def _like_the_dense_predict(
    pg: Session,
    payloads: list[dict[str, Any]],
    queries: dict[str, str] | None = None,
    donors: list[str] | None = None,
) -> tuple[list, Lists]:
    queries = queries if queries is not None else {a: str(MEMBERS[a]) for a in SEARCHED}
    donors = donors if donors is not None else SEARCHED
    expected_rows, expected_lists = _dense(pg, payloads, queries, donors)
    rows, lists = _stored(pg, payloads)
    _same_lists(lists, expected_lists)
    _same_rows(rows, expected_rows)
    return rows, lists


@pytest.mark.integration
@pytest.mark.parametrize(
    "rule",
    [
        {"exclude_self_neighbour": True},
        {"exclude_self_neighbour": True, "self_exclusion": "accession"},
        {"self_exclusion": "none"},
        {"exclude_self_neighbour": True, "self_exclusion": "accession_after_retrieval"},
    ],
    ids=["by-sequence", "by-accession", "none", "accession-after-retrieval"],
)
def test_the_rows_are_the_public_predicts_on_the_dense_masses(
    pg: Session, isolated: None, rule: dict[str, Any]
) -> None:
    scene = _Scene(pg)
    _rows, lists = _like_the_dense_predict(pg, _batches(pg, scene, **rule))

    for query in WITHOUT_MASS:
        assert {d for _, d in lists[query]} == {1.0}
    same, other = SAME_MASS
    if rule.get("self_exclusion") != "none":
        # A different sequence holding the same mass is a neighbour at distance 0, and the
        # exclusion leaves it: only the protein itself (or its sequence) is left out.
        assert lists[other][0] == (same, 0.0) and lists[same][0] == (other, 0.0)


@pytest.mark.integration
def test_the_distance_threshold_cuts_the_lists_as_the_dense_search_does(
    pg: Session, isolated: None
) -> None:
    scene = _Scene(pg)
    payloads = _batches(pg, scene, exclude_self_neighbour=True, distance_threshold=0.01)
    _rows, lists = _like_the_dense_predict(pg, payloads)

    assert all(d <= 0.01 for hits in lists.values() for _, d in hits)
    assert lists[SAME_MASS[0]][0] == (SAME_MASS[1], 0.0)
    assert any(len(hits) < K for hits in lists.values())
    assert not set(WITHOUT_MASS) & set(lists)


@pytest.mark.integration
def test_a_donor_policy_admits_the_donors_the_dense_pool_admits(
    pg: Session, isolated: None
) -> None:
    scene = _Scene(pg)
    reviewed = [a for a in SEARCHED if a.startswith("P") and a not in ("P01", "P99")]
    pg.execute(update(Protein).where(Protein.accession.in_(reviewed)).values(reviewed=True))
    pg.flush()
    payloads = _batches(
        pg, scene, exclude_self_neighbour=True, donor_policy={"reviewed_only": True}
    )
    _rows, lists = _like_the_dense_predict(pg, payloads, donors=reviewed)

    assert {a for hits in lists.values() for a, _ in hits} <= set(reviewed)


@pytest.mark.integration
def test_a_query_set_is_searched_by_its_sequences_stored_vectors(
    pg: Session, isolated: None
) -> None:
    """A twin of a member under another name, a protein without mass, and one the bank lacks."""
    scene = _Scene(pg)
    queries = {"X12": str(MEMBERS["P12"]), "X03": str(MEMBERS["Q03"]), "X77": "MKVLAAGG"}
    queried = QuerySet(name="masses", description="Three queries of the theme mass.")
    pg.add(queried)
    pg.flush()
    for accession, residues in queries.items():
        row = pg.query(Sequence).filter_by(sequence_hash=Sequence.compute_hash(residues)).first()
        if row is None:
            row = Sequence(sequence=residues, sequence_hash=Sequence.compute_hash(residues))
            pg.add(row)
            pg.flush()
        pg.add(QuerySetEntry(query_set_id=queried.id, accession=accession, sequence_id=row.id))
    pg.flush()
    payloads = _batches(
        pg,
        scene,
        query_set_id=str(queried.id),
        exclude_self_neighbour=True,
        self_exclusion="accession",
    )
    searchable = {a: s for a, s in queries.items() if a != "X77"}
    _rows, lists = _like_the_dense_predict(pg, payloads, queries=searchable)

    assert sorted(a for a, d in lists["X12"] if d < 1e-9) == ["P12", "P99"]
    assert lists["X03"] == [(donor, 1.0) for donor in SEARCHED[:K]]
    assert "X77" not in lists


@pytest.mark.integration
def test_the_refusals_name_what_a_sparse_configuration_cannot_run(
    pg: Session, isolated: None
) -> None:
    """Each by its own message, before the set exists, and before any search space is read."""
    scene = _Scene(pg)
    refusals = {
        "search_backend='faiss'": {"search_backend": "faiss"},
        "compute_v6_features=True": {"compute_v6_features": True},
        "embedding_transform='whiten'": {"embedding_transform": "whiten"},
        "aspect_separated_knn=True": {"aspect_separated_knn": True},
        "metric='l2'": {"metric": "l2"},
    }
    for message, options in refusals.items():
        with pytest.raises(ValueError) as refused:
            PredictGOTermsOperation().execute(pg, _payload(pg, scene, **options), emit=_quiet)
        said = str(refused.value)
        assert said.startswith(message), said
        assert "lexicon-theme-mass, whose vectors are stored sparse" in said, said
        assert "compute_embedding_space_statistics" not in said
        assert pg.query(PredictionSet).count() == 0


@pytest.mark.integration
def test_each_batch_counts_its_queries_without_mass_and_the_pool_is_read_once(
    pg: Session, isolated: None
) -> None:
    scene = _Scene(pg)
    events = _Events()
    every = _batches(pg, scene, exclude_self_neighbour=True)
    assert len(every) > 2
    _stored(pg, every, events)
    reviewed = [a for a in SEARCHED if a.startswith("P")]
    pg.execute(update(Protein).where(Protein.accession.in_(reviewed)).values(reviewed=True))
    pg.flush()
    again = _batches(pg, scene, exclude_self_neighbour=True, donor_policy={"reviewed_only": True})
    _stored(pg, again, events)

    pools = events.named(stored_path.POOL_EVENT)
    assert [pool["references"] for pool in pools] == [len(SEARCHED), len(reviewed)]
    entries = sum(len(MASSES[str(MEMBERS[a])][0]) for a in SEARCHED)
    assert pools[0]["entries"] == entries and pools[0]["dimensions"] == THEME_COUNT
    batches = events.named(stored_path.BATCH_EVENT)
    read = [batch["pool_read"] for batch in batches]
    assert read == [True] + [False] * (len(every) - 1) + [True] + [False] * (len(again) - 1)
    first_run = batches[: len(every)]
    assert sum(batch["queries"] for batch in first_run) == len(SEARCHED)
    without = sum(batch["queries_with_an_empty_vector"] for batch in first_run)
    assert without == len(WITHOUT_MASS)
    assert all(batch["reading_seconds"] >= 0 for batch in batches)


@pytest.mark.integration
def test_the_pool_holds_the_stored_values_bit_for_bit(pg: Session, isolated: None) -> None:
    scene = _Scene(pg)
    payload = _batches(pg, scene, exclude_self_neighbour=True)[0]
    ctx = _context(payload)
    from protea.core.operations.predict_go_terms._batch_op_reference import _request_for

    accessions, rows, fields = stored_path._pool(pg, _request_for(pg, ctx))
    assert accessions == SEARCHED and fields == {"dimensions": THEME_COUNT}
    assert rows.indices.dtype == rows.indptr.dtype == np.int32
    assert rows.data.dtype == np.float32 and rows.has_canonical_format
    for position, accession in enumerate(accessions):
        themes, shares = MASSES[str(MEMBERS[accession])]
        row = slice(rows.indptr[position], rows.indptr[position + 1])
        assert rows.indices[row].tolist() == themes
        assert rows.data[row].tobytes() == np.asarray(shares, np.float32).tobytes()


@pytest.mark.integration
def test_the_search_clock_starts_once_the_pool_and_the_queries_are_read(
    pg: Session, isolated: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = _Scene(pg)
    payload = _batches(pg, scene, exclude_self_neighbour=True)[0]
    read: list[float] = []
    read_queries = stored_path._batch_queries

    def timed(*args: Any) -> Any:
        found = read_queries(*args)
        read.append(time.perf_counter())
        return found

    monkeypatch.setattr(stored_path, "_batch_queries", timed)
    _ref_data, found, started = PredictGOTermsBatchOperation()._search(
        pg, _context(payload), _quiet
    )

    assert found is not None and read and started >= read[-1]


def _expected_neighbours(rule: str) -> dict[str, list[tuple[str, float]]]:
    """Every query's k nearest donors by a dense float64 cosine of the masses, after the exclusion."""
    vectors = {a: _dense_mass(str(MEMBERS[a])) for a in SEARCHED}
    expected: dict[str, list[tuple[str, float]]] = {}
    for query in SEARCHED:
        distances = []
        for position, donor in enumerate(SEARCHED):
            norms = np.linalg.norm(vectors[query]) * np.linalg.norm(vectors[donor])
            cosine = float(vectors[query] @ vectors[donor]) / norms if norms > 0 else 0.0
            excluded = donor == query if rule == "accession" else MEMBERS[donor] == MEMBERS[query]
            if not excluded:
                distances.append((1.0 - cosine, position, donor))
        expected[query] = [(donor, d) for d, _, donor in sorted(distances)[:K]]
    return expected


@pytest.mark.integration
def test_a_predict_run_records_the_exact_cosine_neighbours(pg: Session, isolated: None) -> None:
    scene = _Scene(pg)
    result = PredictGOTermsOperation().execute(
        pg, _payload(pg, scene, exclude_self_neighbour=True), emit=_quiet
    )
    prediction_set = pg.get(PredictionSet, uuid.UUID(result.result["prediction_set_id"]))
    assert prediction_set is not None
    assert "Searched by the exact cosine of the vectors it stores sparse." in str(
        prediction_set.description
    )
    assert words_path.RECEIPT_KEY not in prediction_set.meta
    assert result.result["queries"] == len(SEARCHED)

    for _queue, message in result.publish_operations:
        PredictGOTermsBatchOperation().execute(pg, message["payload"], emit=_quiet)

    recorded = {
        row.protein_accession: list(
            zip(row.neighbour_accessions, row.neighbour_distances, strict=True)
        )
        for row in pg.query(PredictionNeighbourhood).filter_by(prediction_set_id=prediction_set.id)
    }
    expected = _expected_neighbours("sequence")
    assert sorted(recorded) == sorted(expected)
    for query, neighbours in expected.items():
        assert [a for a, _ in recorded[query]] == [a for a, _ in neighbours], query
        assert np.allclose(
            [d for _, d in recorded[query]], [d for _, d in neighbours], rtol=0, atol=1e-12
        ), query


@pytest.mark.integration
def test_the_guard_reads_the_stored_configuration_and_annotate_never_picks_it(
    pg: Session, isolated: None
) -> None:
    scene = _Scene(pg)
    with pytest.raises(SparseVectorsRefused, match="a reader reads dense vectors"):
        refuse_sparse_configuration(pg, scene.config, "a reader")
    assert annotate._best_embedding_config(pg) is None
    dense = EmbeddingConfig(model_name="dense", model_backend="esm", layer_indices=[0])
    pg.add(dense)
    pg.flush()
    refuse_sparse_configuration(pg, dense.id, "a reader")
    assert annotate._best_embedding_config(pg).id == dense.id


@pytest.mark.integration
def test_the_counts_of_rows_count_a_sparse_configurations_rows(
    pg: Session, postgres_url: str, isolated: None
) -> None:
    """The listings, the maintenance preview and the cascade delete read rows, not vectors."""
    from protea.api.routers.embeddings import _compute_embedding_configs, get_embedding_config
    from protea.api.routers.maintenance import preview_unindexed_embeddings
    from protea.services._embeddings_admin_helpers import cascade_delete_embedding_config

    scene = _Scene(pg)
    pg.commit()
    factory = build_session_factory(postgres_url)
    listed = {c["id"]: c for c in _compute_embedding_configs(factory)}[str(scene.config)]
    assert listed["embedding_count"] == len(MASSES) and listed["vector_storage"] == "sparse"
    assert get_embedding_config(scene.config, factory=factory)["embedding_count"] == len(MASSES)
    assert preview_unindexed_embeddings(factory=factory)["total_embeddings"] == len(MASSES)

    config = pg.get(EmbeddingConfig, scene.config)
    assert cascade_delete_embedding_config(pg, config)["embeddings_deleted"] == len(MASSES)
    assert pg.query(SequenceEmbedding).count() == 0


def test_a_worker_whose_protea_method_predates_the_exact_searches_refuses_by_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "protea_method.fused_cosine", None)
    config = EmbeddingConfig(model_name="m", model_backend="lexicon-theme-mass")
    config.vector_storage = "sparse"
    with pytest.raises(RuntimeError) as refused:
        stored_path.stored_sparse_search(None, None, config)  # type: ignore[arg-type]
    said = str(refused.value)
    assert "a configuration stored sparse (lexicon-theme-mass)" in said
    assert f"protea-method {exact.PROTEA_METHOD_NEEDED} or later" in said
