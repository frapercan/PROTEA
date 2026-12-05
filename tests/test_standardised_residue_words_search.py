"""The standardised residue words in ``predict_go_terms``, held to the dense computation they replace.

Every run here is compared with protea-method's public ``pipeline.predict`` over the dense float64
standardised vectors of the same proteins (:func:`_dense`): the same neighbour lists and the same
rows, every integer and categorical field equal and every float within 1e-6, since the dense
cosine adds 1e-9 to each norm. The runs cover what the words path claims beyond its default: the
distance threshold, every self-exclusion rule, a donor policy, a query set holding a protein
outside the photo, a member's twin and a wordless sequence, alignments and taxonomy, statistics
tampered with after the set opened, and the pool counted once per process. The refusals are
checked by name before any search space is read, the batch's clock starts after the counting, and
the operation catalog imports with a protea-method that predates the exact searches.
"""

from __future__ import annotations

import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from protea_contracts import PredictGOTermsBatchPayload
from protea_method import pipeline
from sqlalchemy import create_engine, update
from sqlalchemy.orm import Session

from protea.core.feature_engineering import compute_alignment, compute_taxonomy
from protea.core.operations import compute_residue_word_statistics as statistics_operation
from protea.core.operations._predict_go_terms_adapter import _build_predict_config
from protea.core.operations.predict_go_terms import _residue_words as words_path
from protea.core.operations.predict_go_terms._batch_op import (
    PredictGOTermsBatchOperation,
    _BatchExecCtx,
)
from protea.core.operations.predict_go_terms._coordinator import PredictGOTermsOperation
from protea.core.operations.predict_go_terms._sequence_identity import (
    forget_photo_identities,
    load_sequence_identities,
)
from protea.core.residue_word_statistics import read_statistics, statistics_key, statistics_parquet
from protea.core.utils import contract_payload
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhotoMember
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.protein.protein import Protein
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.test_standardised_residue_words import (
    MEMBERS,
    K,
    _direct_statistics,
    _payload,
    _population,
    _quiet,
    _Scene,
    _scene,
    _standardised,
)

ROOT = Path(__file__).resolve().parent.parent
#: The members a search reads: those with a sequence, by accession in byte order, the pool's.
SEARCHED = sorted(a for a, s in MEMBERS.items() if s is not None)
#: The members with no population word: ``Q02`` holds no word of the twenty, ``Q03`` is too short.
WORDLESS = ("Q02", "Q03")
#: The taxon every member holds at the cut in the run with taxonomy.
TAXON = 9606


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


class _Events:
    """The events a run emits, by name."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, event: str, _message: Any, fields: Any, _level: str) -> None:
        self.seen.append((event, dict(fields or {})))

    def named(self, event: str) -> list[dict[str, Any]]:
        return [fields for name, fields in self.seen if name == event]


def _batches(pg: Session, scene: _Scene, **options: Any) -> list[dict[str, Any]]:
    """The coordinator's run: the payload of each batch it dispatches."""
    result = PredictGOTermsOperation().execute(pg, _payload(pg, scene, **options), emit=_quiet)
    return [message["payload"] for _queue, message in result.publish_operations]


def _context(payload: dict[str, Any]) -> _BatchExecCtx:
    p = PredictGOTermsBatchPayload.model_validate(contract_payload(payload))
    return _BatchExecCtx(
        p=p,
        parent_job_id=uuid.UUID(p.parent_job_id),
        prediction_set_id=uuid.UUID(p.prediction_set_id),
        embedding_config_id=uuid.UUID(p.embedding_config_id),
        annotation_set_id=uuid.UUID(p.annotation_set_id),
    )


Lists = dict[str, list[tuple[str, float]]]


def _words(pg: Session, payloads: list[dict[str, Any]], emit: Any = _quiet) -> tuple[list, Lists]:
    """The rows and the neighbour lists the words path finds, batch by batch."""
    op = PredictGOTermsBatchOperation()
    rows: list[dict[str, Any]] = []
    lists: Lists = {}
    for payload in payloads:
        found, _started = words_path.run_residue_words_path(op, pg, _context(payload), emit)
        if found is None:
            continue
        rows += found.prediction_dicts
        for record in found.neighbourhoods:
            pairs = zip(record["neighbour_accessions"], record["neighbour_distances"], strict=True)
            lists[record["protein_accession"]] = list(pairs)
    return rows, lists


def _pair_features(
    p: Any, lists: Lists, queries: dict[str, str]
) -> dict[tuple[str, str], dict[str, Any]]:
    """Each listed pair's alignment and taxonomy, computed from the fixture's own sequences."""
    features: dict[tuple[str, str], dict[str, Any]] = {}
    for query, hits in lists.items():
        for donor, _ in hits:
            pair: dict[str, Any] = {}
            if p.compute_alignments:
                pair.update(compute_alignment(queries[query], str(MEMBERS[donor])))
            if p.compute_taxonomy:
                pair.update(compute_taxonomy(TAXON, TAXON))
                pair.update(query_taxonomy_id=TAXON, ref_taxonomy_id=TAXON)
            features[(query, donor)] = pair
    return features


def _dense(
    pg: Session, payloads: list[dict[str, Any]], queries: dict[str, str], donors: list[str]
) -> tuple[list, Lists]:
    """protea-method's public ``predict`` over the dense float64 standardised vectors, batch by batch.

    Each batch's own configuration (``_build_predict_config``), with the vectors left for the
    method to normalise and the sequence identities of the queries and the donors. Run twice,
    as the dense path runs it: once for the lists, then with the annotations of the donors they
    hold, read as a batch reads them, their GO maps and the pairs' features.
    """
    table = _direct_statistics(_population())
    references = np.array([_standardised(str(MEMBERS[a]), table) for a in donors])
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
            "query_embeddings": np.array([_standardised(queries[a], table) for a in accessions]),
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
        predicted, again = pipeline.predict(
            **searched,
            annotations=annotations,
            go_id_map=go_id_map,
            go_aspect_map=go_aspect_map,
            pair_features=_pair_features(p, found, queries),
        )
        assert again.neighbors_by_aspect[""] == first
        rows += predicted
        lists.update(found)
    return rows, lists


def _same_lists(found: Lists, expected: Lists) -> None:
    assert sorted(found) == sorted(expected)
    for query, hits in expected.items():
        assert [a for a, _ in found[query]] == [a for a, _ in hits], query
        assert np.allclose([d for _, d in found[query]], [d for _, d in hits], rtol=0, atol=1e-6)


def _same_value(got: Any, want: Any) -> bool:
    """Equal: a float within 1e-6, a list element by element, anything else exactly."""
    if isinstance(want, float | np.floating):
        return bool(got == pytest.approx(want, rel=0, abs=1e-6, nan_ok=True))
    if isinstance(want, list | tuple):
        return (
            isinstance(got, list | tuple)
            and len(got) == len(want)
            and all(_same_value(g, w) for g, w in zip(got, want, strict=True))
        )
    return bool(got == want)


def _same_rows(found: list[dict[str, Any]], expected: list[dict[str, Any]]) -> None:
    """Every row equal: integers and categories exactly, distances and other floats within 1e-6."""

    def key(row: dict[str, Any]) -> tuple[str, int]:
        return row["protein_accession"], int(row["go_term_id"])

    assert len(found) == len(expected) > 0
    for got, want in zip(sorted(found, key=key), sorted(expected, key=key), strict=True):
        assert got.keys() == want.keys(), key(want)
        for field, value in want.items():
            assert _same_value(got[field], value), (key(want), field, got[field], value)


def _like_the_dense_predict(
    pg: Session,
    payloads: list[dict[str, Any]],
    queries: dict[str, str] | None = None,
    donors: list[str] | None = None,
) -> tuple[list, Lists]:
    """The words run's rows and lists, held equal to the dense predict's; returned for more checks."""
    queries = queries if queries is not None else {a: str(MEMBERS[a]) for a in SEARCHED}
    donors = donors if donors is not None else SEARCHED
    expected_rows, expected_lists = _dense(pg, payloads, queries, donors)
    rows, lists = _words(pg, payloads)
    _same_lists(lists, expected_lists)
    _same_rows(rows, expected_rows)
    return rows, lists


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
def test_the_rows_are_the_public_predicts_on_the_dense_vectors(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path, rule: dict[str, Any]
) -> None:
    scene = _scene(pg, tmp_path)
    _rows, lists = _like_the_dense_predict(pg, _batches(pg, scene, **rule))

    own = [query for query, hits in lists.items() if query in [a for a, _ in hits]]
    if rule.get("self_exclusion") == "none":
        assert set(own) == set(SEARCHED) - set(WORDLESS)
    else:
        assert own == []
    if rule.get("self_exclusion") == "accession_after_retrieval":
        kept = {query: len(hits) for query, hits in lists.items()}
        assert kept == {query: K if query in WORDLESS else K - 1 for query in SEARCHED}
    for query in WORDLESS:
        assert {d for _, d in lists[query]} == {1.0}


def test_the_distance_threshold_cuts_the_lists_as_the_dense_search_does(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    payloads = _batches(pg, scene, exclude_self_neighbour=True, distance_threshold=0.8)
    _rows, lists = _like_the_dense_predict(pg, payloads)

    assert all(d <= 0.8 for hits in lists.values() for _, d in hits)
    assert any(len(hits) < K for hits in lists.values())
    assert not set(WORDLESS) & set(lists)


def test_a_donor_policy_admits_the_donors_the_dense_pool_admits(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    reviewed = [a for a in SEARCHED if a.startswith("P") and a not in ("P01", "P99")]
    pg.execute(update(Protein).where(Protein.accession.in_(reviewed)).values(reviewed=True))
    pg.flush()
    payloads = _batches(
        pg, scene, exclude_self_neighbour=True, donor_policy={"reviewed_only": True}
    )
    _rows, lists = _like_the_dense_predict(pg, payloads, donors=reviewed)

    assert {a for hits in lists.values() for a, _ in hits} <= set(reviewed)


def test_a_query_set_is_searched_by_its_own_sequences(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    """A protein outside the photo, a twin of a member under another name, and a wordless one."""
    scene = _scene(pg, tmp_path)
    variant = "A" + str(MEMBERS["P31"])[1:]
    queries = {"X01": variant, "X12": str(MEMBERS["P12"]), "X03": "MKVL"}
    queried = QuerySet(name="words", description="Three queries of the words.")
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
    _rows, lists = _like_the_dense_predict(pg, payloads, queries=queries)

    assert [a for a, _ in lists["X01"]][0] == "P31"
    assert sorted(a for a, d in lists["X12"] if d < 1e-9) == ["P12", "P99"]
    assert lists["X03"] == [(donor, 1.0) for donor in SEARCHED[:K]]


def test_alignments_and_taxonomy_read_the_sequences_the_search_read(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    members = update(CutPhotoMember).where(CutPhotoMember.photo_id == scene.photo.id)
    pg.execute(members.values(taxon_id=TAXON))
    pg.flush()
    payloads = _batches(
        pg,
        scene,
        compute_alignments=True,
        compute_taxonomy=True,
        exclude_self_neighbour=True,
        self_exclusion="accession",
    )
    rows, _lists = _like_the_dense_predict(pg, payloads)

    for row in rows:
        query, donor = row["protein_accession"], row["ref_protein_accession"]
        lengths = (len(str(MEMBERS[query])), len(str(MEMBERS[donor])))
        assert (row["length_query"], row["length_ref"]) == lengths, (query, donor)
        taxonomy = (row["query_taxonomy_id"], row["ref_taxonomy_id"], row["taxonomic_relation"])
        assert taxonomy == (TAXON, TAXON, "same"), (query, donor)
    twins = [
        r for r in rows if {r["protein_accession"], r["ref_protein_accession"]} == {"P12", "P99"}
    ]
    assert {row["protein_accession"] for row in twins} == {"P12", "P99"}
    assert all((row["identity_nw"], row["identity_sw"]) == (1.0, 1.0) for row in twins)


def test_the_refusals_name_what_the_words_cannot_run(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    """Each by its own message, before the set exists, and before any search space is read."""
    scene = _scene(pg, tmp_path)
    refusals = {
        "search_backend='faiss'": {"search_backend": "faiss"},
        "compute_v6_features=True": {"compute_v6_features": True},
        "embedding_transform='whiten'": {"embedding_transform": "whiten"},
        "embedding_transform='center'": {"embedding_transform": "center"},
        "aspect_separated_knn=True": {"aspect_separated_knn": True},
        "metric='l2'": {"metric": "l2"},
    }
    for message, options in refusals.items():
        with pytest.raises(ValueError) as refused:
            PredictGOTermsOperation().execute(pg, _payload(pg, scene, **options), emit=_quiet)
        said = str(refused.value)
        assert said.startswith(message) and words_path.BACKEND in said, said
        assert "compute_embedding_space_statistics" not in said
        assert pg.query(PredictionSet).count() == 0


def test_a_batch_refuses_statistics_tampered_with_after_the_set_opened(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = _scene(pg, tmp_path)
    payloads = _batches(pg, scene, exclude_self_neighbour=True)
    assert pg.query(PredictionSet).count() == 1

    digest = scene.result["statistics_sha256"]
    statistics = read_statistics(isolated, digest)[0]
    table = pq.read_table(pa.BufferReader(statistics_parquet(statistics)))
    deviation = table.column("standard_deviation").to_numpy().copy()
    deviation[-1] *= 3
    tampered = pa.BufferOutputStream()
    pq.write_table(table.set_column(3, "standard_deviation", pa.array(deviation)), tampered)
    isolated.put(statistics_key(digest), tampered.getvalue().to_pybytes())
    monkeypatch.setattr(words_path, "_WORDS", {})

    with pytest.raises(ValueError, match="do not hash to their name"):
        PredictGOTermsBatchOperation().execute(pg, payloads[0], emit=_quiet)


def test_the_pool_is_counted_once_per_process_and_again_for_another_donor_policy(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    pg.execute(update(Protein).where(Protein.accession.like("P%")).values(reviewed=True))
    pg.flush()
    events = _Events()
    every = _batches(pg, scene, exclude_self_neighbour=True)
    assert len(every) > 2
    found = _words(pg, every, events)
    reviewed = _batches(
        pg, scene, exclude_self_neighbour=True, donor_policy={"reviewed_only": True}
    )
    _words(pg, reviewed, events)

    pools = events.named("predict_go_terms_batch.residue_words_pool")
    reviewed_donors = [a for a in SEARCHED if a.startswith("P")]
    assert [pool["references"] for pool in pools] == [len(SEARCHED), len(reviewed_donors)]
    counted = [
        batch["pool_counted"] for batch in events.named("predict_go_terms_batch.residue_words")
    ]
    assert counted == [True] + [False] * (len(every) - 1) + [True] + [False] * (len(reviewed) - 1)
    dense = _dense(pg, every, {a: str(MEMBERS[a]) for a in SEARCHED}, SEARCHED)
    _same_lists(found[1], dense[1])
    _same_rows(found[0], dense[0])


def test_each_batch_counts_its_queries_without_population_words(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path
) -> None:
    scene = _scene(pg, tmp_path)
    events = _Events()
    payloads = _batches(pg, scene, exclude_self_neighbour=True)
    _words(pg, payloads, events)

    batches = events.named("predict_go_terms_batch.residue_words")
    assert len(batches) == len(payloads)
    assert sum(batch["queries"] for batch in batches) == len(SEARCHED)
    assert sum(batch["queries_without_population_words"] for batch in batches) == len(WORDLESS)
    assert all(batch["counting_seconds"] >= 0 for batch in batches)


def test_the_search_clock_starts_once_the_pool_and_the_queries_are_counted(
    pg: Session, isolated: LocalFsArtifactStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = _scene(pg, tmp_path)
    payload = _batches(pg, scene, exclude_self_neighbour=True)[0]
    counted: list[float] = []
    count_queries = words_path._batch_queries

    def timed(*args: Any) -> Any:
        found = count_queries(*args)
        counted.append(time.perf_counter())
        return found

    monkeypatch.setattr(words_path, "_batch_queries", timed)
    _ref_data, found, started = PredictGOTermsBatchOperation()._search(
        pg, _context(payload), _quiet
    )

    assert found is not None and counted and started >= counted[-1]


def test_the_catalog_imports_with_a_protea_method_older_than_the_exact_searches() -> None:
    """A stale worker serves every other run; a words run is refused naming the revision."""
    stale = "\n".join(
        [
            "import protea_method.fused_cosine as fused",
            "import protea_method.pipeline as pipeline",
            "del fused.fused_unified_knn",
            "del pipeline.predict_from_neighbours",
            "import protea.core.operation_catalog",
            "from protea.core.operations.predict_go_terms import _residue_words as words",
            "try:",
            "    words.exact_search()",
            "except RuntimeError as refused:",
            "    print(refused)",
        ]
    )
    ran = subprocess.run(
        [sys.executable, "-c", stale], cwd=ROOT, capture_output=True, text=True, timeout=300
    )

    assert ran.returncode == 0, ran.stderr[-2000:]
    assert f"protea-method {words_path.PROTEA_METHOD_NEEDED} or later" in ran.stdout
