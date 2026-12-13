"""The count map's operation writes a method, its weights, its scores and its reading's inputs.

The heavy reads (the state at the cut, the members' sequences, the bank's units)
are replaced by a small cut; everything the operation writes goes to Postgres:
the ``count_map`` weights and the reading-inputs file in a local store, the
``method`` row derived from its spec, one prediction set of compact scores
(``prediction_score``, one row per target) and no explanation row.
A second run over the same window hands back the set the running code wrote; under other
code it writes again, on the map's weights row reused. A set read on a window's declared
sample names that query set and no digest, the window's truth never read, and the
method seal reads it whole.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._cut_state import CutState
from protea.core.method_seal import method_identity
from protea.core.method_write import DeclaredTargets
from protea.core.operations import run_count_map as op
from protea.core.query_population import population_of
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.method.prediction_explanation import PredictionExplanation
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence
from protea.infrastructure.storage import LocalFsArtifactStore
from tests.helpers.cut_photos import make_job
from tests.helpers.windows import make_window

#: A prediction set as ``SELECT *`` returns it, which is what the method seal reads.
_WHOLE_ROW = text("SELECT * FROM prediction_set WHERE id = :p")
#: A compact set's rows: protein, GO id and score.
_SCORES = text(
    "SELECT s.protein_accession, t.go_id, u.score FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id WHERE s.prediction_set_id = :p"
)


def as_legacy_wide_set(session: Session, set_id: uuid.UUID | str) -> None:
    """Move a compact set's rows to the wide form a count map wrote before (``go_prediction``).

    The rows a set written before compact count maps holds, with the same scores: what
    the readers that accept both forms are tested on.
    """
    session.execute(
        text(
            "INSERT INTO go_prediction (prediction_set_id, protein_accession, go_term_id, "
            "ref_protein_accession, method_score) "
            "SELECT s.prediction_set_id, s.protein_accession, u.go_term_id, ps.meta->>'method', "
            "u.score FROM prediction_score s "
            "JOIN prediction_set ps ON ps.id = s.prediction_set_id "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "WHERE s.prediction_set_id = :p"
        ),
        {"p": str(set_id)},
    )
    session.execute(
        text("DELETE FROM prediction_score WHERE prediction_set_id = :p"), {"p": str(set_id)}
    )


TERMS = {
    "GO:0000001": "P",
    "GO:0000002": "P",
    "GO:0000003": "F",
    "GO:0008150": "P",
    "GO:0003674": "F",
}


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)


def _scenario(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    eset = pg.get(EvaluationSet, make_window(pg, snapshot_version="count-map"))
    for go_id, aspect in TERMS.items():
        pg.add(GOTerm(go_id=go_id, aspect=aspect, ontology_snapshot_id=eset.pivot_snapshot_id))
    lexicon = ModelWeights(
        kind="lexicon",
        name="lexico-test",
        format="pt",
        uri="memory://lexico",
        sha256="a" * 64,
        size_bytes=1,
        meta={},
    )
    pg.add(lexicon)
    pg.commit()
    photo = SimpleNamespace(
        id=uuid.uuid4(),
        cut_release=211,
        ontology_snapshot_id=eset.pivot_snapshot_id,
        annotation_set_id=eset.old_annotation_set_id,
        manifest_sha256="b" * 64,
    )
    bank = SimpleNamespace(
        id=uuid.uuid4(), manifest_sha256="c" * 64, short_name="lexicon-test", shards=[]
    )
    monkeypatch.setattr(op, "resolve", lambda session, p: op.Sources(eset, photo, bank, lexicon))
    state = CutState(
        positives={
            "D1": {"P": {"GO:0000001", "GO:0008150"}, "F": {"GO:0000003", "GO:0003674"}},
            "D2": {"P": {"GO:0000001", "GO:0000002", "GO:0008150"}},
            "D3": {"P": {"GO:0000002", "GO:0008150"}},
        },
        negatives={"T2": {"GO:0000002"}},
        aspect=TERMS,
    )
    gathered = op.Gathered(
        state=state,
        donors=["D1", "D2", "D3"],
        targets=["D1", "T1", "T2", "T3"],
        md5_of={"D1": "m1", "D2": "m2", "D3": "m3", "T1": "m1", "T2": "m4"},
        units=(
            {"m1": np.array([0, 1]), "m2": np.array([0]), "m3": np.array([1]), "m4": np.array([1])},
            2,
        ),
        without_sequence=1,
    )
    monkeypatch.setattr(op, "gather", lambda session, store, src: gathered)
    store = LocalFsArtifactStore(tmp_path / "store")
    monkeypatch.setattr(op, "get_artifact_store", lambda settings: store)
    return str(eset.id)


def _run(pg: Session, eset_id: str, seen: list | None = None) -> dict:
    """The count map run on the window; the events it emits go to ``seen`` when given."""
    payload = {"evaluation_set_id": eset_id, "lexicon_bank_id": str(uuid.uuid4()), "top": 5}
    events = seen if seen is not None else []
    result = op.RunCountMapOperation().execute(pg, payload, emit=lambda *e: events.append(e))
    pg.commit()
    return result.result


@pytest.mark.integration
def test_a_run_writes_its_method_weights_predictions_and_witnesses(
    pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Whatever this environment installed its siblings from, the set records them.
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    eset_id = _scenario(pg, tmp_path, monkeypatch)
    result = _run(pg, eset_id)
    method = pg.get(Method, uuid.UUID(result["method_id"]))
    assert method.short_name == "count-map-themes-lexico-test-211" and method.explains
    assert {p.role for p in method.pins} == {"lexicon", "lexicon-bank", "count-map"}
    weights = pg.execute(select(ModelWeights).where(ModelWeights.kind == "count_map")).scalar_one()
    assert weights.trained_on_annotation_set_id is not None
    assert next(p for p in method.pins if p.role == "count-map").sha256 == weights.sha256
    pset = pg.get(PredictionSet, uuid.UUID(result["prediction_set_id"]))
    assert pset.method_id == method.id and pset.embedding_config_id is None
    assert (
        pset.meta["evaluation_set_id"] == eset_id and pset.meta["targets_without_a_sequence"] == 1
    )
    # Every target was asked about, the one without a sequence included.
    assert pset.meta["query_population"] == population_of(["D1", "T1", "T2", "T3"])
    # And the seal can read it whole: nothing unclassified, nothing unrecorded.
    method_identity(dict(pg.execute(_WHOLE_ROW, {"p": pset.id}).mappings().one()))
    rows = pg.execute(_SCORES, {"p": pset.id}).all()
    assert len(rows) == result["rows"] > 0
    # Compact rows only: no wide row and no explanation row; the reading's inputs instead.
    assert pg.execute(text("SELECT count(*) FROM go_prediction")).scalar_one() == 0
    why = pg.execute(select(func.count()).select_from(PredictionExplanation)).scalar_one()
    assert why == 0
    evidence = pset.meta["evidence_artifact"]
    assert result["evidence_artifact"] == evidence and evidence["rows"] == 4 * len(
        pset.meta["aspects"]
    )
    # T2 is denied GO:0000002 at the cut, and no root is ever predicted
    assert ("T2", "GO:0000002") not in {(a, g) for a, g, _ in rows}
    assert not {g for _, g, _ in rows} & {"GO:0008150", "GO:0003674"}


@pytest.mark.integration
def test_the_same_method_over_the_same_window_is_a_no_op(
    pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A clean revision that names its code: one that names none (a dirty tree, unknown) is
    # handed nothing back, so the reuse below would depend on the checkout running it.
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    eset_id = _scenario(pg, tmp_path, monkeypatch)
    first = _run(pg, eset_id)
    again = _run(pg, eset_id)
    assert again == {
        "prediction_set_id": first["prediction_set_id"],
        "same_revision": method_write.running_revisions(),
        "skipped": True,
    }
    assert pg.execute(select(func.count(PredictionSet.id))).scalar_one() == 1
    assert (
        pg.execute(
            select(func.count(ModelWeights.id)).where(ModelWeights.kind == "count_map")
        ).scalar_one()
        == 1
    )


@pytest.mark.integration
def test_under_other_code_the_same_method_writes_again_on_the_map_registered(
    pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    eset_id = _scenario(pg, tmp_path, monkeypatch)
    libraries = {"protea-x": "c" * 40}
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: dict(libraries))
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    first = _run(pg, eset_id)
    monkeypatch.setattr(method_write, "code_revision", lambda: "b" * 40)
    again = _run(pg, eset_id)
    # The map fitted again holds the same bytes: the weights row registered for them and
    # the method pinning it are reused, and the set is written again by the running code.
    assert again["method_id"] == first["method_id"]
    assert again["prediction_set_id"] != first["prediction_set_id"]
    assert again["sets_not_reused"] == [
        {
            "prediction_set_id": first["prediction_set_id"],
            "differs_in": ["code_revision"],
            "code_revision": "a" * 40,
        }
    ]
    pset = pg.get(PredictionSet, uuid.UUID(again["prediction_set_id"]))
    assert pset.meta["code_revision"] == pset.producer_git_sha == "b" * 40
    earlier = pg.get(PredictionSet, uuid.UUID(first["prediction_set_id"]))
    assert pset.meta.keys() == earlier.meta.keys()
    method_identity(dict(pg.execute(_WHOLE_ROW, {"p": pset.id}).mappings().one()))
    assert (
        pg.execute(
            select(func.count(ModelWeights.id)).where(ModelWeights.kind == "count_map")
        ).scalar_one()
        == 1
    )
    seen: list = []
    same = {
        "prediction_set_id": again["prediction_set_id"],
        "same_revision": {"code_revision": "b" * 40, "dependency_revisions": libraries},
    }
    assert _run(pg, eset_id, seen) == {**same, "skipped": True}
    assert seen[-1] == ("run_count_map.already_read", None, same, "info")


def _query_set(session: Session, kind: str, window: uuid.UUID, accessions: list[str]) -> uuid.UUID:
    """A declared set of ``kind`` derived from ``window``, its entries and its sha256."""
    digest = population_of(accessions)["sha256"]
    row = QuerySet(
        name=f"{kind}-{digest[:8]}",
        description=f"{kind} of {window}",
        source_kind=kind,
        evaluation_set_id=window,
        artifact_uri=f"memory://{kind}/{digest}",
        content_sha256=digest,
        job_id=make_job(session, kind),
    )
    session.add(row)
    session.flush()
    for accession in accessions:
        sequence = Sequence(sequence=f"M{accession}", sequence_hash=uuid.uuid4().hex)
        session.add(sequence)
        session.flush()
        session.add(
            QuerySetEntry(query_set_id=row.id, sequence_id=sequence.id, accession=accession)
        )
    session.flush()
    return row.id


@pytest.mark.integration
def test_the_count_maps_set_names_a_declared_sample_and_the_seal_reads_it(
    pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    eset_id = _scenario(pg, tmp_path, monkeypatch)
    sample = _query_set(pg, "window_sample", uuid.UUID(eset_id), ["D1", "T1", "T2", "T3"])
    pg.commit()

    def no_truth(session: Session, eset: EvaluationSet) -> None:
        raise AssertionError("a window that declares its targets never reads its truth")

    monkeypatch.setattr(method_write, "load_evaluation_data_for_set", no_truth)
    real = op.gather

    def gathered(session: Session, store: object, src: op.Sources) -> op.Gathered:
        data = real(session, store, src)  # the scenario's cut
        return op.Gathered(
            data.state,
            data.donors,
            data.targets,
            data.md5_of,
            data.units,
            data.without_sequence,
            DeclaredTargets(sample, "window_sample", tuple(data.targets)),
        )

    monkeypatch.setattr(op, "gather", gathered)
    payload = {
        "evaluation_set_id": eset_id,
        "lexicon_bank_id": str(uuid.uuid4()),
        "top": None,
        "exclusion": "accession",
    }
    result = op.RunCountMapOperation().execute(pg, payload, emit=lambda *a, **k: None).result
    pg.commit()
    pset = pg.get(PredictionSet, uuid.UUID(result["prediction_set_id"]))
    assert pset.query_set_id == sample and "query_population" not in pset.meta
    assert result["method"] == "count-map-themes-lexico-test-accession-grid-211"
    per_target = pg.execute(
        text(
            "SELECT max(cardinality(go_term_ids)) FROM prediction_score "
            "WHERE prediction_set_id = :p"
        ),
        {"p": pset.id},
    ).scalar_one()
    assert pset.limit_per_entry == per_target
    assert all("rows_past_rank_100" in record for record in pset.meta["aspects"].values())
    method_identity(dict(pg.execute(_WHOLE_ROW, {"p": pset.id}).mappings().one()))


def test_the_map_over_an_own_graph_window_is_another_method_with_a_code_of_its_own() -> None:
    """A window of the own-graph frame states t0 its own way: a variant at the same cut.

    The reconciled map keeps its code and its recipe, so its method keeps its id;
    the own-graph one gets ``-own`` in its code (``-lafa`` until 2026-11-30), which
    names its method and its weights alike (the store keeps short names unique).
    """
    photo = SimpleNamespace(
        id=uuid.uuid4(),
        cut_release=211,
        ontology_snapshot_id=uuid.uuid4(),
        manifest_sha256="b" * 64,
    )
    bank = SimpleNamespace(id=uuid.uuid4(), manifest_sha256="c" * 64)
    lexicon = SimpleNamespace(id=uuid.uuid4(), name="lexico-test", sha256="a" * 64)
    weights = SimpleNamespace(id=uuid.uuid4(), sha256="d" * 64)
    p = op.RunCountMapPayload(
        evaluation_set_id=str(uuid.uuid4()), lexicon_bank_id=str(uuid.uuid4()), top=5
    )

    def sources(profile: str) -> op.Sources:
        return op.Sources(SimpleNamespace(truth_profile=profile), photo, bank, lexicon)  # type: ignore[arg-type]

    reconciled = op.method_spec(sources("as_closed"), weights, p)  # type: ignore[arg-type]
    own_graph = op.method_spec(sources("own_graph"), weights, p)  # type: ignore[arg-type]
    assert op.map_code(sources("as_closed"), p) == "count-map-themes-lexico-test"
    assert op.map_code(sources("own_graph"), p) == "count-map-themes-lexico-test-own-graph"
    assert reconciled.recipe["state"] == "the window's rules at t0, with t0's NOT terms only"
    assert own_graph.recipe["state"] == op.OWN_GRAPH_STATE
    assert own_graph.method_id != reconciled.method_id
