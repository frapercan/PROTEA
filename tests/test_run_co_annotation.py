"""Co-annotation from known terms on a window of LAFA's frame: rows, records, reuse and refusals.

Against Postgres (``--with-postgres``), on the small cut of
``tests/helpers/native_methods.py``, whose window here closes on a t1 of its own: another
ontology snapshot, where GO:0000005 also lies under GO:0000001, and rows on it, t0's and
:data:`T1_ROWS` (T1, T2 and T3 learn a term each and D1 comes to hold GO:0000005). Every
expected number is t0's: t1's rows, or states closed under t1's ontology, would move
those of the small cut's tests. Its t0 state, worked out by hand:

- the reviewed experimental members are T1, TW and D1, each closed upwards: T1 holds
  GO:0000001 (P) and GO:0000004 (C); TW holds GO:0000002 (P), and its NOT of GO:0000003
  denies it that term and GO:0000006; D1 holds GO:0000002 (P) and GO:0000006 (F), its TAS
  row on GO:0000011 naming GO:0000001 by its alternative id. The experimental
  population adds D2, which holds GO:0000005 (P);
- the window's targets are its truth's, T1, T2 and T3, and only T1 knows anything at
  t0: partial knowledge in P (leaf GO:0000001) and in C (leaf GO:0000004), limited
  knowledge in F (both leaves). T1 is a member of both populations, so it is left out of
  its own evidence in P and C, the aspects it holds terms of; it holds no F term and is
  not counted in F;
- over the reviewed experimental members without T1, GO:0000001's holders (TW and D1)
  both hold GO:0000002, whose prior is then 2/2, so it scores 1; in F, GO:0000001's one
  holder with an F term (D1) holds GO:0000003 and GO:0000006, each of prior 1/1, and
  GO:0000004 has no holder with an F term, so each scores 1; in C, T1 holds every term a
  member holds.

:func:`test_the_operation_reads_t0_alone` adds two rows to T1 at t0: a second known leaf,
GO:0000005, which t1's edge would put under GO:0000001, so that GO:0000001 would no longer
be a leaf, and a NOT whose descendant would otherwise score; t1's edges and a dropped
denial would move its number as well.
"""

from __future__ import annotations

import hashlib
import io
import typing
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core._own_graph_frame_data import load_end_ontology, load_end_rows
from protea.core.method_runtime.co_annotation import JOINS, read_counts
from protea.core.method_seal import method_identity
from protea.core.operations import run_co_annotation as op
from protea.core.operations import run_term_frequency
from protea.core.query_population import population_of
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.go_term_alias import GOTermAlias
from protea.infrastructure.orm.models.annotation.go_term_relationship import GOTermRelationship
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import ALIAS, ROWS, TERMS, World, make_world, whole_row

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
WINDOW = "4228a366-3dc4-4c30-b4a4-287482a59edf"
BP = "GO:0008150"

#: A row: (protein, term, code, qualifier, reference).
Row = tuple[str, str, str, str | None, str | None]
#: The edge t1's ontology adds to t0's, as (child, parent): GO:0000005 also lies under
#: GO:0000001.
T1_EDGE = ("GO:0000005", "GO:0000001")
#: The rows t1 holds beside t0's: T1, T2 and T3 each learn a term, D1 comes to hold
#: GO:0000005.
T1_ROWS: list[Row] = [
    ("T1", "GO:0000006", "IDA", None, "PMID:11"),
    ("T2", "GO:0000004", "IDA", None, "PMID:12"),
    ("T3", "GO:0000005", "IDA", None, "PMID:13"),
    ("D1", "GO:0000005", "IMP", None, "PMID:14"),
]
#: Two rows T1 holds at t0 in :func:`test_the_operation_reads_t0_alone`: GO:0000005, a
#: second known leaf in P, and a NOT of GO:0000003, which denies it GO:0000006 too.
T0_ROWS: list[Row] = [
    ("T1", "GO:0000005", "IDA", None, "PMID:6"),
    ("T1", "GO:0000003", "IDA", "NOT|enables", "PMID:6"),
]


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


def _annotations(set_id: uuid.UUID, ids: dict[str, int], rows: list[Row]) -> list[Any]:
    return [
        ProteinGOAnnotation(
            annotation_set_id=set_id,
            protein_accession=protein,
            go_term_id=ids[go_id],
            evidence_code=code,
            qualifier=qualifier,
            db_reference=reference,
        )
        for protein, go_id, code, qualifier, reference in rows
    ]


def _a_t1_of_its_own(session: Session, world: World) -> None:
    """Close the window on an ontology of its own, t0's and :data:`T1_EDGE`, with rows on it.

    The shared cut gives t0, t1 and the pivot one snapshot and leaves t1 without rows; here
    t1 holds t0's rows and :data:`T1_ROWS`, on its own terms.
    """
    graph = OntologySnapshot(
        obo_version=f"releases/photo-{world.photo.cut_release}-closing",
        obo_url="file:///dev/null",
    )
    session.add(graph)
    session.flush()
    terms = {
        go_id: GOTerm(go_id=go_id, aspect=aspect, ontology_snapshot_id=graph.id)
        for go_id, (aspect, _) in TERMS.items()
    }
    alias = GOTerm(go_id=ALIAS[0], aspect="P", ontology_snapshot_id=graph.id, is_obsolete=True)
    session.add_all([*terms.values(), alias])
    session.flush()
    edges = [(child, parent) for child, (_, parents) in TERMS.items() for parent in parents]
    session.add_all(
        GOTermRelationship(
            child_go_term_id=terms[child].id,
            parent_go_term_id=terms[parent].id,
            relation_type="is_a",
            ontology_snapshot_id=graph.id,
        )
        for child, parent in [*edges, T1_EDGE]
    )
    session.add(
        GOTermAlias(
            ontology_snapshot_id=graph.id,
            alias_go_id=ALIAS[0],
            primary_go_id=ALIAS[1],
            kind="alt_id",
        )
    )
    closing = session.get(AnnotationSet, world.window.new_annotation_set_id)
    closing.ontology_snapshot_id = graph.id
    ids = {**{go_id: term.id for go_id, term in terms.items()}, ALIAS[0]: alias.id}
    session.add_all(_annotations(closing.id, ids, [*ROWS, *T1_ROWS]))
    world.window.new_native_snapshot_id = graph.id
    session.commit()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    built = make_world(pg, tmp_path)
    _a_t1_of_its_own(pg, built)
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(op, "artifact_store", lambda: built.store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _run(
    pg: Session,
    world: World,
    reading: tuple[str, float] = ("noisy_or", 0.0),
    population: str = "reviewed_experimental",
    seen: list[tuple[Any, ...]] | None = None,
) -> dict[str, Any]:
    join, shrinkage = reading
    payload = {
        "evaluation_set_id": str(world.window.id),
        "population": population,
        "join": join,
        "shrinkage": shrinkage,
        "_job_id": str(make_job(pg, "run_co_annotation")),
    }
    record = seen.append if seen is not None else lambda entry: None

    def emit(*entry: Any, **_: Any) -> None:
        record(entry)

    result = op.RunCoAnnotationOperation().execute(pg, payload, emit=emit).result
    pg.commit()
    return result


def _scores(pg: Session, set_id: str, world: World) -> dict[str, dict[str, float]]:
    go_id_of = {i: g for g, i in world.term_ids.items()}
    rows = pg.execute(
        select(PredictionScore).where(PredictionScore.prediction_set_id == uuid.UUID(set_id))
    ).scalars()
    return {
        r.protein_accession: {go_id_of[t]: s for t, s in zip(r.go_term_ids, r.scores, strict=True)}
        for r in rows
    }


def _payload(**fields: Any) -> op.RunCoAnnotationPayload:
    base = {"evaluation_set_id": WINDOW, "population": "experimental", "join": "noisy_or"}
    return op.RunCoAnnotationPayload.model_validate({**base, **fields})


def test_the_method_code_spells_the_join_the_shrinkage_and_the_population() -> None:
    def code(shrinkage: Any, **fields: Any) -> str:
        return op.method_code(_payload(shrinkage=shrinkage, **fields))

    assert code(0) == "co-annotation-noisy-or-shrinkage-0-experimental"
    assert code(-0.0) == code(0.0) == code(0)
    assert code(10, join="max") == "co-annotation-max-shrinkage-10-experimental"
    assert code(2.5, population="reviewed_experimental") == (
        "co-annotation-noisy-or-shrinkage-2p5-reviewed-experimental"
    )
    # Positional decimals with p for the point: no exponent, so no hyphen inside the code.
    assert code(0.00001) == "co-annotation-noisy-or-shrinkage-0p00001-experimental"
    assert code(1e-7) == "co-annotation-noisy-or-shrinkage-0p0000001-experimental"
    widest = code(123456789.0, population="reviewed_experimental")
    assert widest == "co-annotation-noisy-or-shrinkage-123456789-reviewed-experimental"
    assert len(widest) == 64
    assert code(0.1) != code(0.10001)
    # More than nine characters, or not a finite number at or above 0.
    for refused in (0.12345678, 1234567890.0, 1e-8, -1.0, float("inf"), float("nan"), True, "1"):
        with pytest.raises(ValidationError, match="shrinkage"):
            _payload(shrinkage=refused)
    with pytest.raises(ValidationError, match="join"):
        _payload(shrinkage=1.0, join="mean")


def test_the_payload_reads_the_joins_the_apply_knows() -> None:
    assert typing.get_args(op.Join) == JOINS
    assert tuple(op.JOINS_IN_WORDS) == JOINS


@pytest.mark.integration
def test_the_counts_alone_on_the_small_cut(
    pg: Session, world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A clean revision that names its code, so the reuse below does not depend on the
    # checkout running it.
    monkeypatch.setattr(method_write, "code_revision", lambda: "a" * 40)
    seen: list[tuple[Any, ...]] = []
    result = _run(pg, world, seen=seen)
    scores = _scores(pg, result["prediction_set_id"], world)
    assert scores.keys() == {"T1"}
    assert scores["T1"] == pytest.approx({"GO:0000002": 1.0, "GO:0000003": 1.0, "GO:0000006": 1.0})
    pset = pg.get(PredictionSet, uuid.UUID(result["prediction_set_id"]))
    assert pset.method.short_name == "co-annotation-noisy-or-shrinkage-0-reviewed-experimental-211"
    assert pset.limit_per_entry == 3 and pset.query_set_id is None
    assert pset.meta["query_population"] == population_of(["T1", "T2", "T3"])
    # A target without knowledge reads no known term, so the set declares it covers the
    # two other knowledge categories (protea.core.declared_coverage).
    assert pset.meta["covered_knowledge_categories"] == ["limited_knowledge", "partial_knowledge"]
    categories = {
        "P": {"NK": 2, "PK": 1},
        "F": {"LK": 1, "NK": 2},
        "C": {"NK": 2, "PK": 1},
    }
    assert pset.meta["written_counts"] == {
        "targets": 3,
        "categories": categories,
        "targets_with_rows": 1,
        "rows": 3,
        "most_rows_per_target": 3,
        "terms_written": 3,
        "proteins_with_a_term": 3,
        "terms_counted": 8,
        "denominators": {"P": 3, "F": 1, "C": 1},
        # Every leaf read is recorded: GO:0000004 is read in F (no member holds it and an F
        # term) and in C (no other member holds it), where it has no pair.
        "leaves_read": {"P": 1, "F": 2, "C": 1},
        "leaves_with_pairs": {"P": 1, "F": 1, "C": 0},
        "pairs": {"P": 1, "F": 2, "C": 0},
    }
    inputs = [fields for name, _, fields, _ in seen if name == "run_co_annotation.inputs"]
    assert inputs[0]["categories"] == categories and inputs[0]["targets"] == 3
    # The counts are the evidence, named by their sha256 in the store, and read back whole.
    evidence = pset.meta["evidence_artifact"]
    blob = world.store.get(evidence["uri"])
    assert hashlib.sha256(blob).hexdigest() == evidence["sha256"]
    table = pq.read_table(io.BytesIO(blob))
    # Eight terms, four leaves read (one in P, two in F, one in C) and three pairs.
    assert evidence["rows"] == table.num_rows == 15
    assert table.schema.metadata[b"population"] == b"reviewed_experimental"
    counts = read_counts(table)
    assert counts.denominators == {"P": 3, "F": 1, "C": 1}
    assert counts.pairs["F"].leaves == ("GO:0000001", "GO:0000004")
    assert counts.pairs["F"].in_aspect.tolist() == [1, 0]
    method_identity(whole_row(pg, pset.id))
    # The same method over the same window again hands back the set the running code wrote.
    assert _run(pg, world) == {
        "prediction_set_id": result["prediction_set_id"],
        "same_revision": method_write.running_revisions(),
        "skipped": True,
    }


@pytest.mark.integration
def test_the_shrinkage_and_the_join_over_the_experimental_population(
    pg: Session, world: World
) -> None:
    noisy = _run(pg, world, ("noisy_or", 1.0), "experimental")
    # P, T1 left out: three members, GO:0000002's prior 2/3 and GO:0000005's 1/3; from
    # GO:0000001 (n = 2, both holding GO:0000002, neither GO:0000005) they get
    # (2 + 2/3) / 3 = 8/9 and (0 + 1/3) / 3 = 1/9, under its prior, which the leak keeps.
    # F: one member, D1, holds GO:0000003 and GO:0000006, each of prior 1.
    assert _scores(pg, noisy["prediction_set_id"], world)["T1"] == pytest.approx(
        {"GO:0000002": 8 / 9, "GO:0000005": 1 / 3, "GO:0000003": 1.0, "GO:0000006": 1.0}
    )
    best = _run(pg, world, ("max", 1.0), "experimental")
    assert _scores(pg, best["prediction_set_id"], world)["T1"] == pytest.approx(
        {"GO:0000002": 8 / 9, "GO:0000005": 1 / 9, "GO:0000003": 1.0, "GO:0000006": 1.0}
    )
    assert best["method"] == "co-annotation-max-shrinkage-1-experimental-211"


@pytest.mark.integration
def test_the_operation_reads_t0_alone(pg: Session, world: World) -> None:
    window = world.window
    # t1 is another ontology, with an edge t0 lacks, and holds rows t0 does not.
    t0 = load_end_ontology(pg, window.old_native_snapshot_id)
    t1 = load_end_ontology(pg, window.new_native_snapshot_id)
    assert t0.parents["GO:0000005"] == {BP}
    assert t1.parents["GO:0000005"] == {BP, "GO:0000001"}
    at_t1, _ = load_end_rows(pg, window.new_annotation_set_id, True)
    assert "GO:0000005" in at_t1["D1"] and "GO:0000006" in at_t1["T1"]
    pg.add_all(_annotations(world.photo.annotation_set_id, world.term_ids, T0_ROWS))
    pg.commit()
    result = _run(pg, world, ("noisy_or", 1.0), "experimental")
    # At t0 T1 holds GO:0000001 and GO:0000005 in P, two leaves (t1's edge would leave
    # GO:0000005 alone), and is denied GO:0000003 and GO:0000006 (F). Over the experimental
    # members without T1 (TW, D1, D2), GO:0000002's prior is 2/3: from GO:0000001 (n = 2,
    # both holding it) it gets (2 + 2/3) / 3 = 8/9, so q = (8/9 - 2/3) / (1/3) = 2/3, and
    # from GO:0000005 (n = 1, D2) (0 + 2/3) / 2 = 1/3, under the prior, so q = 0: the
    # score is 1 - (1/3)(1/3) = 8/9. From GO:0000005 alone it would be the prior, 2/3;
    # without the denials F would score 1 twice; with t1's rows T2 and T3 would know
    # something.
    scores = _scores(pg, result["prediction_set_id"], world)
    assert scores.keys() == {"T1"}
    assert scores["T1"] == pytest.approx({"GO:0000002": 8 / 9})
    pset = pg.get(PredictionSet, uuid.UUID(result["prediction_set_id"]))
    written = pset.meta["written_counts"]
    assert written["leaves_read"] == {"P": 2, "F": 3, "C": 1}
    assert written["terms_counted"] == 9


@pytest.mark.integration
def test_a_term_the_pivot_lacks_is_refused_before_a_set_is_written(
    pg: Session, world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = {g: i for g, i in world.term_ids.items() if g != "GO:0000002"}
    monkeypatch.setattr(run_term_frequency, "term_ids", lambda session, snapshot: ids)
    with pytest.raises(op.CoAnnotationRefused, match="not terms of the window's pivot"):
        _run(pg, world)
    pg.rollback()
    assert pg.execute(select(func.count()).select_from(PredictionSet)).scalar_one() == 0


@pytest.mark.integration
def test_a_window_of_another_frame_is_refused(pg: Session, world: World) -> None:
    world.window.truth_profile = "projected"
    pg.commit()
    with pytest.raises(op.CoAnnotationRefused, match="LAFA's frame"):
        _run(pg, world)
