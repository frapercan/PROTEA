"""The wide export refuses a compact set and names the three-column export that serves it.

``GET /embeddings/prediction-sets/{set_id}/predictions.tsv`` writes neighbour-transfer
rows (``go_prediction``). A set stored in the compact form keeps its rows in
``prediction_score`` and holds none in ``go_prediction``, and the export answered it
with the header line alone: a silently empty file. It now answers 409, naming the
set's form and the three-column route, and that route serves the set. A wide set's
file is the one it was, a set with no rows in either form still answers its header
alone, and the set's detail names its form (``stored_form``), so the web links the
file that exists.
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, insert, text
from sqlalchemy.orm import Session, sessionmaker

from protea.api.routers.embeddings import THREE_COLUMN_ROUTE, router
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.services.embeddings_service import PREDICTIONS_TSV_COLUMNS
from tests.helpers.prediction_sets import make_parents, make_prediction_set

#: One protein's candidates, nearest neighbour first: term id, GO id, distance.
CANDIDATES = ((3, "GO:0000003", 0.1), (7, "GO:0000007", 0.2), (9, "GO:0000009", 0.3))
#: The compact rows: a native method's scores, and a scoring of the candidates.
NATIVE_SCORES = {"go_term_ids": [3, 9], "scores": [0.8, 0.2]}
SCORED = {"go_term_ids": [3, 7], "scores": [0.6, 0.4]}
HEADER = "\t".join(PREDICTIONS_TSV_COLUMNS) + "\n"


@pytest.fixture()
def sets(postgres_url: str):
    """A wide set, a compact native set, a scored set of the wide one and an empty set."""
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine, future=True) as session:
        parents = make_parents(session)
        wide = make_prediction_set(session, parents, {})
        native = make_prediction_set(session, parents, {"algorithm": "native_method"})
        scored = make_prediction_set(session, parents, {"scored_from": str(wide)})
        empty = make_prediction_set(session, parents, {})
        session.execute(text("SET session_replication_role = 'replica'"))
        for term_id, go_id, distance in CANDIDATES:
            session.execute(
                text(
                    "INSERT INTO go_term (id, go_id, name, aspect, is_obsolete, "
                    "ontology_snapshot_id) VALUES (:i, :g, :g, 'F', false, :s)"
                ),
                {"i": term_id, "g": go_id, "s": parents["snapshot"]},
            )
            session.execute(
                text(
                    "INSERT INTO go_prediction (prediction_set_id, protein_accession, go_term_id, "
                    "ref_protein_accession, distance) VALUES (:p, 'P1', :t, 'R1', :d)"
                ),
                {"p": wide, "t": term_id, "d": distance},
            )
        session.execute(
            insert(PredictionScore.__table__),
            [
                {"prediction_set_id": native, "protein_accession": "P1", **NATIVE_SCORES},
                {"prediction_set_id": scored, "protein_accession": "P1", **SCORED},
            ],
        )
        session.commit()
    app = FastAPI()
    app.state.session_factory = sessionmaker(engine, future=True)
    app.include_router(router, prefix="/v1")
    yield TestClient(app), {"wide": wide, "native": native, "scored": scored, "empty": empty}
    Base.metadata.drop_all(engine)
    engine.dispose()


def _wide_line(go_id: str, distance: float) -> str:
    """One candidate's line of the wide file: the columns it carries, the rest empty."""
    row = dict.fromkeys(PREDICTIONS_TSV_COLUMNS, "")
    row.update(
        protein_accession="P1",
        go_id=go_id,
        go_name=go_id,
        go_aspect="F",
        distance=str(distance),
        ref_protein_accession="R1",
    )
    return "\t".join(row[column] for column in PREDICTIONS_TSV_COLUMNS) + "\n"


def _stored_form(client: TestClient, set_id: Any) -> Any:
    """What the set's detail says its rows are stored in."""
    answer = client.get(f"/v1/embeddings/prediction-sets/{set_id}")
    assert answer.status_code == 200, answer.text
    return answer.json()["stored_form"]


@pytest.mark.integration
class TestTheWideExport:
    @pytest.mark.parametrize("kind", ["native", "scored"])
    def test_a_compact_set_is_refused_and_pointed_at_its_three_columns(self, sets, kind) -> None:
        client, ids = sets
        set_id = ids[kind]
        answer = client.get(f"/v1/embeddings/prediction-sets/{set_id}/predictions.tsv")
        assert answer.status_code == 409, answer.text
        detail = answer.json()["detail"]
        assert f"prediction set {set_id} is stored in the compact form" in detail
        route = "/v1/embeddings" + THREE_COLUMN_ROUTE.replace("{set_id}", str(set_id))
        assert detail.endswith(f"GET {route}")

        # The route the refusal names serves the set: its stored scores, by term.
        served = client.get(route)
        assert served.status_code == 200, served.text
        stored = NATIVE_SCORES if kind == "native" else SCORED
        terms = {term_id: go_id for term_id, go_id, _ in CANDIDATES}
        assert served.text == "".join(
            f"P1\t{terms[t]}\t{s:.4f}\n"
            for t, s in sorted(zip(stored["go_term_ids"], stored["scores"], strict=True))
        )
        assert _stored_form(client, set_id) == "compact"

    def test_a_wide_set_streams_the_rows_it_streamed_before(self, sets) -> None:
        client, ids = sets
        answer = client.get(f"/v1/embeddings/prediction-sets/{ids['wide']}/predictions.tsv")
        assert answer.status_code == 200, answer.text
        assert answer.text == HEADER + "".join(_wide_line(g, d) for _, g, d in CANDIDATES)
        assert _stored_form(client, ids["wide"]) == "wide"

    def test_a_set_without_rows_answers_its_header_alone_as_before(self, sets) -> None:
        client, ids = sets
        answer = client.get(f"/v1/embeddings/prediction-sets/{ids['empty']}/predictions.tsv")
        assert answer.status_code == 200, answer.text
        assert answer.text == HEADER
        assert _stored_form(client, ids["empty"]) is None
