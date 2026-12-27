"""The explanation route: every set's rows, from either form, each with its explanation.

``GET /embeddings/prediction-sets/{set_id}/proteins/{accession}`` reads a protein's rows
from the wide form (``go_prediction``) or the compact one (``prediction_score``) and asks
the registry (:mod:`protea.core.explainers`) to explain the best ``top`` of them. One
fixture set per registered kind (a count map, a stratum mixture), a wide set written
before with its stored explanations, and compact native sets no explainer is registered
for (a regime calibration's, a term frequency's) pin:

* the scores the route serves are the stored ones, bit for bit;
* a computed explanation is the payload the writer computed, and reproduces the score;
* ``top`` and ``go_id`` limit the rows explained;
* a missing input answers ``not available`` with the stored scores;
* a kind without an explainer answers scores only.

``GET /model-weights/{id}/document`` streams the stored document's exact bytes in
chunks, with its sha256 in a header.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.api.routers import embeddings as embeddings_router
from protea.api.routers import model_weights as weights_router
from protea.core import explainers, method_write
from protea.core.explainers import count_map as count_map_explainer
from protea.core.explainers import shared
from protea.core.operations import run_count_map as count_map_operation
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.storage import LocalFsArtifactStore
from protea.services._embeddings_predictions_helpers import build_predictions_for_protein
from tests.test_count_map_explained_on_request import _expected, _payload, _run, _world
from tests.test_run_count_map import as_legacy_wide_set, pg  # noqa: F401
from tests.test_stratum_mixture_operations import (  # noqa: F401  (world is a fixture)
    MEMBERS,
    _apply,
    _calibrated,
    _mixture,
    _payloads_written,
    _raw,
    _reading,
    _written_by_the_apply,
    world,
)

#: The fields the route served before this change; every row still carries them.
OLD_FIELDS = {"go_id", "name", "aspect", "distance", "method_score", "explanation", "score"}
NEW_FIELDS = {"explanation", "explained_by", "explanation_status"}


def _stored(pg: Session, set_id: Any, accession: str) -> dict[str, float]:  # noqa: F811
    """go_id -> the score a compact set stored for one protein."""
    found = pg.execute(
        text(
            "SELECT t.go_id, u.score FROM prediction_score s "
            "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
            "JOIN go_term t ON t.id = u.go_term_id "
            "WHERE s.prediction_set_id = CAST(:s AS uuid) AND s.protein_accession = :a"
        ),
        {"s": str(set_id), "a": accession},
    )
    return {str(g): float(s) for g, s in found}


def _route(pg: Session, set_id: Any, accession: str, **asked: Any) -> list[dict[str, Any]]:  # noqa: F811
    shared.clear_cache()
    rows = build_predictions_for_protein(
        pg, prediction_set_id=uuid.UUID(str(set_id)), accession=accession, **asked
    )
    for row in rows:
        assert OLD_FIELDS | NEW_FIELDS <= row.keys()
    return rows


def _reproduces_the_count_map_score(row: dict[str, Any]) -> None:
    """A count map's witness gives its score back: the prior's base rate, or K and N read."""
    why = row["explanation"]
    if why.get("prior"):
        assert row["score"] == pytest.approx(why["base_rate"], rel=1e-12)
        return
    m, pi = why["strength"], why["base_rate"]
    assert row["score"] == pytest.approx((why["k"] + m * pi) / (why["n"] + m), rel=1e-9)


# --- the registry ------------------------------------------------------------------------


def _set(algorithm: str, roles: tuple[str, ...], method: str = "m-1") -> Any:
    pins = [SimpleNamespace(role=r) for r in roles]
    owner = SimpleNamespace(short_name="m-1", pins=pins)
    return SimpleNamespace(meta={"algorithm": algorithm, "method": method}, method=owner)


def test_the_registry_picks_the_explainer_by_the_methods_family() -> None:
    assert explainers.explainer_for(_set("native_method", ("count-map",))).name == "count_map"
    mixture = _set("native_method", ("declared-threshold", "stratum-mixture"))
    assert explainers.explainer_for(mixture).name == "stratum_mixture"
    # A router's method carries its own role beside the members it read, and no other
    # explainer claims either, so the first match cannot collide with the mixture's.
    router = _set("native_method", ("calibration-input", "stratum-router"))
    assert explainers.explainer_for(router).name == "stratum_router"
    assert explainers.explainer_for(_set("native_method", ("regime-calibration",))) is None
    assert explainers.explainer_for(_set("ingested_method", ("count-map",))) is None
    assert explainers.explainer_for(_set("native_method", ("count-map",), "other-1")) is None
    no_method = SimpleNamespace(meta={"algorithm": "native_method"}, method=None)
    assert explainers.explainer_for(no_method) is None


# --- the count map: computed, top, go_id, a missing input, a wide set written before -----


@pytest.mark.integration
def test_a_count_maps_rows_are_served_from_the_compact_form_and_explained(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 11, "themes")
    payload = _payload(eset_id, "themes", "sequence", 5)
    result = _run(pg, payload, "b" * 40, monkeypatch)
    set_id = result["prediction_set_id"]
    expected = _expected(data, payload)
    target = max(expected, key=lambda t: len(expected[t]))
    assert len(expected[target]) >= 3
    written = {go_id: why for go_id, _, _, why in expected[target]}

    rows = _route(pg, set_id, target, store=store)
    assert {r["go_id"]: r["score"] for r in rows} == _stored(pg, set_id, target)
    assert [r["score"] for r in rows] == sorted((r["score"] for r in rows), reverse=True)
    for row in rows:
        assert row["explanation_status"] == explainers.COMPUTED
        assert row["explanation"] == written[row["go_id"]]
        assert row["explained_by"]["explainer"] == "count_map"
        assert row["method_score"] == row["score"] and row["distance"] is None
        _reproduces_the_count_map_score(row)

    # top: only the best rows are explained; the rest carry their scores.
    limited = _route(pg, set_id, target, top=1, store=store)
    assert [r["score"] for r in limited] == [r["score"] for r in rows]
    assert limited[0]["explanation_status"] == explainers.COMPUTED
    for row in limited[1:]:
        assert row["explanation"] is None and row["explained_by"] is None
        assert row["explanation_status"].startswith("not available: beyond the top 1 rows")
    assert all(r["explanation"] is None for r in _route(pg, set_id, target, top=0, store=store))

    # go_id: that term's row only, explained whatever its rank.
    last = rows[-1]
    one = _route(pg, set_id, target, go_id=last["go_id"], top=1, store=store)
    assert [(r["go_id"], r["score"], r["explanation"]) for r in one] == [
        (last["go_id"], last["score"], last["explanation"])
    ]
    assert _route(pg, set_id, target, go_id="GO:9999999", store=store) == []
    # go_id with top=0: the term is still explained, top does not apply to it.
    zero = _route(pg, set_id, target, go_id=last["go_id"], top=0, store=store)
    assert [r["explanation_status"] for r in zero] == [explainers.COMPUTED]

    # A recomputation that fails answers not available with the stored scores, never a 500.
    with monkeypatch.context() as broken:

        def fail(*_args: Any, **_kwargs: Any) -> Any:
            raise IndexError("index 7 is out of bounds")

        broken.setattr(count_map_explainer, "_recomputed", fail)
        failed = _route(pg, set_id, target, store=store)
    assert {r["go_id"]: r["score"] for r in failed} == _stored(pg, set_id, target)
    assert {r["explanation_status"] for r in failed} == {
        "not available: the recomputation failed (IndexError: index 7 is out of bounds)"
    }

    # A missing input: the stored scores, and why there is no explanation.
    pset = pg.get(PredictionSet, uuid.UUID(set_id))
    Path(pset.meta["evidence_artifact"]["uri"].removeprefix("file://")).unlink()
    gone = _route(pg, set_id, target, store=store)
    assert {r["go_id"]: r["score"] for r in gone} == _stored(pg, set_id, target)
    for row in gone:
        assert row["explanation"] is None
        assert row["explanation_status"].startswith(
            "not available: a stored input could not be read"
        )


@pytest.mark.integration
def test_a_wide_set_written_before_serves_its_stored_explanations(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    eset_id, data, store = _world(pg, tmp_path, monkeypatch, 12, "themes")
    payload = _payload(eset_id, "themes", "sequence", 5)
    expected = _expected(data, payload)
    wide = pg.get(
        PredictionSet, uuid.UUID(_run(pg, payload, "a" * 40, monkeypatch)["prediction_set_id"])
    )
    as_legacy_wide_set(pg, wide.id)
    wide.meta = {k: v for k, v in wide.meta.items() if k != "evidence_artifact"}
    ids = count_map_operation.term_ids(pg, wide.ontology_snapshot_id)
    method_write.copy_explanations(
        pg, wide, ((t, ids[g], why) for t, rows in expected.items() for g, _, _, why in rows)
    )
    pg.commit()
    target = max(expected, key=lambda t: len(expected[t]))
    rows = _route(pg, wide.id, target, store=store)
    assert sorted((r["go_id"], r["method_score"]) for r in rows) == sorted(
        (g, s) for g, _, s, _ in expected[target]
    )
    written = {go_id: why for go_id, _, _, why in expected[target]}
    for row in rows:
        assert row["explanation_status"] == explainers.STORED
        assert row["explanation"] == written[row["go_id"]]
        assert row["explained_by"]["explainer"] == "prediction_explanation"
        assert row["score"] is None  # a wide method row: its score is method_score, as before
    # Stored explanations cost nothing to serve: top does not cut them.
    assert len(rows) > 1
    limited = _route(pg, wide.id, target, top=1, store=store)
    assert {r["explanation_status"] for r in limited} == {explainers.STORED}
    assert [r["explanation"] for r in limited] == [r["explanation"] for r in rows]


# --- the stratum mixture, compact native sets without an explainer, a stored wide one ----


@pytest.mark.integration
def test_a_mixture_and_the_compact_native_sets_without_an_explainer(
    pg: Session,  # noqa: F811
    world: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = _raw(pg, world)
    readings = {label: _reading(pg, world, raw[label], label) for label in MEMBERS}
    fitted = _mixture(pg, world, readings)
    selection = world.selection
    inputs = {
        label: _calibrated(pg, selection, readings[label], label, raw[label][str(selection.id)])
        for label in MEMBERS
    }
    written = _written_by_the_apply(monkeypatch)
    applied = _apply(pg, selection, fitted["weights_id"], inputs)
    set_id = applied["prediction_set_id"]
    payloads = _payloads_written(written[0])
    accession = next(iter(payloads))[0]

    rows = _route(pg, set_id, accession, store=world.store)
    assert {r["go_id"]: r["score"] for r in rows} == _stored(pg, set_id, accession)
    for row in rows:
        assert row["explanation_status"] == explainers.COMPUTED, row["explanation_status"]
        assert json.loads(json.dumps(row["explanation"])) == payloads[accession, row["go_id"]]
        assert row["explained_by"]["explainer"] == "stratum_mixture"
    go_id = rows[-1]["go_id"]
    one = _route(pg, set_id, accession, go_id=go_id, top=1, store=world.store)
    assert [r["go_id"] for r in one] == [go_id] and one[0]["explanation_status"] == "computed"

    # A missing input: scores only, and why.
    evidence = pg.get(PredictionSet, uuid.UUID(set_id)).meta["evidence_artifact"]
    Path(str(evidence["uri"]).removeprefix("file://")).unlink()
    gone = _route(pg, set_id, accession, store=world.store)
    assert {r["go_id"]: r["score"] for r in gone} == _stored(pg, set_id, accession)
    assert all(
        r["explanation"] is None
        and r["explanation_status"].startswith("not available: a stored input could not be read")
        for r in gone
    )

    # Compact native sets of kinds without an explainer: their scores, and no explanation.
    for compact in (inputs[MEMBERS[0]], raw["term-frequency"][str(selection.id)]):
        stored = _stored(pg, compact, accession)
        assert stored, compact
        found = _route(pg, compact, accession, store=world.store)
        assert {r["go_id"]: r["score"] for r in found} == stored
        assert all(r["method_score"] == r["score"] for r in found)
        assert {r["explanation_status"] for r in found} == {explainers.NO_EXPLAINER}
        assert all(r["explanation"] is None and r["explained_by"] is None for r in found)

    # A wide set of such a kind written with stored explanations serves them, row by row.
    frequency = raw["term-frequency"][str(selection.id)]
    stored = _stored(pg, frequency, accession)
    as_legacy_wide_set(pg, frequency)
    pset = pg.get(PredictionSet, uuid.UUID(frequency))
    ids = count_map_operation.term_ids(pg, pset.ontology_snapshot_id)
    explained = sorted(stored)[:-1]
    method_write.copy_explanations(
        pg, pset, ((accession, ids[g], {"frequency": stored[g]}) for g in explained)
    )
    pg.commit()
    found = {r["go_id"]: r for r in _route(pg, frequency, accession, store=world.store)}
    assert {g: r["method_score"] for g, r in found.items()} == stored
    for go_id, row in found.items():
        if go_id in explained:
            assert row["explanation_status"] == explainers.STORED
            assert row["explanation"] == {"frequency": stored[go_id]}
        else:
            assert row["explanation_status"] == explainers.NO_STORED_EXPLANATION


# --- the route's parameters --------------------------------------------------------------


@contextmanager
def _scope(_factory: Any) -> Any:
    yield MagicMock()


def test_the_route_passes_go_id_and_top_and_refuses_a_negative_top() -> None:
    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.include_router(embeddings_router.router)
    set_id = uuid.uuid4()
    with (
        patch.object(embeddings_router, "session_scope", side_effect=_scope),
        patch.object(embeddings_router, "get_predictions_for_protein", return_value=[]) as read,
    ):
        client = TestClient(app)
        url = f"/embeddings/prediction-sets/{set_id}/proteins/P12345"
        assert client.get(url).status_code == 200
        assert read.call_args.kwargs["go_id"] is None and read.call_args.kwargs["top"] == 50
        assert client.get(url, params={"go_id": "GO:0003824", "top": 3}).status_code == 200
        assert read.call_args.kwargs["go_id"] == "GO:0003824"
        assert read.call_args.kwargs["top"] == 3
        assert client.get(url, params={"top": -1}).status_code == 422


# --- the weights document ----------------------------------------------------------------


class _ChunkedStore(LocalFsArtifactStore):
    """A local store that hands out small chunks, counts them and refuses whole reads."""

    chunks = 0

    def get(self, key: str) -> bytes:
        raise AssertionError("the document route must stream, never read the whole file")

    def iter_chunks(self, key: str, chunk_size: int = 8 << 20) -> Any:
        for chunk in super().iter_chunks(key, chunk_size=4096):
            type(self).chunks += 1
            yield chunk


@pytest.fixture()
def weights_client(tmp_path: Path) -> Any:
    store = _ChunkedStore(tmp_path / "store")
    session = MagicMock()

    @contextmanager
    def scope(_factory: Any) -> Any:
        yield session

    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.state.settings = MagicMock()
    app.include_router(weights_router.router)
    with (
        patch.object(weights_router, "session_scope", side_effect=scope),
        patch.object(weights_router, "get_artifact_store", return_value=store),
    ):
        yield TestClient(app), session, store


def test_the_document_route_streams_the_exact_bytes_with_their_sha256(weights_client) -> None:
    client, session, store = weights_client
    blob = bytes(range(256)) * 97  # several chunks of 4096 bytes
    uri = store.put("stratum-mixture/table.json", blob)
    sha256 = hashlib.sha256(blob).hexdigest()
    session.get.return_value = SimpleNamespace(
        uri=uri, sha256=sha256, name="toy-mixture", format="json"
    )
    _ChunkedStore.chunks = 0
    response = client.get(f"/model-weights/{uuid.uuid4()}/document")
    assert response.status_code == 200
    assert response.content == blob
    assert response.headers[weights_router.SHA256_HEADER] == sha256
    assert hashlib.sha256(response.content).hexdigest() == sha256
    assert 'filename="toy-mixture.json"' in response.headers["content-disposition"]
    assert _ChunkedStore.chunks == -(-len(blob) // 4096) > 1


def test_the_document_route_refuses_a_weight_without_its_document(weights_client) -> None:
    client, session, store = weights_client
    session.get.return_value = None
    assert client.get(f"/model-weights/{uuid.uuid4()}/document").status_code == 404
    session.get.return_value = SimpleNamespace(uri="", sha256="0" * 64, name="n", format="npz")
    response = client.get(f"/model-weights/{uuid.uuid4()}/document")
    assert response.status_code == 404 and "no stored document" in response.json()["detail"]
    missing = store.url("count-map/never-written.npz")
    session.get.return_value = SimpleNamespace(uri=missing, sha256="0" * 64, name="n", format="npz")
    response = client.get(f"/model-weights/{uuid.uuid4()}/document")
    assert response.status_code == 404 and "not in the artifact store" in response.json()["detail"]


def test_the_cache_keeps_one_object_per_parser_of_the_same_bytes(tmp_path: Path) -> None:
    store = LocalFsArtifactStore(tmp_path / "store")
    blob = b"the same bytes"
    uri = store.put("evidence/same.bin", blob)
    sha256 = hashlib.sha256(blob).hexdigest()

    def as_text(found: bytes) -> tuple[Any, int]:
        return found.decode(), len(found)

    def as_length(found: bytes) -> tuple[Any, int]:
        return len(found), 8

    shared.clear_cache()
    assert shared.load_checked(store, uri, sha256, "evidence", as_text) == "the same bytes"
    assert shared.load_checked(store, uri, sha256, "evidence", as_length) == len(blob)
    assert shared.load_checked(store, uri, sha256, "evidence", as_text) == "the same bytes"
    assert len(shared.cached_keys()) == 2
    shared.clear_cache()


def test_the_document_route_answers_another_backends_address_with_409(weights_client) -> None:
    client, session, _store = weights_client
    for uri in ("s3://bucket/count-map/map.npz", "../outside.npz"):
        session.get.return_value = SimpleNamespace(uri=uri, sha256="0" * 64, name="n", format="npz")
        response = client.get(f"/model-weights/{uuid.uuid4()}/document")
        assert response.status_code == 409, uri
        assert "not an address of this artifact store" in response.json()["detail"]


def test_the_document_route_names_any_file_safely(weights_client) -> None:
    client, session, store = weights_client
    uri = store.put("stratum-mixture/odd.json", b"{}")
    name = 'mezcla "estratos" \u00e1\u4e2d'
    session.get.return_value = SimpleNamespace(
        uri=uri, sha256=hashlib.sha256(b"{}").hexdigest(), name=name, format="json"
    )
    response = client.get(f"/model-weights/{uuid.uuid4()}/document")
    assert response.status_code == 200 and response.content == b"{}"
    header = response.headers["content-disposition"]
    assert header.isascii()
    assert 'filename="mezcla__estratos____.json"' in header
    assert "filename*=UTF-8''mezcla%20%22estratos%22%20%C3%A1%E4%B8%AD.json" in header
    assert (
        weights_router.content_disposition("")
        == "attachment; filename=\"document\"; filename*=UTF-8''"
    )
