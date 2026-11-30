"""Unit tests for the /annotations router.

Database and queue are fully mocked -- no real infrastructure required.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError

from protea.api.cache import invalidate as _cache_invalidate
from protea.api.routers.annotations import router
from protea.api.routers.annotations._common import _blocks, stream_groundtruth


@pytest.fixture(autouse=True)
def _reset_router_cache():
    _cache_invalidate()
    yield
    _cache_invalidate()


@pytest.fixture()
def artifact_store():
    """Stubbed ArtifactStore: bypasses MinIO and records put/get/delete calls."""
    store = MagicMock()
    store.get.return_value = b"stub-artifact-content"
    with (
        patch(
            "protea.infrastructure.storage.factory.get_artifact_store",
            return_value=store,
        ),
        patch(
            "protea.infrastructure.storage.get_artifact_store",
            return_value=store,
        ),
    ):
        yield store


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_app(session_factory, amqp_url="amqp://guest:guest@localhost", artifacts_dir=None):
    app = FastAPI()
    app.state.session_factory = session_factory
    app.state.amqp_url = amqp_url
    app.state.artifacts_dir = artifacts_dir or Path("/tmp/protea-test-artifacts")
    app.include_router(router)
    return app


@contextmanager
def _mock_scope(session):
    yield session


def _make_snapshot(snap_id=None, obo_url="http://obo", obo_version="2024-01-01", ia_url=None):
    s = MagicMock()
    s.id = snap_id or uuid4()
    s.obo_url = obo_url
    s.obo_version = obo_version
    s.ia_url = ia_url
    s.loaded_at = MagicMock()
    s.loaded_at.isoformat.return_value = "2024-01-01T00:00:00"
    return s


def _make_annotation_set(
    set_id=None, source="goa", source_version="2024-01", snap_id=None, job_id=None
):
    a = MagicMock()
    a.id = set_id or uuid4()
    a.source = source
    a.source_version = source_version
    a.ontology_snapshot_id = snap_id or uuid4()
    a.job_id = job_id
    a.created_at = MagicMock()
    a.created_at.isoformat.return_value = "2024-01-01T00:00:00"
    a.meta = {"key": "value"}
    return a


def _make_evaluation_set(eval_id=None, old_id=None, new_id=None, job_id=None, stats=None):
    e = MagicMock()
    e.id = eval_id or uuid4()
    e.old_annotation_set_id = old_id or uuid4()
    e.new_annotation_set_id = new_id or uuid4()
    e.job_id = job_id
    e.created_at = MagicMock()
    e.created_at.isoformat.return_value = "2024-06-01T00:00:00"
    e.stats = stats or {"nk": 10, "lk": 5}
    return e


def _make_evaluation_result(
    result_id=None, eval_set_id=None, pred_set_id=None, scoring_id=None, job_id=None, results=None
):
    r = MagicMock()
    r.id = result_id or uuid4()
    r.evaluation_set_id = eval_set_id or uuid4()
    r.prediction_set_id = pred_set_id or uuid4()
    r.scoring_config_id = scoring_id
    r.job_id = job_id
    r.created_at = MagicMock()
    r.created_at.isoformat.return_value = "2024-07-01T00:00:00"
    r.results = results or {}
    return r


@pytest.fixture()
def session():
    return MagicMock()


@pytest.fixture()
def factory(session):
    return MagicMock()


_ANN_SUBMODULES = (
    "protea.api.routers.annotations._common",
    "protea.api.routers.annotations.snapshots",
    "protea.api.routers.annotations.sets",
    "protea.api.routers.annotations.evaluation_sets",
    "protea.api.routers.annotations.evaluation_results",
)


def _patch_session_scope_everywhere(session):
    """Stack patches for every annotations submodule's ``session_scope``."""
    from contextlib import ExitStack

    stack = ExitStack()
    for mod in _ANN_SUBMODULES:
        stack.enter_context(
            patch(f"{mod}.session_scope", side_effect=lambda _, s=session: _mock_scope(s))
        )
    stack.enter_context(
        patch(
            "protea.services.jobs_service.session_scope",
            side_effect=lambda _, s=session: _mock_scope(s),
        )
    )
    return stack


@pytest.fixture()
def client(session, factory):
    app = _make_app(factory)
    with _patch_session_scope_everywhere(session):
        with TestClient(app) as c:
            yield c, session


@pytest.fixture()
def client_with_artifacts(session, factory, tmp_path):
    app = _make_app(factory, artifacts_dir=tmp_path)
    with _patch_session_scope_everywhere(session):
        with TestClient(app) as c:
            yield c, session, tmp_path


# ---------------------------------------------------------------------------
# GET /annotations/snapshots (lines 71-86)
# ---------------------------------------------------------------------------


class TestListSnapshots:
    def test_returns_list(self, client):
        c, session = client
        snap = _make_snapshot()
        # Simulate the subquery join: session.query(...).outerjoin(...).order_by(...).all()
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        session.query.return_value.outerjoin.return_value.order_by.return_value.all.return_value = [
            (snap, 42)
        ]

        resp = c.get("/annotations/snapshots")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["obo_version"] == "2024-01-01"
        assert data[0]["go_term_count"] == 42

    def test_empty_list(self, client):
        c, session = client
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        session.query.return_value.outerjoin.return_value.order_by.return_value.all.return_value = []

        resp = c.get("/annotations/snapshots")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_null_count_defaults_to_zero(self, client):
        c, session = client
        snap = _make_snapshot()
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        session.query.return_value.outerjoin.return_value.order_by.return_value.all.return_value = [
            (snap, None)
        ]

        resp = c.get("/annotations/snapshots")
        assert resp.status_code == 200
        assert resp.json()[0]["go_term_count"] == 0


# ---------------------------------------------------------------------------
# GET /annotations/snapshots/{snapshot_id} (lines 105-116)
# ---------------------------------------------------------------------------


class TestGetSnapshot:
    def test_returns_snapshot(self, client):
        c, session = client
        snap = _make_snapshot()
        session.get.return_value = snap
        session.query.return_value.filter.return_value.scalar.return_value = 99

        resp = c.get(f"/annotations/snapshots/{snap.id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["obo_version"] == "2024-01-01"
        assert data["go_term_count"] == 99

    def test_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/snapshots/{uuid4()}")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# POST /annotations/snapshots/load (lines 176-195)
# ---------------------------------------------------------------------------


class TestLoadOntologySnapshot:
    def test_success(self, client):
        c, session = client

        def add_side(obj):
            from protea.infrastructure.orm.models.job import Job

            if isinstance(obj, Job):
                obj.id = uuid4()

        session.add.side_effect = add_side

        with patch("protea.services.jobs_service.publish_job"):
            resp = c.post(
                "/annotations/snapshots/load",
                json={"obo_url": "http://example.com/go.obo"},
            )
        assert resp.status_code == 200
        assert resp.json()["status"] == "queued"

    def test_invalid_payload(self, client):
        c, session = client
        resp = c.post("/annotations/snapshots/load", json={})
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /annotations/sets (lines 207-222)
# ---------------------------------------------------------------------------


class TestListAnnotationSets:
    def test_returns_list(self, client):
        c, session = client
        aset = _make_annotation_set()
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        q_mock = session.query.return_value.outerjoin.return_value
        q_mock.filter.return_value.order_by.return_value.all.return_value = [(aset, 10)]
        q_mock.order_by.return_value.all.return_value = [(aset, 10)]

        resp = c.get("/annotations/sets")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["source"] == "goa"

    def test_filter_by_source(self, client):
        c, session = client
        aset = _make_annotation_set(source="quickgo")
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        q_mock = session.query.return_value.outerjoin.return_value
        q_mock.filter.return_value.order_by.return_value.all.return_value = [(aset, 5)]

        resp = c.get("/annotations/sets?source=quickgo")
        assert resp.status_code == 200

    def test_empty(self, client):
        c, session = client
        session.query.return_value.group_by.return_value.subquery.return_value = MagicMock()
        q_mock = session.query.return_value.outerjoin.return_value
        q_mock.order_by.return_value.all.return_value = []

        resp = c.get("/annotations/sets")
        assert resp.status_code == 200
        assert resp.json() == []


# ---------------------------------------------------------------------------
# GET /annotations/sets/{set_id} (lines 243-254)
# ---------------------------------------------------------------------------


class TestGetAnnotationSet:
    def test_returns_set(self, client):
        c, session = client
        aset = _make_annotation_set(job_id=uuid4())
        session.get.return_value = aset
        session.query.return_value.filter.return_value.scalar.return_value = 100

        resp = c.get(f"/annotations/sets/{aset.id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["annotation_count"] == 100
        assert data["job_id"] is not None

    def test_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/sets/{uuid4()}")
        assert resp.status_code == 404

    def test_no_job_id(self, client):
        c, session = client
        aset = _make_annotation_set(job_id=None)
        session.get.return_value = aset
        session.query.return_value.filter.return_value.scalar.return_value = 0

        resp = c.get(f"/annotations/sets/{aset.id}")
        assert resp.status_code == 200
        assert resp.json()["job_id"] is None


# ---------------------------------------------------------------------------
# POST /annotations/sets/load-goa (lines 300-319)
# ---------------------------------------------------------------------------


class TestLoadGOAAnnotations:
    def test_success(self, client):
        c, session = client

        def add_side(obj):
            from protea.infrastructure.orm.models.job import Job

            if isinstance(obj, Job):
                obj.id = uuid4()

        session.add.side_effect = add_side

        with patch("protea.services.jobs_service.publish_job"):
            resp = c.post(
                "/annotations/sets/load-goa",
                json={
                    "ontology_snapshot_id": str(uuid4()),
                    "gaf_url": "http://example.com/goa.gaf.gz",
                    "source_version": "2024-01",
                },
            )
        assert resp.status_code == 200
        assert resp.json()["status"] == "queued"

    def test_invalid_payload(self, client):
        c, session = client
        resp = c.post("/annotations/sets/load-goa", json={})
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# POST /annotations/sets/load-quickgo (lines 330-349)
# ---------------------------------------------------------------------------


class TestLoadQuickGOAnnotations:
    def test_success(self, client):
        c, session = client

        def add_side(obj):
            from protea.infrastructure.orm.models.job import Job

            if isinstance(obj, Job):
                obj.id = uuid4()

        session.add.side_effect = add_side

        with patch("protea.services.jobs_service.publish_job"):
            resp = c.post(
                "/annotations/sets/load-quickgo",
                json={
                    "ontology_snapshot_id": str(uuid4()),
                    "source_version": "2024-01",
                },
            )
        assert resp.status_code == 200
        assert resp.json()["status"] == "queued"

    def test_invalid_payload(self, client):
        c, session = client
        resp = c.post("/annotations/sets/load-quickgo", json={})
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# Dependency edge cases (lines 45, 52, 57-60)
# ---------------------------------------------------------------------------


class TestDependencyGuards:
    def test_missing_session_factory_raises(self):
        app = FastAPI()
        app.include_router(router)
        with TestClient(app, raise_server_exceptions=False) as c:
            resp = c.get("/annotations/snapshots")
        assert resp.status_code == 500

    def test_missing_amqp_url_raises(self, session):
        app = FastAPI()
        app.state.session_factory = MagicMock()
        # no amqp_url set
        app.include_router(router)
        with _patch_session_scope_everywhere(session):
            with TestClient(app, raise_server_exceptions=False) as c:
                resp = c.post(
                    "/annotations/snapshots/load", json={"obo_url": "http://example.com/go.obo"}
                )
        assert resp.status_code == 500


# ---------------------------------------------------------------------------
# PATCH /annotations/snapshots/{snapshot_id}/ia-url (lines 146-158)
# ---------------------------------------------------------------------------


class TestSetSnapshotIaUrl:
    def test_set_ia_url_success(self, client):
        c, session = client
        snap = _make_snapshot()
        session.get.return_value = snap

        resp = c.patch(
            f"/annotations/snapshots/{snap.id}/ia-url",
            json={"ia_url": "http://example.com/ia.tsv"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == str(snap.id)
        assert data["obo_version"] == snap.obo_version

    def test_set_ia_url_null_clears(self, client):
        c, session = client
        snap = _make_snapshot(ia_url="http://old.com/ia.tsv")
        session.get.return_value = snap

        resp = c.patch(
            f"/annotations/snapshots/{snap.id}/ia-url",
            json={"ia_url": None},
        )
        assert resp.status_code == 200

    def test_missing_ia_url_key_returns_422(self, client):
        c, session = client
        snap = _make_snapshot()

        resp = c.patch(
            f"/annotations/snapshots/{snap.id}/ia-url",
            json={"wrong_key": "value"},
        )
        assert resp.status_code == 422

    def test_snapshot_not_found_returns_404(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.patch(
            f"/annotations/snapshots/{uuid4()}/ia-url",
            json={"ia_url": "http://example.com/ia.tsv"},
        )
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# DELETE /annotations/sets/{set_id} (lines 272-289)
# ---------------------------------------------------------------------------


class TestDeleteAnnotationSet:
    def test_delete_success(self, client):
        c, session = client
        aset = _make_annotation_set()
        session.get.return_value = aset
        session.query.return_value.filter.return_value.scalar.return_value = 42

        resp = c.delete(f"/annotations/sets/{aset.id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["deleted"] == str(aset.id)
        assert data["annotations_deleted"] == 42
        session.delete.assert_called_once_with(aset)

    def test_delete_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.delete(f"/annotations/sets/{uuid4()}")
        assert resp.status_code == 404

    def test_delete_integrity_error_returns_409(self, client):
        c, session = client
        aset = _make_annotation_set()
        session.get.return_value = aset
        session.query.return_value.filter.return_value.scalar.return_value = 10
        session.flush.side_effect = IntegrityError("stmt", "params", Exception("fk"))

        resp = c.delete(f"/annotations/sets/{aset.id}")
        assert resp.status_code == 409
        assert "referenced" in resp.json()["detail"].lower()


# ---------------------------------------------------------------------------
# POST /annotations/evaluation-sets/generate (lines 367-386)
# ---------------------------------------------------------------------------


class TestGenerateEvaluationSet:
    def test_success(self, client):
        c, session = client
        old_id, new_id = str(uuid4()), str(uuid4())

        # Mock Job creation
        def add_side(obj):
            from protea.infrastructure.orm.models.job import Job

            if isinstance(obj, Job):
                obj.id = uuid4()

        session.add.side_effect = add_side

        with patch("protea.services.jobs_service.publish_job"):
            resp = c.post(
                "/annotations/evaluation-sets/generate",
                json={"old_annotation_set_id": old_id, "new_annotation_set_id": new_id},
            )
        assert resp.status_code == 200
        assert resp.json()["status"] == "queued"

    def test_invalid_payload_returns_422(self, client):
        c, session = client
        resp = c.post("/annotations/evaluation-sets/generate", json={})
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /annotations/evaluation-sets (lines 394-396)
# ---------------------------------------------------------------------------


class TestListEvaluationSets:
    def test_returns_list(self, client):
        c, session = client
        ev = _make_evaluation_set()
        session.query.return_value.order_by.return_value.all.return_value = [ev]

        resp = c.get("/annotations/evaluation-sets")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["id"] == str(ev.id)
        assert data[0]["stats"] == ev.stats

    def test_empty_list(self, client):
        c, session = client
        session.query.return_value.order_by.return_value.all.return_value = []

        resp = c.get("/annotations/evaluation-sets")
        assert resp.status_code == 200
        assert resp.json() == []


# ---------------------------------------------------------------------------
# DELETE /annotations/evaluation-sets/{eval_id} (lines 416-434)
# ---------------------------------------------------------------------------


class TestDeleteEvaluationSet:
    def test_delete_success(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        ev = _make_evaluation_set()
        session.get.side_effect = lambda model, id_: ev if id_ == ev.id else None

        result_mock = MagicMock()
        result_mock.id = uuid4()
        result_keys = [
            f"eval_artifacts/{result_mock.id}/NK/pr.tsv",
            f"eval_artifacts/{result_mock.id}/NK/metrics.json",
        ]
        result_mock.results = {"artifacts": {"keys": result_keys}}

        session.query.return_value.filter.return_value.all.return_value = [result_mock]

        resp = c.delete(f"/annotations/evaluation-sets/{ev.id}")
        assert resp.status_code == 204
        session.delete.assert_called_once_with(ev)
        # Both per-result artifact keys + the ground-truth key are removed.
        deleted_keys = {call.args[0] for call in artifact_store.delete.call_args_list}
        assert set(result_keys).issubset(deleted_keys)

    def test_delete_not_found(self, client_with_artifacts):
        c, session, _ = client_with_artifacts
        session.get.return_value = None

        resp = c.delete(f"/annotations/evaluation-sets/{uuid4()}")
        assert resp.status_code == 404

    def test_delete_no_artifact_keys(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        ev = _make_evaluation_set()
        session.get.side_effect = lambda model, id_: ev if id_ == ev.id else None
        session.query.return_value.filter.return_value.all.return_value = []

        resp = c.delete(f"/annotations/evaluation-sets/{ev.id}")
        assert resp.status_code == 204


# ---------------------------------------------------------------------------
# GET /annotations/evaluation-sets/{eval_id} (lines 442-446)
# ---------------------------------------------------------------------------


class TestGetEvaluationSet:
    def test_success(self, client):
        c, session = client
        ev = _make_evaluation_set(job_id=uuid4())
        session.get.return_value = ev

        resp = c.get(f"/annotations/evaluation-sets/{ev.id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == str(ev.id)
        assert data["job_id"] == str(ev.job_id)

    def test_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}")
        assert resp.status_code == 404

    def test_no_job_id(self, client):
        c, session = client
        ev = _make_evaluation_set(job_id=None)
        session.get.return_value = ev

        resp = c.get(f"/annotations/evaluation-sets/{ev.id}")
        assert resp.status_code == 200
        assert resp.json()["job_id"] is None


# ---------------------------------------------------------------------------
# _eval_set_or_404 helper (lines 457-460) -- tested indirectly via GT endpoints
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Ground-truth TSV downloads (lines 475-591)
# ---------------------------------------------------------------------------


class _EvalData:
    """Fake result of compute_evaluation_data."""

    def __init__(self, nk=None, lk=None, pk=None, known=None):
        self.nk = nk or {}
        self.lk = lk or {}
        self.pk = pk or {}
        self.known = known or {}


class TestDownloadGroundTruthNK:
    def test_success(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        def get_side(model, id_):
            from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
            from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

            if model is EvaluationSet:
                return ev
            if model is AnnotationSet:
                return ann_old
            return None

        session.get.side_effect = get_side

        fake_data = _EvalData(nk={"P12345": {"GO:0003674", "GO:0008150"}})
        with patch(
            "protea.services.annotations_service.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/ground-truth-NK.tsv")
        assert resp.status_code == 200
        assert "text/tab-separated-values" in resp.headers["content-type"]
        lines = resp.text.strip().split("\n")
        assert len(lines) == 2
        assert "P12345" in lines[0]

    def test_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/ground-truth-NK.tsv")
        assert resp.status_code == 404


class TestDownloadGroundTruthLK:
    def test_success(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        def get_side(model, id_):
            from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
            from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

            if model is EvaluationSet:
                return ev
            if model is AnnotationSet:
                return ann_old
            return None

        session.get.side_effect = get_side

        fake_data = _EvalData(lk={"Q99999": {"GO:0005575"}})
        with patch(
            "protea.services.annotations_service.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/ground-truth-LK.tsv")
        assert resp.status_code == 200
        lines = resp.text.strip().split("\n")
        assert len(lines) == 1
        assert "Q99999\tGO:0005575" in lines[0]


class TestDownloadGroundTruthPK:
    def test_success(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        def get_side(model, id_):
            from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
            from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

            if model is EvaluationSet:
                return ev
            if model is AnnotationSet:
                return ann_old
            return None

        session.get.side_effect = get_side

        fake_data = _EvalData(pk={"A00001": {"GO:0003674"}})
        with patch(
            "protea.services.annotations_service.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/ground-truth-PK.tsv")
        assert resp.status_code == 200
        assert "A00001\tGO:0003674" in resp.text


class TestDownloadKnownTerms:
    def test_success(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        def get_side(model, id_):
            from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
            from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

            if model is EvaluationSet:
                return ev
            if model is AnnotationSet:
                return ann_old
            return None

        session.get.side_effect = get_side

        fake_data = _EvalData(known={"P12345": {"GO:0003674"}, "Q99999": {"GO:0005575"}})
        with patch(
            "protea.services.annotations_service.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/known-terms.tsv")
        assert resp.status_code == 200
        lines = resp.text.strip().split("\n")
        assert len(lines) == 2


# ---------------------------------------------------------------------------
# Chunking of the GT/known-terms TSV responses
# ---------------------------------------------------------------------------


class TestGroundTruthChunking:
    """The GT routes must not emit one HTTP chunk per row.

    ``known-terms.tsv`` reaches millions of rows -- 5.206.444 on evaluation
    set ``c35ee267`` -- and one ASGI message per row is what stopped it ever
    finishing. With blocks the full 95 MB serves in 11,2 s.
    """

    @staticmethod
    def _rows(n):
        return [f"P{i:05d}\tGO:{i:07d}\n" for i in range(n)]

    @pytest.mark.parametrize("size", [1, 7, 64, 4096, 1 << 20])
    def test_blocks_concatenate_back_to_the_input(self, size):
        rows = self._rows(500)
        assert "".join(_blocks(rows, size)) == "".join(rows)

    def test_blocks_of_an_empty_input_yield_nothing(self):
        assert list(_blocks([])) == []

    def test_a_row_longer_than_the_block_is_never_split(self):
        row = "P1\t" + "GO:0000001," * 5_000 + "\n"
        assert list(_blocks([row], 64)) == [row]

    def test_the_chunk_count_follows_bytes_and_not_rows(self):
        rows = self._rows(20_000)
        size = 64 * 1024
        chunks = list(_blocks(rows, size))
        assert len(chunks) <= sum(len(r) for r in rows) // size + 1
        assert len(chunks) * 100 < len(rows)

    def test_the_response_hands_the_socket_blocks(self):
        """The wiring, not just the helper: a revert to ``iter(lines)`` fails here."""
        rows = self._rows(20_000)
        with (
            patch("protea.api.routers.annotations._common.session_scope") as scope,
            patch(
                "protea.api.routers.annotations._common.iter_groundtruth_tsv",
                return_value=rows,
            ),
        ):
            scope.return_value.__enter__.return_value = MagicMock()
            resp = stream_groundtruth(MagicMock(), uuid4(), "known", "known-terms.tsv")

        # Starlette adapts the sync generator into an async one, so drain it
        # the way the server would.
        async def drain():
            return [c async for c in resp.body_iterator]

        chunks = asyncio.run(drain())
        assert "".join(chunks) == "".join(rows)
        assert len(chunks) * 100 < len(rows)


# ---------------------------------------------------------------------------
# GET /annotations/evaluation-sets/{eval_id}/delta-proteins.fasta (lines 615-672)
# ---------------------------------------------------------------------------


class TestDownloadDeltaFasta:
    def _setup_session(self, session, ev, ann_old, fake_data, protein_rows=None):
        def get_side(model, id_):
            from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
            from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet

            if model is EvaluationSet:
                return ev
            if model is AnnotationSet:
                return ann_old
            return None

        session.get.side_effect = get_side

        if protein_rows is not None:
            session.query.return_value.join.return_value.filter.return_value.order_by.return_value.all.return_value = protein_rows

    def test_all_category(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        protein = MagicMock()
        protein.accession = "P12345"
        protein.entry_name = "P12345_HUMAN"
        protein.organism = "Homo sapiens"
        protein.taxonomy_id = 9606
        seq = MagicMock()
        seq.sequence = "ACDEFGHIKLMNPQRST"

        fake_data = _EvalData(nk={"P12345": {"GO:0003674"}}, lk={})
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[(protein, seq)])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta")
        assert resp.status_code == 200
        assert ">P12345" in resp.text
        assert "ACDEFGHIKLMNPQRST" in resp.text
        assert "(NK)" in resp.text

    def test_nk_category_filter(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        protein = MagicMock()
        protein.accession = "P12345"
        protein.entry_name = None
        protein.organism = None
        protein.taxonomy_id = None
        seq = MagicMock()
        seq.sequence = "ACDEF"

        fake_data = _EvalData(nk={"P12345": {"GO:0003674"}}, lk={"Q99999": {"GO:0005575"}})
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[(protein, seq)])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta?category=nk")
        assert resp.status_code == 200
        assert ">P12345" in resp.text

    def test_empty_delta_returns_empty_fasta(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        fake_data = _EvalData()
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta")
        assert resp.status_code == 200
        assert resp.text == ""

    def test_long_sequence_wraps_at_60(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        protein = MagicMock()
        protein.accession = "P12345"
        protein.entry_name = None
        protein.organism = None
        protein.taxonomy_id = None
        seq = MagicMock()
        seq.sequence = "A" * 120  # should wrap to two lines of 60

        fake_data = _EvalData(nk={"P12345": {"GO:0003674"}})
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[(protein, seq)])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta")
        lines = resp.text.strip().split("\n")
        # header + 2 sequence lines
        assert len(lines) == 3
        assert len(lines[1]) == 60
        assert len(lines[2]) == 60

    def test_pk_category(self, client):
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        protein = MagicMock()
        protein.accession = "X00001"
        protein.entry_name = "X_MOUSE"
        protein.organism = "Mus musculus"
        protein.taxonomy_id = 10090
        seq = MagicMock()
        seq.sequence = "MMLLL"

        fake_data = _EvalData(pk={"X00001": {"GO:0005575"}})
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[(protein, seq)])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta?category=pk")
        assert resp.status_code == 200
        assert "(PK)" in resp.text

    def test_all_category_includes_lk(self, client):
        """Ensure LK proteins are included when category=all (covers line 632)."""
        c, session = client
        ev = _make_evaluation_set()
        ann_old = _make_annotation_set(snap_id=uuid4())

        protein = MagicMock()
        protein.accession = "Q99999"
        protein.entry_name = None
        protein.organism = None
        protein.taxonomy_id = None
        seq = MagicMock()
        seq.sequence = "MMMM"

        fake_data = _EvalData(nk={}, lk={"Q99999": {"GO:0005575"}})
        self._setup_session(session, ev, ann_old, fake_data, protein_rows=[(protein, seq)])

        with patch(
            "protea.services._annotations_method_helpers.load_evaluation_data_for_set",
            return_value=(fake_data, uuid4()),
        ):
            resp = c.get(f"/annotations/evaluation-sets/{ev.id}/delta-proteins.fasta?category=all")
        assert resp.status_code == 200
        assert "(LK)" in resp.text


# ---------------------------------------------------------------------------
# POST /annotations/evaluation-sets/{eval_id}/run (lines 698-720)
# ---------------------------------------------------------------------------


class TestEvaluatePredictionSet:
    def test_success(self, client):
        c, session = client
        eval_id = uuid4()
        pred_set_id = str(uuid4())
        ev = _make_evaluation_set(eval_id=eval_id)
        session.get.return_value = ev

        def add_side(obj):
            from protea.infrastructure.orm.models.job import Job

            if isinstance(obj, Job):
                obj.id = uuid4()

        session.add.side_effect = add_side

        with patch("protea.api.routers.annotations.evaluation_sets.publish_job"):
            resp = c.post(
                f"/annotations/evaluation-sets/{eval_id}/run",
                json={"prediction_set_id": pred_set_id},
            )
        assert resp.status_code == 200
        assert resp.json()["status"] == "queued"

    def test_the_job_carries_no_scoring_config_it_was_not_given(self, client):
        """The evaluator scores stored scores and refuses a scoring config, so the
        route must not attach the benchmark's baseline one, as it used to."""
        from protea.infrastructure.orm.models.job import Job

        c, session = client
        eval_id = uuid4()
        session.get.return_value = _make_evaluation_set(eval_id=eval_id)
        jobs: list[Job] = []

        def add_side(obj):
            if isinstance(obj, Job):
                obj.id = uuid4()
                jobs.append(obj)

        session.add.side_effect = add_side
        with patch("protea.api.routers.annotations.evaluation_sets.publish_job"):
            resp = c.post(
                f"/annotations/evaluation-sets/{eval_id}/run",
                json={"prediction_set_id": str(uuid4())},
            )
        assert resp.status_code == 200
        assert len(jobs) == 1
        assert "scoring_config_id" not in jobs[0].payload

    def test_a_retired_field_is_refused_with_where_its_work_happens(self, client):
        c, _session = client
        resp = c.post(
            f"/annotations/evaluation-sets/{uuid4()}/run",
            json={"prediction_set_id": str(uuid4()), "max_distance": 0.5},
        )
        assert resp.status_code == 422
        assert "score_prediction_set" in str(resp.json()["detail"])

    def test_invalid_payload_returns_422(self, client):
        c, session = client
        eval_id = uuid4()

        resp = c.post(f"/annotations/evaluation-sets/{eval_id}/run", json={})
        assert resp.status_code == 422

    def test_evaluation_set_not_found(self, client):
        c, session = client
        eval_id = uuid4()
        pred_set_id = str(uuid4())
        session.get.return_value = None

        with patch("protea.api.routers.annotations.evaluation_sets.publish_job"):
            resp = c.post(
                f"/annotations/evaluation-sets/{eval_id}/run",
                json={"prediction_set_id": pred_set_id},
            )
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET .../results/{result_id}/metrics.tsv (lines 732-751)
# ---------------------------------------------------------------------------


class TestDownloadEvaluationMetrics:
    def test_success_with_results(self, client):
        c, session = client
        eval_id = uuid4()
        result = _make_evaluation_result(
            eval_set_id=eval_id,
            results={
                "NK": {
                    "BPO": {
                        "fmax": 0.42,
                        "precision": 0.5,
                        "recall": 0.35,
                        "tau": 0.3,
                        "coverage": 0.8,
                        "n_proteins": 100,
                    },
                    "MFO": {
                        "fmax": 0.55,
                        "precision": 0.6,
                        "recall": 0.5,
                        "tau": 0.4,
                        "coverage": 0.9,
                        "n_proteins": 80,
                    },
                },
                "LK": {},
            },
        )
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/metrics.tsv")
        assert resp.status_code == 200
        assert "text/tab-separated-values" in resp.headers["content-type"]
        lines = resp.text.strip().split("\n")
        # header + 2 data lines (NK/BPO and NK/MFO)
        assert len(lines) == 3
        assert lines[0].startswith("setting")
        assert "NK\tBPO" in lines[1]

    def test_s_minimum_is_rendered_in_both_weightings(self, client):
        c, session = client
        eval_id = uuid4()
        cell = {"fmax": 0.42, "tau": 0.3, "smin": 7.81, "tau_smin": 0.62}
        result = _make_evaluation_result(
            eval_set_id=eval_id,
            results={"PK": {"MFO": {**cell, "smin_w": 21.5, "tau_smin_w": 0.71}, "CCO": cell}},
        )
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/metrics.tsv")
        header, *rows = (line.split("\t") for line in resp.text.splitlines())
        assert header[-4:] == ["smin", "tau_smin", "smin_w", "tau_smin_w"]
        shown = {row[1]: dict(zip(header, row, strict=True)) for row in rows}
        assert shown["MFO"]["smin"] == "7.81" and shown["MFO"]["tau_smin_w"] == "0.71"
        # A run without an information-accretion table records no weighted pair.
        assert (shown["CCO"]["smin_w"], shown["CCO"]["tau_smin_w"]) == ("", "")

    def test_result_not_found(self, client):
        c, session = client
        eval_id = uuid4()
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{uuid4()}/metrics.tsv")
        assert resp.status_code == 404

    def test_result_wrong_eval_set(self, client):
        c, session = client
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=uuid4())  # different eval set
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/metrics.tsv")
        assert resp.status_code == 404

    def test_empty_results(self, client):
        c, session = client
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=eval_id, results={})
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/metrics.tsv")
        assert resp.status_code == 200
        lines = resp.text.strip().split("\n")
        assert len(lines) == 1  # header only


# ---------------------------------------------------------------------------
# GET .../results/{result_id}: one result, read when the window page opens its row
# ---------------------------------------------------------------------------


def _stored_result(eval_id):
    """A real row, so the body is what the serialiser writes and not a mock's repr."""
    from datetime import UTC, datetime

    from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult

    return EvaluationResult(
        id=uuid4(),
        evaluation_set_id=eval_id,
        prediction_set_id=uuid4(),
        scoring_config_id=None,
        reranker_model_id=None,
        reranker_config=None,
        job_id=None,
        created_at=datetime(2026, 11, 29, 13, 35, tzinfo=UTC),
        frame=None,
        frame_digest="f-c353408429d4871b759c1072",
        temporal_window=None,
        arms_enabled=None,
        leakage_role=None,
        results={"NK": {"MFO": {"f_micro_w": 0.4405}}, "artifacts": {"keys": ["k"]}},
    )


class TestGetEvaluationResult:
    def test_one_result_is_served_as_the_list_serves_each_row(self, client):
        c, session = client
        eval_id = uuid4()
        result = _stored_result(eval_id)
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}")

        assert resp.status_code == 200
        body = resp.json()
        assert body["id"] == str(result.id)
        assert body["evaluation_set_id"] == str(eval_id)
        assert body["frame_digest"] == "f-c353408429d4871b759c1072"
        assert body["results"]["NK"]["MFO"]["f_micro_w"] == 0.4405
        assert body["results"]["artifacts"] == {"keys": ["k"]}

    def test_a_result_of_another_window_is_not_found(self, client):
        c, session = client
        session.get.return_value = _stored_result(uuid4())

        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/results/{uuid4()}")

        assert resp.status_code == 404

    def test_an_unknown_result_is_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/results/{uuid4()}")

        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET .../results/{result_id}/artifacts.zip (lines 768-785)
# ---------------------------------------------------------------------------


class TestDownloadEvaluationArtifacts:
    def test_success(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=eval_id)
        prefix = f"eval_artifacts/{result.id}/"
        keys = [prefix + "pr_curve.tsv", prefix + "metrics.json"]
        result.results = {"artifacts": {"keys": keys}}
        session.get.return_value = result

        # The store holds every key, and streams its bytes in chunks.
        artifact_store.exists.side_effect = lambda key: key in keys
        artifact_store.iter_chunks.side_effect = lambda key, chunk_size=0: iter(
            [f"content of {key}".encode()]
        )

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts.zip")
        assert resp.status_code == 200
        assert "application/zip" in resp.headers["content-type"]

        import io
        import zipfile

        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            names = zf.namelist()
            assert "pr_curve.tsv" in names
            assert "metrics.json" in names
            assert zf.read("pr_curve.tsv") == f"content of {prefix}pr_curve.tsv".encode()

    def test_result_not_found(self, client_with_artifacts):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{uuid4()}/artifacts.zip")
        assert resp.status_code == 404

    def test_no_artifact_keys(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=eval_id)
        # results blob has no artifacts.keys → 404
        result.results = {}
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts.zip")
        assert resp.status_code == 404
        assert "No artifacts found" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# GET .../results/{result_id}/artifacts/{relpath}
# ---------------------------------------------------------------------------


class TestDownloadOneEvaluationArtifact:
    """One recorded file, with the sha256 the result recorded for it."""

    _RELPATH = "PK/evaluation_best_f_micro_w.tsv"
    _BODY = b"ns\tf_micro_w\nBPO\t0.0981\n"

    def _result(self, eval_id, *, digests: bool):
        result = _make_evaluation_result(eval_set_id=eval_id)
        key = f"eval_artifacts/{result.id}/{self._RELPATH}"
        record: dict = {"keys": [key]}
        if digests:
            record["sha256"] = {key: "ab" * 32}
        result.results = {"artifacts": record}
        return result, key

    def test_it_serves_the_file_with_the_recorded_digest(
        self, client_with_artifacts, artifact_store
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, key = self._result(eval_id, digests=True)
        session.get.return_value = result
        artifact_store.iter_chunks.side_effect = lambda k, chunk_size=0: iter([self._BODY])

        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts/{self._RELPATH}"
        )
        assert resp.status_code == 200
        assert resp.content == self._BODY
        assert resp.headers["x-recorded-sha256"] == "ab" * 32
        assert resp.headers["content-type"].startswith("text/tab-separated-values")
        assert 'filename="evaluation_best_f_micro_w.tsv"' in resp.headers["content-disposition"]
        artifact_store.iter_chunks.assert_called_once_with(key)

    def test_a_result_written_before_the_digests_is_served_without_one(
        self, client_with_artifacts, artifact_store
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, _ = self._result(eval_id, digests=False)
        session.get.return_value = result
        artifact_store.iter_chunks.side_effect = lambda k, chunk_size=0: iter([self._BODY])

        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts/{self._RELPATH}"
        )
        assert resp.status_code == 200
        assert "x-recorded-sha256" not in resp.headers

    @pytest.mark.parametrize("relpath", ["PK/evaluation_all.tsv", "..%2F..%2Fother%2Fkey"])
    def test_a_file_the_result_did_not_record_is_not_served(
        self, client_with_artifacts, artifact_store, relpath
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, _ = self._result(eval_id, digests=True)
        session.get.return_value = result

        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts/{relpath}"
        )
        assert resp.status_code == 404
        assert "recorded no file" in resp.json()["detail"]
        artifact_store.iter_chunks.assert_not_called()

    def test_a_result_of_another_window_is_not_served(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        result, _ = self._result(uuid4(), digests=True)
        session.get.return_value = result

        resp = c.get(
            f"/annotations/evaluation-sets/{uuid4()}/results/{result.id}/artifacts/{self._RELPATH}"
        )
        assert resp.status_code == 404
        assert resp.json()["detail"] == "EvaluationResult not found"
        artifact_store.iter_chunks.assert_not_called()


# ---------------------------------------------------------------------------
# A result written since 2026-11-30: its inputs shared, its prediction file rebuilt
# ---------------------------------------------------------------------------


class TestTheFilesOfAResultThatStoresItsInputsOnce:
    """The zip and the single-file route read the shared inputs and rebuild the predictions."""

    _BEST = b"ns\tf_micro_w\nBPO\t0.0981\n"
    _TRUTH = b"P3\tGO:0000003\n"
    _PREDICTIONS = b"P3\tGO:0000003\t0.5000\n"

    @staticmethod
    def _sha(body: bytes) -> str:
        import hashlib

        return hashlib.sha256(body).hexdigest()

    def _result(self, eval_id, artifact_store, monkeypatch, *, rebuilt: bytes | None = None):
        from protea.core.operations import _evaluation_input_rebuild as rebuild

        result = _make_evaluation_result(eval_set_id=eval_id)
        owned = f"eval_artifacts/{result.id}/PK/evaluation_best_f_micro_w.tsv"
        shared = f"eval_inputs/{self._sha(self._TRUTH)}"
        result.results = {
            "artifacts": {
                "keys": [owned],
                "sha256": {owned: self._sha(self._BEST)},
                "shared_inputs": {"gt_PK.tsv": {"key": shared, "sha256": self._sha(self._TRUTH)}},
                "rebuilt_on_demand": {"predictions/predictions.tsv": self._sha(self._PREDICTIONS)},
            }
        }
        objects = {owned: self._BEST, shared: self._TRUTH}
        artifact_store.exists.side_effect = lambda key: key in objects
        artifact_store.iter_chunks.side_effect = lambda key, chunk_size=0: iter([objects[key]])
        written: list[str] = []

        def write(_sources, relpath, dest):
            written.append(relpath)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(self._PREDICTIONS if rebuilt is None else rebuilt)

        monkeypatch.setattr(rebuild.RebuildSources, "write", write)
        return result, owned, shared, written

    def test_the_zip_holds_the_runs_files_the_shared_inputs_and_the_rebuilt_predictions(
        self, client_with_artifacts, artifact_store, monkeypatch
    ):
        import io
        import zipfile

        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, _, _, written = self._result(eval_id, artifact_store, monkeypatch)
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts.zip")

        assert resp.status_code == 200
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            assert zf.read("PK/evaluation_best_f_micro_w.tsv") == self._BEST
            assert zf.read("gt_PK.tsv") == self._TRUTH
            assert zf.read("predictions/predictions.tsv") == self._PREDICTIONS
        assert written == ["predictions/predictions.tsv"]

    def test_the_zip_is_refused_when_a_rebuilt_file_is_not_the_one_recorded(
        self, client_with_artifacts, artifact_store, monkeypatch
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        other = b"P3\tGO:0000003\t0.9000\n"
        result, *_ = self._result(eval_id, artifact_store, monkeypatch, rebuilt=other)
        session.get.return_value = result

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts.zip")

        assert resp.status_code == 409
        detail = resp.json()["detail"]
        assert "predictions/predictions.tsv" in detail
        assert self._sha(other) in detail and self._sha(self._PREDICTIONS) in detail

    def test_one_rebuilt_file_is_served_with_the_digest_the_result_recorded(
        self, client_with_artifacts, artifact_store, monkeypatch
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, *_ = self._result(eval_id, artifact_store, monkeypatch)
        session.get.return_value = result

        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/results/{result.id}"
            "/artifacts/predictions/predictions.tsv"
        )

        assert resp.status_code == 200
        assert resp.content == self._PREDICTIONS
        assert resp.headers["x-recorded-sha256"] == self._sha(self._PREDICTIONS)

    def test_one_shared_input_is_served_from_its_shared_key(
        self, client_with_artifacts, artifact_store, monkeypatch
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, _, shared, written = self._result(eval_id, artifact_store, monkeypatch)
        session.get.return_value = result

        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/results/{result.id}/artifacts/gt_PK.tsv"
        )

        assert resp.status_code == 200
        assert resp.content == self._TRUTH
        artifact_store.iter_chunks.assert_called_once_with(shared)
        assert written == []

    def test_deleting_the_result_deletes_its_own_files_and_no_shared_input(
        self, client_with_artifacts, artifact_store, monkeypatch
    ):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result, owned, shared, _ = self._result(eval_id, artifact_store, monkeypatch)
        session.get.return_value = result

        resp = c.delete(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}")

        assert resp.status_code == 204
        deleted = {call.args[0] for call in artifact_store.delete.call_args_list}
        assert deleted == {owned}
        assert shared not in deleted


# ---------------------------------------------------------------------------
# GET .../paired-comparisons
# ---------------------------------------------------------------------------


class TestListPairedComparisons:
    def test_it_lists_the_windows_comparisons(self, client):
        from datetime import UTC, datetime

        c, session = client
        eval_id, a, b = uuid4(), uuid4(), uuid4()
        session.get.return_value = _make_evaluation_set(eval_id=eval_id)
        session.query.return_value.filter.return_value.__iter__.return_value = iter([(a,), (b,)])
        session.execute.return_value.mappings.return_value = [
            {
                "job_id": "j1",
                "evaluation_result_id": str(a),
                "baseline_evaluation_result_id": str(b),
                "finished_at": datetime(2026, 11, 21, tzinfo=UTC),
                "result": {"method_axis": [], "panels": {"NK:BPO": {"delta": 0.01, "x": 1}}},
            }
        ]

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/paired-comparisons")
        assert resp.status_code == 200
        (shown,) = resp.json()
        assert shown["job_id"] == "j1" and shown["method_axis"] == []
        assert shown["panels"]["NK:BPO"]["delta"] == 0.01
        assert "x" not in shown["panels"]["NK:BPO"]

    def test_a_missing_window_is_not_found(self, client):
        c, session = client
        session.get.return_value = None
        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/paired-comparisons")
        assert resp.status_code == 404

    def test_half_a_stratum_is_refused(self, client):
        c, _ = client
        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/paired-comparisons?axis=homology")
        assert resp.status_code == 422

    def test_a_band_outside_the_vocabulary_is_refused(self, client):
        c, _ = client
        resp = c.get(
            f"/annotations/evaluation-sets/{uuid4()}/paired-comparisons?axis=homology&band=close"
        )
        assert resp.status_code == 422
        assert "not one of" in resp.json()["detail"]

    def test_a_band_reaches_the_listing_as_asked(self, client):
        c, session = client
        eval_id, a = uuid4(), uuid4()
        session.get.return_value = _make_evaluation_set(eval_id=eval_id)
        session.query.return_value.filter.return_value.__iter__.return_value = iter([(a,)])
        session.execute.return_value.mappings.return_value = []
        resp = c.get(
            f"/annotations/evaluation-sets/{eval_id}/paired-comparisons?axis=homology&band=%3E90"
        )
        assert resp.status_code == 200
        params = session.execute.call_args.args[1]
        assert params["stratum"] == '{"homology": ">90"}'


# ---------------------------------------------------------------------------
# GET .../results (lines 800-809)
# ---------------------------------------------------------------------------


class TestListEvaluationResults:
    def test_success(self, client):
        c, session = client
        eval_id = uuid4()
        ev = _make_evaluation_set(eval_id=eval_id)
        result = _make_evaluation_result(eval_set_id=eval_id, scoring_id=uuid4(), job_id=uuid4())

        # First call: session.get(EvaluationSet, eval_id) returns ev
        session.get.return_value = ev
        session.query.return_value.filter.return_value.order_by.return_value.all.return_value = [
            result
        ]

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["id"] == str(result.id)

    def test_eval_set_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/evaluation-sets/{uuid4()}/results")
        assert resp.status_code == 404

    def test_empty_results(self, client):
        c, session = client
        eval_id = uuid4()
        ev = _make_evaluation_set(eval_id=eval_id)
        session.get.return_value = ev
        session.query.return_value.filter.return_value.order_by.return_value.all.return_value = []

        resp = c.get(f"/annotations/evaluation-sets/{eval_id}/results")
        assert resp.status_code == 200
        assert resp.json() == []


# ---------------------------------------------------------------------------
# DELETE .../results/{result_id} (lines 834-845)
# ---------------------------------------------------------------------------


class TestDeleteEvaluationResult:
    def test_success(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=eval_id)
        keys = [f"eval_artifacts/{result.id}/NK/output.tsv"]
        result.results = {"artifacts": {"keys": keys}}
        session.get.return_value = result

        resp = c.delete(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}")
        assert resp.status_code == 204
        session.delete.assert_called_once_with(result)
        deleted_keys = {call.args[0] for call in artifact_store.delete.call_args_list}
        assert keys[0] in deleted_keys

    def test_not_found(self, client_with_artifacts):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        session.get.return_value = None

        resp = c.delete(f"/annotations/evaluation-sets/{eval_id}/results/{uuid4()}")
        assert resp.status_code == 404

    def test_wrong_eval_set(self, client_with_artifacts):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=uuid4())
        session.get.return_value = result

        resp = c.delete(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}")
        assert resp.status_code == 404

    def test_no_artifact_keys(self, client_with_artifacts, artifact_store):
        c, session, _ = client_with_artifacts
        eval_id = uuid4()
        result = _make_evaluation_result(eval_set_id=eval_id)
        result.results = {}  # no artifacts.keys → store.delete never called
        session.get.return_value = result

        resp = c.delete(f"/annotations/evaluation-sets/{eval_id}/results/{result.id}")
        assert resp.status_code == 204
        artifact_store.delete.assert_not_called()


# ---------------------------------------------------------------------------
# GET /annotations/snapshots/{snapshot_id}/subgraph (lines 859-927)
# ---------------------------------------------------------------------------


class TestGetGoSubgraph:
    def _make_go_term(self, db_id, go_id, name="term", aspect="F"):
        t = MagicMock()
        t.id = db_id
        t.go_id = go_id
        t.name = name
        t.aspect = aspect
        t.ontology_snapshot_id = None
        return t

    def _make_rel(self, child_id, parent_id, relation_type="is_a"):
        r = MagicMock()
        r.child_go_term_id = child_id
        r.parent_go_term_id = parent_id
        r.relation_type = relation_type
        r.ontology_snapshot_id = None
        return r

    def test_basic_subgraph(self, client):
        c, session = client
        snap_id = uuid4()
        snap = _make_snapshot(snap_id=snap_id)

        seed = self._make_go_term(1, "GO:0003674", "molecular_function")
        parent = self._make_go_term(2, "GO:0005488", "binding")
        rel = self._make_rel(1, 2, "is_a")

        # session.get for snapshot
        session.get.return_value = snap
        # session.query(GOTerm).filter(...).all() for seed terms
        # session.query(GOTermRelationship).filter(...).all() for rels
        # session.query(GOTerm).filter(...).all() for parents
        query_mock = session.query.return_value
        filter_mock = query_mock.filter.return_value
        filter_mock.all.side_effect = [
            [seed],  # seed terms query
            [rel],  # first BFS level relationships
            [parent],  # parent terms fetch
            [],  # second BFS level relationships (no more)
        ]

        resp = c.get(f"/annotations/snapshots/{snap_id}/subgraph?go_ids=GO:0003674")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["nodes"]) == 2
        assert len(data["edges"]) == 1
        # Check that the seed term is marked as is_query
        seed_node = [n for n in data["nodes"] if n["go_id"] == "GO:0003674"][0]
        assert seed_node["is_query"] is True
        parent_node = [n for n in data["nodes"] if n["go_id"] == "GO:0005488"][0]
        assert parent_node["is_query"] is False

    def test_snapshot_not_found(self, client):
        c, session = client
        session.get.return_value = None

        resp = c.get(f"/annotations/snapshots/{uuid4()}/subgraph?go_ids=GO:0003674")
        assert resp.status_code == 404

    def test_no_matching_terms_returns_empty(self, client):
        c, session = client
        snap = _make_snapshot()
        session.get.return_value = snap
        session.query.return_value.filter.return_value.all.return_value = []

        resp = c.get(f"/annotations/snapshots/{snap.id}/subgraph?go_ids=GO:9999999")
        assert resp.status_code == 200
        data = resp.json()
        assert data == {"nodes": [], "edges": []}

    def test_multiple_go_ids(self, client):
        c, session = client
        snap = _make_snapshot()
        session.get.return_value = snap

        t1 = self._make_go_term(1, "GO:0003674")
        t2 = self._make_go_term(2, "GO:0008150")

        query_mock = session.query.return_value
        filter_mock = query_mock.filter.return_value
        filter_mock.all.side_effect = [
            [t1, t2],  # seed terms
            [],  # no relationships
        ]

        resp = c.get(f"/annotations/snapshots/{snap.id}/subgraph?go_ids=GO:0003674,GO:0008150")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["nodes"]) == 2
        assert data["edges"] == []

    def test_bfs_stops_when_frontier_empty(self, client):
        """After one BFS level with parents, next level has rels but no new parents -> frontier empty -> break (line 887)."""
        c, session = client
        snap = _make_snapshot()
        session.get.return_value = snap

        seed = self._make_go_term(1, "GO:0003674")
        parent = self._make_go_term(2, "GO:0005488")
        rel1 = self._make_rel(1, 2, "is_a")

        query_mock = session.query.return_value
        filter_mock = query_mock.filter.return_value
        filter_mock.all.side_effect = [
            [seed],  # seed terms
            [rel1],  # first BFS: rel from 1->2
            [parent],  # fetch parent 2
            [],  # second BFS: no rels from frontier {2}
        ]

        resp = c.get(f"/annotations/snapshots/{snap.id}/subgraph?go_ids=GO:0003674&depth=5")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["nodes"]) == 2


# ---------------------------------------------------------------------------
# Information Accretion
# ---------------------------------------------------------------------------


class _IaSet:
    """A stand-in for the ORM row, carrying only what the service reads."""

    def __init__(self, *, sha="abc", uri="s3://protea/ia/x/IA.tsv"):
        from uuid import uuid4 as _u

        self.id = _u()
        self.ontology_snapshot_id = _u()
        self.annotation_set_id = _u()
        self.evidence_regime = "experimental"
        self.content_sha256 = sha
        self.artifact_uri = uri
        self.term_count = 39906
        self.nonzero_count = 39840
        self.ia_max = 14.59
        self.ia_mean = 5.2
        self.created_at = None


class TestTheIaDownloadVerifiesWhatItHandsOut:
    """``_evaluation_artifacts`` refuses to SCORE against drifted bytes.

    A download that skipped the same check would hand out the one copy nobody
    validated, and the caller would have no way to tell: an IA table looks
    exactly as plausible whether or not it is the one the row describes.
    """

    def test_matching_bytes_are_served(self):
        import hashlib

        from protea.services.annotations_service import fetch_information_accretion_tsv

        data = b"GO:0000001\t0.0\n"
        ia = _IaSet(sha=hashlib.sha256(data).hexdigest())
        session, store = MagicMock(), MagicMock()
        session.get.side_effect = [ia, MagicMock(source_published_at=None)]
        store.get.return_value = data
        assert fetch_information_accretion_tsv(session, ia.id, store=store) == data

    def test_drifted_bytes_are_refused_and_name_both_hashes(self):
        from protea.services.annotations_service import (
            AnnotationsServiceError,
            fetch_information_accretion_tsv,
        )

        ia = _IaSet(sha="0" * 64)
        session, store = MagicMock(), MagicMock()
        session.get.side_effect = [ia, MagicMock(source_published_at=None)]
        store.get.return_value = b"otra cosa"
        with pytest.raises(AnnotationsServiceError) as e:
            fetch_information_accretion_tsv(session, ia.id, store=store)
        assert "0" * 64 in str(e.value), "a mismatch has to name what was expected"
        assert "drifted" in str(e.value)

    def test_a_set_that_does_not_resolve_is_a_404_at_the_boundary(self):
        from protea.services.annotations_service import (
            EntityNotFoundError,
            fetch_information_accretion_tsv,
        )

        session = MagicMock()
        session.get.return_value = None
        with pytest.raises(EntityNotFoundError):
            fetch_information_accretion_tsv(session, uuid4(), store=MagicMock())


class TestTheIaRoutesDoNotHandOutTheHoldout:
    """Same reasoning as the public stats page that was serving release 235.

    An IA table is a fact about its release, so handing one out past the mark
    hands out the holdout. The waiver that lets a window read past it is a
    deliberate act recorded in one place, not something a download performs.
    """

    def test_a_set_past_the_mark_is_refused(self):
        from datetime import timedelta

        from protea.core.split_registry import BOARD_MARK, release
        from protea.services.annotations_service import (
            HoldoutArtifactError,
            fetch_information_accretion_tsv,
        )

        despues = release(BOARD_MARK).published + timedelta(days=1)
        ia = _IaSet()
        session = MagicMock()
        session.get.side_effect = [ia, MagicMock(source_published_at=despues)]
        with pytest.raises(HoldoutArtifactError) as e:
            fetch_information_accretion_tsv(session, ia.id, store=MagicMock())
        assert BOARD_MARK in str(e.value), "the refusal says which mark it is enforcing"

    def test_a_set_exactly_at_the_mark_is_served(self):
        """The mark is the last release that informs, not the first that does not."""
        import hashlib

        from protea.core.split_registry import BOARD_MARK, release
        from protea.services.annotations_service import fetch_information_accretion_tsv

        data = b"GO:0000001\t0.0\n"
        ia = _IaSet(sha=hashlib.sha256(data).hexdigest())
        session, store = MagicMock(), MagicMock()
        session.get.side_effect = [
            ia,
            MagicMock(source_published_at=release(BOARD_MARK).published),
        ]
        store.get.return_value = data
        assert fetch_information_accretion_tsv(session, ia.id, store=store) == data

    def test_the_waiver_path_exists_and_is_explicit(self):
        """Not a back door: a caller that already holds the waiver can pass it.

        The point is that it cannot happen by accident, not that it cannot
        happen. ``include_past_mark`` defaults to False and no route sets it.
        """
        import inspect

        from protea.api.routers.annotations import evaluation_sets as mod
        from protea.services.annotations_service import fetch_information_accretion_tsv

        firma = inspect.signature(fetch_information_accretion_tsv)
        assert firma.parameters["include_past_mark"].default is False
        assert "include_past_mark" not in inspect.getsource(mod.download_information_accretion_tsv)

    def test_the_listing_hides_them_too(self):
        """A listing that named them would leak which releases exist past the mark."""
        import inspect

        from protea.services.annotations_service import (
            list_information_accretion_sets_data,
        )

        src = inspect.getsource(list_information_accretion_sets_data)
        assert "include_past_mark" in src and "source_published_at" in src
        assert (
            inspect.signature(list_information_accretion_sets_data)
            .parameters["include_past_mark"]
            .default
            is False
        )
