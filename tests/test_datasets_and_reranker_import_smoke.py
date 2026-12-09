"""Smoke tests for the PROTEA ↔ protea-reranker-lab decoupling surface.

Exercises the three HTTP boundaries that the lab drives against PROTEA:

* ``POST /datasets`` — enqueues an ``export_research_dataset`` job. Does
  not run the operation; just confirms validation, duplicate rejection,
  and AMQP publish.
* ``GET /datasets`` / ``GET /datasets/{id_or_name}`` — read path used by
  the lab's ``pull_dataset.py``.
* ``POST /reranker-models/import-by-reference`` — lab registers a
  pre-uploaded booster; PROTEA persists a ``RerankerModel`` row linked
  to its ``Dataset``.
* ``POST /reranker-models/import`` — multipart variant; PROTEA uploads
  the booster through its artifact store.

No live stack is required: FastAPI ``TestClient`` drives a minimal in-
process app wired to a MagicMock session and a fake artifact store.
"""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from protea.api.routers.datasets import router as datasets_router
from protea.api.routers.reranker_models import router as reranker_models_router

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


@contextmanager
def _scope(session):
    yield session


def _make_dataset_row(
    *,
    name="bench-v1-K5",
    backend="local",
    train_uri="file:///tmp/bench-v1-K5/train.parquet",
    eval_uri="file:///tmp/bench-v1-K5/eval.parquet",
    manifest_uri="file:///tmp/bench-v1-K5/manifest.json",
):
    ds = MagicMock()
    ds.id = uuid.uuid4()
    ds.name = name
    ds.operation = "export_research_dataset"
    ds.job_id = None
    ds.storage_backend = backend
    ds.key_prefix = f"datasets/{name}/"
    ds.train_uri = train_uri
    ds.eval_uri = eval_uri
    ds.manifest_uri = manifest_uri
    ds.schema_sha = "abc123def456"
    ds.manifest_sha = "f" * 64
    ds.n_train_rows = 12345
    ds.n_eval_rows = 678
    ds.k = 5
    ds.annotation_source = "goa"
    ds.embedding_config_id = uuid.uuid4()
    ds.ontology_snapshot_id = uuid.uuid4()
    ds.train_snapshot_pairs = ["v160-v165", "v165-v170"]
    ds.eval_snapshot_pair = "v220-v230"
    ds.producer_version = "0.1.0"
    ds.producer_git_sha = "deadbeef"
    ds.meta = {}
    ds.created_at = datetime(2026, 4, 20, tzinfo=UTC)
    return ds


# ---------------------------------------------------------------------------
# /datasets — enqueue, list, lookup
# ---------------------------------------------------------------------------


@pytest.fixture()
def datasets_client():
    session = MagicMock()

    # Simulate SQLAlchemy's primary-key default: when the router adds a Job
    # instance, stamp a real UUID on it so ``job.id`` post-``flush`` returns
    # something that actually round-trips through ``UUID(...)``.
    def _stamp(obj):
        if getattr(obj, "id", None) is None or isinstance(obj.id, MagicMock):
            obj.id = uuid.uuid4()

    session.add.side_effect = _stamp

    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.state.amqp_url = "amqp://stub"
    app.include_router(datasets_router)

    with (
        patch(
            "protea.api.routers.datasets.session_scope",
            side_effect=lambda _: _scope(session),
        ),
        patch("protea.api.routers.datasets.publish_job") as publish,
    ):
        yield TestClient(app, raise_server_exceptions=True), session, publish


class TestDatasetsRouter:
    def _valid_body(self, **overrides):
        body = {
            "output_name": "bench-v1-K5",
            "embedding_config_id": str(uuid.uuid4()),
            "ontology_snapshot_id": str(uuid.uuid4()),
            "train_versions": [160, 165, 170],
            "test_versions": [230],
            "k": 5,
        }
        body.update(overrides)
        return body

    def test_post_enqueues_training_job(self, datasets_client):
        client, session, publish = datasets_client
        # No duplicate — initial conflict check returns None
        session.query.return_value.filter.return_value.first.return_value = None

        resp = client.post("/datasets", json=self._valid_body())
        assert resp.status_code == 200, resp.text

        body = resp.json()
        assert body["queue"] == "protea.training"
        assert body["status"] == "queued"
        uuid.UUID(body["job_id"])  # valid UUID

        # Job + JobEvent persisted, publish_job invoked with the right queue
        assert session.add.call_count >= 2
        assert publish.call_count == 1
        publish_args = publish.call_args
        assert publish_args[0][0] == "amqp://stub"
        assert publish_args[0][1] == "protea.training"

    def test_post_rejects_duplicate_name(self, datasets_client):
        client, session, publish = datasets_client
        # Name already exists
        session.query.return_value.filter.return_value.first.return_value = (uuid.uuid4(),)

        resp = client.post("/datasets", json=self._valid_body())
        assert resp.status_code == 409
        assert "already exists" in resp.json()["detail"]
        publish.assert_not_called()

    def test_post_rejects_too_few_train_versions(self, datasets_client):
        client, _, publish = datasets_client
        resp = client.post("/datasets", json=self._valid_body(train_versions=[160]))
        assert resp.status_code == 422
        publish.assert_not_called()

    def test_get_list_returns_dataset_dicts(self, datasets_client):
        client, session, _ = datasets_client
        rows = [_make_dataset_row(name=n) for n in ("bench-A", "bench-B")]
        q = session.query.return_value
        q.order_by.return_value.limit.return_value.all.return_value = rows

        resp = client.get("/datasets")
        assert resp.status_code == 200
        payload = resp.json()
        assert [d["name"] for d in payload] == ["bench-A", "bench-B"]
        assert payload[0]["storage_backend"] == "local"
        assert payload[0]["k"] == 5

    def test_after_cursor_filters_by_created_at(self, datasets_client):
        """T4.2: ``after`` query param adds a ``created_at < after`` clause."""
        client, session, _ = datasets_client
        rows = [_make_dataset_row(name="bench-A")]
        q = session.query.return_value
        q.filter.return_value = q
        q.order_by.return_value.limit.return_value.all.return_value = rows

        cursor = "2026-04-01T10:00:00Z"
        resp = client.get(f"/datasets?after={cursor}")

        assert resp.status_code == 200
        # The handler calls filter() once for the cursor (no name_like /
        # embedding_config_id filters in this test) so call_count is 1.
        assert q.filter.call_count == 1

    def test_invalid_after_cursor_returns_422(self, datasets_client):
        client, _, _ = datasets_client
        c = TestClient(client.app, raise_server_exceptions=False)
        resp = c.get("/datasets?after=not-a-datetime")
        assert resp.status_code == 422

    def test_get_by_name_resolves_non_uuid(self, datasets_client):
        client, session, _ = datasets_client
        row = _make_dataset_row(name="bench-by-name")
        # First lookup (UUID path) raises ValueError on ``UUID("bench-by-name")``,
        # then name path returns the row.
        session.query.return_value.filter.return_value.first.return_value = row

        resp = client.get("/datasets/bench-by-name")
        assert resp.status_code == 200
        assert resp.json()["name"] == "bench-by-name"

    def test_get_by_name_404(self, datasets_client):
        client, session, _ = datasets_client
        session.get.return_value = None
        session.query.return_value.filter.return_value.first.return_value = None

        resp = client.get("/datasets/missing")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# /datasets/import-by-reference — lab side dump registration without job
# ---------------------------------------------------------------------------


class TestDatasetsImportByReference:
    """LB.1: pre-staged datasets register via the by-reference endpoint.

    Unlike ``POST /datasets`` (which enqueues
    ``export_research_dataset``), the by-reference path inserts a
    Dataset row directly. No Job is created and ``publish_job`` is
    never called.
    """

    def _valid_body(self, **overrides):
        body = {
            "name": "bench-v1-K5-v226-lineage-prostt5",
            "storage_backend": "local",
            "key_prefix": "datasets/bench-v1-K5-v226-lineage-prostt5/",
            "train_uri": "file:///tmp/bench/train.parquet",
            "eval_uri": "file:///tmp/bench/eval.parquet",
            "manifest_uri": "file:///tmp/bench/manifest.json",
            "schema_sha": "6d97a624b8a7",
            "manifest_sha": "f" * 64,
            "k": 5,
            "annotation_source": "goa",
            "n_train_rows": 24351779,
            "n_eval_rows": 1066859,
            "embedding_config_id": str(uuid.uuid4()),
            "ontology_snapshot_id": str(uuid.uuid4()),
            "train_snapshot_pairs": ["v220-v226"],
            "eval_snapshot_pair": "v226-v230",
            "producer_version": "0.8.0",
            "producer_git_sha": "059db1907c5208a965238e8e6682184fb83537be",
            "external_source": "protea-reranker-lab@059db19",
            "force": False,
        }
        body.update(overrides)
        return body

    def test_post_persists_row_without_enqueueing(self, datasets_client):
        client, session, publish = datasets_client
        # The handler issues three reads: duplicate-name check (None),
        # embedding_config FK (resolves to a row), ontology_snapshot FK
        # (resolves to a row). Use a side_effect cycle to feed those.
        first_returns = iter([None, MagicMock(), MagicMock()])
        session.query.return_value.filter.return_value.first.side_effect = lambda: next(
            first_returns
        )

        resp = client.post("/datasets/import-by-reference", json=self._valid_body())
        assert resp.status_code == 201, resp.text

        body = resp.json()
        assert body["name"] == "bench-v1-K5-v226-lineage-prostt5"
        assert body["schema_sha"] == "6d97a624b8a7"
        uuid.UUID(body["id"])

        # No queue interaction
        publish.assert_not_called()
        # The Dataset row was added
        assert session.add.called

    def test_post_rejects_duplicate_name_without_force(self, datasets_client):
        client, session, publish = datasets_client
        # First query is the duplicate name check, returns an existing row.
        session.query.return_value.filter.return_value.first.return_value = MagicMock(
            id=uuid.uuid4()
        )

        resp = client.post(
            "/datasets/import-by-reference",
            json=self._valid_body(force=False),
        )
        assert resp.status_code == 409
        assert "already exists" in resp.json()["detail"]
        publish.assert_not_called()

    def test_post_with_force_evicts_existing(self, datasets_client):
        client, session, publish = datasets_client
        existing = MagicMock(id=uuid.uuid4())
        # Duplicate check returns the existing row; FK lookups return
        # arbitrary MagicMocks (non-None) so the FKs are kept.
        first_returns = iter([existing, MagicMock(), MagicMock()])
        session.query.return_value.filter.return_value.first.side_effect = lambda: next(
            first_returns
        )

        resp = client.post(
            "/datasets/import-by-reference",
            json=self._valid_body(force=True),
        )
        assert resp.status_code == 201, resp.text
        # Existing row was deleted; new row added.
        session.delete.assert_called_once_with(existing)
        assert session.add.called
        publish.assert_not_called()

    def test_post_rejects_missing_required_fields(self, datasets_client):
        client, _, publish = datasets_client
        body = self._valid_body()
        del body["schema_sha"]

        resp = client.post("/datasets/import-by-reference", json=body)
        assert resp.status_code == 422
        publish.assert_not_called()

    def test_post_rejects_invalid_uuid_for_fk(self, datasets_client):
        client, session, _ = datasets_client
        # Duplicate-name check returns None so we reach FK resolution.
        session.query.return_value.filter.return_value.first.return_value = None

        c = TestClient(client.app, raise_server_exceptions=False)
        resp = c.post(
            "/datasets/import-by-reference",
            json=self._valid_body(embedding_config_id="not-a-uuid"),
        )
        assert resp.status_code == 422

    def test_post_nulls_optional_fks_when_missing(self, datasets_client):
        client, session, publish = datasets_client
        # All filter().first() lookups (duplicate check + both FK lookups)
        # return None; the handler must still insert the row but with
        # NULL FKs.
        session.query.return_value.filter.return_value.first.return_value = None

        resp = client.post(
            "/datasets/import-by-reference",
            json=self._valid_body(),
        )
        assert resp.status_code == 201, resp.text
        publish.assert_not_called()
        # Row should still be added even though FKs resolved to None
        assert session.add.called


# ---------------------------------------------------------------------------
# /reranker-models — import paths
# ---------------------------------------------------------------------------


@pytest.fixture()
def reranker_client(tmp_path):
    session = MagicMock()
    # No duplicate name
    session.query.return_value.filter.return_value.first.return_value = None

    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.include_router(reranker_models_router)

    fake_settings = MagicMock()
    fake_settings.storage_backend = "local"

    fake_store = MagicMock()
    fake_store.put.side_effect = lambda key, _bytes: f"file:///fake/{key}"

    with (
        patch(
            "protea.api.routers.reranker_models.session_scope",
            side_effect=lambda _: _scope(session),
        ),
        patch(
            "protea.api.routers.reranker_models.load_settings",
            return_value=fake_settings,
        ),
        patch(
            "protea.api.routers.reranker_models.get_artifact_store",
            return_value=fake_store,
        ),
    ):
        yield TestClient(app, raise_server_exceptions=True), session, fake_store


class TestRerankerModelsImport:
    def _spec_yaml(self, cell="pk-bpo"):
        return f"training:\n  cell: {cell}\n"

    def _run_json(self, run_id="run-abc", dataset_name="bench-v1-K5"):
        return {
            "run_id": run_id,
            "features": {"families_enabled": ["knn"], "drop_features": []},
            "dataset": {
                "name": dataset_name,
                "schema_sha": "abc123def456",
                "embedding_config_id": str(uuid.uuid4()),
                "ontology_snapshot_id": str(uuid.uuid4()),
            },
            "metrics": {"fmax": 0.42},
            "feature_importance": {"distance": 0.5},
        }

    def test_import_multipart_persists_row(self, reranker_client):
        client, session, store = reranker_client
        files = {
            "model_file": ("model.txt", b"tree\n--\n", "text/plain"),
            "spec_yaml": ("spec.yaml", self._spec_yaml().encode(), "text/yaml"),
            "run_json": (
                "run.json",
                json.dumps(self._run_json()).encode(),
                "application/json",
            ),
        }
        resp = client.post("/reranker-models/import", files=files)
        assert resp.status_code == 201, resp.text

        body = resp.json()
        assert body["name"] == "run-abc"
        assert body["artifact_uri"].endswith("rerankers/run-abc/model.txt")
        assert body["storage_backend"] == "local"

        # Booster was uploaded + RerankerModel row persisted
        store.put.assert_called_once()
        assert session.add.call_count == 1

    def test_import_by_reference_persists_row(self, reranker_client):
        client, session, store = reranker_client
        resp = client.post(
            "/reranker-models/import-by-reference",
            json={
                "artifact_uri": "s3://protea/rerankers/run-xyz/model.txt",
                "spec_yaml": self._spec_yaml("lk-mfo"),
                "run": self._run_json(run_id="run-xyz"),
            },
        )
        assert resp.status_code == 201, resp.text

        body = resp.json()
        assert body["name"] == "run-xyz"
        assert body["artifact_uri"] == "s3://protea/rerankers/run-xyz/model.txt"

        # By-reference path must NOT hit the store
        store.put.assert_not_called()
        assert session.add.call_count == 1

    def test_import_persists_feature_selection_block(self, reranker_client):
        client, session, _ = reranker_client
        resp = client.post(
            "/reranker-models/import-by-reference",
            json={
                "artifact_uri": "s3://protea/rerankers/run-fs/model.txt",
                "spec_yaml": self._spec_yaml(),
                "run": {
                    "run_id": "run-fs",
                    "features": {
                        "families_enabled": None,
                        "families_available": ["knn", "lineage"],
                        "drop_features": ["length"],
                        "feature_count": 55,
                    },
                    "dataset": {"name": "bench-v1-K5"},
                    "feature_importance": {"distance": 0.5},
                },
            },
        )
        assert resp.status_code == 201, resp.text
        added_model = session.add.call_args[0][0]
        fs = added_model.metrics["__feature_selection__"]
        assert fs["families_enabled"] is None
        assert fs["families_available"] == ["knn", "lineage"]
        assert fs["drop_features"] == ["length"]
        assert fs["feature_count"] == 55

    def test_duplicate_name_conflicts_without_force(self, reranker_client):
        client, session, _ = reranker_client
        session.query.return_value.filter.return_value.first.return_value = MagicMock(
            id=uuid.uuid4()
        )
        resp = client.post(
            "/reranker-models/import-by-reference",
            json={
                "artifact_uri": "s3://protea/rerankers/run-dup/model.txt",
                "spec_yaml": self._spec_yaml(),
                "run": self._run_json(run_id="run-dup"),
            },
        )
        assert resp.status_code == 409
        assert "already exists" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# GET /datasets/{id}/stats  and  GET /datasets/{id}/download
# ---------------------------------------------------------------------------


@contextmanager
def _scope_ctx(session):
    yield session


@pytest.fixture()
def datasets_detail_client():
    """Client fixture that includes app.state.settings for download/stats endpoints."""
    session = MagicMock()

    fake_settings = MagicMock()
    fake_settings.storage_backend = "local"
    fake_settings.minio_endpoint = None

    app = FastAPI()
    app.state.session_factory = MagicMock()
    app.state.amqp_url = "amqp://stub"
    app.state.settings = fake_settings
    app.include_router(datasets_router)

    with (
        patch(
            "protea.api.routers.datasets.session_scope",
            side_effect=lambda _: _scope_ctx(session),
        ),
        patch("protea.api.routers.datasets.publish_job"),
    ):
        yield TestClient(app, raise_server_exceptions=True), session, fake_settings


class TestDatasetStats:
    def _make_ds(self, snap_id=None):
        ds = _make_dataset_row()
        ds.ontology_snapshot_id = snap_id or uuid.uuid4()
        ds.meta = {"aspect_stats": {"bpo": {"proteins": 100, "go_terms": 50, "annotations": 200}}}
        return ds

    def test_stats_served_from_meta_cache(self, datasets_detail_client):
        client, session, _ = datasets_detail_client
        ds = self._make_ds()
        session.get.return_value = ds

        resp = client.get(f"/datasets/{ds.id}/stats")
        assert resp.status_code == 200
        body = resp.json()
        assert body["aspect_stats"]["bpo"]["proteins"] == 100

    def test_stats_empty_when_no_snapshot(self, datasets_detail_client):
        client, session, _ = datasets_detail_client
        ds = _make_dataset_row()
        ds.ontology_snapshot_id = None
        ds.meta = {}
        session.get.return_value = ds

        resp = client.get(f"/datasets/{ds.id}/stats")
        assert resp.status_code == 200
        assert resp.json()["aspect_stats"] == {}

    def test_stats_404_for_unknown_id(self, datasets_detail_client):
        client, session, _ = datasets_detail_client
        session.get.return_value = None

        resp = client.get(f"/datasets/{uuid.uuid4()}/stats")
        assert resp.status_code == 404


class TestDatasetDownload:
    def test_download_422_for_bad_artifact(self, datasets_detail_client):
        client, session, _ = datasets_detail_client
        ds = _make_dataset_row()
        session.get.return_value = ds

        resp = client.get(f"/datasets/{ds.id}/download?artifact=bad")
        assert resp.status_code == 422

    def test_download_local_streams_file(self, datasets_detail_client, tmp_path):
        client, session, fake_settings = datasets_detail_client
        fake_settings.storage_backend = "local"

        content = b"PAR1 fake parquet bytes"
        p = tmp_path / "manifest.json"
        p.write_bytes(content)

        ds = _make_dataset_row()
        ds.storage_backend = "local"
        ds.manifest_uri = f"file://{p.as_posix()}"
        session.get.return_value = ds

        resp = client.get(f"/datasets/{ds.id}/download?artifact=manifest")
        assert resp.status_code == 200
        assert resp.content == content
        assert "manifest.json" in resp.headers.get("content-disposition", "")

    def test_download_404_when_artifact_missing(self, datasets_detail_client):
        client, session, _ = datasets_detail_client
        ds = _make_dataset_row(train_uri=None)
        ds.storage_backend = "local"
        session.get.return_value = ds

        resp = client.get(f"/datasets/{ds.id}/download?artifact=train")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# End-to-end wiring: both routers coexist + the export operation is in the
# registry; TrainReranker* are *not*.
# ---------------------------------------------------------------------------


class TestOperationCatalogWiring:
    def test_export_dataset_registered_training_ops_not(self):
        from protea.core.operation_catalog import build_operation_registry

        registry = build_operation_registry()
        names = set(registry._ops.keys())  # type: ignore[attr-defined]

        assert "export_research_dataset" in names
        # Historical training operations remain unregistered.
        assert "research_dataset_dump_helper" not in names


# ---------------------------------------------------------------------------
# _compute_feature_schema_sha fallback ordering
# ---------------------------------------------------------------------------


class TestComputeFeatureSchemaSha:
    """The family-aware sha comes from the contract, so a run registers with
    protea-reranker-lab absent; the recorded ``features.feature_schema_sha`` is
    the fallback for a family the contract does not declare."""

    def test_the_contracts_sha_of_the_runs_families(self):
        from protea_contracts import compute_feature_schema_sha

        from protea.api.routers.reranker_models import _compute_feature_schema_sha

        run = {
            "features": {
                "families_enabled": ["knn", "source_calibrated"],
                "drop_features": ["vote_count"],
                "feature_schema_sha": "recorded",
            },
        }
        expected = compute_feature_schema_sha(["knn", "source_calibrated"], ["vote_count"])
        assert _compute_feature_schema_sha(run) == expected != "recorded"

    def test_registration_imports_without_the_laboratory_installed(self, monkeypatch):
        import importlib
        import sys

        import protea.api.routers.reranker_models as router

        # ``None`` in ``sys.modules`` makes every import of the package raise.
        monkeypatch.setitem(sys.modules, "protea_reranker_lab", None)
        reloaded = importlib.reload(router)
        run = {"features": {"families_enabled": ["knn"]}}
        assert reloaded._compute_feature_schema_sha(run) is not None

    def test_a_family_the_contract_does_not_declare_reads_the_recorded_sha(self):
        from protea.api.routers.reranker_models import _compute_feature_schema_sha

        run = {
            "features": {
                "families_enabled": ["knn", "a_family_of_a_later_contract"],
                "feature_schema_sha": "recorded",
            },
        }
        assert _compute_feature_schema_sha(run) == "recorded"

    def test_recorded_sha_used_when_no_families(self):
        from protea.api.routers.reranker_models import _compute_feature_schema_sha

        run = {
            "features": {"feature_schema_sha": "94e87ae6f4ed"},
            "dataset": {"schema_sha": "datasetsha"},
        }
        assert _compute_feature_schema_sha(run) == "94e87ae6f4ed"

    def test_dataset_schema_sha_when_no_recorded(self):
        from protea.api.routers.reranker_models import _compute_feature_schema_sha

        run = {"features": {}, "dataset": {"schema_sha": "datasetsha"}}
        assert _compute_feature_schema_sha(run) == "datasetsha"
