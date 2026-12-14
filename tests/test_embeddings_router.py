"""
Unit tests for the FastAPI embeddings router.
Database and pika are fully mocked — no real infrastructure required.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from protea.api.cache import invalidate as _cache_invalidate
from protea.api.routers.embeddings import (
    EARLIER_THREE_COLUMN_ROUTES,
    THREE_COLUMN_ROUTE,
    router,
)


@pytest.fixture(autouse=True)
def _reset_router_cache():
    _cache_invalidate()
    yield
    _cache_invalidate()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

FAKE_AMQP = "amqp://guest:guest@localhost/"


def _make_config(config_id=None):
    c = MagicMock()
    c.id = config_id or uuid4()
    c.model_name = "facebook/esm2_t33_650M_UR50D"
    c.model_backend = "esm"
    c.layer_indices = [0]
    c.layer_agg = "mean"
    c.pooling = "mean"
    c.normalize_residues = False
    c.normalize = True
    c.embedding_scale = 1.0
    c.max_length = 1022
    c.use_chunking = False
    c.chunk_size = 512
    c.chunk_overlap = 0
    c.description = None
    c.created_at = datetime(2024, 1, 1, tzinfo=UTC)
    return c


def _make_app(session_factory, amqp_url=FAKE_AMQP):
    app = FastAPI()
    app.state.session_factory = session_factory
    app.state.amqp_url = amqp_url
    app.include_router(router)
    return app


@contextmanager
def _mock_scope(session):
    yield session


@pytest.fixture()
def session():
    return MagicMock()


@pytest.fixture()
def client(session):
    factory = MagicMock()
    app = _make_app(factory)
    with (
        patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ),
        patch(
            "protea.services._embeddings_three_column_helpers.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ),
        patch(
            "protea.services._embeddings_predictions_helpers.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ),
    ):
        yield TestClient(app, raise_server_exceptions=True)


# ---------------------------------------------------------------------------
# POST /embeddings/configs — validation
# ---------------------------------------------------------------------------

_VALID_CONFIG_BODY = {
    "model_name": "facebook/esm2_t33_650M_UR50D",
    "model_backend": "esm",
    "layer_indices": [0],
    "layer_agg": "mean",
    "pooling": "mean",
    "normalize": True,
    "max_length": 1022,
}


class TestCreateEmbeddingConfigValidation:
    def test_valid_body_returns_201_ish(self, client, session):
        cfg = _make_config()
        session.get.return_value = cfg
        # Make flush() set cfg.id so the response can be built
        session.flush = MagicMock()
        # The router does session.add(config); session.flush(); _config_to_dict(config)
        # We patch session.add to capture the added object, then mock its attributes
        added_objects: list = []

        def _fake_add(obj):
            # Copy needed attributes from the validated body into the mock
            obj.id = uuid4()
            obj.created_at = datetime(2024, 1, 1, tzinfo=UTC)
            added_objects.append(obj)

        session.add.side_effect = _fake_add

        resp = client.post("/embeddings/configs", json=_VALID_CONFIG_BODY)
        assert resp.status_code == 200  # FastAPI default for non-201 POST

    def test_missing_model_name_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY}
        del body["model_name"]
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_invalid_backend_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "model_backend": "llama"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_ankh_backend_is_accepted(self, client, session):
        """Ankh is a valid backend; the router should not reject it."""
        session.add.side_effect = lambda obj: (
            setattr(obj, "id", uuid4())
            or setattr(obj, "created_at", datetime(2024, 1, 1, tzinfo=UTC))
        )
        body = {
            **_VALID_CONFIG_BODY,
            "model_backend": "ankh",
            "model_name": "ElnaggarLab/ankh-base",
        }
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 200

    def test_empty_layer_indices_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "layer_indices": []}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_invalid_layer_agg_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "layer_agg": "sum"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_invalid_pooling_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "pooling": "attention"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_negative_max_length_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "max_length": 0}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_chunk_overlap_equal_chunk_size_returns_422(self, client, session):
        """chunk_overlap >= chunk_size must be rejected (would produce O(L) chunks)."""
        body = {**_VALID_CONFIG_BODY, "use_chunking": True, "chunk_size": 10, "chunk_overlap": 10}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert any("chunk_overlap" in str(e) for e in detail)

    def test_chunk_overlap_greater_than_chunk_size_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "use_chunking": True, "chunk_size": 4, "chunk_overlap": 6}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422

    def test_valid_chunking_config_is_accepted(self, client, session):
        """chunk_overlap < chunk_size must be accepted."""
        body = {**_VALID_CONFIG_BODY, "use_chunking": True, "chunk_size": 512, "chunk_overlap": 64}
        # Just check it passes validation (not 422)
        _make_config()
        added: list = []

        def _fake_add(obj):
            obj.id = uuid4()
            obj.created_at = datetime(2024, 1, 1, tzinfo=UTC)
            added.append(obj)

        session.add.side_effect = _fake_add
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code != 422


# ---------------------------------------------------------------------------
# GET /embeddings/configs
# ---------------------------------------------------------------------------


class TestListEmbeddingConfigs:
    def test_returns_list(self, client, session):
        session.query.return_value.order_by.return_value.all.return_value = [_make_config()]
        resp = client.get("/embeddings/configs")
        assert resp.status_code == 200
        data = resp.json()
        assert isinstance(data, list)
        assert len(data) == 1
        assert "model_name" in data[0]
        assert "normalize_residues" in data[0]
        assert "use_chunking" in data[0]

    def test_empty_list(self, client, session):
        session.query.return_value.order_by.return_value.all.return_value = []
        resp = client.get("/embeddings/configs")
        assert resp.status_code == 200
        assert resp.json() == []


# ---------------------------------------------------------------------------
# DELETE /embeddings/configs/{id}
# ---------------------------------------------------------------------------


class TestDeleteEmbeddingConfig:
    def test_delete_existing_returns_200(self, client, session):
        cfg = _make_config()
        session.get.return_value = cfg
        resp = client.delete(f"/embeddings/configs/{cfg.id}")
        assert resp.status_code == 200
        assert resp.json()["deleted"] == str(cfg.id)

    def test_delete_nonexistent_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.delete(f"/embeddings/configs/{uuid4()}")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# PATCH /embeddings/configs/{id}: the sentence that describes a configuration
# ---------------------------------------------------------------------------

_BEFORE = "Reads the organism of every protein."


def _described_config(description=_BEFORE, display_name="ranker"):
    """A configuration whose serialised fields are all plain values."""
    cfg = _make_config()
    cfg.description = description
    cfg.display_name = display_name
    cfg.family = None
    cfg.kind = None
    cfg.derived_from_embedding_config_id = None
    cfg.trained_on_annotation_set_id = None
    return cfg


class TestDescribeEmbeddingConfig:
    @pytest.fixture()
    def audit(self):
        with patch("protea.api.routers.embeddings.record_audit_event") as record:
            yield record

    @pytest.fixture()
    def dropped(self):
        with patch("protea.api.routers.embeddings.invalidate") as invalidate:
            yield invalidate

    def test_a_correction_is_stored_returned_and_audited_once(self, client, session, audit):
        cfg = _described_config()
        session.get.return_value = cfg
        resp = client.patch(
            f"/embeddings/configs/{cfg.id}", json={"description": "  Reads no organism feature. "}
        )
        assert resp.status_code == 200
        assert resp.json()["description"] == "Reads no organism feature."
        assert cfg.description == "Reads no organism feature."
        assert cfg.display_name == "ranker"
        audit.assert_called_once()
        args, kwargs = audit.call_args
        assert args[1] == "embedding_config_describe"
        assert kwargs["embedding_config_id"] == str(cfg.id)
        assert kwargs["description"] == {"before": _BEFORE, "after": "Reads no organism feature."}
        # Authentication is off in this app, and the row says so rather than naming nobody.
        assert kwargs["actor_id"] is None
        assert kwargs["credential"] == {"kind": "none", "reason": "authentication is disabled"}

    def test_the_row_is_read_under_a_lock(self, client, session, audit):
        cfg = _described_config()
        session.get.return_value = cfg
        client.patch(f"/embeddings/configs/{cfg.id}", json={"description": "Corrected."})
        assert session.get.call_args.kwargs == {"with_for_update": True}

    def test_a_description_where_there_was_none_is_a_correction(self, client, session, audit):
        cfg = _described_config(description=None)
        session.get.return_value = cfg
        resp = client.patch(f"/embeddings/configs/{cfg.id}", json={"description": "Written."})
        assert resp.status_code == 200
        assert audit.call_args.kwargs["description"] == {"before": None, "after": "Written."}

    def test_a_body_that_changes_nothing_writes_no_row_and_keeps_the_cache(
        self, client, session, audit, dropped
    ):
        cfg = _described_config()
        session.get.return_value = cfg
        resp = client.patch(f"/embeddings/configs/{cfg.id}", json={"description": f" {_BEFORE}"})
        assert resp.status_code == 200
        audit.assert_not_called()
        session.flush.assert_not_called()
        dropped.assert_not_called()

    def test_a_correction_drops_the_cached_listing(self, client, session, audit, dropped):
        cfg = _described_config()
        session.get.return_value = cfg
        client.patch(f"/embeddings/configs/{cfg.id}", json={"description": "Corrected."})
        dropped.assert_called_once_with("embeddings:configs")

    @pytest.mark.parametrize(
        "body",
        [
            {"display_name": "another-name"},
            {"description": "Corrected.", "display_name": "another-name"},
            {"description": None},
            {"description": ""},
            {"description": "   "},
            {"description": 3},
            {"description": "a NUL \x00 inside"},
            {"max_length": None},
            {"model_name": "ElnaggarLab/ankh-base", "description": "Corrected."},
            {"family": "other"},
            {"trained_on_annotation_set_id": str(uuid4())},
            {},
        ],
    )
    def test_a_refused_body_is_422_before_anything_is_read(
        self, client, session, audit, dropped, body
    ):
        resp = client.patch(f"/embeddings/configs/{uuid4()}", json=body)
        assert resp.status_code == 422
        session.get.assert_not_called()
        audit.assert_not_called()
        dropped.assert_not_called()

    def test_each_refusal_names_its_reason(self, client, session, audit):
        resp = client.patch(
            f"/embeddings/configs/{uuid4()}",
            json={"display_name": "x", "max_length": 4096, "family": "y"},
        )
        detail = resp.json()["detail"]
        assert any(m.startswith("display_name") and "never rewritten" in m for m in detail)
        assert any(m.startswith("max_length") and "recipe" in m for m in detail)
        assert any(m.startswith("family") and "how the configuration was made" in m for m in detail)
        assert any("names the description to correct" in m for m in detail)

    def test_an_unknown_configuration_is_404_and_keeps_the_cache(
        self, client, session, audit, dropped
    ):
        session.get.return_value = None
        resp = client.patch(f"/embeddings/configs/{uuid4()}", json={"description": "Corrected."})
        assert resp.status_code == 404
        audit.assert_not_called()
        dropped.assert_not_called()


class TestTheAuditNamesTheCredential:
    """How :func:`_credential` names who made a correction, for each kind of credential."""

    @staticmethod
    def _session(**rows):
        from protea.infrastructure.orm.models.api_key import ApiKey
        from protea.infrastructure.orm.models.user import User

        found = {User: rows.get("user"), ApiKey: rows.get("key")}
        session = MagicMock()
        session.get.side_effect = lambda model, _id: found[model]
        return session

    @staticmethod
    def _key():
        from protea.infrastructure.orm.models.api_key import ApiKey

        return ApiKey(name="dev-operator", prefix="abcd1234", key_hash="0" * 64)

    def test_an_api_key_by_name_and_prefix_and_no_user(self):
        from protea.api.routers.embeddings import _credential

        actor, credential = _credential(self._session(), self._key())
        assert actor is None
        assert credential == {"kind": "api_key", "name": "dev-operator", "prefix": "abcd1234"}

    def test_a_session_names_its_user_as_the_actor(self):
        from protea.api.bearer import BearerPrincipal
        from protea.api.routers.embeddings import _credential

        user = uuid4()
        bearer = BearerPrincipal(
            sub=str(user), claims={"sub": str(user), "jti": "j", "role": "operator"}
        )
        actor, credential = _credential(self._session(user=object()), bearer)
        assert actor == user
        assert credential == {"kind": "session", "user_id": str(user)}

    def test_a_session_whose_user_is_gone_names_the_subject_and_no_actor(self):
        from protea.api.bearer import BearerPrincipal
        from protea.api.routers.embeddings import _credential

        bearer = BearerPrincipal(sub=str(uuid4()), claims={"jti": "j"})
        actor, credential = _credential(self._session(user=None), bearer)
        assert actor is None
        assert credential["kind"] == "session" and credential["user"] == "not found"

    def test_a_token_exchanged_for_a_key_names_the_key_and_no_actor(self):
        from protea.api.bearer import BearerPrincipal
        from protea.api.routers.embeddings import _credential

        bearer = BearerPrincipal(sub=str(uuid4()), claims={"role": "operator"})
        actor, credential = _credential(self._session(key=self._key()), bearer)
        assert actor is None
        assert credential == {
            "kind": "api_key_bearer",
            "name": "dev-operator",
            "prefix": "abcd1234",
        }

    def test_any_other_bearer_by_its_subject(self):
        from protea.api.bearer import BearerPrincipal
        from protea.api.routers.embeddings import _credential

        actor, credential = _credential(
            self._session(), BearerPrincipal(sub="someone", claims={"role": "operator"})
        )
        assert (actor, credential) == (None, {"kind": "bearer", "subject": "someone"})

    def test_a_real_session_token_reaches_the_audit_row(self, session, monkeypatch):
        """Through the route with authentication on and a token minted as a login mints it."""
        from protea.api.routers.auth_user import _mint_session_jwt
        from protea.infrastructure.orm.models.user import User

        monkeypatch.setenv("PROTEA_JWT_SECRET", "a-test-secret-that-is-long-enough-32")
        monkeypatch.setenv("PROTEA_AUTHN_REQUIRED", "true")
        user = uuid4()
        token = _mint_session_jwt(
            str(user), "operator", "active", "jti-1", "a-test-secret-that-is-long-enough-32"
        )
        cfg = _described_config()
        session.get.side_effect = lambda model, _id, **kw: cfg if model is not User else object()
        factory = MagicMock()
        app = _make_app(factory)
        with (
            patch("protea.api.routers.embeddings.session_scope", lambda f: _mock_scope(session)),
            patch("protea.api.routers.embeddings.record_audit_event") as audit,
        ):
            resp = TestClient(app).patch(
                f"/embeddings/configs/{cfg.id}",
                json={"description": "Corrected."},
                headers={"Authorization": f"Bearer {token}"},
            )
        assert resp.status_code == 200, resp.text
        assert audit.call_args.kwargs["actor_id"] == user
        assert audit.call_args.kwargs["credential"] == {"kind": "session", "user_id": str(user)}


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}/predictions.tsv
# ---------------------------------------------------------------------------


def _make_prediction_set(ps_id=None):
    ps = MagicMock()
    ps.id = ps_id or uuid4()
    ps.embedding_config_id = uuid4()
    ps.method_id = None
    ps.annotation_set_id = uuid4()
    ps.ontology_snapshot_id = uuid4()
    ps.query_set_id = None
    ps.limit_per_entry = 5
    ps.distance_threshold = None
    ps.created_at = datetime(2024, 1, 1, tzinfo=UTC)
    # A candidate set's record: no scored_from, so its rows are its own.
    ps.meta = {}
    # Counted already, as a set is after its first read.
    ps.summary = {
        "rows": 0,
        "proteins": 0,
        "aspect_totals": {},
        "top_terms": [],
        "computed_at": "2024-01-01T00:00:00+00:00",
    }
    return ps


def _make_go_prediction(accession="P12345", distance=0.1):
    pred = MagicMock()
    pred.protein_accession = accession
    pred.distance = distance
    pred.ref_protein_accession = "QREF01"
    pred.qualifier = "enables"
    pred.evidence_code = "IDA"
    # alignment — not computed
    for col in (
        "identity_nw",
        "similarity_nw",
        "alignment_score_nw",
        "gaps_pct_nw",
        "alignment_length_nw",
        "identity_sw",
        "similarity_sw",
        "alignment_score_sw",
        "gaps_pct_sw",
        "alignment_length_sw",
        "length_query",
        "length_ref",
        "query_taxonomy_id",
        "ref_taxonomy_id",
        "taxonomic_lca",
        "taxonomic_distance",
        "taxonomic_common_ancestors",
    ):
        setattr(pred, col, None)
    pred.taxonomic_relation = None
    # re-ranker features
    pred.vote_count = None
    pred.k_position = None
    pred.go_term_frequency = None
    pred.ref_annotation_density = None
    pred.neighbor_distance_std = None
    return pred


def _make_go_term(go_id="GO:0003824", name="catalytic activity", aspect="F"):
    gt = MagicMock()
    gt.go_id = go_id
    gt.name = name
    gt.aspect = aspect
    return gt


class TestDownloadPredictionsTSV:
    def _get(self, client, session, set_id, rows, **params):
        ps = _make_prediction_set(set_id)
        session.get.return_value = ps
        # The form probe (wide rows held, compact rows held): a set with rows holds wide ones.
        session.execute.return_value.one.return_value = (bool(rows), False)

        # yield_per returns the rows iterable
        q = MagicMock()
        q.filter.return_value = q
        q.order_by.return_value = q
        q.yield_per.return_value = iter(rows)
        session.query.return_value.join.return_value.filter.return_value = q

        return client.get(f"/embeddings/prediction-sets/{set_id}/predictions.tsv", params=params)

    def test_returns_200_with_tsv_content_type(self, client, session):
        set_id = uuid4()
        pred = _make_go_prediction()
        gt = _make_go_term()
        resp = self._get(client, session, set_id, [(pred, gt)])

        assert resp.status_code == 200
        assert "tab-separated" in resp.headers["content-type"]

    def test_content_disposition_has_filename(self, client, session):
        set_id = uuid4()
        resp = self._get(client, session, set_id, [])

        disposition = resp.headers.get("content-disposition", "")
        assert "attachment" in disposition
        assert str(set_id) in disposition

    def test_header_row_present(self, client, session):
        set_id = uuid4()
        resp = self._get(client, session, set_id, [])

        lines = resp.text.splitlines()
        assert lines[0].startswith("protein_accession\t")
        assert "go_id" in lines[0]
        assert "distance" in lines[0]

    def test_data_row_values(self, client, session):
        set_id = uuid4()
        pred = _make_go_prediction("P12345", distance=0.2345)
        gt = _make_go_term("GO:0003824", "catalytic activity", "F")
        resp = self._get(client, session, set_id, [(pred, gt)])

        lines = resp.text.splitlines()
        assert len(lines) == 2  # header + 1 data row
        row = lines[1].split("\t")
        assert row[0] == "P12345"
        assert row[1] == "GO:0003824"
        assert row[2] == "catalytic activity"
        assert row[3] == "F"
        assert float(row[4]) == pytest.approx(0.2345, abs=1e-4)
        assert row[5] == "QREF01"

    def test_empty_predictions_returns_header_only(self, client, session):
        set_id = uuid4()
        resp = self._get(client, session, set_id, [])

        lines = resp.text.splitlines()
        assert len(lines) == 1

    def test_null_alignment_fields_are_empty_string(self, client, session):
        set_id = uuid4()
        pred = _make_go_prediction()
        gt = _make_go_term()
        resp = self._get(client, session, set_id, [(pred, gt)])

        row = resp.text.splitlines()[1].split("\t")
        header = resp.text.splitlines()[0].split("\t")
        identity_nw_idx = header.index("identity_nw")
        assert row[identity_nw_idx] == ""

    def test_prediction_set_not_found_returns_404(self, client, session):
        # Both the preflight check and the generator use session.get → None
        session.get.return_value = None
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            resp = client.get(f"/embeddings/prediction-sets/{uuid4()}/predictions.tsv")
        assert resp.status_code == 404

    def test_multiple_rows_all_included(self, client, session):
        set_id = uuid4()
        rows = [
            (
                _make_go_prediction(f"PROT{i}", distance=i * 0.1),
                _make_go_term(f"GO:{i:07d}", f"term {i}", "P"),
            )
            for i in range(5)
        ]
        resp = self._get(client, session, set_id, rows)

        lines = resp.text.splitlines()
        assert len(lines) == 6  # 1 header + 5 data

    def test_filter_by_accession(self, client, session):
        """The accession query param should filter predictions."""
        set_id = uuid4()
        pred = _make_go_prediction("P99999")
        gt = _make_go_term()
        resp = self._get(client, session, set_id, [(pred, gt)], accession="P99999")
        assert resp.status_code == 200
        lines = resp.text.splitlines()
        assert len(lines) == 2
        assert "P99999" in lines[1]

    def test_filter_by_aspect(self, client, session):
        """The aspect query param should filter predictions."""
        set_id = uuid4()
        pred = _make_go_prediction()
        gt = _make_go_term(aspect="P")
        resp = self._get(client, session, set_id, [(pred, gt)], aspect="P")
        assert resp.status_code == 200

    def test_filter_by_max_distance(self, client, session):
        """The max_distance query param should filter predictions."""
        set_id = uuid4()
        pred = _make_go_prediction(distance=0.05)
        gt = _make_go_term()
        resp = self._get(client, session, set_id, [(pred, gt)], max_distance=0.5)
        assert resp.status_code == 200

    def test_alignment_fields_formatted(self, client, session):
        """Non-null alignment fields should be formatted with _fmt."""
        set_id = uuid4()
        pred = _make_go_prediction()
        pred.identity_nw = 0.95123456
        pred.similarity_nw = 0.88
        gt = _make_go_term()
        resp = self._get(client, session, set_id, [(pred, gt)])
        lines = resp.text.splitlines()
        row = lines[1].split("\t")
        header = lines[0].split("\t")
        identity_nw_idx = header.index("identity_nw")
        assert row[identity_nw_idx] == "0.951235"

    def test_a_compact_set_is_refused_with_its_form_and_the_three_column_route(
        self, client, session
    ):
        """A compact set holds no wide rows: 409, never a header with no rows under it."""
        set_id = uuid4()
        session.get.return_value = _make_prediction_set(set_id)
        session.execute.return_value.one.return_value = (False, True)

        resp = client.get(f"/embeddings/prediction-sets/{set_id}/predictions.tsv")

        assert resp.status_code == 409
        detail = resp.json()["detail"]
        assert f"prediction set {set_id} is stored in the compact form" in detail
        route = THREE_COLUMN_ROUTE.replace("{set_id}", str(set_id))
        assert detail.endswith(f"GET /v1/embeddings{route}")
        session.query.assert_not_called()


# ---------------------------------------------------------------------------
# _fmt helper
# ---------------------------------------------------------------------------


class TestFmt:
    def test_none_returns_empty(self):
        from protea.services.embeddings_service import _format_float as _fmt

        assert _fmt(None) == ""

    def test_float_returns_formatted(self):
        from protea.services.embeddings_service import _format_float as _fmt

        assert _fmt(0.123456789) == "0.123457"

    def test_zero_returns_formatted(self):
        from protea.services.embeddings_service import _format_float as _fmt

        assert _fmt(0.0) == "0"


# ---------------------------------------------------------------------------
# get_session_factory / get_amqp_url — RuntimeError when not set
# ---------------------------------------------------------------------------


class TestDependencyGuards:
    def test_session_factory_missing_raises(self):
        from protea.api.routers.embeddings import get_session_factory

        req = MagicMock()
        req.app.state = MagicMock(spec=[])  # no session_factory attr
        with pytest.raises(RuntimeError, match="session_factory"):
            get_session_factory(req)

    def test_amqp_url_missing_raises(self):
        from protea.api.routers.embeddings import get_amqp_url

        req = MagicMock()
        req.app.state = MagicMock(spec=[])  # no amqp_url attr
        with pytest.raises(RuntimeError, match="amqp_url"):
            get_amqp_url(req)


# ---------------------------------------------------------------------------
# Additional validation edge cases
# ---------------------------------------------------------------------------


class TestValidationEdgeCases:
    def test_normalize_residues_non_bool_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "normalize_residues": "yes"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("normalize_residues" in str(e) for e in resp.json()["detail"])

    def test_normalize_non_bool_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "normalize": "yes"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("normalize" in str(e) for e in resp.json()["detail"])

    def test_use_chunking_non_bool_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "use_chunking": "yes"}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("use_chunking" in str(e) for e in resp.json()["detail"])

    def test_chunk_size_non_positive_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "chunk_size": -1}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("chunk_size" in str(e) for e in resp.json()["detail"])

    def test_chunk_overlap_negative_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "chunk_overlap": -1}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("chunk_overlap" in str(e) for e in resp.json()["detail"])

    def test_embedding_scale_accepted(self, client, session):
        """A positive embedding_scale is accepted and stored on the config."""
        added: list = []
        session.add.side_effect = lambda obj: (
            added.append(obj)
            or setattr(obj, "id", uuid4())
            or setattr(obj, "created_at", datetime(2024, 1, 1, tzinfo=UTC))
        )
        body = {**_VALID_CONFIG_BODY, "embedding_scale": 32}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 200
        assert added[0].embedding_scale == 32.0

    def test_embedding_scale_non_positive_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "embedding_scale": 0}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("embedding_scale" in str(e) for e in resp.json()["detail"])

    def test_embedding_scale_defaults_to_one(self, client, session):
        """Omitting embedding_scale defaults it to 1.0 (existing configs unchanged)."""
        added: list = []
        session.add.side_effect = lambda obj: (
            added.append(obj)
            or setattr(obj, "id", uuid4())
            or setattr(obj, "created_at", datetime(2024, 1, 1, tzinfo=UTC))
        )
        resp = client.post("/embeddings/configs", json={**_VALID_CONFIG_BODY})
        assert resp.status_code == 200
        assert added[0].embedding_scale == 1.0

    def test_description_non_string_returns_422(self, client, session):
        body = {**_VALID_CONFIG_BODY, "description": 42}
        resp = client.post("/embeddings/configs", json=body)
        assert resp.status_code == 422
        assert any("description" in str(e) for e in resp.json()["detail"])


# ---------------------------------------------------------------------------
# GET /embeddings/configs/{config_id}
# ---------------------------------------------------------------------------


class TestGetEmbeddingConfig:
    def test_returns_config(self, client, session):
        cfg = _make_config()
        config_id = cfg.id
        session.get.return_value = cfg
        # Mock the embedding count query
        session.query.return_value.filter.return_value.scalar.return_value = 42

        resp = client.get(f"/embeddings/configs/{config_id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == str(config_id)
        assert data["model_name"] == "facebook/esm2_t33_650M_UR50D"
        assert data["embedding_count"] == 42

    def test_not_found_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.get(f"/embeddings/configs/{uuid4()}")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# DELETE /embeddings/configs/{config_id} — with prediction sets
# ---------------------------------------------------------------------------


class TestDeleteEmbeddingConfigCascade:
    def test_delete_with_prediction_sets(self, client, session):
        cfg = _make_config()
        config_id = cfg.id
        session.get.return_value = cfg

        pred_set_id = uuid4()
        # query(PredictionSet.id).filter(...).all() returns [(pred_set_id,)]
        session.query.return_value.filter.return_value.all.return_value = [(pred_set_id,)]
        # Bulk deletes return counts
        session.query.return_value.filter.return_value.delete.return_value = 10

        resp = client.delete(f"/embeddings/configs/{config_id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["deleted"] == str(config_id)


# ---------------------------------------------------------------------------
# POST /embeddings/predict
# ---------------------------------------------------------------------------


class TestPredictGoTerms:
    def _make_predict_app(self, session):
        factory = MagicMock()
        app = _make_app(factory)
        return app

    def test_predict_success(self, session):
        app = self._make_predict_app(session)

        config_id = uuid4()
        ann_id = uuid4()
        onto_id = uuid4()

        # session.get returns objects for all three lookups
        session.get.return_value = MagicMock()
        # session.add captures Job and JobEvent
        job_mock = MagicMock()
        job_mock.id = 42
        added = []

        def _fake_add(obj):
            added.append(obj)
            # If it's a Job, set its id
            if hasattr(obj, "operation"):
                obj.id = 42

        session.add.side_effect = _fake_add
        session.flush = MagicMock()

        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            with patch("protea.api.routers.embeddings.publish_job") as mock_pub:
                client = TestClient(app, raise_server_exceptions=True)
                resp = client.post(
                    "/embeddings/predict",
                    json={
                        "embedding_config_id": str(config_id),
                        "annotation_set_id": str(ann_id),
                        "ontology_snapshot_id": str(onto_id),
                    },
                )

        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "queued"
        mock_pub.assert_called_once()

    def test_predict_invalid_uuid_returns_422(self, session):
        app = self._make_predict_app(session)
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            client = TestClient(app, raise_server_exceptions=True)
            resp = client.post(
                "/embeddings/predict",
                json={
                    "embedding_config_id": "not-a-uuid",
                    "annotation_set_id": str(uuid4()),
                    "ontology_snapshot_id": str(uuid4()),
                },
            )
        assert resp.status_code == 422

    def test_predict_config_not_found_returns_404(self, session):
        app = self._make_predict_app(session)
        # session.get returns None for EmbeddingConfig
        session.get.return_value = None
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            client = TestClient(app, raise_server_exceptions=True)
            resp = client.post(
                "/embeddings/predict",
                json={
                    "embedding_config_id": str(uuid4()),
                    "annotation_set_id": str(uuid4()),
                    "ontology_snapshot_id": str(uuid4()),
                },
            )
        assert resp.status_code == 404

    def test_predict_annotation_set_not_found_returns_404(self, session):
        app = self._make_predict_app(session)

        def _get_side(model_cls, id_val):
            from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig

            if model_cls is EmbeddingConfig:
                return MagicMock()
            return None

        session.get.side_effect = _get_side
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            client = TestClient(app, raise_server_exceptions=True)
            resp = client.post(
                "/embeddings/predict",
                json={
                    "embedding_config_id": str(uuid4()),
                    "annotation_set_id": str(uuid4()),
                    "ontology_snapshot_id": str(uuid4()),
                },
            )
        assert resp.status_code == 404

    def test_predict_ontology_not_found_returns_404(self, session):
        app = self._make_predict_app(session)

        call_count = [0]

        def _get_side(model_cls, id_val):
            call_count[0] += 1
            from protea.infrastructure.orm.models.annotation.ontology_snapshot import (
                OntologySnapshot,
            )

            if model_cls is OntologySnapshot:
                return None
            return MagicMock()

        session.get.side_effect = _get_side
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            client = TestClient(app, raise_server_exceptions=True)
            resp = client.post(
                "/embeddings/predict",
                json={
                    "embedding_config_id": str(uuid4()),
                    "annotation_set_id": str(uuid4()),
                    "ontology_snapshot_id": str(uuid4()),
                },
            )
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets
# ---------------------------------------------------------------------------


class TestListPredictionSets:
    @staticmethod
    def _wire_list_query(session, rows, count_pairs=()):
        """Wire the two queries the endpoint runs.

        The endpoint executes:

        1. ``query(PredictionSet, EmbeddingConfig, Method, AnnotationSet,
           OntologySnapshot).outerjoin(...).outerjoin(...).join(...).join(...)
           .order_by(...).limit(...).all()``, for the metadata 5-tuples. The
           producer is outer-joined, so a legacy set carries None as its method.
        2. ``query(GOPrediction.prediction_set_id, count(GOPrediction.id))
           .filter(...).group_by(...)``, iterated, for the listed sets that have
           no stored summary; a counted set reads its rows from its summary.

        ``rows`` feeds the first call; ``count_pairs`` feeds the second.
        Both share ``session.query``, so we route them through ``side_effect``
        on a tiny dispatch helper.
        """
        list_query = MagicMock()
        list_query.outerjoin.return_value.outerjoin.return_value.join.return_value.join.return_value.order_by.return_value.limit.return_value.all.return_value = rows

        count_query = MagicMock()
        count_query.filter.return_value.group_by.return_value.__iter__.return_value = iter(
            list(count_pairs)
        )

        # First query() call → list_query, second → count_query, third → the
        # scored sets' pairs, none here.
        session.query.side_effect = [list_query, count_query, MagicMock()]

    def test_returns_list(self, client, session):
        ps = _make_prediction_set()
        ps.summary = None  # not counted yet: the listing counts it
        ec = _make_config()
        ann = MagicMock()
        ann.source = "goa"
        ann.source_version = "2024-01"
        snap = MagicMock()
        snap.obo_version = "2024-01-01"

        self._wire_list_query(
            session,
            rows=[(ps, ec, None, ann, snap)],
            count_pairs=[(ps.id, 100)],
        )

        resp = client.get("/embeddings/prediction-sets")
        assert resp.status_code == 200
        data = resp.json()
        assert isinstance(data, list)
        assert len(data) == 1
        assert data[0]["id"] == str(ps.id)
        assert data[0]["embedding_config_name"] == ec.model_name
        assert data[0]["annotation_set_label"] == "goa 2024-01"
        assert data[0]["ontology_snapshot_version"] == "2024-01-01"
        assert data[0]["prediction_count"] == 100

    def test_a_counted_set_reads_its_count_from_its_summary(self, client, session):
        ps = _make_prediction_set()
        ps.summary = {**ps.summary, "rows": 1_821_687}
        ann = MagicMock()
        ann.source = "goa"
        ann.source_version = "211"
        snap = MagicMock()
        snap.obo_version = "releases/2022-07-01"

        self._wire_list_query(session, rows=[(ps, _make_config(), None, ann, snap)])

        resp = client.get("/embeddings/prediction-sets")
        assert resp.json()[0]["prediction_count"] == 1_821_687
        # Only the listing's own query ran: nothing was counted.
        assert session.query.call_count == 1

    def test_annotation_set_without_version(self, client, session):
        ps = _make_prediction_set()
        ec = _make_config()
        ann = MagicMock()
        ann.source = "goa"
        ann.source_version = None
        snap = MagicMock()
        snap.obo_version = "2024-01-01"

        self._wire_list_query(session, rows=[(ps, ec, None, ann, snap)])

        resp = client.get("/embeddings/prediction-sets")
        assert resp.status_code == 200
        body = resp.json()
        assert body[0]["annotation_set_label"] == "goa"
        assert body[0]["prediction_count"] == 0  # no count_pairs → defaults to 0

    def test_empty_list(self, client, session):
        self._wire_list_query(session, rows=[])
        resp = client.get("/embeddings/prediction-sets")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_serves_stale_when_recompute_raises(self, client, session):
        """Cold cache + DB blip must serve the last-known payload, not 500.

        Mirrors the proteins:stats fix: /embeddings/prediction-sets was
        measured at 115s cold and pages calling it block render. Raising
        on producer failure surfaces the multi-refresh hang to users.
        """
        from protea.api.cache import _store as cache_store
        from protea.api.routers.embeddings import PREDICTION_SETS_CACHE_KEY

        warm = [{"id": "fake", "prediction_count": 1}]
        cache_store[PREDICTION_SETS_CACHE_KEY] = (0.0, warm)
        session.query.side_effect = RuntimeError("simulated DB blip")

        resp = client.get("/embeddings/prediction-sets")
        assert resp.status_code == 200
        assert resp.json() == warm

    def test_perf_smoke_warm_cache_under_two_seconds(self, client, session):
        """Regression guard: once the cache is warm, the route returns
        in well under 2s. Catches accidental disable of the cache or
        new producer-time work added to the request path."""
        import time

        from protea.api.cache import _store as cache_store
        from protea.api.routers.embeddings import PREDICTION_SETS_CACHE_KEY

        # Pre-seed the cache so the in-flight request never calls the producer.
        cache_store[PREDICTION_SETS_CACHE_KEY] = (
            time.monotonic() + 60.0,
            [{"id": "warm", "prediction_count": 0}],
        )

        start = time.monotonic()
        resp = client.get("/embeddings/prediction-sets")
        elapsed = time.monotonic() - start

        assert resp.status_code == 200
        # 2s is generous to absorb CI container jitter; the warm path
        # should be <50ms in practice.
        assert elapsed < 2.0, f"warm-cache /prediction-sets took {elapsed:.3f}s"


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}
# ---------------------------------------------------------------------------


class TestGetPredictionSet:
    def test_returns_details(self, client, session):
        """The counts come from the set's summary; per-protein counts only when asked."""
        ps = _make_prediction_set()
        ps.summary = {
            "rows": 50,
            "proteins": 2,
            "aspect_totals": {"F": 50},
            "top_terms": [],
            "computed_at": "2026-11-21T19:00:00+00:00",
        }
        ps_id = ps.id
        session.get.return_value = ps
        session.execute.return_value.one.return_value = (True, False)

        resp = client.get(f"/embeddings/prediction-sets/{ps_id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["id"] == str(ps_id)
        assert data["prediction_count"] == 50
        assert data["protein_count"] == 2
        assert data["per_protein_counts"] is None
        assert data["stored_form"] == "wide"

        with patch(
            "protea.services.embeddings_service.per_protein_counts",
            return_value={"P12345": 30, "Q67890": 20},
        ):
            data = client.get(f"/embeddings/prediction-sets/{ps_id}?per_protein=true").json()
        assert data["per_protein_counts"] == {"P12345": 30, "Q67890": 20}

    def test_not_found_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.get(f"/embeddings/prediction-sets/{uuid4()}")
        assert resp.status_code == 404

    def test_with_query_set_id(self, client, session):
        ps = _make_prediction_set()
        ps.query_set_id = uuid4()
        session.get.return_value = ps
        session.execute.return_value.one.return_value = (False, False)
        session.query.return_value.filter.return_value.scalar.return_value = 0
        session.query.return_value.filter.return_value.group_by.return_value.all.return_value = []

        resp = client.get(f"/embeddings/prediction-sets/{ps.id}")
        assert resp.status_code == 200
        assert resp.json()["query_set_id"] == str(ps.query_set_id)


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}/proteins
# ---------------------------------------------------------------------------


class TestListPredictionSetProteins:
    def _setup_proteins_mocks(self, session, ps, rows_data):
        """Set up the complex mock chain for the proteins endpoint."""
        # We need to carefully control the mock chain.
        # The endpoint does multiple session.query(...) calls with different args.
        # Use a side_effect on session.query to return different mocks per call.
        call_idx = [0]
        prot_q = MagicMock()
        prot_mock = MagicMock()
        prot_mock.accession = rows_data[0][0] if rows_data else "X"
        prot_q.filter.return_value = prot_q
        prot_q.all.return_value = [prot_mock] if rows_data else []

        ann_q = MagicMock()
        ann_q.filter.return_value = ann_q
        ann_q.group_by.return_value = ann_q
        ann_q.all.return_value = [(rows_data[0][0], 5)] if rows_data else []

        match_q = MagicMock()
        match_q.join.return_value = match_q
        match_q.filter.return_value = match_q
        match_q.group_by.return_value = match_q
        match_q.all.return_value = [(rows_data[0][0], 3)] if rows_data else []

        # The page itself comes from the counted table (protein_page); the
        # three per-page lookups still query the session in this order.
        queries = [prot_q, ann_q, match_q]

        def _query_side(*args, **kwargs):
            idx = call_idx[0]
            call_idx[0] += 1
            if idx < len(queries):
                return queries[idx]
            return MagicMock()

        session.query.side_effect = _query_side

    def test_returns_paginated_proteins(self, client, session):
        ps = _make_prediction_set()
        ps_id = ps.id
        session.get.return_value = ps
        rows = [("P12345", 10, 0.05)]
        self._setup_proteins_mocks(session, ps, rows)

        with patch(
            "protea.services._embeddings_proteins_helpers.protein_page",
            return_value=(len(rows), rows),
        ):
            resp = client.get(f"/embeddings/prediction-sets/{ps_id}/proteins")
        assert resp.status_code == 200
        data = resp.json()
        assert "total" in data
        assert "items" in data
        assert len(data["items"]) == 1
        item = data["items"][0]
        assert item["accession"] == "P12345"
        assert item["go_count"] == 10
        assert item["in_db"] is True

    def test_not_found_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.get(f"/embeddings/prediction-sets/{uuid4()}/proteins")
        assert resp.status_code == 404

    def test_search_filter(self, client, session):
        ps = _make_prediction_set()
        session.get.return_value = ps

        call_idx = [0]
        prot_q = MagicMock()
        prot_q.filter.return_value = prot_q
        prot_q.all.return_value = []

        queries = [prot_q]

        def _query_side(*args, **kwargs):
            idx = call_idx[0]
            call_idx[0] += 1
            if idx < len(queries):
                return queries[idx]
            return MagicMock()

        session.query.side_effect = _query_side

        with patch(
            "protea.services._embeddings_proteins_helpers.protein_page", return_value=(0, [])
        ) as page:
            resp = client.get(
                f"/embeddings/prediction-sets/{ps.id}/proteins",
                params={"search": "P123"},
            )
        assert resp.status_code == 200
        assert page.call_args.args[2] == "P123"


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}/proteins/{accession}
# ---------------------------------------------------------------------------


class TestGetProteinPredictions:
    def test_returns_predictions(self, client, session):
        ps = _make_prediction_set()
        ps_id = ps.id
        session.get.return_value = ps

        pred = _make_go_prediction("P12345", distance=0.1)
        gt = _make_go_term("GO:0003824", "catalytic activity", "F")

        session.query.return_value.join.return_value.filter.return_value.order_by.return_value.all.return_value = [
            (pred, gt)
        ]

        resp = client.get(f"/embeddings/prediction-sets/{ps_id}/proteins/P12345")
        assert resp.status_code == 200
        data = resp.json()
        assert isinstance(data, list)
        assert len(data) == 1
        assert data[0]["go_id"] == "GO:0003824"
        assert data[0]["name"] == "catalytic activity"
        assert data[0]["aspect"] == "F"
        assert data[0]["distance"] == pytest.approx(0.1, abs=1e-4)
        assert data[0]["ref_protein_accession"] == "QREF01"
        # Alignment fields should be None
        assert data[0]["identity_nw"] is None
        assert data[0]["taxonomic_relation"] is None

    def test_not_found_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.get(f"/embeddings/prediction-sets/{uuid4()}/proteins/P12345")
        assert resp.status_code == 404

    def test_empty_predictions_returns_empty_list(self, client, session):
        ps = _make_prediction_set()
        session.get.return_value = ps
        session.query.return_value.join.return_value.filter.return_value.order_by.return_value.all.return_value = []
        resp = client.get(f"/embeddings/prediction-sets/{ps.id}/proteins/UNKNOWN")
        assert resp.status_code == 200
        assert resp.json() == []


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}/go-terms
# ---------------------------------------------------------------------------


class TestGoTermDistribution:
    def test_returns_distribution(self, client, session):
        ps = _make_prediction_set()
        ps_id = ps.id
        session.get.return_value = ps

        # Top terms query
        session.query.return_value.join.return_value.filter.return_value.group_by.return_value.order_by.return_value.limit.return_value.all.return_value = [
            ("GO:0003824", "catalytic activity", "F", 50),
            ("GO:0005515", "protein binding", "F", 30),
            ("GO:0008150", "biological_process", "P", 20),
        ]

        # Aspect counts query
        session.query.return_value.join.return_value.filter.return_value.group_by.return_value.all.return_value = [
            ("F", 80),
            ("P", 20),
        ]

        resp = client.get(f"/embeddings/prediction-sets/{ps_id}/go-terms")
        assert resp.status_code == 200
        data = resp.json()
        assert "by_aspect" in data
        assert "aspect_totals" in data
        assert "top_terms" in data

    def test_not_found_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.get(f"/embeddings/prediction-sets/{uuid4()}/go-terms")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET /embeddings/prediction-sets/{set_id}/predictions-three-columns.tsv
# ---------------------------------------------------------------------------


class TestDownloadPredictionsThreeColumns:
    """The CAFA export streams a set's stored scores, as the evaluator writes them.

    The reader itself is tested against Postgres (test_scored_set_storage.py,
    test_method_score_predictions.py); here its three entry points are doubles
    and the endpoint's own decisions are what is pinned.
    """

    _HELPERS = "protea.services._embeddings_three_column_helpers"

    @staticmethod
    def _table(rows):
        import pyarrow as pa

        return pa.table(
            {
                "protein_accession": [r[0] for r in rows],
                "go_id": [r[1] for r in rows],
                "score": [r[2] for r in rows],
            }
        )

    def _get_three_columns(
        self, client, session, set_id, rows, *, refuse=None, route=None, **params
    ):
        session.get.return_value = _make_prediction_set(set_id)
        seen: dict[str, object] = {}

        def table(_session, ctx):
            seen["proteins"] = set(ctx.delta_proteins)
            return self._table(rows)

        def refuse_unless_scored(_session, _set_id):
            if refuse is not None:
                raise refuse

        with (
            patch(f"{self._HELPERS}.refuse_unless_scored", side_effect=refuse_unless_scored),
            patch(f"{self._HELPERS}.proteins_of", return_value={r[0] for r in rows}),
            patch(f"{self._HELPERS}.scored_table", side_effect=table),
        ):
            path = (route or THREE_COLUMN_ROUTE).replace("{set_id}", str(set_id))
            resp = client.get(f"/embeddings{path}", params=params)
        return resp, seen

    def test_it_streams_the_stored_scores_as_written(self, client, session):
        rows = [("P12345", "GO:0003824", "0.8123"), ("P12345", "GO:0005737", "0.5000")]
        resp, _ = self._get_three_columns(client, session, uuid4(), rows)
        assert resp.status_code == 200
        assert "tab-separated" in resp.headers["content-type"]
        assert resp.text == "P12345\tGO:0003824\t0.8123\nP12345\tGO:0005737\t0.5000\n"

    def test_a_set_of_candidates_is_refused_with_the_step_that_scores_it(self, client, session):
        from protea.core.scoring import MethodScoreMissing

        refusal = MethodScoreMissing("stores candidates without scores: score_prediction_set")
        resp, _ = self._get_three_columns(client, session, uuid4(), [], refuse=refusal)
        assert resp.status_code == 409
        assert "score_prediction_set" in resp.json()["detail"]

    def test_a_cut_is_refused_because_it_is_the_scoring_steps(self, client, session):
        resp, _ = self._get_three_columns(client, session, uuid4(), [], max_distance=0.5)
        assert resp.status_code == 422
        assert "score_prediction_set" in resp.json()["detail"]

    def test_three_columns_not_found_returns_404(self, client, session):
        session.get.return_value = None
        with patch(
            "protea.api.routers.embeddings.session_scope",
            side_effect=lambda _: _mock_scope(session),
        ):
            resp = client.get(
                f"/embeddings/prediction-sets/{uuid4()}/predictions-three-columns.tsv"
            )
        assert resp.status_code == 404

    def test_three_columns_content_disposition(self, client, session):
        set_id = uuid4()
        resp, _ = self._get_three_columns(client, session, set_id, [])
        disposition = resp.headers.get("content-disposition", "")
        assert "attachment" in disposition
        assert f'filename="predictions_three_columns_{set_id}.tsv"' in disposition

    def test_the_earlier_route_answers_as_the_current_one(self, client, session):
        """The route the export had until 2026-11-30 still answers, with the current name."""
        rows = [("P12345", "GO:0003824", "0.8123")]
        set_id = uuid4()
        (earlier,) = EARLIER_THREE_COLUMN_ROUTES
        old, _ = self._get_three_columns(client, session, set_id, rows, route=earlier)
        new, _ = self._get_three_columns(client, session, set_id, rows)
        assert old.status_code == new.status_code == 200
        assert old.text == new.text
        assert old.headers["content-disposition"] == new.headers["content-disposition"]

    def test_an_aspect_keeps_only_its_terms(self, client, session):
        session.execute.return_value = iter([("GO:0003824",)])
        rows = [("P12345", "GO:0003824", "0.8123"), ("P12345", "GO:0005737", "0.5000")]
        resp, _ = self._get_three_columns(client, session, uuid4(), rows, aspect="F")
        assert resp.status_code == 200
        assert resp.text == "P12345\tGO:0003824\t0.8123\n"

    def test_a_window_exports_its_targets_from_its_own_truth(self, client, session):
        from protea.core.evaluation import EvaluationData

        data = EvaluationData(
            nk={"N1": {"GO:1"}}, lk={"L1": {"GO:2"}}, pk={"P1": {"GO:3"}}, known={}, pk_known={}
        )
        with patch(
            "protea.core.evaluation.load_evaluation_data_for_set", return_value=(data, uuid4())
        ):
            resp, seen = self._get_three_columns(
                client, session, uuid4(), [("P1", "GO:3", "0.5000")], eval_id=str(uuid4())
            )
        assert resp.status_code == 200
        assert seen["proteins"] == {"N1", "L1", "P1"}, "PK targets too, as the evaluator reads them"


# ---------------------------------------------------------------------------
# DELETE /embeddings/prediction-sets/{set_id}
# ---------------------------------------------------------------------------


class TestDeletePredictionSet:
    def test_delete_existing_returns_200(self, client, session):
        ps = _make_prediction_set()
        ps_id = ps.id
        session.get.return_value = ps
        session.query.return_value.filter.return_value.delete.return_value = 25

        resp = client.delete(f"/embeddings/prediction-sets/{ps_id}")
        assert resp.status_code == 200
        data = resp.json()
        assert data["deleted"] == str(ps_id)
        assert data["predictions_deleted"] == 25
        session.delete.assert_called_once_with(ps)

    def test_delete_nonexistent_returns_404(self, client, session):
        session.get.return_value = None
        resp = client.delete(f"/embeddings/prediction-sets/{uuid4()}")
        assert resp.status_code == 404
