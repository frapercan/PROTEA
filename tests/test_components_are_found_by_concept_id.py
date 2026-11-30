"""The concept id is the one key a component is found by (route question Q30).

``scripts/build_components.py`` writes ``protea/core/semantic_model/components.json`` from
the pinned semantic model and the code's declarations, and ``GET /components``,
``GET /components/{kind}/{name}`` and ``GET /ladder`` serve it with the copy. These tests
keep the committed document equal to what the code gives, and pin the routes' answers.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from protea.api.routers import components as router_module
from protea.core import semantic_model
from protea.core.operation_catalog import CATALOG

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "build_components.py"


@pytest.fixture(scope="module")
def builder() -> ModuleType:
    spec = importlib.util.spec_from_file_location("build_components", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def client() -> TestClient:
    app = FastAPI()
    app.include_router(router_module.router)
    return TestClient(app)


def test_the_committed_document_is_what_the_code_and_the_pin_give(builder: ModuleType) -> None:
    committed = semantic_model.COMPONENTS_FILE.read_text(encoding="utf-8")
    assert committed == builder.render(builder.build())


def test_the_same_code_gives_the_same_bytes(builder: ModuleType) -> None:
    assert builder.render(builder.build()) == builder.render(builder.build())


class TestComponents:
    def test_every_operation_and_table_is_listed_with_its_concepts(
        self, client: TestClient
    ) -> None:
        body = client.get("/components").json()
        assert body["model"]["tag"] == semantic_model.read_pin().tag
        operations = [c for c in body["components"] if c["kind"] == "operation"]
        assert len(operations) == len(CATALOG)
        load = next(c for c in operations if c["name"] == "load_cut_photo")
        assert load["concepts"] == ["cut_photo"] and load["spec"]["queue"] == "protea.jobs"
        table = next(c for c in body["components"] if c["name"] == "window_placement_target")
        assert table == {
            "kind": "table",
            "name": "window_placement_target",
            "concepts": ["closest_identity"],
            "defined_in": table["defined_in"],
            "spec": None,
        }

    def test_the_concept_id_is_the_key(self, client: TestClient) -> None:
        body = client.get("/components", params={"concept": "cut_photo"}).json()
        names = {(c["kind"], c["name"]) for c in body["components"]}
        assert names == {
            ("operation", "load_cut_photo"),
            ("operation", "declare_member_taxa"),
            ("table", "cut_photo"),
            ("table", "cut_photo_member"),
        }
        assert body["by_concept"]["cut_photo"] == sorted(f"{k}:{n}" for k, n in names)

    def test_a_kind_narrows_the_list(self, client: TestClient) -> None:
        body = client.get("/components", params={"kind": "table"}).json()
        assert body["components"] and {c["kind"] for c in body["components"]} == {"table"}

    def test_what_stays_outside_the_model_has_no_concept(self, client: TestClient) -> None:
        body = client.get("/components").json()
        assert body["outside_the_model"]["operations"] == ["ping"]
        assert "job" in body["outside_the_model"]["tables"]
        ping = client.get("/components/operation/ping").json()
        assert ping["concepts"] == []

    def test_the_family_slugs_map_to_the_concept_they_are_values_of(
        self, client: TestClient
    ) -> None:
        slugs = client.get("/components").json()["family_slugs"]
        assert set(slugs) == {"embedding-reranker", "explainable-units", "world-model"}
        assert all(s["value_of"] == "method_family" for s in slugs.values())
        assert slugs["world-model"]["card"] == "world_model"

    def test_one_component_by_kind_and_name(self, client: TestClient) -> None:
        body = client.get("/components/table/homology_table").json()
        assert body["concepts"] == ["homology_table"]
        assert client.get("/components/table/no_such_table").status_code == 404
        assert client.get("/components/stage/homology_table").status_code == 422


class TestLadder:
    def test_the_rungs_are_the_model_cards_in_ladder_order(self, client: TestClient) -> None:
        body = client.get("/ladder").json()
        assert [r["concept"] for r in body["rungs"]] == [
            r.id for r in semantic_model.load().rungs()
        ]
        orders = [r["order"] for r in body["rungs"]]
        assert orders == sorted(orders)

    def test_a_rung_carries_its_position_family_labels_and_operations(
        self, client: TestClient
    ) -> None:
        rungs = {r["concept"]: r for r in client.get("/ladder").json()["rungs"]}
        homology = rungs["homology_vote"]
        assert homology["position"] == "2b" and homology["family"] == "explainable-units"
        assert {"en", "es"} <= set(homology["labels"])
        assert homology["operations"] == ["load_homology_self_scores", "run_homology_transfer"]
        assert rungs["reading_of_an_arm"]["family"] is None
