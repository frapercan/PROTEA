"""The ranker's feature table read from the store, on the small cut of the native writers.

The cut (:mod:`tests.helpers.native_methods`) is small enough to state every value by
hand: the own annotations method writes the candidates of its window, every channel or
the recipe's four, and the feature table of each set is read at the window's t0. The
literal set's table counts every channel; the recipe's leaves the mirror channel out of
every count (a signature row changes no recipe feature but its own term's presence); a
set written under other channels than the table's is refused.
"""

from __future__ import annotations

import math
import uuid
from pathlib import Path

import numpy as np
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core import method_write
from protea.core.operations import run_own_annotations as op
from protea.core.own_annotation_ranker.coannotation import wilson_lower_bound
from protea.core.own_annotation_ranker.facts import FeaturesRefused, window_features
from protea.core.own_annotation_ranker.features import OWN_CHANNEL_ORDER
from tests.helpers.native_methods import World, make_world
from tests.test_run_count_map import pg  # noqa: F401

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"
RECIPE = OWN_CHANNEL_ORDER[:4]


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:  # noqa: F811
    built = make_world(pg, tmp_path)
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    monkeypatch.setattr(op, "artifact_store", lambda: built.store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    pg.execute(
        text(
            "UPDATE cut_photo_member SET taxon_id = 9606 WHERE photo_id = :p AND accession = 'T1'"
        ),
        {"p": built.photo.id},
    )
    pg.commit()
    return built


def _own_set(pg: Session, world: World, channels: tuple[str, ...] | None) -> str:  # noqa: F811
    payload: dict[str, object] = {"evaluation_set_id": str(world.window.id)}
    if channels is not None:
        payload["evidence_channels"] = list(channels)
    result = op.RunOwnAnnotationsOperation().execute(pg, payload, emit=lambda *a, **k: None).result
    pg.commit()
    return str(result["prediction_set_id"])


def _rows(pg: Session, world: World, channels: tuple[str, ...] | None) -> dict:  # noqa: F811
    set_id = _own_set(pg, world, channels)
    built = window_features(pg, str(world.window.id), set_id, channels or OWN_CHANNEL_ORDER)
    return {(r["accession"], r["go_id"]): r for r in built.table.to_pylist()}


@pytest.mark.integration
def test_the_literal_table_by_hand(pg: Session, world: World) -> None:  # noqa: F811
    rows = _rows(pg, world, None)
    assert sorted(rows) == [
        ("T1", "GO:0000003"),
        ("T1", "GO:0000004"),
        ("T1", "GO:0000005"),
        ("T2", "GO:0000001"),
        ("T2", "GO:0000002"),
        ("T2", "GO:0000003"),
        ("T2", "GO:0000006"),
        ("T3", "GO:0000003"),
        ("T3", "GO:0000006"),
    ]
    t1 = rows[("T1", "GO:0000005")]
    # T1 knows GO:0000001 and GO:0000004 and their roots: partial knowledge in P and C.
    assert (t1["t0_category"], t1["known_terms_in_aspect"], t1["known_terms"]) == ("PK", 2, 4)
    assert rows[("T1", "GO:0000003")]["t0_category"] == "LK"
    assert (t1["organism"], rows[("T2", "GO:0000001")]["organism"]) == (9606, None)
    assert (t1["code_IEA"], t1["channel_orthology_electronic"], t1["stated_directly"]) == (1, 1, 1)
    assert (t1["supporting_rows"], t1["ancestors"], t1["own_terms_in_aspect"]) == (1, 2, 1)
    # D2 holds GO:0000005 experimentally; D2, N1 and T1 state it directly.
    assert t1["experimental_frequency"] == pytest.approx(math.log1p(1))
    assert t1["direct_frequency"] == pytest.approx(math.log1p(3))
    # Its one holder, D2, holds the root T1 knows, which four proteins hold.
    bound = float(wilson_lower_bound(np.array([1.0]), np.array([4.0]))[0].astype(np.float32))
    assert t1["coannotation_bound"] == pytest.approx(bound)
    implied = rows[("T2", "GO:0000001")]
    assert (implied["stated_directly"], implied["code_IBA"], implied["channel_phylogenetic"]) == (
        0,
        1,
        1,
    )
    assert implied["t0_category"] == "NK" and implied["known_terms"] == 0
    assert implied["coannotation_bound"] == 0.0
    # D1 (truth), T2 (reviewed field) and T3 (signature) state GO:0000006.
    assert rows[("T2", "GO:0000006")]["direct_frequency"] == pytest.approx(math.log1p(3))


@pytest.mark.integration
def test_the_recipe_table_leaves_the_mirror_out_of_every_count(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    rows = _rows(pg, world, RECIPE)
    assert ("T1", "GO:0000003") not in rows and not any(a == "T3" for a, _ in rows)
    # T3's signature row no longer counts among GO:0000006's direct holders.
    assert rows[("T2", "GO:0000006")]["direct_frequency"] == pytest.approx(math.log1p(2))
    assert rows[("T1", "GO:0000005")]["direct_frequency"] == pytest.approx(math.log1p(3))
    assert {r["channel_signature_electronic"] for r in rows.values()} == {0}


@pytest.mark.integration
def test_a_set_of_other_channels_or_another_window_is_refused(
    pg: Session,  # noqa: F811
    world: World,
) -> None:
    literal = _own_set(pg, world, None)
    with pytest.raises(FeaturesRefused, match="would\\s+not agree"):
        window_features(pg, str(world.window.id), literal, RECIPE)
    with pytest.raises(FeaturesRefused, match="not found"):
        window_features(pg, str(uuid.uuid4()), literal, OWN_CHANNEL_ORDER)
