"""The world model's neighbour lists equal the predict path's over the shared pool (3.4).

Block design 3.4: the export's lists come from the platform's search, the query leaving by
accession and twins kept, so on a fixture pool they equal what ``predict_go_terms`` records for
the same queries, ties included. On the cut of :mod:`tests.helpers.supervised_head_world`, the
export's ``neighbours.parquet`` and one real predict batch over the same donors (the donor set,
its experimental rows, aspect by aspect, cosine on the numpy backend, the query leaving by
accession) give, per query and aspect, the same donors in the same order at the same
distances: the batch's ``prediction_neighbourhood`` record, which holds every neighbour its
search returned before any candidate was dropped.

THE ONE DIFFERENCE, pinned here: the pools, and the world model keeps the laboratory's. The world model's pool in an aspect holds the donors
with a closed experimental state in it, as the laboratory's does. The predict path's holds every
donor with an experimental row in the aspect, and drops a denied candidate after the search. They
part on a member silent in an aspect: :data:`DENIED_MEMBER` holds ``GO:0000006`` and a ``NOT`` of
its parent, so it has no state in molecular function, and only the predict path ranks it there.
The export's manifest names them (``neighbours.silent_donors``). Over the shared pool (the predict
path searched as many deeper as an aspect has silent donors, those left out) the lists are equal;
the silent donors are the only ones apart.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from protea_contracts import PredictGOTermsPayload
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core.operations.predict_go_terms._batch_op import PredictGOTermsBatchOperation
from protea.core.operations.predict_go_terms._receipt import run_receipt
from protea.core.world_model import files
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.supervised_head_world import DENIED_MEMBER, HeadWorld
from tests.test_world_model_training_set_on_postgres import (  # noqa: F401
    DEPTH,
    _accretion,
    _export,
    _members,
    _payload,
    _table,
    pg,
    world,
)


def _predicted(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    members: str,
    queries: list[str],
    tmp: Path,
    depth: int,
) -> Any:  # noqa: F811
    """One real batch over the donor set's experimental rows, its neighbourhoods written."""
    from protea.core import disk_cache
    from protea.core.operations.predict_go_terms import _batch_op_reference as reference
    from protea.core.operations.predict_go_terms._store import StorePredictionsOperation

    fields: dict[str, Any] = {
        "embedding_config_id": str(world.config.id),
        "annotation_set_id": str(world.photo.annotation_set_id),
        "ontology_snapshot_id": str(world.photo.ontology_snapshot_id),
        "limit_per_entry": depth,
        "aspect_separated_knn": True,
        "search_backend": "numpy",
        "metric": "cosine",
        "self_exclusion": "accession",
        "donor_policy": {"donor_set_id": members, "evidence_channels": ["truth"]},
        "compute_alignments": False,
        "compute_taxonomy": False,
    }
    job_id = uuid.uuid4()
    receipt = run_receipt(PredictGOTermsPayload(**fields, query_accessions=queries), job_id)
    pset = PredictionSet(
        embedding_config_id=world.config.id,
        annotation_set_id=world.photo.annotation_set_id,
        ontology_snapshot_id=world.photo.ontology_snapshot_id,
        limit_per_entry=depth,
        meta=receipt,
    )
    pg.add(pset)
    pg.flush()
    batch = {
        **fields,
        "prediction_set_id": str(pset.id),
        "parent_job_id": str(job_id),
        "query_accessions": queries,
    }
    with (
        patch.object(reference, "_REF_CACHE", {}),
        patch.object(disk_cache, "_DISK_CACHE_DIR", tmp / "pool"),
    ):
        result = PredictGOTermsBatchOperation().execute(pg, batch, emit=lambda *a, **k: None)
    for _queue, message in result.publish_operations:
        payload = json.loads(json.dumps(message["payload"], default=float))
        StorePredictionsOperation().execute(pg, payload, emit=lambda *a, **k: None)
    return pset.id


@pytest.mark.integration
def test_the_lists_are_the_predict_paths_recorded_neighbourhoods(
    pg: Session,  # noqa: F811
    world: HeadWorld,  # noqa: F811
    tmp_path: Path,
) -> None:
    members = _members(pg, world)
    exported = _export(pg, _payload(world, members, _accretion(pg, world, tmp_path)))
    lists = _table(world, exported, files.NEIGHBOURS).to_pylist()
    queries = sorted({r["accession"] for r in lists})
    manifest = json.loads(world.store.get(exported["files"][files.MANIFEST]["uri"]))
    named = manifest["neighbours"]["silent_donors"]
    silent = {(code, a) for code, accessions in named.items() for a in accessions}
    assert silent == {("F", DENIED_MEMBER)}
    deeper = max(len(accessions) for accessions in named.values())
    set_id = _predicted(pg, world, members, queries, tmp_path, DEPTH + deeper)
    recorded = pg.execute(
        text(
            "SELECT protein_accession, aspect, neighbour_accessions, neighbour_distances "
            "FROM prediction_neighbourhood WHERE prediction_set_id = :p"
        ),
        {"p": set_id},
    ).all()
    assert recorded
    mine: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for r in lists:
        mine.setdefault((r["accession"], r["aspect"]), []).append(
            (r["donor_accession"], r["cosine_distance"])
        )
    ranked = {(a, aspect): list(zip(d, x, strict=True)) for a, aspect, d, x in recorded}
    theirs = {
        (a, aspect): [(d, x) for d, x in found if (aspect, d) not in silent][:DEPTH]
        for (a, aspect), found in ranked.items()
    }
    # The difference is the silent donors: the predict path ranks them, the export never does.
    assert any((k[1], d) in silent for k, v in ranked.items() for d, _ in v)
    assert not any((k[1], d) in silent for k, v in mine.items() for d, _ in v)
    assert {k for k, v in theirs.items() if v} == set(mine)
    for key, found in mine.items():
        assert [d for d, _ in found] == [d for d, _ in theirs[key]], key
        assert all(abs(x - y) <= 1e-6 for (_, x), (_, y) in zip(found, theirs[key], strict=True))
