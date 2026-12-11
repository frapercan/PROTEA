"""The evidence-token export against Postgres, on the trees' calibration world (rung 11b, WP-28).

The trees over the sources are exported on the world of
``tests/helpers/calibration_world.py`` (``tests/test_reranker_over_sources_end_to_end.py``),
and the tokens follow them:

- on a fitting window (mode ``fit``) the candidates are the trees' export's rows, the
  homology tokens are the vote's evidence rows, and the trees' record-derived columns,
  recomputed from the tokens, equal the export's own; the manifest names every file's class;
- on the selection window (mode ``apply``) the window's truth and its t1 annotation set are
  unreachable, and the columns recomputed from the tokens equal the trees' function's;
  the export is written again identically;
- every own token's evidence channel is the one Postgres's ``evidence_channel_of`` reads,
  whatever the channel;
- the expanded rows of a fitting window carry the trees' labels; the read window's none;
- a neighbour ledger is read donor by donor, and a query named as its own donor is refused.

Every operation runs from its payload, as a worker would run it.
"""

from __future__ import annotations

import io
import json
import uuid
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
import tests.test_reranker_over_sources_end_to_end as trees_world
from protea.core import method_write
from protea.core._artifact_identity import fetch_and_verify
from protea.core.evidence_tokens import (
    CANDIDATES,
    EXPANDED_ROWS,
    FILE_CLASSES,
    HOMOLOGY_TOKENS,
    MANIFEST,
    OWN_TOKENS,
    SAME_AS_TREES,
)
from protea.core.operations import _evidence_token_extras as extras
from protea.core.operations import export_evidence_tokens as tokens
from protea.core.operations._calibration_frame import CalibrationRefused, window_photo
from protea.core.operations._evidence_token_reads import ledger_entries, photo_rows
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.go_prediction import GOPrediction
from tests.helpers.calibration_world import CalibrationWorld
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_reranker_over_sources_end_to_end import trees, world  # noqa: F401

EXTRAS = ["known_state", "own_nonexperimental_summary", "candidate_expansion"]


@pytest.fixture()
def recorded(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> dict[str, str]:
    """The trees' export's job, its payload kept as a worker keeps it; the tokens' scratch."""
    found: dict[str, str] = {}
    run = trees_world._run

    def keeping(
        session: Session, operation: Any, payload: dict[str, Any], **kwargs: Any
    ) -> dict[str, Any]:
        result = run(session, operation, payload, **kwargs)
        if operation.name == "export_reranker_dataset_from_sources":
            job = session.execute(
                text("SELECT id FROM job WHERE operation = :o ORDER BY created_at DESC LIMIT 1"),
                {"o": operation.name},
            ).scalar_one()
            session.execute(
                text(
                    "UPDATE job SET payload = CAST(:p AS jsonb), status = 'SUCCEEDED' WHERE id = :j"
                ),
                {"p": json.dumps(payload), "j": job},
            )
            session.commit()
            found["job_id"] = str(job)
        return result

    monkeypatch.setattr(trees_world, "_run", keeping)
    scratch = tmp_path / "token-scratch"
    scratch.mkdir()
    monkeypatch.setattr(tokens, "scratch_root", lambda: str(scratch))
    return found


def _export(pg: Session, payload: dict[str, Any]) -> dict[str, Any]:  # noqa: F811
    return trees_world._run(pg, tokens.ExportEvidenceTokensOperation(), payload)


def _read(world: CalibrationWorld, result: dict[str, Any], name: str) -> Any:  # noqa: F811
    entry = result["files"][name]
    blob = fetch_and_verify(world.store, entry["uri"], entry["sha256"], name)
    if name.endswith(".json"):
        return json.loads(blob)
    return pq.read_table(io.BytesIO(blob)).to_pandas()


def _trees_reference(recorded: dict[str, str], trees: dict[str, Any]) -> dict[str, str]:  # noqa: F811
    return {"job_id": recorded["job_id"], "manifest_sha256": trees["exported"]["manifest_sha256"]}


#: The rows given to a target of the fitting window at t0, none experimental, so that the
#: trees' rows stay theirs: (term, code, reference, qualifier).
OWN_ROWS: tuple[tuple[str, str, str, str | None], ...] = (
    ("GO:0000003", "IEA", "GO_REF:0000002", None),
    ("GO:0000005", "ISS", "PMID:5", None),
    ("GO:0000006", "IEA", "GO_REF:0000002", "NOT"),
)

#: Expanded rows handed to the labelling: a gain, a gain, a root and a row of another aspect.
EXPANDED = pd.DataFrame(
    {
        "accession": ["G1", "G2", "G2", "G2"],
        "aspect": ["P", "P", "P", "F"],
        "go_id": ["GO:0000005", "GO:0000002", "GO:0008150", "GO:0000003"],
        "depth": pd.array([1, 1, 1, 2], dtype="int8"),
    }
)

_CHANNELS = (
    "SELECT pga.protein_accession, gt.go_id, evidence_channel_of(p.channel_table_sha256, "
    "pga.evidence_code, pga.db_reference, pga.with_from, coalesce(m.superset, false)) "
    "FROM cut_photo p "
    "JOIN protein_go_annotation pga ON pga.annotation_set_id = p.annotation_set_id "
    "JOIN go_term gt ON gt.id = pga.go_term_id "
    "LEFT JOIN cut_photo_member m ON m.photo_id = p.id AND m.accession = pga.protein_accession "
    "WHERE p.id = :p AND (pga.qualifier IS NULL OR pga.qualifier NOT LIKE '%NOT%')"
)


def _give_own_rows(pg: Session, world: CalibrationWorld, window: str) -> None:  # noqa: F811
    eset = pg.get(EvaluationSet, uuid.UUID(window))
    photo = window_photo(pg, eset)
    cut = next(c for c, found in world.photos.items() if found.id == photo.id)
    ids = world.term_ids[cut]
    pg.add_all(
        ProteinGOAnnotation(
            annotation_set_id=photo.annotation_set_id,
            protein_accession="G1",
            go_term_id=ids[go_id],
            evidence_code=code,
            qualifier=qualifier,
            db_reference=reference,
        )
        for go_id, code, reference, qualifier in OWN_ROWS
    )
    pg.commit()


@pytest.mark.integration
def test_a_fitting_windows_tokens_follow_the_trees_export_and_reproduce_its_columns(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    trees: dict[str, Any],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window = world.fit_window_ids()[0]
    _give_own_rows(pg, world, window)
    monkeypatch.setattr(extras, "expanded_rows", lambda *_args: EXPANDED.copy())
    reference = _trees_reference(recorded, trees)
    payload = {"evaluation_set_id": window, "mode": "fit", "rows": reference, "extras": EXTRAS}
    result = _export(pg, payload)
    assert result["same_information"], result["differing_columns"]
    manifest = _read(world, result, MANIFEST)
    assert manifest["same_information"]["differences"] == {}
    assert manifest["same_information"]["donor_rows_without_a_record"] == 0
    assert {n: f["class"] for n, f in manifest["files"].items()} == {
        n: FILE_CLASSES[n] for n in manifest["files"]
    }
    assert manifest["files"][CANDIDATES]["class"] == SAME_AS_TREES
    assert result["prefix"].startswith(f"evidence-tokens/{window}/fit/")

    entry = trees["exported"]["files"][f"window-{window}.parquet"]
    blob = fetch_and_verify(world.store, entry["uri"], entry["sha256"], "the trees' window")
    exported = pq.read_table(io.BytesIO(blob), columns=["accession", "aspect", "go_id"])
    candidates = _read(world, result, CANDIDATES)
    assert candidates[["accession", "aspect", "go_id"]].values.tolist() == (
        exported.to_pandas().values.tolist()
    )

    homology = _read(world, result, HOMOLOGY_TOKENS)
    assert len(homology) and set(homology["evidence_channel"]) == {"truth"}
    assert homology["behind_the_score"].all() and set(homology["sub_source"]) == {"homology-truth"}

    own = _read(world, result, OWN_TOKENS)
    channels = pg.execute(text(_CHANNELS), {"p": uuid.UUID(manifest["photo"]["id"])}).all()
    expected = {(a, g, c) for a, g, c in channels if a == "G1"}
    found = set(zip(own["accession"], own["go_id"], own["evidence_channel"], strict=True))
    assert found == expected and ("G1", "GO:0000003", "signature_electronic") in found
    assert not own["behind_the_score"].any()  # the stack reads no own annotations
    photo = window_photo(pg, pg.get(EvaluationSet, uuid.UUID(window)))
    donors = photo_rows(pg, photo, ["D1", "D2", "D3"])
    every = {(a, g, c) for a, g, c in channels if a in {"D1", "D2", "D3"}}
    read = zip(donors["accession"], donors["go_id"], donors["evidence_channel"], strict=True)
    assert set(read) == every and every

    expanded = _read(world, result, EXPANDED_ROWS)
    rows = expanded[["accession", "go_id", "label", "fitting"]].values.tolist()
    assert rows == [
        ["G1", "GO:0000005", 1, True],
        ["G2", "GO:0000002", 1, True],
        ["G2", "GO:0008150", 0, False],
    ]
    assert manifest["counts"]["expanded_rows_outside_the_benchmark"] == 1


@pytest.mark.integration
def test_the_read_windows_tokens_never_read_its_truth_and_reproduce_the_trees_columns(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    trees: dict[str, Any],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selection = world.selection
    payload = {
        "evaluation_set_id": str(selection.id),
        "mode": "apply",
        "rows": trees["calibrated"],
        "sources": _trees_reference(recorded, trees),
        "extras": EXTRAS,
    }

    def unreachable(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the export read the window's truth")

    with monkeypatch.context() as blocked:
        blocked.setattr("protea.core._evaluation_groundtruth.read_groundtruth", unreachable)
        blocked.setattr(method_write, "load_evaluation_data_for_set", unreachable)
        closing, get = selection.new_annotation_set_id, pg.get

        def guarded(entity: Any, key: Any, *args: Any, **kwargs: Any) -> Any:
            if key == closing:
                raise AssertionError("the export read the window's t1 annotation set")
            return get(entity, key, *args, **kwargs)

        blocked.setattr(pg, "get", guarded)
        result = _export(pg, payload)
        again = _export(pg, payload)

    assert result["same_information"], result["differing_columns"]
    assert again["manifest_sha256"] == result["manifest_sha256"]
    assert result["prefix"].startswith(f"evidence-tokens/{selection.id}/apply/")
    expanded = _read(world, result, EXPANDED_ROWS)
    assert "label" not in expanded.columns
    candidates = _read(world, result, CANDIDATES)
    assert len(candidates) == result["candidates"] > 0


@pytest.mark.integration
def test_the_read_windows_rows_are_the_stacks_sets_and_a_fitting_window_the_exports(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    trees: dict[str, Any],  # noqa: F811
) -> None:
    reference = _trees_reference(recorded, trees)
    selection = str(world.selection.id)
    with pytest.raises(CalibrationRefused, match="fitting windows"):
        _export(pg, {"evaluation_set_id": selection, "mode": "fit", "rows": reference})
    wrong = {"term-frequency": trees["calibrated"]["term-frequency"]}
    with pytest.raises(CalibrationRefused, match="reads sub-sources"):
        _export(
            pg,
            {"evaluation_set_id": selection, "mode": "apply", "rows": wrong, "sources": reference},
        )
    other = {**reference, "manifest_sha256": "b" * 64}
    window = world.fit_window_ids()[0]
    with pytest.raises(CalibrationRefused, match="no trees' export"):
        _export(pg, {"evaluation_set_id": window, "mode": "fit", "rows": other})


def _ledger_row(set_id: str, term: int, query: str, donors: list[str] | None) -> GOPrediction:
    ranks = None if donors is None else list(range(1, len(donors) + 1))
    return GOPrediction(
        prediction_set_id=uuid.UUID(set_id),
        protein_accession=query,
        go_term_id=term,
        ref_protein_accession="D3" if donors is None else donors[0],
        distance=0.3,
        k_position=4,
        sequence_rank=2,
        donor_accessions=donors,
        donor_k_positions=ranks,
        donor_sequence_ranks=ranks,
        donor_distances=None if ranks is None else [0.1 * r for r in ranks],
    )


@pytest.mark.integration
def test_a_neighbour_ledger_is_read_entry_by_entry_and_no_query_is_its_own_donor(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    trees: dict[str, Any],  # noqa: F811
) -> None:
    ledger = trees["calibrated"]["homology-truth"]  # any prediction set holds a ledger's rows
    term = world.term_ids[max(world.term_ids)]["GO:0000005"]
    pg.add_all(
        [
            _ledger_row(ledger, term, "G1", ["D1", "D2"]),
            _ledger_row(ledger, term, "G2", None),
        ]
    )
    pg.commit()
    entries = ledger_entries(pg, ledger, ["G1", "G2"])
    rows = entries[["accession", "go_id", "donor", "rank"]].values.tolist()
    assert sorted(rows) == [
        ["G1", "GO:0000005", "D1", 1],
        ["G1", "GO:0000005", "D2", 2],
        ["G2", "GO:0000005", "D3", 4],
    ]
    pg.add(_ledger_row(ledger, term, "G3", ["G3", "D1"]))
    pg.commit()
    with pytest.raises(CalibrationRefused, match="own donor"):
        ledger_entries(pg, ledger, ["G3"])
