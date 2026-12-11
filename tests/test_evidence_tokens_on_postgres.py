"""The evidence-token export against Postgres, on the trees' calibration world (rung 11b, WP-28).

The trees over the sources are exported on the world of
``tests/helpers/calibration_world.py`` (as ``tests/test_reranker_over_sources_end_to_end.py``
exports them: the sources calibrated on the fitting windows, applied on the selection
window, the stack exported), and the tokens follow them:

- on a fitting window (mode ``fit``) the candidates are the trees' export's rows, the
  homology tokens are the vote's evidence rows, and every column of the trees' export but
  the information accretion, recomputed from the tokens and the scores, equals the
  export's own; the manifest names every file's class;
- on the selection window (mode ``apply``) no statement reaches the window's truth (every
  statement sent to Postgres is checked), and the columns recomputed from the tokens equal
  the trees' function's; the export is written again identically;
- with a nearest neighbour in the stack, each row's closest donor and its route and band
  are the trees' own (``neighbour_donor_columns``, the export's donor columns), a
  neighbour of a source no trees column reads writes only its extra, and rows put back in
  another physical order give the same files;
- every own token's evidence channel is the one Postgres's ``evidence_channel_of`` reads
  with the photo's channel table, whatever the channel;
- the expanded rows of a fitting window carry the trees' labels; the read window's none;
- a trees' export is named by the job that wrote it and the manifest the job recorded; a
  world source that read past its window's start, a set not applied from the export's
  calibration and one of several input sets are refused;
- a neighbour ledger is read donor by donor, and a query named as its own donor is refused.

Every operation runs from its payload, as a worker would run it.
"""

from __future__ import annotations

import io
import json
import uuid
from collections.abc import Callable, Mapping
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from sqlalchemy import event, text
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
import tests.test_reranker_over_sources_end_to_end as trees_world
from protea.core import method_write
from protea.core._artifact_identity import fetch_and_verify
from protea.core._evaluation_groundtruth import groundtruth_key_for
from protea.core.evidence_tokens import (
    CANDIDATES,
    DONOR_DETAIL,
    EXPANDED_ROWS,
    FILE_CLASSES,
    HOMOLOGY_TOKENS,
    MANIFEST,
    NEIGHBOUR_TOKENS,
    OTHER_NEIGHBOUR_DONORS,
    OWN_TOKENS,
    PAIR_ALIGNMENTS,
    RETRIEVAL_DEPTH_DONORS,
    SAME_AS_TREES,
    WORLD_SOURCE,
    extra_class,
)
from protea.core.leakage_guard import LeakageRefusal
from protea.core.operations import _evidence_token_extras as extras
from protea.core.operations import _evidence_token_window as window_module
from protea.core.operations import export_evidence_tokens as tokens
from protea.core.operations import export_reranker_dataset_from_sources as export_trees
from protea.core.operations._calibration_attribute_columns import neighbour_donor_columns
from protea.core.operations._calibration_frame import CalibrationRefused, window_photo
from protea.core.operations._calibration_rows import Vocabulary, set_row
from protea.core.operations._evidence_channel_store import store_channels
from protea.core.operations._evidence_token_reads import ledger_entries, photo_rows
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.core.operations.fit_regime_calibration import FitRegimeCalibrationOperation
from protea.core.reranker_sources.encoding import CATEGORY_VALUES
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.protein_go_annotation import ProteinGOAnnotation
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.go_prediction import GOPrediction
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.calibration_world import TARGETS, CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.test_build_method_bundle import pg  # noqa: F401
from tests.test_reranker_over_sources_end_to_end import world  # noqa: F401

EXTRAS = ["known_state", "own_nonexperimental_summary", "candidate_expansion"]
TREES_EXPORT = "export_reranker_dataset_from_sources"


def _succeeded(pg: Session, job: Any, result: Mapping[str, Any]) -> None:  # noqa: F811
    """Record ``result`` as a job's result, as a worker records it when the job succeeds."""
    pg.execute(
        text(
            "INSERT INTO job_event (job_id, level, event, fields) "
            "VALUES (:j, 'info', 'job.succeeded', CAST(:f AS jsonb))"
        ),
        {"j": job, "f": json.dumps({"result": dict(result)}, default=str)},
    )


@pytest.fixture()
def recorded(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> dict[str, str]:
    """The trees' export's job, its payload and result kept as a worker keeps them."""
    found: dict[str, str] = {}
    run = trees_world._run

    def keeping(
        session: Session, operation: Any, payload: dict[str, Any], **kwargs: Any
    ) -> dict[str, Any]:
        result = run(session, operation, payload, **kwargs)
        if operation.name == TREES_EXPORT:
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
            _succeeded(session, job, result)
            session.commit()
            found["job_id"] = str(job)
        return result

    monkeypatch.setattr(trees_world, "_run", keeping)
    scratch = tmp_path / "token-scratch"
    scratch.mkdir()
    monkeypatch.setattr(tokens, "scratch_root", lambda: str(scratch))
    return found


def _stack(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    declared: Mapping[str, Mapping[str, Any]],
    raw: Mapping[str, Mapping[str, str]],
    feature_sources: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """A stack calibrated on the fitting windows, applied on the selection window, exported."""
    fitting = world.fit_window_ids()
    common = {
        "fitting_windows": fitting,
        "folds": {"count": 5, "seed": trees_world.FOLD_SEED},
        "information_accretion_set_ids": world.fit_accretion(),
    }
    sources = [
        {
            "label": label,
            **declared[label],
            "fit_inputs": {"prediction_sets": {w: raw[label][w] for w in fitting}},
        }
        for label in declared
    ]
    calibration = trees_world._run(
        pg,
        FitRegimeCalibrationOperation(),
        {"name": "toy-tokens-calibrated", "sources": sources, "strata": ["cell"], **common},
    )["weights_id"]
    selection = str(world.selection.id)
    applied = trees_world._run(
        pg,
        ApplyRegimeCalibrationOperation(),
        {
            "calibration_weights_id": calibration,
            "evaluation_set_id": selection,
            "inputs": {label: raw[label][selection] for label in declared},
        },
    )
    sub_sources = [
        {
            "label": label,
            **declared[label],
            "fit_inputs": {"out_of_fold_weights_id": calibration, "label_in_weights": label},
        }
        for label in declared
    ]
    payload: dict[str, Any] = {"name": "toy-tokens-over-sources", "sub_sources": sub_sources}
    if feature_sources:
        payload["feature_sources"] = dict(feature_sources)
    exported = trees_world._run(
        pg, export_trees.ExportRerankerDatasetFromSourcesOperation(), {**payload, **common}
    )
    return {
        "raw": raw,
        "calibrated": {label: applied["sets"][label]["prediction_set_id"] for label in declared},
        "exported": exported,
    }


@pytest.fixture()
def stack(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
) -> dict[str, Any]:
    """The trees' two-source stack (a homology vote of the truth channel, term frequency)."""
    raw = {
        label: {str(w.id): trees_world._raw(pg, w, label) for w in world.windows}
        for label in trees_world.SOURCES
    }
    return _stack(pg, world, trees_world.SOURCES, raw)


def _export(pg: Session, payload: dict[str, Any]) -> dict[str, Any]:  # noqa: F811
    return trees_world._run(pg, tokens.ExportEvidenceTokensOperation(), payload)


def _read(world: CalibrationWorld, result: dict[str, Any], name: str) -> Any:  # noqa: F811
    entry = result["files"][name]
    blob = fetch_and_verify(world.store, entry["uri"], entry["sha256"], name)
    if name.endswith(".json"):
        return json.loads(blob)
    return pq.read_table(io.BytesIO(blob)).to_pandas()


def _trees_reference(recorded: dict[str, str], stack: dict[str, Any]) -> dict[str, str]:
    return {"job_id": recorded["job_id"], "manifest_sha256": stack["exported"]["manifest_sha256"]}


def _trees_file(world: CalibrationWorld, stack: dict[str, Any], window: str) -> pd.DataFrame:  # noqa: F811
    entry = stack["exported"]["files"][f"window-{window}.parquet"]
    blob = fetch_and_verify(world.store, entry["uri"], entry["sha256"], "the trees' window")
    return pq.read_table(io.BytesIO(blob)).to_pandas()


def _cut_of(world: CalibrationWorld, photo: Any) -> int:  # noqa: F811
    return next(c for c, found in world.photos.items() if found.id == photo.id)


#: What a set records of the code that wrote it and of the proteins it was asked about.
_IDENTITY = ("code_revision", "dependency_revisions", "query_population")


def _identity(pg: Session, set_id: str) -> tuple[Any, dict[str, Any]]:  # noqa: F811
    """What a stored set records of the code that wrote it and the proteins it was asked
    about: its query set, and the keys of its ``meta`` that say so."""
    row = set_row(pg, set_id)
    meta = row.get("meta") or {}
    return row.get("query_set_id"), {key: meta[key] for key in _IDENTITY if key in meta}


def _encoder(pg: Session) -> uuid.UUID:  # noqa: F811
    """A pretrained encoding, which read no label: the producer of a set written by hand."""
    config = EmbeddingConfig(model_name="toy-encoder", layer_indices=[])
    pg.add(config)
    pg.flush()
    return config.id


#: The rows given to a target of the fitting window at t0, none experimental, so that the
#: trees' rows stay theirs: (term, code, reference, qualifier). The last has a code the
#: photo's channel table does not list, so it has no channel.
OWN_ROWS: tuple[tuple[str, str, str, str | None], ...] = (
    ("GO:0000003", "IEA", "GO_REF:0000002", None),
    ("GO:0000005", "ISS", "PMID:5", None),
    ("GO:0000006", "IEA", "GO_REF:0000002", "NOT"),
    ("GO:0000004", "XYZ", "PMID:7", None),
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
    ids = world.term_ids[_cut_of(world, photo)]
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
    stack: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window = world.fit_window_ids()[0]
    _give_own_rows(pg, world, window)
    monkeypatch.setattr(extras, "expanded_rows", lambda *_args: EXPANDED.copy())
    reference = _trees_reference(recorded, stack)
    payload = {"evaluation_set_id": window, "mode": "fit", "rows": reference, "extras": EXTRAS}
    result = _export(pg, payload)
    assert result["same_information"], result["differing_columns"]
    manifest = _read(world, result, MANIFEST)
    assert manifest["same_information"]["differences"] == {}
    assert "calibrated_homology_vote" in manifest["same_information"]["columns"]
    assert "information_accretion" not in manifest["same_information"]["columns"]
    assert manifest["same_information"]["donor_rows_without_a_record"] == 0
    assert {n: f["class"] for n, f in manifest["files"].items()} == {
        n: FILE_CLASSES[n] for n in manifest["files"]
    }
    assert manifest["files"][CANDIDATES]["class"] == SAME_AS_TREES
    assert result["prefix"].startswith(f"evidence-tokens/{window}/fit/")

    exported = _trees_file(world, stack, window)[["accession", "aspect", "go_id"]]
    candidates = _read(world, result, CANDIDATES)
    assert candidates[["accession", "aspect", "go_id"]].values.tolist() == (
        exported.values.tolist()
    )

    homology = _read(world, result, HOMOLOGY_TOKENS)
    assert len(homology) and set(homology["evidence_channel"]) == {"truth"}
    assert homology["behind_the_score"].all() and set(homology["sub_source"]) == {"homology-truth"}

    own = _read(world, result, OWN_TOKENS)
    own["evidence_channel"] = own["evidence_channel"].astype(object)
    own.loc[own["evidence_channel"].isna(), "evidence_channel"] = None
    channels = pg.execute(text(_CHANNELS), {"p": uuid.UUID(manifest["photo"]["id"])}).all()
    expected = {(a, g, c) for a, g, c in channels if a == "G1"}
    found = set(zip(own["accession"], own["go_id"], own["evidence_channel"], strict=True))
    assert found == expected and ("G1", "GO:0000003", "signature_electronic") in found
    assert ("G1", "GO:0000004", None) in found  # a key the table does not list, kept
    assert not own["behind_the_score"].any()  # the stack reads no own annotations
    assert manifest["counts"][f"{OWN_TOKENS}:rows_without_a_channel"] == 1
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


def _truth_guard(window: EvaluationSet) -> Callable[..., None]:
    """A listener refusing any statement that reaches ``window``'s truth.

    The window's truth is its t1 annotation set and what was scored against it: a
    statement that binds the t1 set's id, or names a table of scores against a truth, is
    refused before it is sent.
    """
    closing = str(window.new_annotation_set_id)
    scored = ("evaluation_result", "evaluation_operating_point")

    def values(parameters: Any) -> list[str]:
        if isinstance(parameters, Mapping):
            parameters = list(parameters.values())
        found: list[str] = []
        for value in parameters or ():
            if isinstance(value, (Mapping, list, tuple)):
                found.extend(values(value))
            else:
                found.append(str(value))
        return found

    def guard(_conn: Any, _cursor: Any, statement: str, parameters: Any, *_args: Any) -> None:
        if closing in statement or closing in values(parameters):
            raise AssertionError(f"a statement reached the window's t1 set: {statement[:160]}")
        if any(name in statement for name in scored):
            raise AssertionError(f"a statement read scores against a truth: {statement[:160]}")

    return guard


@pytest.mark.integration
def test_the_read_windows_tokens_never_read_its_truth_and_reproduce_the_trees_columns(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    stack: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selection = world.selection
    payload = {
        "evaluation_set_id": str(selection.id),
        "mode": "apply",
        "rows": stack["calibrated"],
        "sources": _trees_reference(recorded, stack),
        "extras": EXTRAS,
    }

    def unreachable(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the export read the window's truth")

    truth_folder = groundtruth_key_for(selection.id).rsplit("/", 1)[0]
    engine = pg.get_bind()
    guard = _truth_guard(selection)
    with monkeypatch.context() as blocked:
        blocked.setattr("protea.core._evaluation_groundtruth.read_groundtruth", unreachable)
        blocked.setattr(method_write, "load_evaluation_data_for_set", unreachable)
        closing, get, fetch = selection.new_annotation_set_id, pg.get, world.store.get

        def guarded(entity: Any, key: Any, *args: Any, **kwargs: Any) -> Any:
            if key == closing:
                raise AssertionError("the export read the window's t1 annotation set")
            return get(entity, key, *args, **kwargs)

        def stored(key: str) -> bytes:
            if key.startswith(truth_folder):
                raise AssertionError("the export read the window's truth file")
            return fetch(key)

        blocked.setattr(pg, "get", guarded)
        blocked.setattr(world.store, "get", stored)
        event.listen(engine, "before_cursor_execute", guard)
        try:
            result = _export(pg, payload)
            again = _export(pg, payload)
            # The guard is live: a read of the window's truth is refused.
            reach = "SELECT count(*) FROM protein_go_annotation WHERE annotation_set_id = :s"
            with pytest.raises(AssertionError, match="t1 set"):
                pg.execute(text(reach), {"s": closing})
        finally:
            event.remove(engine, "before_cursor_execute", guard)
            pg.rollback()

    assert result["same_information"], result["differing_columns"]
    assert again["manifest_sha256"] == result["manifest_sha256"]
    assert result["prefix"].startswith(f"evidence-tokens/{selection.id}/apply/")
    expanded = _read(world, result, EXPANDED_ROWS)
    assert "label" not in expanded.columns
    candidates = _read(world, result, CANDIDATES)
    assert len(candidates) == result["candidates"] > 0


@pytest.mark.integration
def test_a_trees_export_is_named_by_the_job_that_wrote_it_and_the_manifest_it_recorded(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    stack: dict[str, Any],
) -> None:
    reference = _trees_reference(recorded, stack)
    window = world.fit_window_ids()[0]

    def fit(rows: dict[str, str]) -> dict[str, Any]:
        return _export(pg, {"evaluation_set_id": window, "mode": "fit", "rows": rows})

    with pytest.raises(CalibrationRefused, match="is not in job"):
        fit({**reference, "job_id": str(uuid.uuid4())})
    other = str(make_job(pg, "fit_regime_calibration"))
    with pytest.raises(CalibrationRefused, match="ran 'fit_regime_calibration'"):
        fit({**reference, "job_id": other})
    running = make_job(pg, TREES_EXPORT)
    pg.execute(
        text("UPDATE job SET payload = (SELECT payload FROM job WHERE id = :r) WHERE id = :j"),
        {"r": recorded["job_id"], "j": running},
    )
    pg.commit()
    with pytest.raises(CalibrationRefused, match="not succeeded"):
        fit({**reference, "job_id": str(running)})
    pg.execute(text("UPDATE job SET status = 'SUCCEEDED' WHERE id = :j"), {"j": running})
    pg.commit()
    with pytest.raises(CalibrationRefused, match="recorded the manifest None"):
        fit({**reference, "job_id": str(running)})
    with pytest.raises(CalibrationRefused, match="recorded the manifest"):
        fit({**reference, "manifest_sha256": "b" * 64})
    _succeeded(pg, running, {"manifest_sha256": "c" * 64})
    pg.commit()
    with pytest.raises(CalibrationRefused, match="no trees' export"):
        fit({"job_id": str(running), "manifest_sha256": "c" * 64})


@pytest.mark.integration
def test_the_read_windows_rows_are_the_stacks_sets_and_a_fitting_window_the_exports(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    stack: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reference = _trees_reference(recorded, stack)
    selection = str(world.selection.id)

    def apply(rows: dict[str, str]) -> dict[str, Any]:
        payload = {"evaluation_set_id": selection, "mode": "apply", "rows": rows}
        return _export(pg, {**payload, "sources": reference})

    with pytest.raises(CalibrationRefused, match="fitting windows"):
        _export(pg, {"evaluation_set_id": selection, "mode": "fit", "rows": reference})
    with pytest.raises(CalibrationRefused, match="reads sub-sources"):
        apply({"term-frequency": stack["calibrated"]["term-frequency"]})
    raw = stack["raw"]["homology-truth"][selection]
    with pytest.raises(CalibrationRefused, match="was not applied from weights"):
        apply({**stack["calibrated"], "homology-truth": raw})
    pg.execute(
        text(
            "UPDATE prediction_set SET meta = jsonb_set(meta, '{input_sets,second}', "
            "to_jsonb(CAST(:x AS text))) WHERE id = :s"
        ),
        {"x": raw, "s": stack["calibrated"]["homology-truth"]},
    )
    pg.commit()
    # A regime calibration's set names its label by its one input, so it is refused there...
    with pytest.raises(CalibrationRefused, match="applies weights .* to None"):
        apply(stack["calibrated"])
    # ...and, were the provenance of another kind, by the count of its inputs.
    with monkeypatch.context() as passed:
        passed.setattr(window_module, "refuse_unless_applied_from", lambda *_a, **_k: None)
        with pytest.raises(CalibrationRefused, match="records 2 input sets"):
            apply(stack["calibrated"])


@pytest.mark.integration
def test_a_world_source_that_read_past_its_windows_start_is_refused(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    stack: dict[str, Any],
) -> None:
    window = world.fit_window_ids()[0]
    eset = pg.get(EvaluationSet, uuid.UUID(window))
    opening, late = window_photo(pg, eset), world.photos[max(world.photos)]
    assert late.cut_release > opening.cut_release
    found = PredictionSet(
        embedding_config_id=_encoder(pg),
        annotation_set_id=late.annotation_set_id,
        ontology_snapshot_id=late.ontology_snapshot_id,
        limit_per_entry=1,
        meta={"evaluation_set_id": window},
    )
    pg.add(found)
    pg.commit()
    payload = {
        "evaluation_set_id": window,
        "mode": "fit",
        "rows": _trees_reference(recorded, stack),
        "extras": ["world_source"],
        "world_source_set_id": str(found.id),
    }
    with pytest.raises(LeakageRefusal, match=f"donor corpus is of {late.cut_release}"):
        _export(pg, payload)
    with pytest.raises(CalibrationRefused, match="is not stored"):
        _export(pg, {**payload, "world_source_set_id": str(uuid.uuid4())})


# --- a nearest neighbour in the stack ---------------------------------------------------

#: Each neighbour sub-source's ledger row for every target at every window: (term, its
#: closest donor, the donors in retrieval order, the score of an odd target, of an even
#: one). The odd targets gain GO:0000005 and the even ones GO:0000002, so the neighbour's
#: scores tell the gains apart and it wins the donor columns where it is right; its closest
#: donor of GO:0000005, D3, is not the homology vote's, so the rows it wins say so.
LEDGERS: dict[str, tuple[tuple[str, str, tuple[str, ...], float, float], ...]] = {
    "neighbour": (
        ("GO:0000005", "D3", ("D3", "D2"), 0.8, 0.3),
        ("GO:0000002", "D1", ("D1", "D2"), 0.25, 0.7),
    ),
    "encoder-neighbour": (
        ("GO:0000005", "D2", ("D2",), 0.6, 0.4),
        ("GO:0000002", "D1", ("D1", "D3"), 0.4, 0.6),
    ),
}

#: The stack with the two neighbours: one feeds the trees' neighbour source (its closest
#: donor is read by the donor columns), one an own-encoder neighbour, whose donors no
#: trees column reads.
NEIGHBOUR_STACK: dict[str, dict[str, Any]] = {
    "homology-truth": trees_world.SOURCES["homology-truth"],
    "neighbour": {"kind": "nearest_neighbour", "channel": "truth"},
    "encoder-neighbour": {"kind": "nearest_neighbour", "channel": "truth"},
    "term-frequency": trees_world.SOURCES["term-frequency"],
}

#: A second row of two donors at GO:0000005, electronic: a donor's rows at a term are then
#: several, in an order Postgres alone would not fix.
ELECTRONIC_ROWS: tuple[tuple[str, str], ...] = (("D2", "GO:0000005"), ("D3", "GO:0000005"))


def _neighbour_set(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    window: EvaluationSet,
    ledger: tuple[tuple[str, str, tuple[str, ...], float, float], ...],
    written: tuple[uuid.UUID, tuple[Any, Mapping[str, Any]]],
) -> str:
    """A nearest neighbour's scored ledger on ``window``: one row per (target, term).

    ``written`` is its encoding and what a set records of the code that wrote it and the
    proteins it was asked about (a source's set of the same window records them).
    """
    photo = window_photo(pg, window)
    ids = world.term_ids[_cut_of(world, photo)]
    encoder, (queries, identity) = written
    found = PredictionSet(
        embedding_config_id=encoder,
        annotation_set_id=photo.annotation_set_id,
        ontology_snapshot_id=photo.ontology_snapshot_id,
        query_set_id=queries,
        limit_per_entry=5,
        meta={
            **identity,
            "evaluation_set_id": str(window.id),
            "donor_policy": {"evidence_channels": ["truth"]},
        },
    )
    pg.add(found)
    pg.flush()
    for i, target in enumerate(TARGETS, start=1):
        for go_id, closest, donors, odd, even in ledger:
            ranks = list(range(1, len(donors) + 1))
            pg.add(
                GOPrediction(
                    prediction_set_id=found.id,
                    protein_accession=target,
                    go_term_id=ids[go_id],
                    ref_protein_accession=closest,
                    distance=0.1,
                    k_position=1,
                    sequence_rank=1,
                    method_score=odd if i % 2 else even,
                    donor_accessions=list(donors),
                    donor_k_positions=ranks,
                    donor_sequence_ranks=ranks,
                    donor_distances=[0.1 * r for r in ranks],
                )
            )
    pg.commit()
    return str(found.id)


@pytest.fixture()
def neighbours(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
) -> dict[str, Any]:
    """The stack with a homology vote, the two neighbours and term frequency, exported."""
    for cut, photo in world.photos.items():
        ids = world.term_ids[cut]
        pg.add_all(
            ProteinGOAnnotation(
                annotation_set_id=photo.annotation_set_id,
                protein_accession=donor,
                go_term_id=ids[go_id],
                evidence_code="IEA",
                qualifier=None,
                db_reference="GO_REF:0000002",
            )
            for donor, go_id in ELECTRONIC_ROWS
        )
        pg.flush()
        store_channels(pg, photo.id)
    pg.commit()
    raw = {
        label: {str(w.id): trees_world._raw(pg, w, label) for w in world.windows}
        for label in trees_world.SOURCES
    }
    encoder = _encoder(pg)
    written = {
        str(w.id): (encoder, _identity(pg, raw["homology-truth"][str(w.id)])) for w in world.windows
    }
    for label, ledger in LEDGERS.items():
        raw[label] = {
            str(w.id): _neighbour_set(pg, world, w, ledger, written[str(w.id)])
            for w in world.windows
        }
    return _stack(pg, world, NEIGHBOUR_STACK, raw, {"encoder-neighbour": "own_encoder_neighbor"})


def _put_back(pg: Session, table: str, where: str, params: dict[str, Any]) -> None:  # noqa: F811
    """Delete rows of ``table`` and insert them unchanged, the last first."""
    pg.execute(text(f"CREATE TEMPORARY TABLE moved AS SELECT * FROM {table} WHERE {where}"), params)
    pg.execute(text(f"DELETE FROM {table} WHERE {where}"), params)
    pg.execute(text(f"INSERT INTO {table} SELECT * FROM moved ORDER BY id DESC"))
    pg.execute(text("DROP TABLE moved"))
    pg.commit()


#: The rows in the order they are stored in (their physical position).
_LEDGER_AS_STORED = "SELECT id FROM go_prediction WHERE prediction_set_id = :s ORDER BY ctid"
_ROWS_AS_STORED = (
    "SELECT id FROM protein_go_annotation WHERE annotation_set_id = :s "
    "AND protein_accession = ANY(:a) ORDER BY ctid"
)


@pytest.mark.integration
def test_a_neighbours_closest_donor_route_and_band_are_the_trees_and_its_order_is_fixed(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    recorded: dict[str, str],
    neighbours: dict[str, Any],
) -> None:
    window = world.fit_window_ids()[0]
    ledger = neighbours["raw"]["neighbour"][window]
    photo = window_photo(pg, pg.get(EvaluationSet, uuid.UUID(window)))
    ids = world.term_ids[_cut_of(world, photo)]
    queries, identity = _identity(pg, ledger)
    source = PredictionSet(
        embedding_config_id=set_row(pg, ledger)["embedding_config_id"],
        annotation_set_id=photo.annotation_set_id,
        ontology_snapshot_id=photo.ontology_snapshot_id,
        query_set_id=queries,
        limit_per_entry=2,
        meta={**identity, "evaluation_set_id": window},
    )
    pg.add(source)
    pg.flush()
    for go_id, score in (("GO:0000005", 0.9), ("GO:0000002", 0.4)):
        pg.add(
            GOPrediction(
                prediction_set_id=source.id,
                protein_accession="G1",
                go_term_id=ids[go_id],
                ref_protein_accession="G1",
                method_score=score,
            )
        )
    pg.commit()
    payload = {
        "evaluation_set_id": window,
        "mode": "fit",
        "rows": _trees_reference(recorded, neighbours),
        "extras": [
            "donor_detail",
            "pair_alignments",
            "retrieval_depth_donors",
            "world_source",
            "other_neighbour_donors",
        ],
        "world_source_set_id": str(source.id),
    }
    result = _export(pg, payload)
    assert result["same_information"], result["differing_columns"]
    manifest = _read(world, result, MANIFEST)
    assert manifest["same_information"]["differences"] == {}
    assert manifest["same_information"]["donor_rows_without_a_record"] == 0
    assert manifest["files"][OTHER_NEIGHBOUR_DONORS]["class"] == extra_class(
        "other_neighbour_donors"
    )

    # The closest donor of each row is the one the trees' donor columns read.
    closest = _read(world, result, NEIGHBOUR_TOKENS)
    assert set(closest["sub_source"]) == {"neighbour"}
    pairs = closest[["accession", "go_id", "donor"]].drop_duplicates(ignore_index=True)
    assert not pairs.duplicated(["accession", "go_id"]).any() and len(pairs)
    proteins, terms = Vocabulary(), Vocabulary()
    batch = (
        np.array([proteins.code(a) for a in pairs["accession"]], dtype=np.int64),
        np.array([terms.code(g) for g in pairs["go_id"]], dtype=np.int64),
    )
    row = set_row(pg, ledger)
    theirs = neighbour_donor_columns(SimpleNamespace(session=pg), row, batch, (proteins, terms))
    assert [proteins.values[int(c)] for c in theirs] == pairs["donor"].tolist()
    assert set(pairs["donor"]) == {"D1", "D3"}

    # Its route and band are the export's donor columns on the rows the neighbour wins.
    trees = _trees_file(world, neighbours, window)
    wins = trees["calibrated_neighbor"] > trees["calibrated_homology_vote"]
    leaves = trees.loc[wins & trees["go_id"].isin(["GO:0000005", "GO:0000002"])]
    assert (leaves["go_id"] == "GO:0000005").any()
    own = closest.drop_duplicates(["accession", "go_id"]).set_index(
        ["accession", "go_id"], verify_integrity=True
    )
    for accession, go_id, route, band in zip(
        leaves["accession"],
        leaves["go_id"],
        leaves["donor_route"],
        leaves["donor_identity_band"],
        strict=True,
    ):
        token = own.loc[(accession, go_id)]
        assert CATEGORY_VALUES["donor_route"][int(route)] == token["route"]
        assert CATEGORY_VALUES["donor_identity_band"][int(band)] == token["identity_band"]

    # The other donors of the ledger, and the neighbour no trees column reads, as extras.
    deeper = _read(world, result, RETRIEVAL_DEPTH_DONORS)
    assert set(deeper["sub_source"]) == {"neighbour"} and set(deeper["donor"]) == {"D2"}
    electronic = deeper.loc[deeper["go_id"] == "GO:0000005", "evidence_channel"]
    assert {"truth", "signature_electronic"} <= set(electronic)
    others = _read(world, result, OTHER_NEIGHBOUR_DONORS)
    assert set(others["sub_source"]) == {"encoder-neighbour"}
    assert set(others["donor"]) == {"D1", "D2", "D3"}
    detail = _read(world, result, DONOR_DETAIL)
    read = {NEIGHBOUR_TOKENS, RETRIEVAL_DEPTH_DONORS, OTHER_NEIGHBOUR_DONORS}
    assert set(detail["token_file"]) == read
    assert len(detail) == len(closest) + len(deeper) + len(others)
    aligned = _read(world, result, PAIR_ALIGNMENTS)
    pairs_read = pd.concat([closest, deeper, others])[["accession", "donor"]].drop_duplicates()
    assert len(aligned) == len(pairs_read) and aligned["aligned"].all()
    assert (aligned["identity_global"] > 0).all() and "length_donor" in aligned.columns
    world_source = _read(world, result, WORLD_SOURCE)
    candidates = _read(world, result, CANDIDATES)
    at = world_source.merge(candidates, on="candidate", validate="one_to_one")
    g1 = at.loc[(at["accession"] == "G1") & (at["go_id"] == "GO:0000005")]
    assert g1["probability"].tolist() == [0.9] and g1["rank"].tolist() == [1.0]

    # Rows put back in another physical order give the same files.
    entries = ledger_entries(pg, ledger, list(TARGETS))
    stored = pg.execute(text(_LEDGER_AS_STORED), {"s": ledger}).scalars().all()
    _put_back(pg, "go_prediction", "prediction_set_id = :s", {"s": ledger})
    assert pg.execute(text(_LEDGER_AS_STORED), {"s": ledger}).scalars().all() != stored
    donors = {"s": photo.annotation_set_id, "a": ["D2", "D3"]}
    held = pg.execute(text(_ROWS_AS_STORED), donors).scalars().all()
    _put_back(
        pg,
        "protein_go_annotation",
        "annotation_set_id = :s AND protein_accession = ANY(:a)",
        donors,
    )
    assert pg.execute(text(_ROWS_AS_STORED), donors).scalars().all() != held
    again = _export(pg, payload)
    assert again["manifest_sha256"] == result["manifest_sha256"]
    pd.testing.assert_frame_equal(ledger_entries(pg, ledger, list(TARGETS)), entries)
    read = photo_rows(pg, photo, ["D3", "D2", "D1"])
    keys = read[["accession", "go_id", "evidence_code", "db_reference", "with_from"]]
    assert keys.fillna("").values.tolist() == sorted(keys.fillna("").values.tolist())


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
    stack: dict[str, Any],
) -> None:
    ledger = stack["calibrated"]["homology-truth"]  # any prediction set holds a ledger's rows
    term = world.term_ids[max(world.term_ids)]["GO:0000005"]
    other = world.term_ids[max(world.term_ids)]["GO:0000002"]
    pg.add_all(
        [
            _ledger_row(ledger, term, "G1", ["D1", "D2"]),
            _ledger_row(ledger, other, "G1", ["D2"]),
            _ledger_row(ledger, term, "G2", None),
        ]
    )
    pg.commit()
    entries = ledger_entries(pg, ledger, ["G1", "G2"])
    rows = entries[["accession", "go_id", "donor", "rank"]].values.tolist()
    assert rows == [
        ["G1", "GO:0000002", "D2", 1],
        ["G1", "GO:0000005", "D1", 1],
        ["G1", "GO:0000005", "D2", 2],
        ["G2", "GO:0000005", "D3", 4],
    ]
    pg.add(_ledger_row(ledger, term, "G3", ["G3", "D1"]))
    pg.commit()
    with pytest.raises(CalibrationRefused, match="own donor"):
        ledger_entries(pg, ledger, ["G3"])
    pg.add(_ledger_row(ledger, term, "G4", ["D1", "D1"]))
    pg.commit()
    with pytest.raises(CalibrationRefused, match="names donor D1 twice for G4"):
        ledger_entries(pg, ledger, ["G4"])
