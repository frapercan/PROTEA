"""On Postgres: an exploration of rung 1 against rung 0 reads the ladder (route step C3).

On the small cut of ``tests/helpers/native_methods.py`` (photo at 211, window 211->227,
declared here as the selection window), rung 0 (term frequency, the direct literal
over the reviewed experimental population) and rung 1 (the own annotations, by the four
recipe channels) are written by their own operations. An exploration of rung 1 against
rung 0 is then drafted with the rules the toy's explorations freeze (ladder design 2.13
and the plan's toy explorations): the axis ``method_id``, the gate ``direct``, the
adoption rule and the nine cells deciding. It launches before any result exists, so it
is not post hoc; the two results and the comparison are linked; and the report is
generated from the rows:

- the method layer holds the two sets to their axis through ``assert_gate``;
- no leak: both arms' corpus membership is declared by the photo that loaded their
  annotation set and by the photo their methods pin, both at the window's start;
- the scale: rung 1 scores every term 1, so its grid is flat and its maxima tie at
  the lowest threshold; the comparison records it flat, and that tie blocks nothing;
- the verdict is read under the adoption rule, and the grade is ``development``.

The comparison is a ``compare_paired_panels`` job whose stored result has the shape
that operation writes (one simultaneous family over the nine cells, re-selected, as a
flat arm is read); its numbers are a fixture, not a measurement.

Besides, ``_no_leak``'s membership by photo: it passes a photo-run arm, a donor-set arm
and a native arm, and fails an arm whose photo is after the window's start and one
whose donor set was declared on another photo.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import protea.infrastructure.orm.models  # noqa: F401  (registers every table)
from protea.core import method_write
from protea.core.operations import run_own_annotations as own
from protea.core.operations import run_term_frequency as frequency
from protea.infrastructure.orm.base import Base
from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import Job, JobEvent, JobStatus
from protea.infrastructure.orm.models.query.query_set import QuerySet
from protea.services import exploration_report as report
from protea.services import explorations_service as svc
from tests.helpers.cut_photos import make_job, make_photo, member
from tests.helpers.native_methods import World, make_world

LAB = svc.Actor(name="key:lab", type="api_key")
SERVER = svc.Actor(name="key:server", type="api_key")

NINE = ["NK:MFO", "NK:BPO", "NK:CCO", "LK:MFO", "LK:BPO", "LK:CCO", "PK:MFO", "PK:BPO", "PK:CCO"]
#: The rules of the toy's explorations, read re-selected: rung 1's grid is flat, and a
#: comparison reads a flat side only with its threshold re-selected.
RULES = {
    "axis": ["method_id"],
    "method_gate": "direct",
    "adoption_rule": "one_cell_at_effect_none_against",
    "deciding_panels": NINE,
    "operating_point": "reselected_per_resample",
}
FRAME = "f" * 32


@pytest.fixture()
def pg(postgres_url: str) -> Iterator[Session]:
    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture()
def world(pg: Session, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    built = make_world(pg, tmp_path)
    built.window.window_role = "validation"
    pg.commit()
    store = built.store
    monkeypatch.setattr("protea.core._evaluation_groundtruth._store", lambda: store)
    for module in (frequency, own):
        monkeypatch.setattr(module, "artifact_store", lambda: store)
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: {"protea-x": "c" * 40})
    return built


def _quiet(*_: Any, **__: Any) -> None:
    return None


def _rung(pg: Session, world: World, operation: Any, payload: dict[str, Any]) -> uuid.UUID:
    """One native rung on the window, written by its own operation."""
    payload = {**payload, "evaluation_set_id": str(world.window.id)}
    payload["_job_id"] = str(make_job(pg, operation.name))
    result = operation().execute(pg, payload, emit=_quiet).result
    pg.commit()
    return uuid.UUID(result["prediction_set_id"])


def _rungs(pg: Session, world: World) -> tuple[uuid.UUID, uuid.UUID]:
    """Rung 0 and rung 1 as the toy writes them."""
    rung_0 = _rung(
        pg,
        world,
        frequency.RunTermFrequencyOperation,
        {"population": "reviewed_experimental", "variant": "direct"},
    )
    rung_1 = _rung(
        pg,
        world,
        own.RunOwnAnnotationsOperation,
        {"evidence_channels": list(own.RECIPE_OWN_CHANNELS)},
    )
    return rung_0, rung_1


def _result(pg: Session, world: World, pset: uuid.UUID, *, flat: bool) -> uuid.UUID:
    """An evaluation result of the set on the window, its maxima as the evaluator records them.

    A flat grid's maximum ties at every threshold and sits at the lowest; a scored
    arm's peaks inside the grid.
    """
    at = {"tau": 0.01, "edge": "bottom"} if flat else {"tau": 0.27, "edge": None}
    cells = {
        setting: {aspect: {"maxima": {"f_w": dict(at)}} for aspect in ("MFO", "BPO", "CCO")}
        for setting in ("NK", "LK", "PK")
    }
    row = EvaluationResult(
        evaluation_set_id=world.window.id, prediction_set_id=pset, results=cells, frame_digest=FRAME
    )
    pg.add(row)
    pg.commit()
    return row.id


def _cell(verdict: str = "not_resolved", delta: float = 0.001, mde: float = 0.008) -> dict:
    """One simultaneous panel, keyed as ``compare_paired_panels`` writes it."""
    resolved = verdict != "not_resolved"
    side = {"estimate": 0.4, "tau": 0.01, "tau_index": 0}
    return {
        "panel": None,
        "n_paired": 412,
        "status": "ok" if resolved else "null_with_power",
        "verdict": verdict,
        "reason": None,
        "message": None,
        "reportable": True,
        "a": side,
        "b": {**side, "tau": 0.27, "tau_index": 26},
        "delta": delta,
        "ci_low": delta - 0.006,
        "ci_high": delta + 0.006,
        "interval_method": "percentile",
        "interval_fallback_reason": None,
        "minimum_detectable_effect": mde,
        "effect_of_interest": 0.01,
        "excludes_zero": resolved,
        "monte_carlo_error": {"low": 0.0004, "high": 0.0005},
        "resolves": resolved,
        "underpowered": False,
        "diagnostics": {},
    }


#: The two readings the check is shown on: rung 1 wins two cells of partial knowledge by
#: the effect and a third below it; or, besides, loses the no-knowledge cellular cell.
FOR = {"PK:BPO": _cell("a_greater", 0.118), "PK:MFO": _cell("a_greater", 0.064)}
AGAINST = {**FOR, "NK:CCO": _cell("b_greater", -0.031)}


def _comparison(
    pg: Session, results: tuple[uuid.UUID, uuid.UUID], cells: dict[str, dict[str, Any]]
) -> uuid.UUID:
    """A succeeded comparison of rung 1 (a) against rung 0 (b), its result as stored."""
    panels = {key: {**cells.get(key, _cell()), "panel": key} for key in NINE}
    panels["PK:CCO"] = {**cells.get("PK:CCO", _cell("a_greater", 0.007)), "panel": "PK:CCO"}
    result = {
        "estimator": "f_micro_w",
        "operating_point": "reselected_per_resample",
        "interval_family": "simultaneous",
        "simultaneous_level": 0.0072,
        "joint_coverage": 0.9501,
        "monte_carlo_error": 0.0008,
        "n_resamples": 8000,
        "seed": 0,
        "confidence": 0.95,
        "power": 0.8,
        "min_population": 1,
        "effect_of_interest": 0.01,
        "method_axis": ["method_id"],
        "tau_grid": {"th_step": 0.01, "n_thresholds": 99, "min": 0.01, "max": 0.99},
        "systems": {
            "a": {
                "evaluation_result_id": str(results[0]),
                "flat_grid": {"NK": True, "LK": True, "PK": True},
            },
            "b": {
                "evaluation_result_id": str(results[1]),
                "flat_grid": {"NK": False, "LK": False, "PK": False},
            },
        },
        "panels": panels,
        "verdict": {"resolved": sum(p["resolves"] for p in panels.values())},
    }
    job = Job(
        operation="compare_paired_panels",
        queue_name="protea.evaluations",
        status=JobStatus.SUCCEEDED,
        payload={},
    )
    pg.add(job)
    pg.flush()
    pg.add(JobEvent(job_id=job.id, event="job.succeeded", fields={"result": result}))
    pg.commit()
    return job.id


def _link(pg: Session, row: Any, role: str, arm: str | None = None, **target: Any) -> None:
    svc.link(pg, row, svc.LinkSpec(role=role, arm=arm, target=target), LAB)


@pytest.mark.integration
@pytest.mark.parametrize(("cells", "expected"), [(FOR, "for"), (AGAINST, "against")])
def test_rung_1_against_rung_0_launches_under_the_rule_and_reports_a_verdict(
    pg: Session, world: World, cells: dict[str, dict[str, Any]], expected: str
) -> None:
    rung_0, rung_1 = _rungs(pg, world)
    draft = svc.Draft(
        title="rung 1 against rung 0",
        question="does a protein's own t0 annotation beat the term frequency prior?",
        hypothesis="rung 1 gains at least 0.01 in some cell and loses in none",
        kind="one_axis",
        evaluation_set_id=world.window.id,
        rules=RULES,
    )
    row = svc.create(pg, draft, LAB)
    _link(pg, row, "arm", "rung-1", prediction_set_id=rung_1)
    _link(pg, row, "arm", "rung-0", prediction_set_id=rung_0)
    svc.launch(pg, row, SERVER)
    assert (row.state, row.post_hoc) == ("running", False)

    results = (_result(pg, world, rung_1, flat=True), _result(pg, world, rung_0, flat=False))
    for result in results:
        _link(pg, row, "result", evaluation_result_id=result)
    _link(pg, row, "comparison", job_id=_comparison(pg, results, cells))
    svc.report(pg, row, SERVER)
    pg.commit()

    body = svc.describe(pg, row)["events"][-1]["body"]["report"]
    method = body["receipt"]["layers"]["method"]
    assert method == {"status": "one axis", "gate": "direct", "axis": ["method_id"]}
    items = body["checklist"]["items"]
    assert items["no_leak"]["answer"] == "pass", items["no_leak"]
    assert items["no_leak"]["declared_by"] == {
        "rung-0": ["cut_photo", "method_pin"],
        "rung-1": ["cut_photo", "method_pin"],
    }
    scale = body["receipt"]["layers"]["scale"]["results"][str(results[0])]
    assert scale["flat_grid"] == ["LK", "NK", "PK"]
    assert len(scale["censored"]) == 9
    assert body["blocks_verdict"] == []
    assert (row.verdict, row.grade) == (expected, "development")


@pytest.mark.integration
def test_the_same_exploration_without_the_rule_keeps_the_first_versions_verdict(
    pg: Session, world: World
) -> None:
    rung_0, rung_1 = _rungs(pg, world)
    rules = {k: v for k, v in RULES.items() if k != "adoption_rule"}
    draft = svc.Draft("t", "q", "h", "one_axis", world.window.id, rules)
    row = svc.create(pg, draft, LAB)
    _link(pg, row, "arm", "rung-1", prediction_set_id=rung_1)
    _link(pg, row, "arm", "rung-0", prediction_set_id=rung_0)
    svc.launch(pg, row, SERVER)
    results = (_result(pg, world, rung_1, flat=True), _result(pg, world, rung_0, flat=False))
    for result in results:
        _link(pg, row, "result", evaluation_result_id=result)
    _link(pg, row, "comparison", job_id=_comparison(pg, results, FOR))
    svc.report(pg, row, SERVER)
    # Two cells for the arm and seven nulls: the first version asks for every cell.
    assert row.verdict == "underpowered"


# ------------------------------------------------- corpus membership, by photo


def _set(pg: Session, world: World, corpus: uuid.UUID, **policy: Any) -> uuid.UUID:
    """A neighbour arm's set on ``corpus``, with the donor policy given and no method."""
    config = EmbeddingConfig(model_name=f"plm-{uuid.uuid4().hex[:6]}", layer_indices=[])
    pg.add(config)
    pg.flush()
    pset = PredictionSet(
        embedding_config_id=config.id,
        annotation_set_id=corpus,
        ontology_snapshot_id=world.photo.ontology_snapshot_id,
        limit_per_entry=5,
        meta={
            "code_revision": "a" * 40,
            "dependency_revisions": {"protea-x": "c" * 40},
            "donor_policy": policy,
        },
    )
    pg.add(pset)
    pg.flush()
    return pset.id


def _donor_set(pg: Session, photo: Any) -> str:
    """A set of the photo's members, as ``declare_photo_member_set`` registers one."""
    donors = QuerySet(
        name=f"donors-{photo.cut_release}",
        description="the reviewed experimental members",
        source_kind="photo_members",
        cut_photo_id=photo.id,
        artifact_uri=f"file:///donors-{photo.cut_release}.parquet",
        content_sha256=uuid.uuid4().hex * 2,
        job_id=make_job(pg, "declare_photo_member_set"),
    )
    pg.add(donors)
    pg.flush()
    return str(donors.id)


def _no_leak(pg: Session, world: World, arms: dict[str, uuid.UUID]) -> dict[str, Any]:
    draft = svc.Draft("t", "q", "h", "full_method", world.window.id, {})
    row = svc.create(pg, draft, LAB)
    for arm, pset in arms.items():
        _link(pg, row, "arm", arm, prediction_set_id=pset)
    return report._no_leak(pg, row, world.window)


@pytest.mark.integration
def test_a_photo_run_a_donor_set_and_a_native_arm_declare_their_membership(
    pg: Session, world: World
) -> None:
    corpus = world.photo.annotation_set_id
    _, native = _rungs(pg, world)
    arms = {
        "photo-run": _set(pg, world, corpus, evidence_channels=["truth"]),
        "donor-set": _set(pg, world, corpus, donor_set_id=_donor_set(pg, world.photo)),
        "native": native,
    }
    checked = _no_leak(pg, world, arms)
    assert checked["answer"] == "pass", checked["problems"]
    assert checked["declared_by"] == {
        "photo-run": ["cut_photo"],
        "donor-set": ["cut_photo"],
        "native": ["cut_photo", "method_pin"],
    }


@pytest.mark.integration
def test_a_photo_after_the_start_and_a_donor_set_of_another_photo_fail(
    pg: Session, world: World
) -> None:
    later = make_photo(pg, [member("L1", "ts", residues="M" + "K" * 40)], cut=227)
    donors = _donor_set(pg, later)
    arms = {
        "later-photo": _set(pg, world, later.annotation_set_id),
        "other-donors": _set(pg, world, world.photo.annotation_set_id, donor_set_id=donors),
        "undeclared": _set(pg, world, world.window.new_annotation_set_id),
    }
    checked = _no_leak(pg, world, arms)
    assert checked["answer"] == "fail"
    # Arms linked in one transaction share its time, so the order they are read in is
    # the links' ids; the problems are compared as a set of lines.
    assert sorted(checked["problems"]) == [
        "later-photo: its corpus is the photo of cut 227, after the start 211",
        f"other-donors: its donor set {donors} was not declared on the photo of cut 211, "
        "which loaded its corpus",
        "undeclared: the bank's corpus membership is not declared",
    ]
