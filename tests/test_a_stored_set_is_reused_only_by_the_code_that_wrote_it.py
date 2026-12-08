"""A memoized writer hands back a stored set only when the running code wrote it.

THE CASE (stage S6 of the literature ladder, 2026-12-06). A reading's fit, run again
under a new revision, recomputed byte-identical weights and reused stage S5's weights row:
the content digest matched, so the running code had reproduced it. Its apply, memoized on
(method, window, inputs), then handed back S5's set, written six days earlier under
another code revision and another protea-method, and the method seal refused every
comparison of that set with the sets S6 wrote: the two sides differed in
``code_revision`` and ``dependency_revisions``, which nothing declared.

THE RULE (:func:`protea.core.method_write.decide_reuse`). A stored set of the request
(the same method on the same window, for the same declared targets, from the same inputs)
is handed back only when its ``code_revision`` and ``dependency_revisions``
(``REVISION_FIELDS``, which the seal holds equal and requires recorded) equal the running
code's, compared as the seal compares two sets, and only when the running code names
itself: an ``unknown`` or ``+dirty`` revision, or no sibling commit, agrees with nothing.
Otherwise the writer runs again and writes a set that records the running revision,
shaped as the set it did not reuse, and its job result names the newest sets it did not
reuse (``sets_not_reused``: each set, the fields it differs in and the values it
recorded). A reuse says which revision it shares (``same_revision``), in its result and in
the event it emits.

Without a database: the decision, what it records and why the seal needs it, and the
sibling commits a process records. On Postgres (``--with-postgres``): the S6 case on the
calibration world (a reading applied under revision A, fitted and applied again under
revision B, then compared with another reading revision B applied), the identity gate and
the coverage guarantee, the three native writers of the small cut, the oldest set as the
database orders them, and a set written before the window declared its targets.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.orm import Session

from protea.core import code_revision as revision_module
from protea.core import method_write
from protea.core.method_seal import (
    _IDENTITY_COLUMNS,
    METHOD_IDENTITY_FIELDS,
    MUST_BE_RECORDED,
    CrossedMethodAxes,
    GateSide,
    assert_gate,
    assert_one_axis,
    method_identity,
)
from protea.core.method_write import (
    NOT_REUSED_NAMED,
    REVISION_FIELDS,
    SetContext,
    decide_reuse,
    new_prediction_set,
    running_revisions,
)
from protea.core.operations import run_co_annotation as co_annotation
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own_annotations
from protea.core.operations import run_term_frequency as term_frequency
from protea.core.operations.apply_regime_calibration import ApplyRegimeCalibrationOperation
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from tests.helpers.calibration_world import CalibrationWorld
from tests.helpers.cut_photos import make_job
from tests.helpers.native_methods import World, add_self_scores, make_world, whole_row
from tests.test_calibration_operations import (  # noqa: F401  (pg and world are fixtures)
    _applied,
    _apply,
    _fit,
    _fitting,
    _gate,
    _guarantee,
    _maximum,
    _naive,
    _on_every_window,
    _reading,
    _rows,
    _term_frequency,
    pg,
    world,
)
from tests.test_run_count_map import _query_set

_TRUTH_STORE = "protea.core._evaluation_groundtruth._store"

#: The code that wrote the earlier stage's sets.
EARLIER_CODE = {"code_revision": "a" * 40, "dependency_revisions": {"protea-method": "1" * 40}}
#: The code running now: another revision of the repository, the same libraries.
RUNNING_CODE = {"code_revision": "b" * 40, "dependency_revisions": {"protea-method": "1" * 40}}
#: The running repository with another commit of one pinned sibling.
OTHER_LIBRARIES = {"code_revision": "b" * 40, "dependency_revisions": {"protea-method": "2" * 40}}
#: Stage S6 against S5: both fields moved.
STAGE_S6_CODE = {"code_revision": "c" * 40, "dependency_revisions": {"protea-method": "3" * 40}}
#: Running code that names no code, each way :mod:`protea.core.code_revision` says it.
UNNAMED_CODE = {
    "unknown": {"code_revision": "unknown", "dependency_revisions": {"protea-method": "1" * 40}},
    "dirty-tree": {
        "code_revision": "b" * 40 + "+dirty",
        "dependency_revisions": {"protea-method": "1" * 40},
    },
    "no-sibling-commit": {"code_revision": "b" * 40, "dependency_revisions": {}},
}


def _running(monkeypatch: pytest.MonkeyPatch, revision: dict[str, Any]) -> None:
    """The process runs ``revision``: what a set written now records."""
    monkeypatch.setattr(method_write, "code_revision", lambda: revision["code_revision"])
    deps = dict(revision["dependency_revisions"])
    monkeypatch.setattr(method_write, "dependency_revisions", lambda: dict(deps))


def _stored(revision: dict[str, Any] | None) -> PredictionSet:
    """A stored set that recorded ``revision`` (nothing at all when it is None)."""
    return PredictionSet(id=uuid.uuid4(), meta={"evaluation_set_id": "w", **(revision or {})})


def _quiet(*_args: Any, **_kwargs: Any) -> None:
    pass


def _recorder() -> tuple[list[tuple[Any, ...]], Callable[..., None]]:
    """Every event an operation emits, as ``(event, message, fields, level)``."""
    seen: list[tuple[Any, ...]] = []

    def emit(event: str, message: str | None, fields: dict[str, Any], level: str) -> None:
        seen.append((event, message, fields, level))

    return seen, emit


# The rule, without a database ------------------------------------------------------------


def test_the_rule_reads_the_fields_the_seal_holds_equal(monkeypatch: pytest.MonkeyPatch) -> None:
    assert REVISION_FIELDS == ("code_revision", "dependency_revisions")
    assert set(REVISION_FIELDS) <= set(METHOD_IDENTITY_FIELDS) & set(MUST_BE_RECORDED)
    # Every field the seal requires recorded that is no column of the set: what a set
    # records of the code that wrote it, and nothing else.
    assert set(REVISION_FIELDS) == set(MUST_BE_RECORDED) - set(_IDENTITY_COLUMNS)
    _running(monkeypatch, RUNNING_CODE)
    assert running_revisions() == RUNNING_CODE
    assert tuple(running_revisions()) == REVISION_FIELDS


def test_a_new_set_records_the_revisions_the_rule_compares(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    added: list[PredictionSet] = []
    session = SimpleNamespace(add=added.append, flush=lambda: None)
    method = SimpleNamespace(id=uuid.uuid4(), short_name="a-method-211")
    context = SetContext(
        annotation_set_id=uuid.uuid4(),
        ontology_snapshot_id=uuid.uuid4(),
        limit_per_entry=1,
        description="a set",
        meta={"evaluation_set_id": "w"},
        query_set_id=uuid.uuid4(),
    )
    written = new_prediction_set(session, method, context)  # type: ignore[arg-type]
    assert added == [written]
    assert {name: written.meta[name] for name in REVISION_FIELDS} == running_revisions()
    assert written.producer_git_sha == RUNNING_CODE["code_revision"]
    # A set written now is the running code's for the rule.
    assert decide_reuse([written]).reused is written


def test_a_set_the_running_code_wrote_is_handed_back(monkeypatch: pytest.MonkeyPatch) -> None:
    _running(monkeypatch, RUNNING_CODE)
    stored = _stored(RUNNING_CODE)
    decision = decide_reuse([stored])
    assert decision.reused is stored and decision.not_reused == ()
    assert decision.reuse_result() == {
        "prediction_set_id": str(stored.id),
        "same_revision": RUNNING_CODE,
        "skipped": True,
    }
    assert decision.reuse_record() == {
        "prediction_set_id": str(stored.id),
        "same_revision": RUNNING_CODE,
    }
    assert decision.rerun_record() == {}


def test_a_set_another_code_revision_wrote_is_not_handed_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    stored = _stored(EARLIER_CODE)
    decision = decide_reuse([stored])
    assert decision.reused is None
    assert decision.rerun_record() == {
        "sets_not_reused": [
            {
                "prediction_set_id": str(stored.id),
                "differs_in": ["code_revision"],
                "code_revision": EARLIER_CODE["code_revision"],
            }
        ]
    }
    with pytest.raises(ValueError, match="written by the running code"):
        decision.reuse_result()


def test_a_set_other_libraries_wrote_is_not_handed_back(monkeypatch: pytest.MonkeyPatch) -> None:
    _running(monkeypatch, OTHER_LIBRARIES)
    stored = _stored(RUNNING_CODE)
    decision = decide_reuse([stored])
    assert decision.reused is None
    assert decision.not_reused == (
        {
            "prediction_set_id": str(stored.id),
            "differs_in": ["dependency_revisions"],
            "dependency_revisions": RUNNING_CODE["dependency_revisions"],
        },
    )


def test_a_set_that_recorded_no_revision_is_never_handed_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    stored = _stored(None)
    decision = decide_reuse([stored])
    assert decision.reused is None
    assert decision.not_reused == (
        {
            "prediction_set_id": str(stored.id),
            "differs_in": list(REVISION_FIELDS),
            "code_revision": None,
            "dependency_revisions": None,
        },
    )


def test_the_oldest_set_of_the_running_code_is_handed_back_and_the_others_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, OTHER_LIBRARIES)
    found = [_stored(EARLIER_CODE), _stored(OTHER_LIBRARIES), _stored(RUNNING_CODE)]
    found.append(_stored(OTHER_LIBRARIES))
    decision = decide_reuse(found)
    assert decision.reused is found[1]
    assert [entry["prediction_set_id"] for entry in decision.not_reused] == [
        str(found[0].id),
        str(found[2].id),
    ]
    assert [entry["differs_in"] for entry in decision.not_reused] == [
        ["code_revision", "dependency_revisions"],
        ["dependency_revisions"],
    ]


@pytest.mark.parametrize("unnamed", sorted(UNNAMED_CODE))
def test_running_code_that_names_no_code_is_handed_nothing_back(
    unnamed: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    revision = UNNAMED_CODE[unnamed]
    _running(monkeypatch, revision)
    # A set recording the very same values, and one another code wrote: equal values that
    # name no code say nothing about the code behind either, so neither is compared.
    found = [_stored(revision), _stored(EARLIER_CODE)]
    decision = decide_reuse(found)
    assert decision.reused is None and decision.not_reused == ()
    assert decision.rerun_record() == {}
    because = decision.not_compared_because
    assert because is not None and "none of the 2 stored sets of this request" in because
    assert ("names no code" in because) is (unnamed != "no-sibling-commit")
    assert ("no sibling commit" in because) is (unnamed == "no-sibling-commit")
    # The writer's event says why, in its message and nowhere stored.
    assert decision.rerun_message("7 rows") == f"7 rows; {because}"
    with pytest.raises(ValueError, match="written by the running code"):
        decision.reuse_record()
    # The set written now is never handed back: not under this code ...
    assert decide_reuse([_stored(running_revisions())]).reused is None
    # ... and not under code that names itself, to which it is another code's set.
    _running(monkeypatch, RUNNING_CODE)
    later = decide_reuse([_stored(revision)])
    assert later.reused is None and len(later.not_reused) == 1


def test_a_sibling_map_in_another_key_order_is_the_same_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    siblings = {"protea-contracts": "4" * 40, "protea-method": "1" * 40}
    reversed_siblings = dict(reversed(list(siblings.items())))
    assert list(reversed_siblings) == ["protea-method", "protea-contracts"]
    recorded = {"code_revision": "b" * 40, "dependency_revisions": reversed_siblings}
    _running(monkeypatch, {"code_revision": "b" * 40, "dependency_revisions": siblings})
    stored = _stored(recorded)
    assert decide_reuse([stored]).reused is stored
    # The seal agrees: a set written now compares with it.
    assert_one_axis([], _whole_row(recorded), _whole_row(running_revisions()))
    # One of the two commits moved is other code.
    moved = {**siblings, "protea-contracts": "5" * 40}
    _running(monkeypatch, {"code_revision": "b" * 40, "dependency_revisions": moved})
    assert decide_reuse([stored]).not_reused[0]["differs_in"] == ["dependency_revisions"]


def test_a_rerun_names_the_newest_sets_it_did_not_reuse_and_says_how_many_it_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert NOT_REUSED_NAMED == 10
    _running(monkeypatch, RUNNING_CODE)
    found = [
        _stored({**EARLIER_CODE, "code_revision": f"{index:040x}"})
        for index in range(1, NOT_REUSED_NAMED + 3)
    ]
    decision = decide_reuse(found)
    assert len(decision.not_reused) == NOT_REUSED_NAMED + 2
    named = decision.rerun_record()["sets_not_reused"]
    assert [entry["prediction_set_id"] for entry in named] == [str(p.id) for p in found[2:]]
    assert decision.rerun_message("9 rows") == (
        f"9 rows; sets_not_reused names the newest {NOT_REUSED_NAMED} of the "
        f"{NOT_REUSED_NAMED + 2} stored sets of this request that other code wrote; 2 older "
        "ones are left out"
    )
    # Up to the cap every set is named, and the message is the writer's own.
    capped = decide_reuse(found[2:])
    assert len(capped.rerun_record()["sets_not_reused"]) == NOT_REUSED_NAMED
    assert capped.rerun_message("9 rows") == "9 rows"
    assert capped.rerun_message() is None


def test_the_sibling_commits_are_the_ones_the_process_loaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loaded = revision_module.dependency_revisions()
    reinstalled = SimpleNamespace(
        metadata={"Name": "protea-method"},
        read_text=lambda _name: json.dumps({"vcs_info": {"commit_id": "9" * 40}}),
    )
    monkeypatch.setattr(revision_module.metadata, "distributions", lambda: [reinstalled])
    # The installer now names another commit of a sibling, under the running process ...
    assert revision_module._read_dependency_revisions() == {"protea-method": "9" * 40}
    # ... which records the code it imported, as it records its repository's revision.
    assert revision_module.dependency_revisions() == loaded != {"protea-method": "9" * 40}
    # A copy: a caller that edits it changes nothing the next caller reads.
    revision_module.dependency_revisions()["protea-method"] = "0" * 40
    assert revision_module.dependency_revisions() == loaded


def _whole_row(revision: dict[str, Any]) -> dict[str, Any]:
    """A method's set as ``SELECT *`` returns it, recording ``revision``."""
    columns = dict.fromkeys(PredictionSet.__table__.columns.keys())
    return {
        **columns,
        "id": uuid.uuid4(),
        "method_id": uuid.UUID(int=1),
        "annotation_set_id": uuid.UUID(int=2),
        "ontology_snapshot_id": uuid.UUID(int=3),
        "query_set_id": uuid.UUID(int=4),
        "limit_per_entry": 7,
        "meta": {"evaluation_set_id": "w", **revision},
    }


@pytest.mark.parametrize(
    "recorded",
    [RUNNING_CODE, EARLIER_CODE, OTHER_LIBRARIES, STAGE_S6_CODE, None],
    ids=["running", "earlier-code", "other-libraries", "both-moved", "unrecorded"],
)
def test_a_set_is_handed_back_exactly_when_the_seal_compares_it_with_a_set_written_now(
    recorded: dict[str, Any] | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    # The same method on the same window: the stored set, and a set the running code writes.
    written_now = _whole_row(running_revisions())
    try:
        assert_one_axis([], _whole_row(recorded or {}), written_now)
        compared = True
    except CrossedMethodAxes as refused:
        compared = False
        assert any(name in str(refused) for name in REVISION_FIELDS)
    assert (decide_reuse([_stored(recorded)]).reused is not None) is compared
    assert compared is (recorded == RUNNING_CODE)


# The case of stage S6, on Postgres -------------------------------------------------------


def _apply_seen(
    pg: Session,  # noqa: F811
    window: Any,
    weights: str,
    inputs: dict[str, str],
) -> tuple[dict[str, Any], list[tuple[Any, ...]]]:
    """A reading applied to ``window`` (as ``_apply``), with the events the apply emitted."""
    seen, emit = _recorder()
    payload = {
        "calibration_weights_id": weights,
        "evaluation_set_id": str(window.id),
        "inputs": inputs,
        "_job_id": str(make_job(pg, "apply_regime_calibration")),
    }
    return ApplyRegimeCalibrationOperation().execute(pg, payload, emit=emit).result, seen


@pytest.mark.integration
def test_an_apply_under_another_revision_writes_again_and_compares_with_that_codes_sets(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Stage S5: the raw sets, the reading's fit and its apply on the selection window.
    _running(monkeypatch, EARLIER_CODE)
    sets = _on_every_window(world, lambda w: _term_frequency(pg, w))
    selection = world.selection
    source = sets[str(selection.id)]
    fitted = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")
    earlier = _applied(pg, selection, fitted["weights_id"], "term-frequency", source)

    # Stage S6 runs other code over the same sets. The fit reproduces the weights byte for
    # byte, so it reuses their row and is the same method.
    _running(monkeypatch, STAGE_S6_CODE)
    refitted = _reading(pg, world, sets, "term-frequency", "toy-reading-frequency")
    assert (refitted["weights_id"], refitted["method_id"]) == (
        fitted["weights_id"],
        fitted["method_id"],
    )
    # The apply does not hand back S5's set: it applies again and says why.
    written, seen = _apply_seen(pg, selection, fitted["weights_id"], {"term-frequency": source})
    pg.commit()
    assert seen == [("apply_regime_calibration.done", None, written, "info")]
    rerun = written["sets"]["term-frequency"]
    not_reused = [
        {
            "prediction_set_id": earlier,
            "differs_in": ["code_revision", "dependency_revisions"],
            **EARLIER_CODE,
        }
    ]
    assert rerun["prediction_set_id"] != earlier and "skipped" not in rerun
    assert rerun["sets_not_reused"] == not_reused
    row = whole_row(pg, uuid.UUID(rerun["prediction_set_id"]))
    assert {name: row["meta"][name] for name in REVISION_FIELDS} == STAGE_S6_CODE
    assert row["producer_git_sha"] == STAGE_S6_CODE["code_revision"]
    # Shaped as the set it did not reuse: the reason is the job's, not the set's.
    assert row["meta"].keys() == whole_row(pg, uuid.UUID(earlier))["meta"].keys()
    assert row["meta"]["input_sets"] == {"term-frequency": source}
    assert row["method_id"] == uuid.UUID(fitted["method_id"])
    # The same calibration of the same input: the same rows, written by the running code.
    assert _rows(pg, rerun["prediction_set_id"]) == _rows(pg, earlier)

    # Asked again, each code is handed back the set it wrote, and says the revision it shares
    # in its result and in the event that reports it.
    again, seen = _apply_seen(pg, selection, fitted["weights_id"], {"term-frequency": source})
    assert again["sets"]["term-frequency"] == {
        "prediction_set_id": rerun["prediction_set_id"],
        "same_revision": STAGE_S6_CODE,
        "skipped": True,
    }
    assert seen == [("apply_regime_calibration.done", None, again, "info")]
    _running(monkeypatch, EARLIER_CODE)
    back = _apply(pg, selection, fitted["weights_id"], {"term-frequency": source})
    assert back["sets"]["term-frequency"] == {
        "prediction_set_id": earlier,
        "same_revision": EARLIER_CODE,
        "skipped": True,
    }
    pg.rollback()

    # The comparison S6 asked for: the reading against another reading S6 applied to the
    # same input, declared to differ in their method only.
    _running(monkeypatch, STAGE_S6_CODE)
    by_source = {
        "label": "term-frequency",
        "kind": "prior",
        "fit_inputs": {"prediction_sets": _fitting(world, sets)},
    }
    other = _fit(pg, world, [by_source], ["cell", "source"], "toy-reading-by-source")
    assert other["method_id"] != fitted["method_id"]
    compared = _applied(pg, selection, other["weights_id"], "term-frequency", source)
    side = {
        name: GateSide(whole_row(pg, uuid.UUID(name)), name)
        for name in (earlier, rerun["prediction_set_id"], compared)
    }
    # S5's set against it is what the seal refused in S6 ...
    with pytest.raises(CrossedMethodAxes, match="dependency_revisions") as refused:
        assert_gate("direct", ["method_id"], side[earlier], side[compared])
    assert "code_revision" in str(refused.value)
    # ... and the set the running code wrote instead compares.
    assert assert_gate(
        "direct", ["method_id"], side[rerun["prediction_set_id"]], side[compared]
    ) == ("method_id",)


@pytest.mark.integration
def test_the_identity_gate_and_the_guarantee_write_again_under_another_revision(
    pg: Session,  # noqa: F811
    world: CalibrationWorld,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, EARLIER_CODE)
    selection = world.selection
    own = str(selection.id)
    raw = {
        "prior": _on_every_window(world, lambda w: _term_frequency(pg, w)),
        "naive": _on_every_window(world, lambda w: _naive(pg, w)),
    }
    readings = {
        label: _reading(pg, world, raw[label], label, f"toy-reading-{label}")["weights_id"]
        for label in raw
    }
    fitted = _maximum(pg, world, readings, "toy-identity-gate")
    inputs = {
        label: _applied(pg, selection, readings[label], label, raw[label][own]) for label in raw
    }
    combined = _gate(pg, selection, fitted["weights_id"], inputs)
    pg.commit()
    reserve = raw["prior"][own]
    delivered = _guarantee(
        pg, selection, combined["prediction_set_id"], fitted["weights_id"], reserve
    )
    pg.commit()

    _running(monkeypatch, RUNNING_CODE)
    gate_again = _gate(pg, selection, fitted["weights_id"], inputs)
    pg.commit()
    guarantee_again = _guarantee(
        pg, selection, combined["prediction_set_id"], fitted["weights_id"], reserve
    )
    pg.commit()
    for before, after in ((combined, gate_again), (delivered, guarantee_again)):
        assert after["prediction_set_id"] != before["prediction_set_id"]
        assert after["sets_not_reused"] == [
            {
                "prediction_set_id": before["prediction_set_id"],
                "differs_in": ["code_revision"],
                "code_revision": EARLIER_CODE["code_revision"],
            }
        ]
        row = whole_row(pg, uuid.UUID(after["prediction_set_id"]))
        assert {name: row["meta"][name] for name in REVISION_FIELDS} == RUNNING_CODE
        earlier_row = whole_row(pg, uuid.UUID(before["prediction_set_id"]))
        assert row["meta"].keys() == earlier_row["meta"].keys()
        method_identity(row)
        assert _rows(pg, after["prediction_set_id"]) == _rows(pg, before["prediction_set_id"])

    # Under the running code again, both hand back the sets it wrote.
    assert _gate(pg, selection, fitted["weights_id"], inputs) == {
        "prediction_set_id": gate_again["prediction_set_id"],
        "same_revision": RUNNING_CODE,
        "skipped": True,
    }
    assert _guarantee(
        pg, selection, combined["prediction_set_id"], fitted["weights_id"], reserve
    ) == {
        "prediction_set_id": guarantee_again["prediction_set_id"],
        "same_revision": RUNNING_CODE,
        "skipped": True,
    }


# The native writers, on Postgres ---------------------------------------------------------

#: Each native writer of the small cut, with its payload beside the window.
NATIVE_WRITERS: dict[str, tuple[Any, dict[str, Any]]] = {
    "homology_transfer": (
        homology.RunHomologyTransferOperation,
        {
            "rule": "top_hit_identity",
            "identity": "local",
            "donor_policy": {"evidence_channels": ["truth"]},
        },
    ),
    "own_annotations": (own_annotations.RunOwnAnnotationsOperation, {}),
    "term_frequency": (
        term_frequency.RunTermFrequencyOperation,
        {"population": "reviewed_experimental", "variant": "direct"},
    ),
    "co_annotation": (
        co_annotation.RunCoAnnotationOperation,
        {"population": "reviewed_experimental", "join": "noisy_or", "shrinkage": 1.0},
    ),
}


def _run_native(
    pg: Session,  # noqa: F811
    built: World,
    writer: str,
    emit: Callable[..., None] = _quiet,
) -> dict[str, Any]:
    """``writer`` asked about the small cut's window, committed."""
    operation, fields = NATIVE_WRITERS[writer]
    payload = {
        "evaluation_set_id": str(built.window.id),
        "_job_id": str(make_job(pg, f"run_{writer}")),
        **fields,
    }
    result = operation().execute(pg, payload, emit=emit).result
    pg.commit()
    return result


@pytest.fixture()
def native_world(
    pg: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> World:
    built = make_world(pg, tmp_path)
    add_self_scores(pg, built)
    pg.commit()
    monkeypatch.setattr(_TRUTH_STORE, lambda: built.store)
    for module in (homology, own_annotations, term_frequency, co_annotation):
        monkeypatch.setattr(module, "artifact_store", lambda: built.store)
    monkeypatch.setattr(homology, "_scratch_root", lambda: tmp_path)
    return built


@pytest.mark.integration
@pytest.mark.parametrize("writer", sorted(NATIVE_WRITERS))
def test_a_native_writer_writes_again_under_other_code_and_hands_back_its_own_set(
    writer: str,
    pg: Session,  # noqa: F811
    native_world: World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, EARLIER_CODE)
    first = _run_native(pg, native_world, writer)["prediction_set_id"]
    # Another revision of the repository: written again, the earlier set named, in the
    # result and in the event that reports the set written.
    _running(monkeypatch, RUNNING_CODE)
    seen, emit = _recorder()
    second = _run_native(pg, native_world, writer, emit)
    assert second["prediction_set_id"] != first
    done = [entry for entry in seen if entry[0] == f"run_{writer}.done"]
    assert [fields for _, _, fields, _ in done] == [second]
    assert done[0][1].endswith(" rows")
    assert second["sets_not_reused"] == [
        {
            "prediction_set_id": first,
            "differs_in": ["code_revision"],
            "code_revision": EARLIER_CODE["code_revision"],
        }
    ]
    # Another commit of a pinned sibling under the same repository: written again too.
    _running(monkeypatch, OTHER_LIBRARIES)
    third = _run_native(pg, native_world, writer)
    assert third["sets_not_reused"] == [
        {
            "prediction_set_id": first,
            "differs_in": ["code_revision", "dependency_revisions"],
            **EARLIER_CODE,
        },
        {
            "prediction_set_id": second["prediction_set_id"],
            "differs_in": ["dependency_revisions"],
            "dependency_revisions": RUNNING_CODE["dependency_revisions"],
        },
    ]
    written = {
        "first": whole_row(pg, uuid.UUID(first)),
        "third": whole_row(pg, uuid.UUID(third["prediction_set_id"])),
    }
    assert {name: written["third"]["meta"][name] for name in REVISION_FIELDS} == OTHER_LIBRARIES
    assert written["third"]["meta"].keys() == written["first"]["meta"].keys()
    assert written["third"]["method_id"] == written["first"]["method_id"]
    method_identity(written["third"])
    # Each code is handed back the set it wrote, and its event says the revision it shares.
    for revision, own in (
        (EARLIER_CODE, first),
        (RUNNING_CODE, second["prediction_set_id"]),
        (OTHER_LIBRARIES, third["prediction_set_id"]),
    ):
        _running(monkeypatch, revision)
        seen, emit = _recorder()
        handed = _run_native(pg, native_world, writer, emit)
        assert handed == {"prediction_set_id": own, "same_revision": revision, "skipped": True}
        reuse = {"prediction_set_id": own, "same_revision": revision}
        assert seen == [(f"run_{writer}.already_read", None, reuse, "info")]


@pytest.mark.integration
def test_the_database_hands_back_the_oldest_set_the_running_code_wrote(
    pg: Session,  # noqa: F811
    native_world: World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    newer = pg.get(
        PredictionSet,
        uuid.UUID(_run_native(pg, native_world, "term_frequency")["prediction_set_id"]),
    )
    # The same request, written by the same code a day earlier, stored after it and with
    # the larger id: neither the order of storage nor the id says which is the oldest.
    older = PredictionSet(
        id=uuid.UUID(int=(1 << 128) - 1),
        method_id=newer.method_id,
        annotation_set_id=newer.annotation_set_id,
        ontology_snapshot_id=newer.ontology_snapshot_id,
        query_set_id=newer.query_set_id,
        limit_per_entry=newer.limit_per_entry,
        description=newer.description,
        meta=dict(newer.meta),
        created_at=newer.created_at - timedelta(days=1),
    )
    pg.add(older)
    pg.commit()
    assert older.id > newer.id and older.created_at < newer.created_at
    assert _run_native(pg, native_world, "term_frequency") == {
        "prediction_set_id": str(older.id),
        "same_revision": RUNNING_CODE,
        "skipped": True,
    }


@pytest.mark.integration
def test_a_set_written_before_the_window_declared_its_targets_is_not_handed_back(
    pg: Session,  # noqa: F811
    native_world: World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _running(monkeypatch, RUNNING_CODE)
    before = _run_native(pg, native_world, "term_frequency")
    asked_about_the_truth = pg.get(PredictionSet, uuid.UUID(before["prediction_set_id"]))
    assert asked_about_the_truth.query_set_id is None
    assert "query_population" in asked_about_the_truth.meta
    # The window now declares its targets, as the ladder's driver does before any apply.
    declared = _query_set(pg, "evaluation_targets", native_world.window.id, ["T1", "T2", "T3"])
    pg.commit()
    after = _run_native(pg, native_world, "term_frequency")
    # A set naming the declared set is another request's answer than the earlier one: it is
    # written, and the earlier set is not a set of this request to name.
    assert after["prediction_set_id"] != before["prediction_set_id"]
    assert "skipped" not in after and "sets_not_reused" not in after
    written = pg.get(PredictionSet, uuid.UUID(after["prediction_set_id"]))
    assert written.query_set_id == declared and "query_population" not in written.meta
    method_identity(whole_row(pg, written.id))
    # Asked again, the set naming the declared targets is the one handed back.
    assert _run_native(pg, native_world, "term_frequency") == {
        "prediction_set_id": after["prediction_set_id"],
        "same_revision": RUNNING_CODE,
        "skipped": True,
    }
