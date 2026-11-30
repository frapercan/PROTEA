"""What the evaluation endpoints say about a number's provenance.

Both serialisers used to omit the fields that decide whether two numbers may
be read side by side: the result's seal, and six of the eight columns that
identify a window. A page cannot check attributability against fields it never
receives, and the record holds the case that proves it matters -- two windows
over the same pair and the same graphs, differing only in ``truth_profile``,
whose deltas are 39.885 and 40.531.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from protea.infrastructure.orm.models.annotation.evaluation_result import EvaluationResult
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.services._annotations_evaluation_helpers import (
    evaluation_result_to_dict,
    evaluation_set_to_dict,
)

#: The eleven columns ``uq_evaluation_set_identity`` names. Written here rather
#: than imported, and compared with the constraint below, so that adding a
#: twelfth to the constraint fails this test instead of silently leaving the new
#: one out of the API.
IDENTITY = (
    "old_annotation_set_id",
    "new_annotation_set_id",
    "pivot_snapshot_id",
    "old_native_snapshot_id",
    "new_native_snapshot_id",
    "truth_profile",
    "toi_rule",
    "not_codes",
    "target_population",
    "binding_rule",
    "target_query_set_id",
)


def _result(**over: object) -> EvaluationResult:
    fields: dict[str, object] = {
        "id": uuid.uuid4(),
        "evaluation_set_id": uuid.uuid4(),
        "prediction_set_id": uuid.uuid4(),
        "scoring_config_id": None,
        "reranker_model_id": None,
        "reranker_config": None,
        "job_id": None,
        "created_at": datetime(2026, 10, 28, 0, 58, tzinfo=UTC),
        "frame": None,
        "frame_digest": "f-c353408429d4871b759c1072",
        "temporal_window": None,
        "arms_enabled": None,
        "leakage_role": "test",
        "results": {},
    }
    fields.update(over)
    return EvaluationResult(**fields)


def _window(**over: object) -> EvaluationSet:
    fields: dict[str, object] = {
        "id": uuid.uuid4(),
        "old_annotation_set_id": uuid.uuid4(),
        "new_annotation_set_id": uuid.uuid4(),
        "pivot_snapshot_id": uuid.uuid4(),
        "old_native_snapshot_id": uuid.uuid4(),
        "new_native_snapshot_id": uuid.uuid4(),
        "truth_profile": "projected",
        "toi_rule": "live_in_both_ends",
        "not_codes": "experimental",
        "target_population": "superset_at_t0",
        "job_id": None,
        "created_at": datetime(2026, 10, 28, 0, 58, tzinfo=UTC),
        "stats": {"delta_proteins": 40531},
        "window_role": "valid",
    }
    fields.update(over)
    return EvaluationSet(**fields)


def test_a_result_carries_its_seal():
    """The one field that says whether two numbers are comparable. Without it a
    reader has the harness label, which is a different quantity: all eight live
    rows carry NULL in ``frame`` and a digest in ``frame_digest``."""
    body = evaluation_result_to_dict(_result())

    assert body["frame_digest"] == "f-c353408429d4871b759c1072"
    # And the label stays, separately, because it is not the same thing.
    assert body["frame"] is None


def test_an_unsealed_result_says_so_rather_than_omitting_the_field():
    """An absent key reads as "this API does not know about seals"; a null reads
    as "this row has none". Only the second is true, and only the second lets a
    page show that the comparison was never made."""
    body = evaluation_result_to_dict(_result(frame_digest=None))

    assert "frame_digest" in body
    assert body["frame_digest"] is None


def test_the_list_is_the_constraints():
    identity = next(
        c
        for c in EvaluationSet.__table__.constraints
        if getattr(c, "name", "") == "uq_evaluation_set_identity"
    )
    assert tuple(c.name for c in identity.columns) == IDENTITY


def test_a_window_carries_all_eleven_columns_of_its_identity():
    """Serving two of eight meant two windows could not be told apart from the
    API. ``7aa37929`` and ``ea0f4334`` are that case in the live record."""
    sample = uuid.uuid4()
    body = evaluation_set_to_dict(_window(binding_rule="cafa", target_query_set_id=sample))

    missing = [name for name in IDENTITY if name not in body]
    assert missing == []
    assert body["truth_profile"] == "projected"
    assert body["toi_rule"] == "live_in_both_ends"
    assert body["not_codes"] == "experimental"
    assert body["target_population"] == "superset_at_t0"
    # A window built before 2026-11-30 stores the earlier name; it is served as the current one.
    assert body["binding_rule"] == "binding_and_ancestors_t1"
    assert body["target_query_set_id"] == str(sample)


def test_a_window_over_its_whole_population_serves_a_null_sample():
    body = evaluation_set_to_dict(_window())

    assert "target_query_set_id" in body
    assert body["target_query_set_id"] is None


def test_two_windows_that_differ_only_in_the_truth_profile_serialise_apart():
    """The reason the profile is in the key at all. The same pair under the same
    graphs is a different measurement, and before this the API said they were
    the same window with two ids."""
    shared = {
        "old_annotation_set_id": uuid.uuid4(),
        "new_annotation_set_id": uuid.uuid4(),
        "pivot_snapshot_id": uuid.uuid4(),
        "old_native_snapshot_id": uuid.uuid4(),
        "new_native_snapshot_id": uuid.uuid4(),
    }
    closed = evaluation_set_to_dict(_window(truth_profile="as_closed", **shared))
    projected = evaluation_set_to_dict(_window(truth_profile="projected", **shared))

    assert {name: closed[name] for name in IDENTITY} != {name: projected[name] for name in IDENTITY}


def test_an_absent_snapshot_serialises_as_null_and_not_as_the_string_none():
    """A legacy row may carry no native snapshot. ``str(None)`` would publish
    the four characters "None" as if they were an id."""
    body = evaluation_set_to_dict(_window(old_native_snapshot_id=None))

    assert body["old_native_snapshot_id"] is None


def test_a_window_serves_the_truth_rules_its_build_applied():
    """ADR-D60: the rules a window was built under travel with it, beside the
    three it was asked for, because on the same-snapshot path the two differ."""
    applied = {
        "profile": "projected",
        "toi_rule": "live_in_both_ends",
        "not_codes": "experimental",
        "closure": "t0_graph",
    }
    body = evaluation_set_to_dict(_window(truth_rules=applied, window_role="training"))

    assert body["truth_rules"] == applied
    assert body["window_role"] == "training"


def test_a_legacy_window_serves_null_rules_and_not_the_defaults():
    """A row built before the column says nothing about what it applied, and
    the API must not fill that silence with the defaults."""
    body = evaluation_set_to_dict(_window())

    assert "truth_rules" in body
    assert body["truth_rules"] is None


def test_a_window_says_what_it_is():
    """The sentence its build derived: the window list labels it by role and population
    and shows this beside them; the column was stored and never served."""
    sentence = (
        "The window goa 211 -> goa 227: truth rules lafa, targets swissprot_same_sequence, "
        "role validation."
    )

    assert evaluation_set_to_dict(_window(description=sentence))["description"] == sentence
    assert evaluation_set_to_dict(_window())["description"] is None
