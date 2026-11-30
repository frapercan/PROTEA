"""What a published number was measured with, said in words.

A prediction set has recorded how it was produced since #802, and nothing
could show it: the endpoint that served prediction sets returned UUIDs for
the model and nothing at all for the backend, the metric or which evidence
a donor needed. The data existed and was unreachable.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from protea.api.routers.receipts import (
    _completes_in_its_own_run,
    _completion,
    _derived_from,
    _donors,
    _finished,
    _payload,
    _Run,
    _RunReader,
)
from protea.core.operation_catalog import build_operation_registry

EXPERIMENTAL = ["EXP", "HDA", "HEP", "HGI", "HMP", "HTP", "IC", "IDA", "IEP", "IGI", "IMP", "IPI", "TAS"]


class TestDonorRegime:
    def test_says_electronic_annotations_were_excluded(self):
        # The difference a reader needs is not the thirteen codes, it is
        # whether IEA was in: that is the difference between two entirely
        # different claims about the method.
        out = _donors({"evidence_codes": EXPERIMENTAL, "reviewed_only": False})
        assert "no electronic" in out["regime"]

    def test_says_electronic_annotations_were_included(self):
        out = _donors({"evidence_codes": [*EXPERIMENTAL, "IEA"]})
        assert "electronic included" in out["regime"]

    def test_no_policy_means_every_annotation_rather_than_none(self):
        # A missing evidence list is not an empty one. It means the bank
        # was not filtered, which is the widest regime rather than the
        # narrowest, and reading it as empty would invert the claim.
        assert _donors(None)["regime"] == "every annotation in the bank"
        assert _donors({})["evidence_codes"] is None

    def test_the_codes_still_travel_for_a_reader_who_wants_them(self):
        assert _donors({"evidence_codes": EXPERIMENTAL})["evidence_codes"] == EXPERIMENTAL

    def test_reviewed_only_is_reported_and_defaults_to_false(self):
        assert _donors({"evidence_codes": []})["reviewed_only"] is False
        assert _donors({"evidence_codes": [], "reviewed_only": True})["reviewed_only"] is True

    def test_the_membership_release_is_reported_whatever_the_codes(self):
        # Absent from every policy recorded before it existed, which reads as
        # the unrestricted pool.
        assert _donors(None)["admitted_by_release"] is None
        assert _donors({"admitted_by_release": 211})["admitted_by_release"] == 211
        assert _donors({"evidence_codes": [], "admitted_by_release": 211})["admitted_by_release"] == 211

    def test_an_empty_code_list_is_every_annotation(self):
        """Every reader of the policy admits every code under ``[]``, as unset."""
        out = _donors({"evidence_codes": [], "reviewed_only": True})
        assert out["regime"] == "every annotation in the bank"
        assert out["evidence_codes"] is None
        assert out["reviewed_only"] is True

    def test_the_channels_are_named_whether_or_not_codes_are(self):
        recipe = ["truth", "curated"]
        alone = _donors({"evidence_channels": recipe})
        assert alone["regime"] == "the annotations of the channels truth, curated at the cut"
        both = _donors({"evidence_codes": [*EXPERIMENTAL, "IEA"], "evidence_channels": recipe})
        assert both["regime"] == (
            "experimental and curated, electronic included; "
            "through the channels truth, curated at the cut"
        )
        assert both["evidence_channels"] == recipe


class TestTheRunSaysWhetherItFinished:
    """A cancelled run leaves its written batches behind.

    The prediction set carries no mark saying it is partial, so a receipt
    read without this describes a half-written run in exactly the words it
    would use for a finished one. 131 of 258 predict jobs in this database
    left such a set, and one of them cost the project a night: a
    measurement built from a 1,024-protein remnant produced a candidate
    pool of 13.4 terms against the real 130, and a ceiling with its sign
    reversed.
    """

    def test_a_completed_job_is_finished(self):
        assert _finished({"status": "SUCCEEDED", "batches_done": 22, "batches_total": 22})

    def test_a_cancelled_job_is_not(self):
        assert not _finished({"status": "CANCELLED", "batches_done": 1, "batches_total": 22})

    def test_succeeded_with_missing_batches_is_not(self):
        # The verdict and the arithmetic are written by different code at
        # different times, so both are checked.
        assert not _finished({"status": "SUCCEEDED", "batches_done": 3, "batches_total": 22})

    def test_two_missing_counts_are_no_evidence_either_way(self):
        # Comparing two nulls and finding them equal is how a gate passes what
        # it exists to stop, so they do not say finished. Reading them as short
        # is the opposite mistake: it drew 179 of the public window's 192
        # receipts as runs that did not finish, every one of them a scoring job,
        # which never splits and so never counts (2026-11-30).
        job = {"status": "SUCCEEDED", "batches_done": None, "batches_total": None}
        assert _finished(job) is None

    def test_no_job_is_unattributed_rather_than_unfinished(self):
        # A set from before the receipt existed is not a failed run.
        # Reporting False would accuse it of something the record cannot
        # say, and the panel draws False as a red warning.
        assert _finished(None) is None


class TestTheThreeAnswers:
    """False on evidence of a partial run, True on evidence of a whole one, None otherwise."""

    SUCCEEDED: dict[str, Any] = {"status": "SUCCEEDED", "batches_done": None, "batches_total": None}

    @pytest.mark.parametrize("status", ["CANCELLED", "FAILED", "RUNNING", "QUEUED"])
    def test_any_status_but_succeeded_is_a_partial_run(self, status: str) -> None:
        job = {**self.SUCCEEDED, "status": status}
        assert _finished(job, completes_in_its_own_run=True) is False

    def test_a_count_short_of_its_total_is_a_partial_run(self) -> None:
        job = {**self.SUCCEEDED, "batches_done": 13, "batches_total": 37}
        assert _finished(job, completes_in_its_own_run=True) is False

    def test_a_total_with_no_count_is_a_partial_run(self) -> None:
        assert _finished({**self.SUCCEEDED, "batches_total": 37}) is False

    def test_a_child_job_that_did_not_succeed_is_a_partial_run(self) -> None:
        job = {**self.SUCCEEDED, "child_jobs": 3, "child_jobs_succeeded": 2}
        assert _finished(job, completes_in_its_own_run=True) is False

    def test_a_count_that_reached_its_total_is_a_whole_run(self) -> None:
        assert _finished({**self.SUCCEEDED, "batches_done": 37, "batches_total": 37}) is True

    def test_every_child_job_succeeded_is_a_whole_run(self) -> None:
        job = {**self.SUCCEEDED, "child_jobs": 3, "child_jobs_succeeded": 3}
        assert _finished(job) is True

    def test_a_job_that_did_its_work_in_its_own_run_is_whole_when_it_succeeded(self) -> None:
        # The scoring job behind every cut set: one run, no batches, no count.
        assert _finished(self.SUCCEEDED, completes_in_its_own_run=True) is True

    def test_a_coordinator_that_succeeded_without_counts_cannot_be_told(self) -> None:
        assert _finished(self.SUCCEEDED, completes_in_its_own_run=False) is None


class TestWhichOperationsCompleteInTheirOwnRun:
    """Read from each operation's spec in the registry, never from a list kept here."""

    registry = build_operation_registry()

    @pytest.mark.parametrize(
        "operation",
        [
            "score_prediction_set",
            "run_homology_transfer",
            "run_term_frequency",
            "run_own_annotations",
            "ingest_method_predictions",
            "apply_regime_calibration",
        ],
    )
    def test_a_job_that_hands_no_work_on(self, operation: str) -> None:
        assert _completes_in_its_own_run(self.registry, operation) is True

    @pytest.mark.parametrize(
        "operation", ["predict_go_terms", "run_method", "no_such_operation", None]
    )
    def test_a_coordinator_a_job_that_hands_work_on_and_an_unknown_name(
        self, operation: str | None
    ) -> None:
        assert _completes_in_its_own_run(self.registry, operation) is False


class TestADerivedSetIsAsCompleteAsItsSources:
    """A cut set is scored from a deeper search, and that search is the run that can stop short."""

    def test_the_record_names_its_sources(self) -> None:
        assert _derived_from({"scored_from": "c"}) == ["c"]
        assert _derived_from({"input_sets": {"second": "b", "first": "a"}}) == ["a", "b"]
        assert _derived_from({"job_id": "j"}) == []

    def test_every_run_whole_is_whole(self) -> None:
        run = _completion(
            [_Run("scored", {"status": "SUCCEEDED"}, True), _Run("candidates", None, True)]
        )
        assert run["finished"] is True
        assert run["prediction_set_id"] == "scored"

    def test_one_run_short_is_short_and_names_that_run(self) -> None:
        short = {"job_id": "search", "status": "CANCELLED", "batches_done": 13, "batches_total": 37}
        run = _completion(
            [
                _Run("scored", {"job_id": "scoring", "status": "SUCCEEDED"}, True),
                _Run("candidates", short, False),
            ]
        )
        assert run["finished"] is False
        assert (run["job_id"], run["status"], run["batches_done"], run["batches_total"]) == (
            "search",
            "CANCELLED",
            13,
            37,
        )
        assert run["prediction_set_id"] == "candidates"

    def test_a_source_nobody_can_tell_about_leaves_the_answer_open(self) -> None:
        run = _completion(
            [
                _Run("scored", {"job_id": "scoring", "status": "SUCCEEDED"}, True),
                _Run("gone", None, None),
            ]
        )
        assert run["finished"] is None
        assert run["job_id"] == "scoring"

    def test_no_run_at_all_is_unattributed(self) -> None:
        assert _completion([])["finished"] is None

    def test_the_walk_follows_the_candidates_to_the_search(self) -> None:
        scoring, search, candidates = (
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
            "33333333-3333-4333-8333-333333333333",
        )
        jobs = {
            scoring: {
                "job_id": scoring,
                "operation": "score_prediction_set",
                "status": "SUCCEEDED",
            },
            search: {
                "job_id": search,
                "operation": "predict_go_terms",
                "status": "CANCELLED",
                "batches_done": 13,
                "batches_total": 37,
            },
        }
        sets = {candidates: {"job_id": search, "scored_from": None, "input_sets": None}}
        reader = _RunReader(_Store(jobs, sets), lambda op: op == "score_prediction_set")
        runs = reader.runs("scored", scoring, {"scored_from": candidates})
        assert [(r.prediction_set_id, r.finished) for r in runs] == [
            ("scored", True),
            (candidates, False),
        ]
        assert _completion(runs)["job_id"] == search

    def test_a_source_the_store_no_longer_holds_cannot_be_told(self) -> None:
        missing = "44444444-4444-4444-8444-444444444444"
        runs = _RunReader(_Store({}, {}), lambda op: True).runs(
            "scored", None, {"scored_from": missing}
        )
        assert [(r.prediction_set_id, r.finished) for r in runs] == [
            ("scored", None),
            (missing, None),
        ]

    def test_an_id_that_is_not_one_is_not_sent_to_the_store(self) -> None:
        runs = _RunReader(_Store({}, {}), lambda op: True).runs(
            "scored", "not-a-job", {"scored_from": "not-a-set"}
        )
        assert [r.finished for r in runs] == [None, None]


class TestAScoredSetSaysTheDepthItRead:
    """A set cut at 20 neighbours from a search to 30 said "K = 30".

    The author's own example on the public window, 2026-11-30: Ankh base,
    vote_fraction, k = 20. A scored set keeps its candidates' depth, the 30 the
    search returned, and records the depth it read in ``scoring.depth``.
    """

    @staticmethod
    def _search(receipt: dict[str, Any]) -> dict[str, Any]:
        row: dict[str, Any] = {
            "prediction_set_id": "set",
            "k": 30,
            "distance_threshold": None,
            "created_at": datetime(2026, 11, 30, tzinfo=UTC),
            "model_name": "ElnaggarLab/ankh-base",
            "model_display_name": None,
            "model_family": "ankh",
            "pooling": "mean",
            "max_length": 1022,
            "method_id": None,
            "bank_release": "211",
            "bank_published_at": None,
            "ontology_url": "file:///go.obo",
        }
        return _payload(row, receipt, None, None)["search"]

    def test_a_scored_set_names_its_cut_beside_the_depth_the_search_returned(self) -> None:
        depth = {"max_k_position": 20, "max_sequence_rank": None, "max_distance": None}
        search = self._search({"scored_from": "c", "scoring": {"depth": depth}})
        assert search["neighbours"] == 30
        assert search["scoring_depth"] == depth

    def test_a_cut_in_sequences_or_in_distance_is_named_as_recorded(self) -> None:
        search = self._search({"scoring": {"depth": {"max_sequence_rank": 3, "max_distance": 0.3}}})
        assert search["scoring_depth"] == {
            "max_k_position": None,
            "max_sequence_rank": 3,
            "max_distance": 0.3,
        }

    def test_a_set_that_was_not_scored_read_what_its_search_returned(self) -> None:
        assert self._search({"metric": "cosine"})["scoring_depth"] is None
        assert self._search({"scoring": "not a record"})["scoring_depth"] is None
        assert self._search({"metric": "cosine"})["neighbours"] == 30


class _Store:
    """A session that answers the receipt's two reads from dictionaries, by id."""

    def __init__(self, jobs: dict[str, dict[str, Any]], sets: dict[str, dict[str, Any]]) -> None:
        self.jobs, self.sets = jobs, sets

    def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        if "jid" in params:
            return _Rows(self.jobs.get(str(params["jid"])))
        return _Rows(self.sets.get(str(params["sid"])))


class _Rows:
    def __init__(self, found: dict[str, Any] | None) -> None:
        self.found = found

    def mappings(self) -> _Rows:
        return self

    def first(self) -> dict[str, Any] | None:
        return self.found
