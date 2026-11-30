"""Every neighbour a search returned is recorded, and the similarity-weighted vote divides by it.

THE CASE. Stage S5 of the toy ladder (2026-11-30) refused all twelve
similarity-vote scorings of the four "every member" windows, for example
"protein O62589 in aspect P: within a depth of 2 the neighbourhood is the
positions 1 to 2, ... and no candidate names the neighbours at [1]". The vote
divides by the summed similarity of every neighbour within the depth, and a
neighbour every one of whose candidates was dropped before the write (each term
it donated a denial of the query) was in no candidate row.

THE FIX, pinned here. The batch records every neighbour its search returned,
per query and ranked list, before any candidate is dropped
(``prediction_neighbourhood``, ``_neighbourhood_record``); its receipt says
``neighbourhoods_recorded``; the scoring step divides by the record and checks
every donor ledger against it. Sets written before keep the old reading and the
old refusal, which now says why.

Without a database: the record is the list the method's tally walked, ledger by
ledger; the vote over a record, by hand and against a direct computation; the
old reading of a set without one; the frame; the batch records before it drops,
in one statement; the receipt, the seal and the migration. Against Postgres:
the table and its migration, the S5 case end to end through the real batch, the
write stage and the scoring step, every other preset unchanged, an older set
refused as before, and the cost of a record.
"""

from __future__ import annotations

import importlib.util
import json
import math
import pathlib
import uuid
from collections.abc import Iterator
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest
from protea_contracts import PredictGOTermsPayload
from protea_method.pipeline import PredictConfig, predict
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from protea.core.method_seal import (
    EXECUTION_ONLY_FIELDS,
    METHOD_IDENTITY_FIELDS,
    identity_digest,
)
from protea.core.operations import _predict_go_terms_adapter as adapter
from protea.core.operations._base_frame_recount import recount_frame_aggregates
from protea.core.operations._donor_recount import (
    NEIGHBOURHOODS_RECORDED,
    SIMILARITY_VOTE,
    DepthCut,
    NeighbourhoodIncomplete,
    NeighbourhoodRequest,
    RecordedNeighbourhood,
    RecordedNeighbourhoodMismatch,
    neighbourhood_request,
    similarity_votes,
)
from protea.core.operations._neighbourhood_record import (
    neighbourhood_rows,
    read_neighbourhoods,
    record_neighbourhoods,
)
from protea.core.operations.predict_go_terms._batch_op import (
    PredictGOTermsBatchOperation,
    _KnnResult,
    _QueryBatch,
)
from protea.core.operations.predict_go_terms._receipt import run_receipt
from protea.infrastructure.orm.models.embedding import prediction_neighbourhood as model
from protea.infrastructure.orm.models.embedding.prediction_neighbourhood import (
    UNIFIED_ASPECT,
    PredictionNeighbourhood,
)
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet


def _s(d: float) -> float:
    """The platform's similarity."""
    return 1.0 - d / 2.0


def _ledger(k: list[int], d: list[float], seq: list[int] | None = None) -> dict[str, Any]:
    return {
        "donor_k_positions": k,
        "donor_sequence_ranks": seq if seq is not None else list(k),
        "donor_distances": d,
    }


def _record(d: list[float], seq: list[int] | None = None) -> RecordedNeighbourhood:
    return RecordedNeighbourhood(
        accessions=tuple(f"N{i}" for i in range(1, len(d) + 1)),
        distances=tuple(d),
        sequence_ranks=tuple(seq if seq is not None else range(1, len(d) + 1)),
    )


# ---------------------------------------------------------------------------
# The record is the list the method's tally walked.
# ---------------------------------------------------------------------------

#: A bank of five donors: R1 and R2 share a sequence (one point of the space),
#: R3 to R5 have their own. Terms 1 and 2 are F, 3 and 4 are P.
_BANK = ["R1", "R2", "R3", "R4", "R5"]
_VECTORS = np.array(
    [[1.0, 0.1, 0.0], [1.0, 0.1, 0.0], [1.0, 0.5, 0.2], [0.6, 1.0, 0.1], [0.2, 0.3, 1.0]],
    dtype=np.float32,
)
_ANNOTATIONS = {
    "R1": [{"go_term_id": 1, "qualifier": "", "evidence_code": "EXP"}],
    "R2": [{"go_term_id": 2, "qualifier": "", "evidence_code": "EXP"}],
    "R3": [
        {"go_term_id": 1, "qualifier": "", "evidence_code": "EXP"},
        {"go_term_id": 3, "qualifier": "", "evidence_code": "EXP"},
    ],
    "R4": [{"go_term_id": 4, "qualifier": "", "evidence_code": "EXP"}],
    "R5": [
        {"go_term_id": 2, "qualifier": "", "evidence_code": "EXP"},
        {"go_term_id": 3, "qualifier": "", "evidence_code": "EXP"},
    ],
}
_GO_IDS = {1: "GO:0000001", 2: "GO:0000002", 3: "GO:0000003", 4: "GO:0000004"}
_ASPECTS = {1: "F", 2: "F", 3: "P", 4: "P"}
_QUERIES = ["Q1", "Q2"]
_QUERY_VECTORS = np.array([[1.0, 0.2, 0.0], [0.3, 0.4, 1.0]], dtype=np.float32)
_KEYS = {"R1": "s1", "R2": "s1", "R3": "s3", "R4": "s4", "R5": "s5", "Q1": "q1", "Q2": "q2"}


def _tally(aspect_separated: bool, keys: dict[str, str] | None = _KEYS) -> tuple[Any, Any]:
    bank = _VECTORS / np.linalg.norm(_VECTORS, axis=1, keepdims=True)
    queries = _QUERY_VECTORS / np.linalg.norm(_QUERY_VECTORS, axis=1, keepdims=True)
    return predict(
        query_accessions=_QUERIES,
        query_embeddings=queries,
        reference_accessions=_BANK,
        reference_embeddings=bank,
        annotations=_ANNOTATIONS,
        go_id_map=_GO_IDS,
        go_aspect_map=_ASPECTS,
        config=PredictConfig(
            k=3,
            aspect_separated=aspect_separated,
            compute_v6_features=False,
            pre_normalized=True,
            sequence_keys=keys,
        ),
        return_diagnostics=True,
    )


def _by_list(rows: tuple[dict[str, Any], ...]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(row["protein_accession"], row["aspect"]): row for row in rows}


class TestTheRecordIsTheListTheTallyWalked:
    @pytest.mark.parametrize("aspect_separated", [True, False])
    def test_every_ledger_entry_is_the_record_at_its_position(self, aspect_separated: bool) -> None:
        """Accession, distance and sequence rank, to the last digit."""
        predictions, diagnostics = _tally(aspect_separated)
        records = _by_list(neighbourhood_rows(_QUERIES, diagnostics.neighbors_by_aspect, _KEYS))
        checked = 0
        for row in predictions:
            aspect = row["aspect"] if aspect_separated else UNIFIED_ASPECT
            record = records[(row["protein_accession"], aspect)]
            for accession, k, rank, d in zip(
                row["donor_accessions"],
                row["donor_k_positions"],
                row["donor_sequence_ranks"],
                row["donor_distances"],
                strict=True,
            ):
                assert record["neighbour_accessions"][k - 1] == accession
                assert record["neighbour_distances"][k - 1] == d
                assert record["neighbour_sequence_ranks"][k - 1] == rank
                checked += 1
        assert checked > len(predictions), "the comparison is empty"

    def test_one_row_per_query_and_aspect_list_and_one_per_query_unified(self) -> None:
        _p, separated = _tally(True)
        _p, unified = _tally(False)
        rows = neighbourhood_rows(_QUERIES, separated.neighbors_by_aspect, _KEYS)
        assert sorted(_by_list(rows)) == sorted((q, a) for q in _QUERIES for a in ("F", "P")), (
            "C has no donor, so its lists are empty and have no row"
        )
        rows = neighbourhood_rows(_QUERIES, unified.neighbors_by_aspect, _KEYS)
        assert sorted(_by_list(rows)) == [("Q1", "*"), ("Q2", "*")]
        assert all(len(row["neighbour_accessions"]) == 3 for row in rows)

    def test_twins_share_a_rank_and_the_ranks_are_the_methods(self) -> None:
        _p, unified = _tally(False)
        q1 = _by_list(neighbourhood_rows(_QUERIES, unified.neighbors_by_aspect, _KEYS))[("Q1", "*")]
        assert q1["neighbour_accessions"][:2] in (["R1", "R2"], ["R2", "R1"])
        assert q1["neighbour_sequence_ranks"] == [1, 1, 2]

    def test_a_run_that_counts_nothing_in_sequences_records_no_ranks(self) -> None:
        _p, unified = _tally(False, keys=None)
        rows = neighbourhood_rows(_QUERIES, unified.neighbors_by_aspect, None)
        assert all(row["neighbour_sequence_ranks"] is None for row in rows)

    def test_lists_that_do_not_line_up_with_the_queries_are_refused(self) -> None:
        with pytest.raises(ValueError):
            neighbourhood_rows(["Q1", "Q2"], {"F": [[("R1", 0.1)]]}, None)

    @pytest.mark.parametrize("aspect_separated", [True, False])
    def test_the_adapter_hands_the_batch_the_record(self, aspect_separated: bool) -> None:
        """Through ``call_pipeline_predict*``, as the batch calls it."""
        bank = _VECTORS / np.linalg.norm(_VECTORS, axis=1, keepdims=True)
        p = SimpleNamespace(
            limit_per_entry=3,
            metric="cosine",
            search_backend="numpy",
            distance_threshold=None,
            compute_alignments=False,
            compute_taxonomy=False,
            exclude_self_neighbour=False,
            self_exclusion=None,
            faiss_index_type="flat",
            faiss_nlist=1,
            faiss_nprobe=1,
            faiss_hnsw_m=8,
            faiss_hnsw_ef_search=8,
        )
        inputs = adapter.AdapterInputs(
            p=p,  # type: ignore[arg-type]
            valid_accessions=_QUERIES,
            query_embeddings=_QUERY_VECTORS / np.linalg.norm(_QUERY_VECTORS, axis=1, keepdims=True),
            ref_data={"accessions": _BANK, "embeddings_f32_cos": bank},
            annotations=_ANNOTATIONS,
            go_id_map=_GO_IDS,
            go_aspect_map=_ASPECTS,
            prediction_set_id=uuid.uuid4(),
            ref_sequences={},
            query_sequences={},
            ref_tax_ids={},
            query_tax_ids={},
            ref_sequence_identities=_KEYS,
        )
        if aspect_separated:
            result = adapter.call_pipeline_predict_aspect_separated(inputs, neighbors_by_aspect={})
        else:
            result = adapter.call_pipeline_predict(inputs)
        _p, diagnostics = _tally(aspect_separated)
        assert result.neighbourhoods == neighbourhood_rows(
            _QUERIES, diagnostics.neighbors_by_aspect, _KEYS
        )


# ---------------------------------------------------------------------------
# The vote over a recorded neighbourhood.
# ---------------------------------------------------------------------------

#: The S5 shape: three neighbours, and every candidate the second donated was
#: dropped, so no ledger names position 2. T1 came from 1 and 3, T3 from 3.
_S5_RECORD = _record([0.10, 0.20, 0.30])
_S5_ROWS = [_ledger([1, 3], [0.10, 0.30]), _ledger([3], [0.30])]


class TestTheVoteOverTheRecord:
    def test_the_s5_case_divides_by_every_neighbour(self) -> None:
        """Without the record it stops; with it the second neighbour's 0.90 is in."""
        cut = DepthCut(max_k_position=3)
        with pytest.raises(NeighbourhoodIncomplete, match=r"\[2\]"):
            similarity_votes(_S5_ROWS, cut, "protein Q in aspect F")
        got = similarity_votes(_S5_ROWS, cut, "protein Q in aspect F", _S5_RECORD)
        assert got == pytest.approx([(0.95 + 0.85) / 2.70, 0.85 / 2.70])

    def test_at_a_cut_the_denominator_is_the_record_within_it(self) -> None:
        got = similarity_votes(_S5_ROWS[:1], DepthCut(max_k_position=2), "Q", _S5_RECORD)
        assert got == pytest.approx([0.95 / 1.85])

    def test_a_neighbour_deeper_than_every_ledger_is_counted(self) -> None:
        """The blind spot of the old reading: neighbours 3 and 4 left nothing, the
        ledgers reach 2, and the union took 2 for the whole neighbourhood."""
        rows = [_ledger([1, 2], [0.10, 0.20])]
        cut = DepthCut(max_k_position=4)
        assert similarity_votes(rows, cut, "Q") == [1.0]
        recorded = _record([0.10, 0.20, 0.30, 0.50])
        assert similarity_votes(rows, cut, "Q", recorded) == pytest.approx([1.85 / 3.45])

    def test_a_term_every_neighbour_carries_scores_exactly_one(self) -> None:
        rows = [_ledger([1, 2, 3], [0.10, 0.20, 0.30])]
        assert similarity_votes(rows, DepthCut(max_k_position=3), "Q", _S5_RECORD) == [1.0]

    def test_a_depth_in_sequences_reads_one_position_per_sequence(self) -> None:
        """Twins at 1 and 2 are one position at the smaller distance; the ledger of
        T holds the twin at 2 only."""
        recorded = _record([0.10, 0.1000000004, 0.30], seq=[1, 1, 2])
        rows = [_ledger([2], [0.1000000004], seq=[1]), _ledger([3], [0.30], seq=[2])]
        got = similarity_votes(rows, DepthCut(max_sequence_rank=2), "Q", recorded)
        assert got == pytest.approx([0.95 / 1.80, 0.85 / 1.80])

    def test_a_row_without_a_ledger_has_none(self) -> None:
        rows = [_ledger([1], [0.10]), {"donor_k_positions": None, "donor_distances": None}]
        got = similarity_votes(rows, DepthCut(max_k_position=3), "Q", _S5_RECORD)
        assert got == pytest.approx([0.95 / 2.70, None])

    def test_a_record_without_ranks_reads_nothing_in_sequences(self) -> None:
        recorded = RecordedNeighbourhood(("N1",), (0.1,), None)
        rows = [_ledger([1], [0.1], seq=[1])]
        assert similarity_votes(rows, DepthCut(max_sequence_rank=1), "Q", recorded) == [None]

    def test_a_ledger_naming_a_neighbour_the_record_lacks_is_refused(self) -> None:
        with pytest.raises(RecordedNeighbourhoodMismatch, match="position 4.*no neighbour"):
            similarity_votes(
                [_ledger([1, 4], [0.1, 0.4])], DepthCut(max_k_position=4), "Q", _S5_RECORD
            )

    def test_a_ledger_at_another_distance_is_refused(self) -> None:
        with pytest.raises(RecordedNeighbourhoodMismatch, match="position 2 at distance 0.25"):
            similarity_votes([_ledger([2], [0.25])], DepthCut(max_k_position=3), "Q", _S5_RECORD)

    def test_a_ledger_past_the_depth_is_not_read(self) -> None:
        rows = [_ledger([1, 9], [0.1, 0.9])]
        got = similarity_votes(rows, DepthCut(max_k_position=2), "Q", _S5_RECORD)
        assert got == pytest.approx([0.95 / 1.85])


def _direct_vote(
    distances: list[float], carriers: dict[str, set[int]], depth: int
) -> dict[str, float]:
    """The vote from the search's own list: carriers' similarity over everyone's."""
    total = math.fsum(_s(d) for d in distances[:depth])
    return {
        term: math.fsum(_s(distances[k - 1]) for k in sorted(who) if k <= depth) / total
        for term, who in carriers.items()
        if any(k <= depth for k in who)
    }


class TestItIsTheDirectComputation:
    @pytest.mark.parametrize("seed", range(5))
    @pytest.mark.parametrize("depth", [1, 2, 5, 30])
    def test_over_any_neighbourhood_with_any_terms_dropped(self, seed: int, depth: int) -> None:
        """Thirty neighbours, each donating some of twelve terms; then some terms
        are dropped from the candidates, which takes whole neighbours with them."""
        rng = np.random.default_rng(seed)
        distances = sorted(float(d) for d in rng.uniform(0.0, 1.2, 30))
        carriers: dict[str, set[int]] = {}
        for k in range(1, 31):
            for term in rng.choice(12, size=int(rng.integers(1, 4)), replace=False):
                carriers.setdefault(f"T{term}", set()).add(k)
        dropped = {f"T{t}" for t in rng.choice(12, size=4, replace=False)}
        kept = {t: who for t, who in carriers.items() if t not in dropped}
        rows = [
            _ledger(sorted(who), [distances[k - 1] for k in sorted(who)])
            for who in kept.values()
            if min(who) <= depth
        ]
        terms = [t for t, who in kept.items() if min(who) <= depth]
        got = similarity_votes(rows, DepthCut(max_k_position=depth), "Q", _record(distances))
        assert dict(zip(terms, got, strict=True)) == pytest.approx(
            _direct_vote(distances, kept, depth)
        )


class TestASetWrittenBefore:
    def test_it_is_refused_as_before_and_says_why(self) -> None:
        """The driver excuses this refusal by its class and this phrase."""
        with pytest.raises(NeighbourhoodIncomplete) as refused:
            similarity_votes(_S5_ROWS, DepthCut(max_k_position=2), "protein O62589 in aspect P")
        message = str(refused.value)
        assert message.startswith("protein O62589 in aspect P: within a depth of 2")
        assert "has no whole neighbourhood to divide by" in message
        assert "predicted before every neighbour" in message and NEIGHBOURHOODS_RECORDED in message

    def test_its_whole_union_is_read_as_before(self) -> None:
        rows = [_ledger([1, 2], [0.10, 0.20]), _ledger([2, 3], [0.20, 0.30])]
        got = similarity_votes(rows, DepthCut(max_k_position=3), "Q")
        assert got == pytest.approx([1.85 / 2.70, 1.75 / 2.70])

    @pytest.mark.parametrize(
        ("meta", "recorded"),
        [
            ({"aspect_separated_knn": True}, False),
            ({"aspect_separated_knn": True, NEIGHBOURHOODS_RECORDED: True}, True),
            ({"aspect_separated_knn": True, NEIGHBOURHOODS_RECORDED: "true"}, False),
        ],
    )
    def test_the_receipt_says_which_reading_a_set_gets(
        self, meta: dict[str, Any], recorded: bool
    ) -> None:
        got = neighbourhood_request({SIMILARITY_VOTE: 1.0}, meta, DepthCut(max_k_position=2))
        assert got == NeighbourhoodRequest(frozenset({SIMILARITY_VOTE}), True, recorded)


# ---------------------------------------------------------------------------
# The frame.
# ---------------------------------------------------------------------------


def _frame(rows: list[tuple[str, str, str, dict[str, Any]]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"protein_accession": q, "go_id": t, "aspect": a, "distance": 0.0, **ledger}
            for q, t, a, ledger in rows
        ]
    )


class TestTheFrame:
    _ROWS = [
        ("Q", "T1", "F", _ledger([1, 3], [0.10, 0.30])),
        ("Q", "T3", "F", _ledger([3], [0.30])),
        ("Q", "T5", "P", _ledger([1], [0.40])),
    ]

    def test_each_aspect_divides_by_its_own_record(self) -> None:
        request = NeighbourhoodRequest(frozenset({SIMILARITY_VOTE}), True, recorded=True)
        records = {("Q", "F"): _S5_RECORD, ("Q", "P"): _record([0.40, 0.60])}
        out = recount_frame_aggregates(
            _frame(self._ROWS), DepthCut(max_k_position=3), request, records
        )
        assert list(out[SIMILARITY_VOTE]) == pytest.approx([1.80 / 2.70, 0.85 / 2.70, 0.80 / 1.50])

    def test_a_unified_search_divides_by_its_one_list(self) -> None:
        request = NeighbourhoodRequest(frozenset({SIMILARITY_VOTE}), False, recorded=True)
        records = {("Q", UNIFIED_ASPECT): _record([0.10, 0.40, 0.30])}
        rows = [("Q", "T1", "F", _ledger([1, 3], [0.10, 0.30]))]
        out = recount_frame_aggregates(_frame(rows), DepthCut(max_k_position=3), request, records)
        assert list(out[SIMILARITY_VOTE]) == pytest.approx([1.80 / 2.60])

    def test_a_list_without_a_record_is_refused(self) -> None:
        request = NeighbourhoodRequest(frozenset({SIMILARITY_VOTE}), True, recorded=True)
        with pytest.raises(RecordedNeighbourhoodMismatch, match="protein Q in aspect P"):
            recount_frame_aggregates(
                _frame(self._ROWS), DepthCut(max_k_position=3), request, {("Q", "F"): _S5_RECORD}
            )

    def test_a_set_without_records_reads_its_ledgers(self) -> None:
        request = NeighbourhoodRequest(frozenset({SIMILARITY_VOTE}), True)
        with pytest.raises(NeighbourhoodIncomplete, match=r"protein Q in aspect F.*\[2\]"):
            recount_frame_aggregates(
                _frame(self._ROWS), DepthCut(max_k_position=3), request, {("Q", "F"): _S5_RECORD}
            )


# ---------------------------------------------------------------------------
# The batch records before it drops, in one statement.
# ---------------------------------------------------------------------------


def _hoods(queries: int, lists: tuple[str, ...] = ("P", "F", "C"), k: int = 30) -> tuple:
    return tuple(
        {
            "protein_accession": f"Q{q:04d}",
            "aspect": aspect,
            "neighbour_accessions": [f"R{q:04d}{i:02d}" for i in range(k)],
            "neighbour_distances": [0.01 * i for i in range(k)],
            "neighbour_sequence_ranks": list(range(1, k + 1)),
        }
        for q in range(queries)
        for aspect in lists
    )


def _neighbourhood_inserts(session: MagicMock) -> list[Any]:
    return [
        c
        for c in session.execute.call_args_list
        if getattr(getattr(c.args[0], "table", None), "name", None) == "prediction_neighbourhood"
    ]


class TestTheBatchRecordsBeforeItDrops:
    _SET = uuid.uuid4()

    def _execute(self, hoods: tuple, kept: list[dict[str, Any]]) -> tuple[Any, MagicMock]:
        op = PredictGOTermsBatchOperation()
        set_id = self._SET
        payload = {
            "embedding_config_id": str(uuid.uuid4()),
            "annotation_set_id": str(uuid.uuid4()),
            "ontology_snapshot_id": str(uuid.uuid4()),
            "prediction_set_id": str(set_id),
            "parent_job_id": str(uuid.uuid4()),
            "query_accessions": ["Q0000"],
        }
        knn = _KnnResult(
            prediction_dicts=[{"protein_accession": "Q0000", "go_term_id": 7}],
            v6_ctx=None,
            query_batch=_QueryBatch(["Q0000"], np.ones((1, 2), dtype=np.float32)),
            neighbourhoods=hoods,
        )
        session = MagicMock()
        with (
            patch.object(op, "_should_skip_for_parent", return_value=False),
            patch.object(op, "_refuse_foreign_revision"),
            patch.object(op, "_ensure_reference_cache", return_value={}),
            patch.object(
                op,
                "_load_query_embeddings",
                return_value=(np.ones((1, 2), dtype=np.float32), ["Q0000"]),
            ),
            patch.object(op, "_run_knn_path", return_value=knn),
            patch.object(op, "_run_post_knn_pipeline", return_value=(kept, None)),
            patch.object(op, "_count_batch_done"),
        ):
            result = op.execute(session, payload, emit=lambda *a, **k: None)
        return result, session

    def test_a_neighbour_whose_candidates_are_all_dropped_is_recorded(self) -> None:
        """Every candidate goes (a denial of the query), and the record stays whole."""
        hoods = _hoods(1)
        result, session = self._execute(hoods, kept=[])
        (call,) = _neighbourhood_inserts(session)
        written = call.args[1]
        assert [row["neighbour_accessions"] for row in written] == [
            row["neighbour_accessions"] for row in hoods
        ]
        assert result.result["neighbourhoods_recorded"] == 3
        assert result.result["predictions"] == 0

    def test_the_writers_cost_is_one_statement_per_batch(self) -> None:
        """A batch of 256 queries and three lists each: 768 records, one INSERT,
        which skips a record already there (a batch delivered twice)."""
        _result, session = self._execute(_hoods(256), kept=[])
        (call,) = _neighbourhood_inserts(session)
        assert len(call.args[1]) == 768
        assert "ON CONFLICT DO NOTHING" in str(call.args[0].compile(dialect=_postgres()))
        assert {row["prediction_set_id"] for row in call.args[1]} == {self._SET}

    def test_a_batch_with_no_neighbour_writes_nothing(self) -> None:
        result, session = self._execute((), kept=[])
        assert _neighbourhood_inserts(session) == []
        assert result.result["neighbourhoods_recorded"] == 0


def _postgres() -> Any:
    from sqlalchemy.dialects import postgresql

    return postgresql.dialect()


# ---------------------------------------------------------------------------
# The receipt, the seal and the migration.
# ---------------------------------------------------------------------------


def _receipt_payload(**over: Any) -> PredictGOTermsPayload:
    base: dict[str, Any] = {
        "embedding_config_id": str(uuid.uuid4()),
        "annotation_set_id": str(uuid.uuid4()),
        "ontology_snapshot_id": str(uuid.uuid4()),
        "limit_per_entry": 3,
        "aspect_separated_knn": True,
    }
    base.update(over)
    return PredictGOTermsPayload(**base)


_QUERY_SET = str(uuid.uuid4())


def _whole_row(meta: dict[str, Any]) -> dict[str, Any]:
    """One whole ``prediction_set`` row of one run, as ``SELECT *`` returns it."""
    row: dict[str, Any] = dict.fromkeys(c.key for c in PredictionSet.__table__.columns)
    row.update(id=str(uuid.uuid4()), query_set_id=_QUERY_SET, meta=meta)
    return row


class TestTheReceiptAndTheSeal:
    def test_every_receipt_says_its_neighbourhoods_are_recorded(self) -> None:
        assert run_receipt(_receipt_payload(), uuid.uuid4())[NEIGHBOURHOODS_RECORDED] is True

    def test_it_is_execution_and_leaves_the_method_identity_as_it_was(self) -> None:
        """A set of one method before the record and one after have one identity."""
        assert NEIGHBOURHOODS_RECORDED in EXECUTION_ONLY_FIELDS
        assert NEIGHBOURHOODS_RECORDED not in METHOD_IDENTITY_FIELDS
        meta = run_receipt(_receipt_payload(), uuid.uuid4())
        meta.update(code_revision="a" * 40, dependency_revisions={"protea-method": "b" * 40})
        before = {k: v for k, v in meta.items() if k != NEIGHBOURHOODS_RECORDED}
        assert identity_digest(_whole_row(meta)) == identity_digest(_whole_row(before))


_VERSIONS = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"


def _migration() -> ModuleType:
    (path,) = _VERSIONS.glob("902c4837709b_*.py")
    spec = importlib.util.spec_from_file_location("_902c4837709b", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


MIGRATION = _migration()


class TestTheMigration:
    def test_it_follows_the_evidence_channel_column(self) -> None:
        assert MIGRATION.down_revision == "d45e334696f4"

    def test_it_installs_the_models_checks(self) -> None:
        assert MIGRATION.ALIGNED_CHECK == model.ALIGNED_CHECK
        assert MIGRATION.NOT_EMPTY_CHECK == model.NOT_EMPTY_CHECK
        assert MIGRATION.ASPECT_CHECK == model.ASPECT_CHECK
        assert f"'{UNIFIED_ASPECT}'" in model.ASPECT_CHECK

    def test_it_carries_no_data_statement(self) -> None:
        source = pathlib.Path(MIGRATION.__file__).read_text()
        upgrade = source[source.index("def upgrade") : source.index("def downgrade")]
        for statement in ("INSERT", "UPDATE", "DELETE", "op.execute", "bulk_insert"):
            assert statement not in upgrade


# ---------------------------------------------------------------------------
# Against Postgres.
# ---------------------------------------------------------------------------


@pytest.fixture()
def pg_engine(postgres_url: str) -> Iterator[Any]:
    from protea.infrastructure.orm.base import Base

    engine = create_engine(postgres_url, future=True)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _a_set(session: Session, meta: dict[str, Any] | None = None) -> uuid.UUID:
    from tests.helpers.prediction_sets import make_parents, make_prediction_set

    return make_prediction_set(session, make_parents(session), meta or {})


def _migrate(engine: Any, step: str) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    with engine.begin() as connection, Operations.context(MigrationContext.configure(connection)):
        getattr(MIGRATION, step)()


@pytest.mark.integration
class TestTheTable:
    def test_the_upgrade_builds_the_models_table(self, pg_engine: Any) -> None:
        with pg_engine.begin() as connection:
            connection.execute(text("DROP TABLE prediction_neighbourhood"))
        _migrate(pg_engine, "upgrade")
        found = inspect(pg_engine)
        columns = {c["name"]: c for c in found.get_columns("prediction_neighbourhood")}
        assert list(columns) == [c.key for c in PredictionNeighbourhood.__table__.columns]
        assert found.get_pk_constraint("prediction_neighbourhood")["constrained_columns"] == [
            "prediction_set_id",
            "protein_accession",
            "aspect",
        ]
        (fk,) = found.get_foreign_keys("prediction_neighbourhood")
        assert fk["referred_table"] == "prediction_set" and fk["options"]["ondelete"] == "CASCADE"
        assert {c["name"] for c in found.get_check_constraints("prediction_neighbourhood")} == {
            "ck_prediction_neighbourhood_aligned",
            "ck_prediction_neighbourhood_not_empty",
            "ck_prediction_neighbourhood_aspect",
        }

    @pytest.mark.parametrize(
        ("row", "check"),
        [
            ({"neighbour_distances": [0.1]}, "ck_prediction_neighbourhood_aligned"),
            ({"neighbour_sequence_ranks": [1]}, "ck_prediction_neighbourhood_aligned"),
            (
                {
                    "neighbour_accessions": [],
                    "neighbour_distances": [],
                    "neighbour_sequence_ranks": [],
                },
                "ck_prediction_neighbourhood_not_empty",
            ),
            ({"aspect": "X"}, "ck_prediction_neighbourhood_aspect"),
        ],
    )
    def test_the_checks_refuse_what_is_not_a_list(
        self, pg_engine: Any, row: dict[str, Any], check: str
    ) -> None:
        with Session(pg_engine, future=True) as session:
            set_id = _a_set(session)
            base = {
                "protein_accession": "Q",
                "aspect": "F",
                "neighbour_accessions": ["N1", "N2"],
                "neighbour_distances": [0.1, 0.2],
                "neighbour_sequence_ranks": [1, 2],
            }
            with pytest.raises(IntegrityError, match=check):
                record_neighbourhoods(session, set_id, [{**base, **row}])
                session.flush()

    def test_a_record_is_read_back_to_the_last_digit_and_goes_with_its_set(
        self, pg_engine: Any
    ) -> None:
        with Session(pg_engine, future=True) as session:
            set_id = _a_set(session)
            row = {
                "protein_accession": "Q",
                "aspect": UNIFIED_ASPECT,
                "neighbour_accessions": ["N1", "N2"],
                "neighbour_distances": [0.123456789012345, 0.5],
                "neighbour_sequence_ranks": None,
            }
            assert record_neighbourhoods(session, set_id, [row]) == 1
            assert record_neighbourhoods(session, set_id, [row]) == 1, "a second delivery"
            got = read_neighbourhoods(session, set_id, {"Q", "absent"})
            assert got == {
                ("Q", "*"): RecordedNeighbourhood(("N1", "N2"), (0.123456789012345, 0.5), None)
            }
            session.execute(text("DELETE FROM prediction_set WHERE id = :s"), {"s": set_id})
            assert (
                session.execute(text("SELECT count(*) FROM prediction_neighbourhood")).scalar() == 0
            )

    def test_the_downgrade_refuses_while_a_record_is_held(self, pg_engine: Any) -> None:
        with Session(pg_engine, future=True) as session:
            set_id = _a_set(session)
            record_neighbourhoods(session, set_id, list(_hoods(1, ("F",), k=2)))
            session.commit()
        with pytest.raises(RuntimeError, match="neighbourhoods_recorded"):
            _migrate(pg_engine, "downgrade")
        with pg_engine.begin() as connection:
            connection.execute(text("DELETE FROM prediction_neighbourhood"))
        _migrate(pg_engine, "downgrade")
        assert "prediction_neighbourhood" not in inspect(pg_engine).get_table_names()
        _migrate(pg_engine, "upgrade")

    def test_the_cost_of_a_record(self, pg_engine: Any) -> None:
        """Thirty neighbours with ten-character accessions: under 30 bytes each,
        everything included but the index entry."""
        with Session(pg_engine, future=True) as session:
            set_id = _a_set(session)
            record_neighbourhoods(session, set_id, list(_hoods(1, ("F",), k=30)))
            size = session.execute(
                text("SELECT pg_column_size(n.*) FROM prediction_neighbourhood n")
            ).scalar_one()
        assert size < 30 * 30, f"{size} bytes for thirty neighbours"


# ---------------------------------------------------------------------------
# The S5 case end to end: the real batch, its denials, the write and the scoring.
# ---------------------------------------------------------------------------

#: Three donors of Q, nearest first. Term B is N2's only term, and Q denies it
#: (a curated NOT in the bank), so N2 leaves no candidate.
_WORLD_VECTORS = {
    "Q": [1.0, 0.0, 0.0, 0.0],
    "N1": [1.0, 0.1, 0.0, 0.0],
    "N2": [1.0, 0.4, 0.1, 0.0],
    "N3": [1.0, 0.9, 0.2, 0.1],
}
_WORLD_TERMS = {"A": "GO:0000011", "B": "GO:0000012", "C": "GO:0000013"}
_DONATIONS = {"N1": ["A"], "N2": ["B"], "N3": ["A", "C"]}


def _world(session: Session) -> dict[str, Any]:
    from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet
    from protea.infrastructure.orm.models.annotation.go_term import GOTerm
    from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
    from protea.infrastructure.orm.models.annotation.protein_go_annotation import (
        ProteinGOAnnotation,
    )
    from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
    from protea.infrastructure.orm.models.protein.protein import Protein
    from protea.infrastructure.orm.models.sequence.sequence import Sequence

    snapshot = OntologySnapshot(obo_url="file:///none", obo_version="neighbourhood-test")
    config = EmbeddingConfig(model_name="neighbourhood-test", layer_indices=[])
    session.add_all([snapshot, config])
    session.flush()
    bank = AnnotationSet(source="test", ontology_snapshot_id=snapshot.id)
    terms = {
        name: GOTerm(go_id=go_id, aspect="F", ontology_snapshot_id=snapshot.id)
        for name, go_id in _WORLD_TERMS.items()
    }
    session.add_all([bank, *terms.values()])
    session.flush()
    for i, (accession, vector) in enumerate(_WORLD_VECTORS.items()):
        residues = "MK" + "A" * (i + 1)
        sequence = Sequence(sequence=residues, sequence_hash=Sequence.compute_hash(residues))
        session.add(sequence)
        session.flush()
        session.add(
            Protein(accession=accession, canonical_accession=accession, sequence_id=sequence.id)
        )
        session.add(
            SequenceEmbedding(
                sequence_id=sequence.id,
                embedding_config_id=config.id,
                embedding=vector,
                embedding_dim=len(vector),
            )
        )
    session.flush()
    for donor, names in _DONATIONS.items():
        for name in names:
            session.add(
                ProteinGOAnnotation(
                    annotation_set_id=bank.id,
                    protein_accession=donor,
                    go_term_id=terms[name].id,
                    evidence_code="EXP",
                )
            )
    session.add(
        ProteinGOAnnotation(
            annotation_set_id=bank.id,
            protein_accession="Q",
            go_term_id=terms["B"].id,
            qualifier="NOT|enables",
            evidence_code="IDA",
        )
    )
    session.flush()
    return {"snapshot": snapshot.id, "config": config.id, "bank": bank.id, "terms": terms}


def _predict(session: Session, world: dict[str, Any], tmp_path: pathlib.Path) -> uuid.UUID:
    """The coordinator's set and receipt, one real batch, and the write stage."""
    from protea.core import disk_cache
    from protea.core.operations.predict_go_terms import _batch_op_reference as reference
    from protea.core.operations.predict_go_terms._store import StorePredictionsOperation

    fields: dict[str, Any] = {
        "embedding_config_id": str(world["config"]),
        "annotation_set_id": str(world["bank"]),
        "ontology_snapshot_id": str(world["snapshot"]),
        "limit_per_entry": 3,
        "aspect_separated_knn": True,
        "search_backend": "numpy",
        "metric": "cosine",
        "compute_alignments": False,
        "compute_taxonomy": False,
    }
    job_id = uuid.uuid4()
    prediction_set = PredictionSet(
        embedding_config_id=world["config"],
        annotation_set_id=world["bank"],
        ontology_snapshot_id=world["snapshot"],
        limit_per_entry=3,
        meta=run_receipt(PredictGOTermsPayload(**fields, query_accessions=["Q"]), job_id),
    )
    session.add(prediction_set)
    session.flush()
    batch = {
        **fields,
        "prediction_set_id": str(prediction_set.id),
        "parent_job_id": str(job_id),
        "query_accessions": ["Q"],
    }
    with (
        patch.object(reference, "_REF_CACHE", {}),
        patch.object(disk_cache, "_DISK_CACHE_DIR", tmp_path / "pool"),
    ):
        result = PredictGOTermsBatchOperation().execute(session, batch, emit=lambda *a, **k: None)
    for _queue, message in result.publish_operations:
        payload = json.loads(json.dumps(message["payload"], default=float))
        StorePredictionsOperation().execute(session, payload, emit=lambda *a, **k: None)
    return prediction_set.id


def _score(session: Session, set_id: uuid.UUID, preset: dict[str, Any], depth: int) -> dict:
    from protea.core.operations.score_prediction_set import ScorePredictionSetOperation
    from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
    from protea.infrastructure.orm.models.embedding.scoring_config import ScoringConfig
    from tests.helpers.cut_photos import make_job

    config = ScoringConfig(**{**preset, "name": f"{preset['name']}-{uuid.uuid4().hex[:6]}"})
    session.add(config)
    session.flush()
    result = ScorePredictionSetOperation().execute(
        session,
        {
            "prediction_set_id": str(set_id),
            "scoring_config_id": str(config.id),
            "max_k_position": depth,
            "_job_id": str(make_job(session, "score_prediction_set")),
        },
        emit=lambda *a, **k: None,
    )
    scored = uuid.UUID(result.result["prediction_set_id"])
    rows = session.execute(
        select(PredictionScore).where(PredictionScore.prediction_set_id == scored)
    ).scalars()
    return {
        (row.protein_accession, term): score
        for row in rows
        for term, score in zip(row.go_term_ids, row.scores, strict=True)
    }


def _direct_distances() -> dict[str, float]:
    """1 - cos to Q, from the vectors as the store keeps them (half precision)."""
    q = np.asarray(_WORLD_VECTORS["Q"], dtype=np.float16).astype(np.float64)
    out = {}
    for donor in _DONATIONS:
        n = np.asarray(_WORLD_VECTORS[donor], dtype=np.float16).astype(np.float64)
        out[donor] = 1.0 - float(q @ n / (np.linalg.norm(q) * np.linalg.norm(n)))
    return out


def _as_it_was_before(session: Session, set_id: uuid.UUID) -> None:
    """The same set as a set written before the record: no record, no receipt key."""
    session.execute(
        text("DELETE FROM prediction_neighbourhood WHERE prediction_set_id = :s"), {"s": set_id}
    )
    session.execute(
        text("UPDATE prediction_set SET meta = meta - :k WHERE id = :s"),
        {"k": NEIGHBOURHOODS_RECORDED, "s": set_id},
    )
    session.expire_all()


@pytest.mark.integration
class TestTheS5CaseEndToEnd:
    @pytest.fixture()
    def scene(self, pg_engine: Any, tmp_path: pathlib.Path) -> Iterator[tuple[Session, Any]]:
        with Session(pg_engine, future=True) as session:
            world = _world(session)
            set_id = _predict(session, world, tmp_path)
            yield session, {**world, "set": set_id}

    def test_the_denied_neighbour_is_in_the_record_and_in_no_candidate(
        self, scene: tuple[Session, Any]
    ) -> None:
        session, world = scene
        ledgers = session.execute(
            text(
                "SELECT t.go_id, p.donor_accessions FROM go_prediction p "
                "JOIN go_term t ON t.id = p.go_term_id WHERE p.prediction_set_id = :s "
                "ORDER BY t.go_id"
            ),
            {"s": world["set"]},
        ).all()
        assert [(g, list(d)) for g, d in ledgers] == [
            (_WORLD_TERMS["A"], ["N1", "N3"]),
            (_WORLD_TERMS["C"], ["N3"]),
        ], "B was denied, and N2 with it"
        record = read_neighbourhoods(session, world["set"], {"Q"})
        assert list(record) == [("Q", "F")]
        assert record[("Q", "F")].accessions == ("N1", "N2", "N3")
        direct = _direct_distances()
        assert record[("Q", "F")].distances == pytest.approx(
            [direct["N1"], direct["N2"], direct["N3"]], abs=1e-6
        )

    @pytest.mark.parametrize("depth", [2, 3])
    def test_the_vote_is_the_direct_computation(
        self, scene: tuple[Session, Any], depth: int
    ) -> None:
        from protea.services._scoring_models import NEIGHBOURHOOD_VOTE_PRESETS

        session, world = scene
        (preset,) = [p for p in NEIGHBOURHOOD_VOTE_PRESETS if p["name"] == "similarity_vote"]
        got = _score(session, world["set"], preset, depth)
        d = _direct_distances()
        order = [d["N1"], d["N2"], d["N3"]]
        expected = _direct_vote(order, {"A": {1, 3}, "C": {3}}, depth)
        terms = {name: world["terms"][name].id for name in ("A", "C")}
        assert got == pytest.approx(
            {("Q", terms[t]): vote for t, vote in expected.items()}, rel=1e-6
        )

    def test_a_set_written_before_is_refused_as_before(self, scene: tuple[Session, Any]) -> None:
        from protea.services._scoring_models import NEIGHBOURHOOD_VOTE_PRESETS

        session, world = scene
        _as_it_was_before(session, world["set"])
        (preset,) = [p for p in NEIGHBOURHOOD_VOTE_PRESETS if p["name"] == "similarity_vote"]
        with pytest.raises(
            NeighbourhoodIncomplete, match=r"protein Q in aspect F.*\[2\].*divide by"
        ):
            _score(session, world["set"], preset, 3)

    def test_every_other_preset_scores_as_it_did(self, scene: tuple[Session, Any]) -> None:
        """With the record and without it, to the last digit."""
        from protea.services._scoring_models import NEIGHBOURHOOD_VOTE_PRESETS, PRESET_CONFIGS

        session, world = scene
        presets = [
            *PRESET_CONFIGS,
            *(p for p in NEIGHBOURHOOD_VOTE_PRESETS if p["name"] != "similarity_vote"),
        ]
        presets = [p for p in presets if not _needs_alignments(p)]
        assert {p["name"] for p in presets} >= {
            "embedding_only",
            "vote_fraction",
            "kernel_fraction",
        }
        with_record = {p["name"]: _score(session, world["set"], p, 3) for p in presets}
        _as_it_was_before(session, world["set"])
        without = {p["name"]: _score(session, world["set"], p, 3) for p in presets}
        assert with_record == without
        assert all(with_record.values()), "every preset scored something"


def _needs_alignments(preset: dict[str, Any]) -> bool:
    """The presets that weight a signal this world's run did not compute."""
    unread = {"identity_nw", "identity_sw", "taxonomic_proximity", "coverage"}
    return any(float(w or 0.0) != 0.0 for k, w in preset["weights"].items() if k in unread)
