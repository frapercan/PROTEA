"""An evaluation stores its window's inputs once, and what it does not store is rebuilt.

Until 2026-11-30 every result uploaded everything its run staged under its own prefix,
so the store held one copy per result of the window's truth, two known-terms files, the
terms of interest and the prediction file: 49.45 GB of the 51.07 GB of evaluation
artifacts on the development store. Now a result stores what only its run produces under
its prefix, each window input once under its content's key, and the prediction file not
at all; a reader gets what the store does not hold rebuilt through the writer that staged
it, and a rebuilt file whose sha256 is not the recorded one is refused.

These are the parts that need no database: what is stored where, what the record says,
how a recorded file is found or rebuilt, and that the two files nothing read are no longer
written. ``tests/test_evaluation_inputs_rebuild_pg.py`` runs the rebuild on Postgres.
"""

from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from protea.core.evaluation import EvaluationData
from protea.core.operations._evaluate_prediction_set_data_helpers import write_ground_truth_files
from protea.core.operations._evaluate_prediction_set_helpers import (
    artifacts_record,
    eval_artifact_key,
)
from protea.core.operations._evaluation_input_rebuild import (
    REBUILT,
    RebuildSources,
    materialise_recorded_file,
)
from protea.core.operations._evaluation_inputs import (
    PREDICTION_FILE,
    EvaluationFileUnavailable,
    RebuiltFileDiffers,
    RecordedFile,
    recorded_files,
    shared_input_key,
    store_evaluation_files,
)
from protea.infrastructure.storage.local import LocalFsArtifactStore


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _staged(root: Path, *, predictions: bytes = b"P1\tGO:0000001\t0.5000\n") -> dict[str, bytes]:
    """What a run stages, by path under the result, written under ``root``."""
    files = {
        "gt_NK.tsv": b"P1\tGO:0000001\n",
        "gt_LK.tsv": b"P2\tGO:0000002\n",
        "gt_PK.tsv": b"P3\tGO:0000003\n",
        "pk_known_terms.tsv": b"P3\tGO:0000004\n",
        "terms_of_interest.txt": b"GO:0000001\nGO:0000002\n",
        PREDICTION_FILE: predictions,
        "PK/evaluation_all.tsv": b"ns\ttau\tf\n",
        "PK/evaluation_best_f_micro_w.tsv": b"ns\tf_micro_w\nBPO\t0.0981\n",
        "PK/per_protein_grid.parquet": b"PAR1 not really",
    }
    for relpath, body in files.items():
        (root / relpath).parent.mkdir(parents=True, exist_ok=True)
        (root / relpath).write_bytes(body)
    return files


class _CountingStore(LocalFsArtifactStore):
    """A local store that counts the puts it was asked for."""

    def __init__(self, root: Path) -> None:
        super().__init__(root=root)
        self.puts: list[str] = []

    def put(self, key: str, src: Path | bytes) -> str:
        self.puts.append(key)
        return super().put(key, src)


class TestWhatARunStores:
    def test_its_own_files_under_its_prefix_the_window_inputs_by_content_the_predictions_nowhere(
        self, tmp_path: Path
    ) -> None:
        files = _staged(tmp_path / "run")
        store = _CountingStore(tmp_path / "store")
        result_id = uuid.uuid4()

        stored = store_evaluation_files(store, result_id, tmp_path / "run")

        assert sorted(stored.owned) == sorted(
            eval_artifact_key(result_id, relpath)
            for relpath in files
            if "/" in relpath and not relpath.startswith("predictions/")
        )
        assert sorted(stored.shared_inputs) == [
            "gt_LK.tsv",
            "gt_NK.tsv",
            "gt_PK.tsv",
            "pk_known_terms.tsv",
            "terms_of_interest.txt",
        ]
        for relpath, entry in stored.shared_inputs.items():
            assert entry == {
                "key": shared_input_key(_sha(files[relpath])),
                "sha256": _sha(files[relpath]),
            }
            assert store.get(entry["key"]) == files[relpath]
        assert stored.rebuilt_on_demand == {PREDICTION_FILE: _sha(files[PREDICTION_FILE])}
        assert not [key for key in store.puts if "predictions" in key]
        assert stored.shared_inputs_written == 5

    def test_a_second_result_on_the_window_writes_none_of_its_inputs_again(
        self, tmp_path: Path
    ) -> None:
        store = _CountingStore(tmp_path / "store")
        _staged(tmp_path / "first")
        _staged(tmp_path / "second", predictions=b"P1\tGO:0000001\t0.9000\n")
        store_evaluation_files(store, uuid.uuid4(), tmp_path / "first")
        before = list(store.puts)

        second = store_evaluation_files(store, uuid.uuid4(), tmp_path / "second")

        written = store.puts[len(before) :]
        assert second.shared_inputs_written == 0
        assert not [key for key in written if key.startswith("eval_inputs/")]
        assert len(written) == len(second.owned) == 3

    def test_the_record_keeps_the_three_kinds_apart_and_deletion_reaches_only_the_first(
        self, tmp_path: Path
    ) -> None:
        _staged(tmp_path / "run")
        result_id = uuid.uuid4()
        stored = store_evaluation_files(
            LocalFsArtifactStore(tmp_path / "store"), result_id, tmp_path / "run"
        )

        record = artifacts_record(stored.owned, stored.shared_inputs, stored.rebuilt_on_demand)

        assert all(key.startswith(f"eval_artifacts/{result_id}/") for key in record["keys"])
        assert record["sha256"] == stored.owned
        assert record["shared_inputs"] == stored.shared_inputs
        assert record["rebuilt_on_demand"] == stored.rebuilt_on_demand


class TestTheTwoFilesNothingReadAreNotWritten:
    def test_the_truth_staged_is_the_four_files_the_evaluator_reads(self, tmp_path: Path) -> None:
        data = EvaluationData(
            nk={"P1": {"GO:0000001"}},
            lk={"P2": {"GO:0000002"}},
            pk={"P3": {"GO:0000003"}},
            known={"P3": {"GO:0000004"}, "P9": {"GO:0000009"}},
            pk_known={"P3": {"GO:0000004"}},
        )

        paths = write_ground_truth_files(tmp_path, data)

        assert sorted(p.name for p in tmp_path.iterdir()) == [
            "gt_LK.tsv",
            "gt_NK.tsv",
            "gt_PK.tsv",
            "pk_known_terms.tsv",
        ]
        assert set(paths) == {"nk", "lk", "pk", "pk_known"}
        assert (tmp_path / "pk_known_terms.tsv").read_text() == "P3\tGO:0000004\n"

    def test_a_setting_writes_the_grid_and_no_single_threshold_table(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from protea.core.operating_point.grid import SettingEvaluation
        from protea.core.operations import _evaluate_prediction_set_driver as driver
        from tests.test_per_protein_grid_producer import _context, _nk_sink

        evaluation = SettingEvaluation("NK", None, None, {"BPO": {"tau": 0.25}}, _nk_sink())
        monkeypatch.setattr(driver, "evaluate_setting", lambda *_a, **_k: evaluation)
        seen: list[str] = []

        driver._run_evaluator_for_setting(
            setting="NK",
            pred_dir=str(tmp_path / "predictions"),
            ctx=_context(tmp_path),
            emit=lambda name, *_a: seen.append(name),
        )

        assert sorted(p.name for p in (tmp_path / "NK").iterdir()) == ["per_protein_grid.parquet"]
        assert not [
            name for name in seen if name.startswith("evaluate_prediction_set.per_protein_w")
        ]


class TestARecordNamesWhereEachFileIs:
    def test_a_result_from_before_lists_its_copies_and_the_shared_key_their_bytes_would_have(
        self,
    ) -> None:
        result_id = uuid.uuid4()
        truth = eval_artifact_key(result_id, "gt_PK.tsv")
        curve = eval_artifact_key(result_id, "PK/evaluation_all.tsv")
        results = {
            "artifacts": {"keys": [truth, curve], "sha256": {truth: "a" * 64, curve: "b" * 64}}
        }

        files = {f.relpath: f for f in recorded_files(result_id, results)}

        assert files["gt_PK.tsv"] == RecordedFile(
            "gt_PK.tsv", "a" * 64, (truth, shared_input_key("a" * 64))
        )
        # A file only the run produces has no shared copy to fall back on.
        assert files["PK/evaluation_all.tsv"] == RecordedFile(
            "PK/evaluation_all.tsv", "b" * 64, (curve,)
        )

    def test_a_result_older_than_the_digests_still_checks_its_terms_of_interest(self) -> None:
        result_id = uuid.uuid4()
        toi = eval_artifact_key(result_id, "terms_of_interest.txt")
        results = {
            "artifacts": {"keys": [toi]},
            "terms_of_interest": {"rule": "pivot_terms", "terms": 2, "sha256": "c" * 64},
        }

        (found,) = recorded_files(result_id, results)

        assert found.sha256 == "c" * 64

    def test_a_result_written_since_names_its_shared_inputs_and_its_rebuilt_file(self) -> None:
        result_id = uuid.uuid4()
        record = artifacts_record(
            {eval_artifact_key(result_id, "NK/evaluation_all.tsv"): "d" * 64},
            {"gt_NK.tsv": {"key": shared_input_key("e" * 64), "sha256": "e" * 64}},
            {PREDICTION_FILE: "f" * 64},
        )

        files = recorded_files(result_id, {"artifacts": record})

        assert files == [
            RecordedFile(
                "NK/evaluation_all.tsv",
                "d" * 64,
                (eval_artifact_key(result_id, "NK/evaluation_all.tsv"),),
            ),
            RecordedFile("gt_NK.tsv", "e" * 64, (shared_input_key("e" * 64),)),
            RecordedFile(PREDICTION_FILE, "f" * 64, ()),
        ]


class _Sources:
    """A stand-in for the rebuild: writes the bytes it was given, and counts the calls."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        self.calls: list[str] = []
        self.result = SimpleNamespace(id=uuid.uuid4())

    def label(self, relpath: str) -> str:
        return f"{relpath} of evaluation result {self.result.id}"

    def write(self, relpath: str, dest: Path) -> None:
        self.calls.append(relpath)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.body)


def _materialise(store: Any, recorded: RecordedFile, dest: Path, sources: Any) -> str:
    return materialise_recorded_file(store, recorded, dest, sources)


class TestARecordedFileIsReadOrRebuilt:
    def test_a_stored_file_is_read_and_checked(self, tmp_path: Path) -> None:
        store = LocalFsArtifactStore(tmp_path / "store")
        store.put("eval_inputs/x", b"truth\n")
        sources = _Sources(b"never written")

        how = _materialise(
            store,
            RecordedFile("gt_NK.tsv", _sha(b"truth\n"), ("eval_inputs/x",)),
            tmp_path / "out",
            sources,
        )

        assert how == "eval_inputs/x"
        assert (tmp_path / "out").read_bytes() == b"truth\n"
        assert sources.calls == []

    def test_a_stored_file_that_is_not_the_recorded_one_is_refused(self, tmp_path: Path) -> None:
        store = LocalFsArtifactStore(tmp_path / "store")
        store.put("k", b"replaced\n")

        with pytest.raises(EvaluationFileUnavailable, match="does not match"):
            _materialise(
                store,
                RecordedFile("gt_NK.tsv", _sha(b"truth\n"), ("k",)),
                tmp_path / "out",
                _Sources(b""),
            )

    def test_a_missing_file_is_rebuilt_and_accepted_when_it_hashes_to_the_record(
        self, tmp_path: Path
    ) -> None:
        sources = _Sources(b"P1\tGO:0000001\t0.5000\n")
        recorded = RecordedFile(PREDICTION_FILE, _sha(sources.body), ())

        how = _materialise(
            LocalFsArtifactStore(tmp_path / "store"), recorded, tmp_path / "out", sources
        )

        assert how == REBUILT
        assert (tmp_path / "out").read_bytes() == sources.body
        assert sources.calls == [PREDICTION_FILE]

    def test_a_copy_deleted_as_redundant_is_read_from_the_shared_input_before_any_rebuild(
        self, tmp_path: Path
    ) -> None:
        result_id = uuid.uuid4()
        copy = eval_artifact_key(result_id, "gt_PK.tsv")
        store = LocalFsArtifactStore(tmp_path / "store")
        store.put(shared_input_key(_sha(b"truth\n")), b"truth\n")
        (recorded,) = recorded_files(
            result_id, {"artifacts": {"keys": [copy], "sha256": {copy: _sha(b"truth\n")}}}
        )
        sources = _Sources(b"never written")

        how = _materialise(store, recorded, tmp_path / "out", sources)

        assert how == shared_input_key(_sha(b"truth\n"))
        assert sources.calls == []

    def test_a_rebuilt_file_that_differs_is_refused_naming_both_digests_and_left_nowhere(
        self, tmp_path: Path
    ) -> None:
        sources = _Sources(b"P1\tGO:0000001\t0.9000\n")
        recorded = RecordedFile(PREDICTION_FILE, _sha(b"P1\tGO:0000001\t0.5000\n"), ())

        with pytest.raises(RebuiltFileDiffers) as refused:
            _materialise(
                LocalFsArtifactStore(tmp_path / "store"), recorded, tmp_path / "out", sources
            )

        assert _sha(sources.body) in str(refused.value)
        assert recorded.sha256 in str(refused.value)
        assert not (tmp_path / "out").exists()

    @pytest.mark.parametrize(
        ("recorded", "says"),
        [
            (RecordedFile(PREDICTION_FILE, None, ()), "recorded no sha256"),
            (
                RecordedFile("PK/evaluation_all.tsv", "a" * 64, ("gone",)),
                "only the run that wrote it",
            ),
        ],
    )
    def test_what_cannot_be_checked_or_has_no_writer_is_refused(
        self, tmp_path: Path, recorded: RecordedFile, says: str
    ) -> None:
        sources = _Sources(b"anything")

        with pytest.raises(EvaluationFileUnavailable, match=says):
            _materialise(
                LocalFsArtifactStore(tmp_path / "store"), recorded, tmp_path / "out", sources
            )

        assert sources.calls == []

    def test_a_result_from_before_the_digests_is_copied_as_stored(self, tmp_path: Path) -> None:
        store = LocalFsArtifactStore(tmp_path / "store")
        store.put("k", b"as it was\n")

        _materialise(
            store,
            RecordedFile("NK/evaluation_all.tsv", None, ("k",)),
            tmp_path / "out",
            _Sources(b""),
        )

        assert (tmp_path / "out").read_bytes() == b"as it was\n"


class TestTheReadingARebuildUses:
    def _sources(self, results: dict[str, Any], payload: dict[str, Any] | None) -> RebuildSources:
        job = None if payload is None else SimpleNamespace(payload=payload)
        session = SimpleNamespace(get=lambda _model, _id: job)
        result = SimpleNamespace(results=results, job_id=None if payload is None else uuid.uuid4())
        return RebuildSources(session, result)  # type: ignore[arg-type]

    def test_the_one_the_result_recorded(self) -> None:
        reading = {"reading": {"score_reading": "percentile_rank", "th_step": 0.02}}
        assert self._sources(reading, {"score_reading": "raw"}).reading() == (
            "percentile_rank",
            0.02,
        )

    def test_else_the_one_its_job_asked_for(self) -> None:
        assert self._sources({}, {"score_reading": "percentile_rank"}).reading() == (
            "percentile_rank",
            0.01,
        )

    def test_else_raw_as_every_run_read_before_the_reading_was_recorded(self) -> None:
        assert self._sources({}, None).reading() == ("raw", 0.01)


class TestTheTruthIsReadOneBucketAtATime:
    """The bucket and target readers give what the whole read gives, holding less."""

    def _blob(self, tmp_path: Path) -> tuple[bytes, EvaluationData]:
        from protea.core.evaluation import serialize_evaluation_data_to_parquet

        data = EvaluationData(
            nk={"P1": {"GO:0000001", "GO:0000002"}},
            lk={"P2": {"GO:0000002"}},
            pk={"P3": {"GO:0000003"}, "P1": {"GO:0000009"}},
            known={"P3": {"GO:0000004"}, "P9": {"GO:0000009"}},
            pk_known={"P3": {"GO:0000004"}},
            removed={"P8": {"GO:0000008"}},
        )
        path = serialize_evaluation_data_to_parquet(data, tmp_path / "truth.parquet")
        return path.read_bytes(), data

    def test_each_bucket_is_the_one_the_whole_read_gives(self, tmp_path: Path) -> None:
        from protea.core.evaluation import deserialize_evaluation_data_from_bytes
        from protea.core.operations._evaluation_input_rebuild import truth_bucket

        blob, _ = self._blob(tmp_path)
        whole = deserialize_evaluation_data_from_bytes(blob)

        for bucket in ("nk", "lk", "pk", "known", "pk_known", "removed"):
            assert truth_bucket(blob, bucket) == getattr(whole, bucket), bucket

    def test_the_targets_are_the_proteins_of_the_three_scored_categories(
        self, tmp_path: Path
    ) -> None:
        from protea.core.operations._evaluation_input_rebuild import truth_targets

        blob, data = self._blob(tmp_path)

        assert truth_targets(blob) == sorted(set(data.nk) | set(data.lk) | set(data.pk))
