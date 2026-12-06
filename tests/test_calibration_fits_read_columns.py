"""A calibration fit holds its rows as columns and works one window and one batch at a time.

Stage S6's first regime calibration read 9,283,424 rows on three fitting windows and
was killed at the training worker's memory limit: every row was a Python object
(a tuple, its strings, its stratum key), about 900 bytes a row. The fits now read a
source window by window and batch by batch of whole proteins, keep integer codes and
float64 scores, and restore, evaluate and write the out-of-fold artifact one window at
a time. None of that may change a number: these tests pin the pieces against the
whole-table paths they replace. The fits themselves are compared end to end in
``tests/test_calibration_operations.py`` (a fit read in batches of a few rows is the
fit read whole).
"""

from __future__ import annotations

import dataclasses
import io
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.calibration import artifacts
from protea.core.calibration.artifacts import (
    OUT_OF_FOLD_SCHEMA,
    artifact_bytes,
    ordered_artifact_bytes,
    rows_of,
)
from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.calibration.nested import nested_cross_validated
from protea.core.calibration.regime import SourceFrame, fit_source
from protea.core.operating_point import grid
from protea.core.operating_point.grid import (
    cell_panels,
    write_prediction_batches,
    write_prediction_file,
)
from protea.core.operations._calibration_attribute_columns import (
    AttributeWords,
    WindowAttributes,
)
from protea.core.operations._calibration_fit import protein_spans
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_records import OutOfFoldRows
from protea.core.operations._calibration_rows import Vocabulary
from protea.core.window_placement import WindowNotPlacedError


def _artifact_tables(seed: int, sources: int = 2, windows: int = 3) -> list[pa.Table]:
    """Out-of-fold rows of a few sources and windows, each table one (source, window), unsorted."""
    rng = np.random.default_rng(seed)
    tables = []
    for s in range(sources):
        for w in range(windows):
            n = int(rng.integers(5, 40))
            accessions = [f"P{int(a):05d}" for a in rng.integers(0, 30, n)]
            terms = [f"GO:{int(t):07d}" for t in rng.integers(0, 50, n)]
            keep = sorted(
                {(a, t): i for i, (a, t) in enumerate(zip(accessions, terms, strict=True))}.values()
            )
            tables.append(
                pa.table(
                    {
                        "window": [f"w-{w}"] * len(keep),
                        "accession": [accessions[i] for i in keep],
                        "aspect": ["BPO"] * len(keep),
                        "term": [terms[i] for i in keep],
                        "score": rng.random(len(keep)),
                        "fold": pa.array(rng.integers(0, 5, len(keep)), pa.int16()),
                        "source": [f"source-{s}"] * len(keep),
                    },
                    schema=OUT_OF_FOLD_SCHEMA,
                )
            )
    return tables


def _in_artifact_order(tables: list[pa.Table]) -> list[pa.Table]:
    order = [("source", "ascending"), ("window", "ascending")]
    order += [("accession", "ascending"), ("term", "ascending")]
    whole = pa.concat_tables(tables).sort_by(order)
    # cut at arbitrary places: the writer may receive the rows in any slicing
    cuts = [0, 3, 4, 17, 60, whole.num_rows]
    return [whole.slice(a, b - a) for a, b in zip(cuts, cuts[1:], strict=False) if b > a]


class TestTheArtifactIsWrittenInOrderWithoutJoiningIt:
    def test_its_bytes_are_those_of_the_joined_and_sorted_artifact(self) -> None:
        tables = _artifact_tables(seed=1)
        assert ordered_artifact_bytes(_in_artifact_order(tables)) == artifact_bytes(tables)

    def test_several_row_groups_are_cut_as_one_table_is(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(artifacts, "ROW_GROUP_ROWS", 7)
        tables = _artifact_tables(seed=2)
        ordered = _in_artifact_order(tables)
        whole = pa.concat_tables(ordered).combine_chunks()
        reference = io.BytesIO()
        pq.write_table(whole, reference, compression="zstd", row_group_size=7)
        written = ordered_artifact_bytes(iter(ordered))
        assert written == reference.getvalue()
        assert pq.ParquetFile(io.BytesIO(written)).metadata.num_row_groups == -(
            -whole.num_rows // 7
        )

    def test_the_default_row_group_is_the_one_a_single_table_gets(self) -> None:
        # pyarrow's write_table default, which artifact_bytes relies on
        assert artifacts.ROW_GROUP_ROWS == 1024 * 1024

    def test_no_row_is_the_empty_artifact(self) -> None:
        assert ordered_artifact_bytes([]) == artifact_bytes([])


class TestALowerLevelIsReadOneSourceAndWindowAtATime:
    def test_a_source_on_a_window_is_the_filtered_artifact(self) -> None:
        tables = _artifact_tables(seed=3)
        blob = artifact_bytes(tables)
        held = OutOfFoldRows(blob)
        whole = artifacts.read_artifact(blob)
        assert held.sources() == ["source-0", "source-1"]
        for source in held.sources():
            mine = rows_of(whole, source)
            for window in ("w-0", "w-1", "w-2"):
                expected = mine.filter(pa.compute.equal(mine["window"], window))
                assert held.rows(source, window).equals(expected)

    def test_a_source_it_does_not_hold_is_refused_as_before(self) -> None:
        blob = artifact_bytes(_artifact_tables(seed=4))
        with pytest.raises(ValueError) as before:
            rows_of(artifacts.read_artifact(blob), "absent")
        with pytest.raises(ValueError) as now:
            OutOfFoldRows(blob).refuse_unless_held("absent")
        assert str(now.value) == str(before.value)

    def test_its_sources_are_read_one_row_group_at_a_time(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tables = _artifact_tables(seed=6, sources=5, windows=2)
        reference = io.BytesIO()
        whole = pa.concat_tables(_in_artifact_order(tables)).combine_chunks()
        pq.write_table(whole, reference, compression="zstd", row_group_size=97)
        blob = reference.getvalue()
        groups = pq.ParquetFile(io.BytesIO(blob)).metadata.num_row_groups
        held = sorted(set(whole["source"].to_pylist()))
        # a row group holding three sources: one of them is in no row group's statistics
        assert any(
            len(set(whole["source"][g * 97 : (g + 1) * 97].to_pylist())) >= 3 for g in range(groups)
        )
        read: list[int] = []
        read_row_group = pq.ParquetFile.read_row_group

        def one_group(self: pq.ParquetFile, group: int, columns: list[str]) -> pa.Table:
            assert columns == ["source"]
            read.append(group)
            return read_row_group(self, group, columns=columns)

        def no_whole_read(*args: object, **kwargs: object) -> pa.Table:
            raise AssertionError("the whole artifact was read")

        monkeypatch.setattr(pq.ParquetFile, "read_row_group", one_group)
        monkeypatch.setattr(pq, "read_table", no_whole_read)
        assert OutOfFoldRows(blob).sources() == held
        assert read == list(range(groups))
        OutOfFoldRows(blob).refuse_unless_held(held[2])
        with pytest.raises(ValueError, match="holds no source 'absent'"):
            OutOfFoldRows(blob).refuse_unless_held("absent")

    def test_an_empty_artifact_holds_no_source(self) -> None:
        assert OutOfFoldRows(artifact_bytes([])).sources() == []


class TestAWindowWithoutRowsRefusesAsOneReadOfItDoes:
    """What one read of a window refuses whatever rows it holds is refused with no row too.

    The reads the fit made before reading in batches read the window once, rows or not:
    a homology vote's evidence artifact, a source's placements. A window none of whose
    batches holds a row (or that has no batch) must refuse the same.
    """

    _EMPTY = (np.zeros(0, np.int32), np.zeros(0, np.int32), np.zeros(0, np.float64))

    @staticmethod
    def _attributes(kind: str, row: dict | None, strata: list[str], reader: object) -> object:
        return WindowAttributes(
            reader,  # type: ignore[arg-type]
            (kind, row, strata),
            (Vocabulary(), Vocabulary()),
            AttributeWords(),
        )

    @pytest.mark.parametrize("batches", [0, 1, 2])
    @pytest.mark.parametrize("strata", [["route"], ["identity_band"]])
    def test_a_homology_vote_without_its_evidence_artifact_is_refused(
        self, batches: int, strata: list[str]
    ) -> None:
        reader = SimpleNamespace(side=SimpleNamespace(window=SimpleNamespace(id="w-0")))
        attributes = self._attributes("homology_vote", {"id": "set-1", "meta": {}}, strata, reader)
        with pytest.raises(CalibrationRefused, match="records no evidence artifact"):
            for _ in range(batches):
                attributes.columns(self._EMPTY)  # type: ignore[attr-defined]
            attributes.finish()  # type: ignore[attr-defined]

    @pytest.mark.parametrize("batches", [0, 1])
    @pytest.mark.parametrize("kind", ["own_annotations", "term_frequency"])
    def test_a_window_never_placed_is_refused_for_a_source_without_donors(
        self, batches: int, kind: str
    ) -> None:
        def placement() -> dict:
            raise WindowNotPlacedError("window w-0 has not been placed")

        reader = SimpleNamespace(placement=placement)
        attributes = self._attributes(kind, None, ["route"], reader)
        with pytest.raises(WindowNotPlacedError):
            for _ in range(batches):
                attributes.columns(self._EMPTY)  # type: ignore[attr-defined]
            attributes.finish()  # type: ignore[attr-defined]

    def test_a_source_declaring_neither_key_reads_nothing(self) -> None:
        attributes = self._attributes(
            "homology_vote", {"id": "set-1", "meta": {}}, ["cell"], SimpleNamespace()
        )
        routes, bands = attributes.columns(self._EMPTY)  # type: ignore[attr-defined]
        attributes.finish()  # type: ignore[attr-defined]
        assert routes.size == bands.size == 0


class TestStringsAreCodedOnce:
    def test_codes_follow_first_appearance_and_name_their_strings(self) -> None:
        vocabulary = Vocabulary()
        first = vocabulary.codes(pa.array(["b", "a", "b", None, "c"]))
        assert first.tolist() == [0, 1, 0, -1, 2]
        again = vocabulary.codes(pa.chunked_array([["c", "d"], ["a"]]))
        assert again.tolist() == [2, 3, 1]
        assert vocabulary.values == ["b", "a", "c", "d"]
        assert vocabulary.strings(np.array([3, 0, 0])).to_pylist() == ["d", "b", "b"]
        assert first.dtype == np.int32

    def test_spans_hold_whole_proteins(self) -> None:
        proteins = np.repeat(np.arange(9), [1, 4, 2, 7, 1, 1, 3, 5, 2])
        for size in (1, 3, 5, 100):
            spans = list(protein_spans(proteins, size))
            assert spans[0][0] == 0 and spans[-1][1] == proteins.size
            assert all(a < b for a, b in spans)
            assert all(b == c for (_, b), (c, _) in zip(spans, spans[1:], strict=False))
            starts = {a for a, _ in spans}
            assert all(a == 0 or proteins[a] != proteins[a - 1] for a in starts)
        assert list(protein_spans(np.zeros(0, np.int32), 4)) == []


def _frame(n: int, seed: int, compact: bool) -> SourceFrame:
    """Three strata with their own score curves; the same rows as compact or wide arrays."""
    rng = np.random.default_rng(seed)
    keys = tuple(StratumKey(c, "BPO", "ours", "*", "*", "*") for c in ("NK", "LK", "PK"))
    index = rng.integers(0, 3, n)
    scores = np.round(rng.random(n), 3)
    labels = rng.random(n) < scores * (0.5 + 0.2 * index)
    proteins = rng.integers(0, n // 4, n)
    folds = proteins % 5
    fitting = rng.random(n) < 0.8
    if compact:
        return SourceFrame(
            "ours",
            keys,
            index.astype(np.uint8),
            scores,
            folds.astype(np.uint8),
            fitting,
            labels,
            proteins.astype(np.int32),
        )
    return SourceFrame(
        "ours",
        keys,
        index.astype(np.int64),
        scores,
        folds.astype(np.int64),
        fitting,
        labels.astype(np.float64),
        np.array([f"P{p}" for p in proteins], dtype=object),
    )


class TestACompactFrameFitsTheSameMaps:
    def test_maps_records_and_out_of_fold_scores_are_equal(self) -> None:
        wide = fit_source(_frame(3000, seed=5, compact=False), 5)
        compact = fit_source(_frame(3000, seed=5, compact=True), 5)
        assert compact.full.document() == wide.full.document()
        assert compact.record == wide.record
        assert np.array_equal(compact.out_of_fold, wide.out_of_fold)
        assert compact.source_mapped == wide.source_mapped

    def test_a_window_scored_alone_is_its_rows_of_every_row_scored(self) -> None:
        fitted = fit_source(_frame(3000, seed=6, compact=True), 5)
        cuts = [0, 1, 700, 701, 2100, 3000]
        parts = [fitted.scores_of(a, b) for a, b in zip(cuts, cuts[1:], strict=False)]
        assert np.array_equal(np.concatenate([p[0] for p in parts]), fitted.out_of_fold)
        assert sum(p[1] for p in parts) == fitted.source_mapped

    def test_folds_of_any_integer_type_nest_alike(self) -> None:
        folds = np.arange(50) % 5
        fits = [
            nested_cross_validated(
                f, lambda training: training, lambda rows, plan: rows.sum(), count=5
            )
            for f in (folds.astype(np.int64), folds.astype(np.int8))
        ]
        assert [f.model for f in fits[0].fold_fits] == [f.model for f in fits[1].fold_fits]


class TestPredictionsAreWrittenBatchByBatch:
    def test_batches_write_the_file_one_table_writes(self, tmp_path: Path) -> None:
        table = pa.table(
            {
                "protein_accession": ["P1", "P1", "P2", "P3", "P3", "P3"],
                "go_id": ["GO:1", "GO:2", "GO:1", "GO:1", "GO:2", "GO:3"],
                "score": ["0.5000", "0.2500", "1.0000", "0.1250", "0.0010", "0.9990"],
            }
        )
        whole = tmp_path / "whole.tsv"
        batched = tmp_path / "batched.tsv"
        assert write_prediction_file(table, whole) == 6
        batches = [table.slice(0, 2), table.slice(2, 0), table.slice(2, 1), table.slice(3)]
        assert write_prediction_batches(batches, batched) == 6
        assert batched.read_bytes() == whole.read_bytes()

    def test_no_row_writes_an_empty_file(self, tmp_path: Path) -> None:
        path = tmp_path / "empty.tsv"
        assert write_prediction_batches([], path) == 0
        assert path.read_bytes() == b""

    def test_a_grid_of_batches_is_the_grid_of_their_table(self, tmp_path: Path) -> None:
        pytest.importorskip("cafaeval")
        from protea.core.operating_point.hierarchy import ancestry_from_obo
        from protea.core.operations._calibration_records import window_panels
        from tests.helpers.operating_point import raw_scores, write_frame

        inputs = write_frame(tmp_path / "frame")
        ancestry = ancestry_from_obo(inputs.obo_path)
        scores = raw_scores().sort_by([("protein_accession", "ascending")])
        whole = grid.evaluate_to_grid(scores, inputs, tmp_path / "whole", ancestry=ancestry)
        proteins = scores["protein_accession"].to_pylist()
        cuts = [0] + [i for i in range(1, len(proteins)) if proteins[i] != proteins[i - 1]]
        cuts.append(len(proteins))
        batches = [scores.slice(a, b - a) for a, b in zip(cuts, cuts[1:], strict=False)]
        batched = grid.evaluate_batches_to_grid(
            batches, inputs, tmp_path / "batched", ancestry=ancestry
        )
        whole_file = tmp_path / "whole" / "predictions" / "predictions.tsv"
        batched_file = tmp_path / "batched" / "predictions" / "predictions.tsv"
        assert batched_file.read_bytes() == whole_file.read_bytes()
        assert _panels(cell_panels(batched)) == _panels(cell_panels(whole))
        fit = SimpleNamespace(
            window=SimpleNamespace(id="w"), inputs=inputs, side=SimpleNamespace(ancestry=ancestry)
        )
        panels = window_panels(fit, batches, tmp_path / "panels")  # type: ignore[arg-type]
        assert _panels(panels) == _panels(cell_panels(whole))
        assert not (tmp_path / "panels" / "w" / "predictions" / "predictions.tsv").exists()


def _panels(panels: dict) -> dict:
    """Panels with their arrays as lists, so two of them compare."""

    def plain(value: object) -> object:
        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            return plain({f.name: getattr(value, f.name) for f in dataclasses.fields(value)})
        if isinstance(value, np.ndarray):
            return value.tolist()
        if isinstance(value, dict):
            return {k: plain(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [plain(v) for v in value]
        return value

    return plain(panels)
