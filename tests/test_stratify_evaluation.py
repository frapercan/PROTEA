"""Turning a finished evaluation into cells.

Reads the per-protein grid `evaluate_prediction_set` writes, slices it at the
threshold the result published, places each protein on the strata axes, and
pools each cell micro. Written as a separate operation so it can stratify
evaluations that already exist without rerunning them.

THE FIXTURE GOES THROUGH THE PRODUCTION WRITER, which is the whole point of
this file's shape. These tests existed and passed while the operation read a
file nothing had written for months: they built `per_protein.parquet`
themselves, so the fixture agreed with the consumer and both disagreed with
the producer. A test that fabricates its own input cannot catch that, however
many assertions it carries. So `_grid` calls `write_grid_parquet` with a
`GridFrame.stamp`, and the filename, the footer and the column layout are the
producer's rather than this file's.
"""

from __future__ import annotations

import json
import uuid

import pandas as pd
import pytest

from protea.core.operations._evaluate_prediction_set_grid_artifact import (
    GRID_FILENAME,
    GridArtifact,
    GridFrame,
    write_grid_parquet,
)
from protea.core.operations._evaluate_prediction_set_strata import VARIANT_COLUMNS, project
from protea.core.operations.stratify_evaluation import (
    _ASPECT_FOR_NAMESPACE,
    StratifyEvaluationOperation,
    StratifyEvaluationPayload,
    _category_for,
    _strata_for_rows,
    best_table_for,
)
from protea.core.strata import (
    NEIGHBOURHOOD_AXES,
    WINDOW_AXES,
    Aspect,
    Category,
    Neighbourhood,
    Stratum,
    length_band_for,
)
from protea.core.window_placement import TargetPlacement

_NB = Neighbourhood(best_identity=45.0, donor_is_experimental=True, taxonomic_relation="close")

#: A target's placement in its window: 300 residues, 45 % to the closest measured protein,
#: whose alignment covers 95 % of it.
_AT = TargetPlacement(residues=300, identity=45.0, coverage=95.0)

#: The window a local artifacts_root is stratified on.
_WINDOW = str(uuid.uuid4())

#: What the operation crosses by default: the four window axes.
_ALL_AXES = ["category", "aspect", "length", "homology"]


#: The grid this file writes: three thresholds, so the middle one is neither
#: the first nor the last column and a slice at the wrong index shows up as a
#: wrong number rather than as an index error.
_TH_STEP = 0.25
_TAUS = (0.25, 0.5, 0.75)
_REPORTED_TAU = 0.5


def _row(
    acc: str,
    ns: str,
    tp: float = 1.0,
    pred: float = 2.0,
    n_gt: float = 2.0,
    variant: str = "unweighted",
) -> dict:
    """One grid row: the components over the whole sweep, plus scalar n_gt.

    The values at the thresholds either side of the reported one are
    deliberately WRONG -- the ground truth is the only thing that does not
    move with the threshold -- so a slice at the wrong column cannot produce
    the expected cell by coincidence.
    """
    tp_col, pred_col, gt_col = VARIANT_COLUMNS[variant]
    return {
        "protein_accession": acc,
        "namespace": ns,
        tp_col: [tp + 100.0, tp, 0.0],
        pred_col: [pred + 100.0, pred, 0.0],
        gt_col: n_gt,
    }


def _grid(root, rows: list[dict], *, setting: str = "NK", variant: str = "unweighted"):
    """Write one setting through the producer, with its best tables beside it.

    `write_grid_parquet` decides the filename, the footer and the column
    layout. `information_accretion_set_id` is the string "null" because that is
    what the stored grids on this deployment carry: every evaluation here ran
    without an accretion table, which is why the unweighted variant is the one
    these tests pool.

    Two best tables, as cafaeval writes them: the variant's micro F at the
    reported threshold, and the protein-centric F at another one. The second
    is a decoy that every slice in this file would read as a wrong number: the
    strata used to be cut there, at an operating point no published figure
    used.
    """
    frame = GridFrame(
        setting=setting,
        th_step=_TH_STEP,
        max_terms=None,
        normalization="cafa",
        prop="fill",
        no_orphans=True,
        ontology_snapshot_id="11111111-1111-1111-1111-111111111111",
        evaluation_set_id="22222222-2222-2222-2222-222222222222",
        information_accretion_frame="null",
        producer_git_sha="0" * 40,
    )
    artifact = GridArtifact(rows=rows, variants=(variant,), n_tau=len(_TAUS), dropped=[])
    write_grid_parquet(root / setting / GRID_FILENAME, artifact, frame.stamp((variant,)))
    namespaces = sorted({r["namespace"] for r in rows})
    for table, tau in ((best_table_for(variant), _REPORTED_TAU), (_PROTEIN_CENTRIC, _TAUS[0])):
        lines = ["filename\tns\ttau\tf"]
        lines += [f"predictions.tsv\t{ns}\t{tau}\t0.5" for ns in namespaces]
        (root / setting / table).write_text("\n".join(lines) + "\n")
    return root


#: cafaeval's best table for the protein-centric F, which peaks at its own
#: threshold. Written by ``_grid`` as a decoy, never read by the operation.
_PROTEIN_CENTRIC = "evaluation_best_f.tsv"


class TestTheSettingNamesTheCategory:
    @pytest.mark.parametrize(
        ("setting", "expected"),
        [("NK", Category.NO_KNOWLEDGE), ("LK", Category.LIMITED_KNOWLEDGE),
         ("PK", Category.PARTIAL_KNOWLEDGE), ("nk_something", Category.NO_KNOWLEDGE)],
    )
    def test_known_settings_resolve(self, setting: str, expected: Category) -> None:
        assert _category_for(setting) is expected

    def test_an_unknown_setting_is_none_rather_than_a_guess(self) -> None:
        """A setting whose category cannot be read is skipped and reported, not
        filed under some default that would move a published number."""
        assert _category_for("scratch") is None


class TestNamespacesMapToAspects:
    def test_all_three_evaluator_namespaces_are_known(self) -> None:
        assert set(_ASPECT_FOR_NAMESPACE) == {
            "biological_process", "molecular_function", "cellular_component"
        }

    def test_they_map_to_distinct_aspects(self) -> None:
        assert len(set(_ASPECT_FOR_NAMESPACE.values())) == 3


class TestPlacingRows:
    def test_a_partial_knowledge_row_is_placed_on_the_gain_origin_of_its_aspect(self) -> None:
        rows = [_row("Q1", "molecular_function"), _row("Q1", "biological_process")]
        placed = _strata_for_rows(
            rows,
            category=Category.PARTIAL_KNOWLEDGE,
            placement={"Q1": _AT},
            neighbourhoods={},
            axes=["gain_origin"],
            graph_only={"Q1": frozenset("P")},
        )
        assert [str(placed[i].gain_origin) for i in (0, 1)] == ["new_annotation", "graph_only"]
        unread = _strata_for_rows(
            rows,
            category=Category.PARTIAL_KNOWLEDGE,
            placement={"Q1": _AT},
            neighbourhoods={},
            axes=["category"],
        )
        assert unread[0].gain_origin is None
        with pytest.raises(ValueError, match="not placed on the axes"):
            project(unread[0], ["gain_origin"])

    def test_a_complete_row_gets_a_stratum(self) -> None:
        placed = _strata_for_rows(
            [_row("Q1", "molecular_function")],
            category=Category.NO_KNOWLEDGE,
            placement={"Q1": _AT},
            neighbourhoods={"Q1": _NB},
            axes=_ALL_AXES,
        )
        assert placed[0].aspect is Aspect.MOLECULAR_FUNCTION
        assert placed[0].category is Category.NO_KNOWLEDGE
        assert str(placed[0].homology) == "30-60"

    @pytest.mark.parametrize(
        ("neighbourhoods", "namespace", "axes"),
        [
            ({}, "molecular_function", ["length", "donor_evidence"]),  # no donor, asked for
            ({"Q1": _NB}, "not_a_namespace", _ALL_AXES),  # unknown aspect
        ],
    )
    def test_rows_that_cannot_be_placed_are_skipped(
        self, neighbourhoods: dict, namespace: str, axes: list[str]
    ) -> None:
        """Skipped, never defaulted: every default here would move a number by
        an amount nobody chose."""
        assert (
            _strata_for_rows(
                [_row("Q1", namespace)],
                category=Category.NO_KNOWLEDGE,
                placement={"Q1": _AT},
                neighbourhoods=neighbourhoods,
                axes=axes,
            )
            == {}
        )

    def test_a_scored_protein_the_placement_does_not_hold_is_refused(self) -> None:
        """Every protein the evaluation scored is a target of its window."""
        with pytest.raises(ValueError, match="not a target of the window's placement"):
            _strata_for_rows(
                [_row("Q1", "molecular_function")],
                category=Category.NO_KNOWLEDGE,
                placement={},
                neighbourhoods={"Q1": _NB},
                axes=_ALL_AXES,
            )


class TestAxesDecideWhatAPlacementNeeds:
    """A donor neighbourhood is a cost, so only a run that reads one should pay it.

    The four window axes come from the window's truth and its placement and need
    no alignment of the arm's. Requiring an aligned donor whatever was being
    crossed discarded most of the campaign from tables that never asked about a
    retrieval, and reported the surviving minority as though it were the
    population.
    """

    def test_the_window_axes_place_a_query_with_no_donor_at_all(self) -> None:
        """Can act: the whole point of the change."""
        placed = _strata_for_rows(
            [_row("Q1", "molecular_function")],
            category=Category.NO_KNOWLEDGE,
            placement={"Q1": _AT},
            neighbourhoods={},
            axes=_ALL_AXES,
        )
        assert list(placed) == [0]
        assert placed[0].length is length_band_for(300)
        assert str(placed[0].homology) == "30-60"

    @pytest.mark.parametrize("axis", sorted(NEIGHBOURHOOD_AXES))
    def test_any_donor_axis_still_refuses_a_query_with_no_donor(self, axis: str) -> None:
        """Can refuse, once per retrieval axis: a table that reports donor
        evidence, taxonomy or propagation for a query whose donors were never
        aligned is reporting an empty neighbourhood as a measurement."""
        assert (
            _strata_for_rows(
                [_row("Q1", "molecular_function")],
                category=Category.NO_KNOWLEDGE,
                placement={"Q1": _AT},
                neighbourhoods={},
                axes=["length", axis],
            )
            == {}
        )

    def test_dropping_the_donor_does_not_move_the_window_bands(self) -> None:
        """The placement path is shared, so this pins that taking it without a
        neighbourhood answers the window axes identically. If it did not, the
        change would have bought coverage by moving numbers."""
        args = dict(category=Category.NO_KNOWLEDGE, placement={"Q1": _AT}, axes=_ALL_AXES)
        with_donor = _strata_for_rows(
            [_row("Q1", "molecular_function")], neighbourhoods={"Q1": _NB}, **args
        )
        without = _strata_for_rows([_row("Q1", "molecular_function")], neighbourhoods={}, **args)
        assert project(with_donor[0], args["axes"]) == project(without[0], args["axes"])


class TestTheSplitIsCheckedAgainstTheStratum:
    def test_every_stratum_field_is_on_exactly_one_side(self) -> None:
        """A seventh axis added to Stratum without deciding which side it falls
        on would silently join the sequence axes and be reported for queries
        that cannot support it. This makes that a failing test instead."""
        assert NEIGHBOURHOOD_AXES | WINDOW_AXES == set(Stratum._fields)
        assert not (NEIGHBOURHOOD_AXES & WINDOW_AXES)


class _FakeResult:
    def __init__(self, rows): self._rows = rows
    def mappings(self): return self._rows
    def __iter__(self): return iter(self._rows)


class _FakeSession:
    """Answers the operation's reads by what they ask, not by their order.

    The window's placement is always read; the neighbourhoods only when a
    retrieval axis is asked for, and the graph-only aspects the window keeps only
    when the gain origin is: a session given none refuses that read.
    """

    def __init__(self, neighbourhood_rows, placement_rows, graph_only_rows=None):
        self._neighbourhoods = neighbourhood_rows
        self._placement = placement_rows
        self._graph_only = graph_only_rows

    def execute(self, statement, *_a, **_k):
        sql = str(statement)
        if "graph_only_aspects" in sql and self._graph_only is not None:
            return _FakeResult(self._graph_only)
        if "graph_only_aspects" in sql:
            raise AssertionError("a run that does not cross the gain origin read it")
        if "window_placement" in sql:
            return _FakeResult(self._placement)
        if "go_prediction" in sql:
            return _FakeResult(self._neighbourhoods)
        raise AssertionError(f"unexpected query: {sql[:80]}")


class TestTheOperationEndToEnd:
    def _artifacts(self, tmp_path, rows):
        return _grid(tmp_path, rows)

    @staticmethod
    def _payload(root, **extra):
        base = {
            "prediction_set_id": str(uuid.uuid4()),
            "evaluation_set_id": _WINDOW,
            "artifacts_root": str(root),
            "variant": "unweighted",
        }
        return {**base, **extra}

    def _session(self):
        return _FakeSession(
            [{"acc": "Q1", "best_identity": 45.0, "evidence_code": "IDA",
              "taxonomic_relation": "close", "nearest_any": 0.1,
              "nearest_experimental": 0.1},
             {"acc": "Q2", "best_identity": 20.0, "evidence_code": "IEA",
              "taxonomic_relation": "close", "nearest_any": 0.3,
              "nearest_experimental": None}],
            [("Q1", 300, 45.0, "hit", 0.95), ("Q2", 300, 20.0, "hit", 0.42)],
        )

    def test_it_writes_one_row_per_cell(self, tmp_path) -> None:
        root = self._artifacts(
            tmp_path, [_row("Q1", "molecular_function"), _row("Q2", "molecular_function")]
        )
        out = StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["homology"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert out.result["settings"]["NK"]["rows_placed"] == 2
        # two proteins in different homology bands -> two cells
        assert len(frame) == 2
        assert set(frame.homology) == {"30-60", "<=30"}

    def test_axes_are_written_as_their_canonical_values(self, tmp_path) -> None:
        """Category and Aspect are plain Enums, so str() would write
        'Aspect.MOLECULAR_FUNCTION' and the column would stop matching the
        vocabulary every other table uses."""
        root = self._artifacts(tmp_path, [_row("Q1", "molecular_function")])
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["category", "aspect"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame.category.tolist() == ["NK"]
        assert frame.aspect.tolist() == ["F"]

    def test_thin_cells_are_written_and_flagged_not_dropped(self, tmp_path) -> None:
        """A table that prints only what survived looks identical to a table
        that covered everything."""
        root = self._artifacts(tmp_path, [_row("Q1", "molecular_function")])
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["homology"], min_population=99),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert len(frame) == 1
        assert frame.reportable.tolist() == [False]

    def test_each_cell_carries_the_masses_its_ratios_are_divided_from(self, tmp_path) -> None:
        """Ratios do not add; masses do. A cell's tp, pred and n_gt are the sums
        over its proteins at the reported threshold, so any coarser pool of this
        table is exact by addition."""
        root = self._artifacts(
            tmp_path,
            [
                _row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=4.0),
                _row("Q2", "molecular_function", tp=3.0, pred=5.0, n_gt=6.0),
            ],
        )
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["aspect"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame[["tp", "pred", "n_gt"]].values.tolist() == [[4.0, 7.0, 10.0]]
        assert frame.precision.tolist() == [pytest.approx(4.0 / 7.0)]

    def test_the_profiles_pool_every_placed_protein_by_band(self, tmp_path) -> None:
        """Per aspect: all of it, then one pool per homology band and per length
        band, each [proteins, tp, pred, n_gt, f_micro], with no floor: the
        protein count travels beside the number."""
        root = self._artifacts(
            tmp_path,
            [
                _row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=4.0),
                _row("Q2", "molecular_function", tp=3.0, pred=5.0, n_gt=6.0),
            ],
        )
        out = StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["aspect", "length", "homology"], min_population=99),
            emit=lambda *a, **k: None,
        )
        f = out.result["settings"]["NK"]["profiles"]["F"]
        assert f["placed"][:4] == [2, 4.0, 7.0, 10.0]
        assert set(f["homology"]) == {"30-60", "<=30"}
        assert f["homology"]["30-60"][:4] == [1, 1.0, 2.0, 4.0]
        assert f["length"]["<=512"][:4] == [2, 4.0, 7.0, 10.0]
        assert f["coverage"] == {">80": f["homology"]["30-60"], "<=50": f["homology"]["<=30"]}
        assert f["homology"]["<=30"][4] == pytest.approx(2 * (3 / 5) * (3 / 6) / (3 / 5 + 3 / 6))

    def test_every_placement_axis_is_profiled_whatever_the_run_crossed(self, tmp_path) -> None:
        """A profile is a one-axis pool of the rows, so it needs no crossing: a run that
        keeps its cells to the aspect still gives the panel the homology, length and
        coverage profiles, and its cells carry no coverage column it did not ask for."""
        root = self._artifacts(
            tmp_path,
            [
                _row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=4.0),
                _row("Q2", "molecular_function", tp=3.0, pred=5.0, n_gt=6.0),
            ],
        )
        out = StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["aspect"], min_population=1),
            emit=lambda *a, **k: None,
        )
        f = out.result["settings"]["NK"]["profiles"]["F"]
        assert set(f) == {"placed", "homology", "length", "coverage"}
        assert f["coverage"][">80"][:4] == [1, 1.0, 2.0, 4.0]
        assert f["coverage"]["<=50"][:4] == [1, 3.0, 5.0, 6.0]
        assert "coverage" not in pd.read_parquet(root / "NK" / "strata.parquet").columns

    def test_the_profiles_keep_the_proteins_a_retrieval_axis_drops(self, tmp_path) -> None:
        """Q2 has no aligned donor, so a run crossing donor evidence leaves it out of the
        cells; the profiles pool the window's population and keep it, as every arm's do."""
        root = self._artifacts(
            tmp_path,
            [
                _row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=4.0),
                _row("Q2", "molecular_function", tp=3.0, pred=5.0, n_gt=6.0),
            ],
        )
        only_q1 = _FakeSession(
            [{"acc": "Q1", "best_identity": 45.0, "evidence_code": "IDA",
              "taxonomic_relation": "close", "nearest_any": 0.1,
              "nearest_experimental": 0.1}],
            [("Q1", 300, 45.0, "hit", 0.95), ("Q2", 300, 20.0, "hit", 0.42)],
        )  # fmt: skip
        out = StratifyEvaluationOperation().execute(
            only_q1,
            self._payload(root, axes=["aspect", "donor_evidence"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame[["tp", "pred", "n_gt"]].values.tolist() == [[1.0, 2.0, 4.0]]
        f = out.result["settings"]["NK"]["profiles"]["F"]
        assert f["placed"][:4] == [2, 4.0, 7.0, 10.0]
        assert f["coverage"]["<=50"][:4] == [1, 3.0, 5.0, 6.0]

    def test_a_run_that_crosses_coverage_writes_its_bands(self, tmp_path) -> None:
        root = self._artifacts(
            tmp_path, [_row("Q1", "molecular_function"), _row("Q2", "molecular_function")]
        )
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["aspect", "homology", "coverage"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert sorted(zip(frame.homology, frame.coverage, strict=True)) == [
            ("30-60", ">80"),
            ("<=30", "<=50"),
        ]

    def test_a_run_that_crosses_the_gain_origin_splits_partial_knowledge(self, tmp_path) -> None:
        """Q1 gained in F only what the ontology made, Q2 a new annotation: two PK cells.

        The same proteins under no knowledge sit in a band of their own, and the
        profiles pool the axis beside the placement's.
        """
        rows = [
            _row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=4.0),
            _row("Q2", "molecular_function", tp=3.0, pred=5.0, n_gt=6.0),
        ]
        root = _grid(tmp_path, rows, setting="PK")
        _grid(tmp_path, rows, setting="NK")
        session = _FakeSession(
            [],
            [("Q1", 300, 45.0, "hit", 0.95), ("Q2", 300, 20.0, "hit", 0.42)],
            graph_only_rows=[("Q1", "F"), ("Q2", "P")],
        )
        out = StratifyEvaluationOperation().execute(
            session,
            self._payload(root, axes=["category", "aspect", "gain_origin"], min_population=1),
            emit=lambda *a, **k: None,
        )
        pk = pd.read_parquet(root / "PK" / "strata.parquet")
        assert sorted(zip(pk.gain_origin, pk.n_proteins, pk.tp, strict=True)) == [
            ("graph_only", 1, 1.0),
            ("new_annotation", 1, 3.0),
        ]
        nk = pd.read_parquet(root / "NK" / "strata.parquet")
        assert nk[["gain_origin", "n_proteins"]].values.tolist() == [["not_partial_knowledge", 2]]
        f = out.result["settings"]["PK"]["profiles"]["F"]
        assert f["gain_origin"]["graph_only"][:4] == [1, 1.0, 2.0, 4.0]
        assert f["gain_origin"]["new_annotation"][:4] == [1, 3.0, 5.0, 6.0]
        assert "gain_origin" not in self._profiled(tmp_path / "again")

    def _profiled(self, root) -> dict:
        """A run that does not cross the gain origin: its profiles hold none."""
        _grid(root, [_row("Q1", "molecular_function")], setting="PK")
        out = StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["category", "aspect"], min_population=1),
            emit=lambda *a, **k: None,
        )
        return out.result["settings"]["PK"]["profiles"]["F"]

    def test_a_local_run_records_nothing_on_a_result(self, tmp_path) -> None:
        """No result id, no row to write on: the fake session refuses any other query."""
        root = self._artifacts(tmp_path, [_row("Q1", "molecular_function")])
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["homology"], min_population=1),
            emit=lambda *a, **k: None,
        )

    def test_the_pooled_score_is_micro(self, tmp_path) -> None:
        """Two proteins in one cell: sums then divides, not the mean of F."""
        root = self._artifacts(
            tmp_path,
            [_row("Q1", "molecular_function", tp=1.0, pred=1.0, n_gt=1.0),
             _row("Q2", "molecular_function", tp=1.0, pred=10.0, n_gt=10.0)],
        )
        StratifyEvaluationOperation().execute(
            self._session(),
            self._payload(root, axes=["aspect"], min_population=1),
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame.precision.tolist() == [pytest.approx(2 / 11)]
        assert frame.recall.tolist() == [pytest.approx(2 / 11)]
        # and it says which weighting those two numbers are
        assert frame.variant.tolist() == ["unweighted"]


class TestThePayload:
    def test_the_default_axes_are_the_four_a_first_table_reports(self) -> None:
        p = StratifyEvaluationPayload(
            prediction_set_id="x", artifacts_root="/tmp", variant="unweighted"
        )
        assert p.axes == ["category", "aspect", "length", "homology"]

    def test_the_population_floor_cannot_be_zero(self) -> None:
        with pytest.raises(ValueError):
            StratifyEvaluationPayload(
                prediction_set_id="x",
                artifacts_root="/tmp",
                variant="unweighted",
                min_population=0,
            )

    def test_the_variant_has_no_default(self) -> None:
        """The two weightings are different term sets over different rows, so a
        default would quietly decide which quantity a published cell holds."""
        with pytest.raises(ValueError, match="variant"):
            StratifyEvaluationPayload(prediction_set_id="x", artifacts_root="/tmp")

    def test_an_unknown_weighting_is_refused(self) -> None:
        with pytest.raises(ValueError, match="unknown variant"):
            StratifyEvaluationPayload(
                prediction_set_id="x", artifacts_root="/tmp", variant="ia"
            )


class TestItIsRegistered:
    def test_the_operation_can_be_dispatched(self) -> None:
        from protea.core.operation_catalog import build_operation_registry

        assert "stratify_evaluation" in build_operation_registry()._ops


class TestReadingFromTheArtifactStore:
    """The normal path: a finished evaluation's temporary directory is gone,
    and its files live in the store under eval_artifacts/<result_id>/."""

    def test_neither_source_is_refused_rather_than_guessed(self) -> None:
        from protea.core.operations.stratify_evaluation import _resolve_source

        p = StratifyEvaluationPayload(prediction_set_id="x", variant="unweighted")
        with pytest.raises(ValueError, match="nothing to read"):
            _resolve_source(p, lambda *a, **k: None)

    def test_a_local_root_needs_no_store(self, tmp_path) -> None:
        from protea.core.operations.stratify_evaluation import _resolve_source

        root, store, tmp = _resolve_source(
            StratifyEvaluationPayload(
                prediction_set_id="x", artifacts_root=str(tmp_path), variant="unweighted"
            ),
            lambda *a, **k: None,
        )
        assert (root, store, tmp) == (tmp_path, None, None)

    def test_only_the_settings_present_in_the_store_are_fetched(self, tmp_path) -> None:
        from protea.core.operations.stratify_evaluation import _settings_from_store

        class _Store:
            def __init__(self): self.asked: list[str] = []
            def exists(self, key: str) -> bool:
                self.asked.append(key)
                return "/NK/" in key
            def get(self, key: str) -> bytes: return b"parquet-bytes"

        store = _Store()
        rid = str(uuid.uuid4())
        found = _settings_from_store(store, rid, tmp_path, "unweighted")

        assert found == ["NK"]
        assert (tmp_path / "NK" / GRID_FILENAME).read_bytes() == b"parquet-bytes"
        # The grid is what it asks for. It used to ask for per_protein.parquet,
        # which the producer stopped writing, and an absent file reads as a
        # setting that was not evaluated: the operation found nothing on every
        # result in the store and reported success.
        assert all(
            GRID_FILENAME in key or best_table_for("unweighted") in key for key in store.asked
        )
        assert not any("per_protein.parquet" in key for key in store.asked)
        # three categories probed for the grid, and the best-F table fetched
        # only for the one that had one
        assert len([k for k in store.asked if GRID_FILENAME in k]) == 3
        assert all(rid in key for key in store.asked)


def _is_grid_refusal(error: BaseException, expected: str) -> None:
    """Assert the reader refused, by class NAME and not by class identity.

    ``tests/test_per_protein_grid_producer.py`` loads the consumer's reader a
    second time through ``importlib`` so it can check the producer against the
    version that will run in production. That leaves two
    ``ThresholdGridUnavailableError`` classes alive in one session, so
    ``pytest.raises`` on an imported name passes or fails depending on which
    test file ran first -- which is a fact about module loading and not about
    what the operation refused. The name and the message are what this is
    actually asserting.
    """
    assert type(error).__name__ == "ThresholdGridUnavailableError", type(error).__name__
    assert expected in str(error)


class TestItReadsTheFileTheProducerWrites:
    """The defect this file's shape exists to prevent, asserted directly."""

    def _session(self):
        return _FakeSession(
            [
                {
                    "acc": "Q1",
                    "best_identity": 45.0,
                    "evidence_code": "IDA",
                    "taxonomic_relation": "close",
                    "nearest_any": 0.1,
                    "nearest_experimental": 0.1,
                }
            ],
            [("Q1", 300, 45.0, "hit", 0.95)],
        )

    def test_the_slice_is_at_the_published_threshold(self, tmp_path) -> None:
        """Not the first column, not the last: the one the best-F table names.

        The row carries tp 101 at tau 0.25, 1 at 0.5 and 0 at 0.75, and the
        table reports 0.5. A cell of 101 or of 0 would mean the index came from
        somewhere other than the artefact's own grid.
        """
        root = _grid(tmp_path, [_row("Q1", "molecular_function", tp=1.0, pred=2.0, n_gt=2.0)])
        StratifyEvaluationOperation().execute(
            self._session(),
            {
                "prediction_set_id": str(uuid.uuid4()),
                "evaluation_set_id": _WINDOW,
                "artifacts_root": str(root),
                "variant": "unweighted",
                "axes": ["aspect"],
                "min_population": 1,
            },
            emit=lambda *a, **k: None,
        )
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame.precision.tolist() == [pytest.approx(0.5)]
        assert frame.recall.tolist() == [pytest.approx(0.5)]

    def test_the_slice_is_at_the_micro_maximum_not_the_protein_centric_one(self, tmp_path) -> None:
        """A stratum pools micro F, so it is cut where micro F peaks.

        cafaeval writes one best table per measure. The protein-centric one
        peaks elsewhere: on 211->227 it said tau 0.31 where the cell's
        ``f_micro_w`` peaks at 0.57, and the strata of that cell summed to 0.390
        while the cell publishes 0.4405. Here the decoy names 0.25 and the
        variant's table 0.5, and the slice must report 0.5.
        """
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        events: list[tuple] = []
        StratifyEvaluationOperation().execute(
            self._session(),
            {
                "prediction_set_id": str(uuid.uuid4()),
                "evaluation_set_id": _WINDOW,
                "artifacts_root": str(root),
                "variant": "unweighted",
                "axes": ["aspect"],
                "min_population": 1,
            },
            emit=lambda *a, **k: events.append(a),
        )
        sliced = [fields for name, _, fields, *_ in events if name == "stratify_evaluation.sliced"]
        assert sliced[0]["taus"] == {"molecular_function": _REPORTED_TAU}

    def test_a_weighted_stratification_reads_the_weighted_micro_table(self, tmp_path) -> None:
        """``f_micro_w`` is the headline, and its own table holds its maximum."""
        from protea.core.operations.stratify_evaluation import _settings_from_store

        class _Store:
            def __init__(self):
                self.asked: list[str] = []

            def exists(self, key: str) -> bool:
                self.asked.append(key)
                return "/NK/" in key

            def get(self, key: str) -> bytes:
                return b"bytes"

        store = _Store()
        _settings_from_store(store, str(uuid.uuid4()), tmp_path, "weighted")
        assert (tmp_path / "NK" / "evaluation_best_f_micro_w.tsv").exists()
        assert not any(key.endswith("/evaluation_best_f.tsv") for key in store.asked)

    def test_a_result_with_no_grid_is_refused_not_reported_as_success(self, tmp_path) -> None:
        """The whole defect in one assertion.

        Six jobs over five stored results each found zero settings and each
        returned SUCCEEDED with an empty summary, so the strata screens had
        nothing to read and no job said why.
        """
        (tmp_path / "NK").mkdir()
        with pytest.raises(ValueError, match="no setting yielded a single stratum"):
            StratifyEvaluationOperation().execute(
                self._session(),
                {
                    "prediction_set_id": str(uuid.uuid4()),
                    "evaluation_set_id": _WINDOW,
                    "artifacts_root": str(tmp_path),
                    "variant": "unweighted",
                    "axes": ["aspect"],
                    "min_population": 1,
                },
                emit=lambda *a, **k: None,
            )

    def test_the_legacy_file_is_refused_by_name(self, tmp_path) -> None:
        """A legacy table standing where the grid belongs is not an absence.

        It is sliced at one tau and its rows were never filtered on ground
        truth, so pooling it would publish numbers over a population nobody
        chose. The resolver the paired panels already use says so by name.
        """
        (tmp_path / "NK").mkdir()
        pd.DataFrame(
            [{"protein_accession": "Q1", "namespace": "molecular_function", "tau": 0.5}]
        ).to_parquet(tmp_path / "NK" / "per_protein.parquet", index=False)
        with pytest.raises(Exception) as err:
            StratifyEvaluationOperation().execute(
                self._session(),
                {
                    "prediction_set_id": str(uuid.uuid4()),
                    "evaluation_set_id": _WINDOW,
                    "artifacts_root": str(tmp_path),
                    "variant": "unweighted",
                    "axes": ["aspect"],
                    "min_population": 1,
                },
                emit=lambda *a, **k: None,
            )
        _is_grid_refusal(err.value, GRID_FILENAME)

    def test_a_weighting_the_file_does_not_carry_is_refused(self, tmp_path) -> None:
        """Every evaluation stored on this deployment ran with no accretion
        table, so its grid declares the unweighted variant alone. Pooling it
        under the weighted name is the one thing that must not happen."""
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        with pytest.raises(Exception) as err:
            StratifyEvaluationOperation().execute(
                self._session(),
                {
                    "prediction_set_id": str(uuid.uuid4()),
                    "evaluation_set_id": _WINDOW,
                    "artifacts_root": str(root),
                    "variant": "weighted",
                    "axes": ["aspect"],
                    "min_population": 1,
                },
                emit=lambda *a, **k: None,
            )
        _is_grid_refusal(err.value, "variants")

    def test_a_grid_without_its_best_f_table_is_refused(self, tmp_path) -> None:
        """The grid holds the sweep and nothing in it says which column was
        published. Every column is a defensible number and only one is the one
        already reported."""
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        (root / "NK" / best_table_for("unweighted")).unlink()
        with pytest.raises(ValueError, match="nothing says which column"):
            StratifyEvaluationOperation().execute(
                self._session(),
                {
                    "prediction_set_id": str(uuid.uuid4()),
                    "evaluation_set_id": _WINDOW,
                    "artifacts_root": str(root),
                    "variant": "unweighted",
                    "axes": ["aspect"],
                    "min_population": 1,
                },
                emit=lambda *a, **k: None,
            )

    def test_the_variant_reaches_the_summary_and_the_table(self, tmp_path) -> None:
        """A cell is only readable beside the weighting it was pooled under."""
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        out = StratifyEvaluationOperation().execute(
            self._session(),
            {
                "prediction_set_id": str(uuid.uuid4()),
                "evaluation_set_id": _WINDOW,
                "artifacts_root": str(root),
                "variant": "unweighted",
                "axes": ["aspect"],
                "min_population": 1,
            },
            emit=lambda *a, **k: None,
        )
        assert out.result["variant"] == "unweighted"
        frame = pd.read_parquet(root / "NK" / "strata.parquet")
        assert frame.variant.tolist() == ["unweighted"]
        assert "precision_w" not in frame.columns


class TestASettingThatPooledNothingIsNotSuccess:
    """Measured in production, an hour after the refusal was merged.

    The refusal asked whether any setting had been READ, and three had: the
    grid was there, the rows were sliced, and every one of them was then
    skipped because the run crossed ``homology`` over a prediction set ingested
    from a method's own file, which carries no donor neighbourhoods at all.
    ``rows_placed: 0``, ``cells: 0`` in all three settings, and the job came
    back SUCCEEDED -- the same shape of lie the refusal was written to stop,
    one level further in.
    """

    def _session(self):
        return _FakeSession([], [("Q1", 300, 45.0, "hit", 0.95)])

    def test_three_settings_and_no_cells_is_refused(self, tmp_path) -> None:
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        with pytest.raises(ValueError, match="no setting yielded a single stratum"):
            StratifyEvaluationOperation().execute(
                self._session(),
                {
                    "prediction_set_id": str(uuid.uuid4()),
                    "evaluation_set_id": _WINDOW,
                    "artifacts_root": str(root),
                    "variant": "unweighted",
                    # a retrieval axis, over a set with no donors
                    "axes": ["category", "aspect", "donor_evidence"],
                    "min_population": 1,
                },
                emit=lambda *a, **k: None,
            )

    def test_the_same_run_without_the_donor_axis_still_writes(self, tmp_path) -> None:
        # The refusal must not swallow the case it is next to: the rows are
        # placeable on the axes that need no alignment.
        root = _grid(tmp_path, [_row("Q1", "molecular_function")])
        out = StratifyEvaluationOperation().execute(
            self._session(),
            {
                "prediction_set_id": str(uuid.uuid4()),
                "evaluation_set_id": _WINDOW,
                "artifacts_root": str(root),
                "variant": "unweighted",
                "axes": ["category", "aspect"],
                "min_population": 1,
            },
            emit=lambda *a, **k: None,
        )
        assert out.result["settings"]["NK"]["cells"] == 1


class TestTheProfilesAreKeptOnTheResult:
    """The window panel reads every result in one query, so the profiles ride on it."""

    def test_they_go_under_results_strata_with_the_job_that_pooled_them(self) -> None:
        from protea.core.operations.stratify_evaluation import record_profiles

        class _Recorder:
            def __init__(self) -> None:
                self.calls: list[tuple[str, dict]] = []

            def execute(self, statement, params=None):
                self.calls.append((str(statement), params or {}))

        rid, job = str(uuid.uuid4()), uuid.uuid4()
        payload = StratifyEvaluationPayload.model_validate(
            {
                "prediction_set_id": str(uuid.uuid4()),
                "evaluation_result_id": rid,
                "variant": "weighted",
                "axes": ["category", "aspect", "length", "homology"],
                "min_population": 30,
            }
        )
        summary = {
            "settings": {"NK": {"cells": 3, "profiles": {"F": {"placed": [1, 1.0, 1.0, 1.0, 1.0]}}}}
        }
        session = _Recorder()
        record_profiles(session, payload, job, summary)  # type: ignore[arg-type]

        ((sql, params),) = session.calls
        assert sql.startswith(
            "UPDATE evaluation_result SET results = results || jsonb_build_object('strata'"
        )
        assert params["r"] == rid
        record = json.loads(params["record"])
        assert record == {
            "job_id": str(job),
            "variant": "weighted",
            "axes": ["category", "aspect", "length", "homology"],
            "min_population": 30,
            "profiles": {"NK": {"F": {"placed": [1, 1.0, 1.0, 1.0, 1.0]}}},
        }
