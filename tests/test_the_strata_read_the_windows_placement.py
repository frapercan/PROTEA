"""Every reader of the length and homology axes reads the window's placement.

The homology band used to be read from each method's own neighbours, so two arms on
one window could place a protein in different bands, and an arm that retrieved
nothing had no band at all. Now the stratification, the paired comparison restricted
to a stratum and the two stratum routes read the window's placement
(:mod:`protea.core.window_placement`), and only the three retrieval axes read an
arm's neighbours. The gain origin is read from beside the placement, per panel: the
graph-only aspects each target's window keeps.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from protea.core.operations import _paired_panels_stratum as paired_stratum
from protea.core.operations._paired_panels_artifact import PanelComparabilityError
from protea.core.operations._paired_panels_stratum import _place, stratum_population
from protea.core.operations.stratify_evaluation import StratifyEvaluationPayload, _window_of
from protea.core.strata import Neighbourhood
from protea.core.window_placement import (
    DamagedPlacementError,
    GraphOnlyAspectsNotKeptError,
    TargetPlacement,
    WindowNotPlacedError,
    kept_graph_only_aspects,
    placement_of_window,
)
from protea.infrastructure.orm.base import Base

_NEAR = TargetPlacement(residues=300, identity=95.0, coverage=100.0)
_FAR = TargetPlacement(residues=300, identity=25.0, coverage=40.0)
_NONE = TargetPlacement(residues=3000, identity=None, coverage=None)
_DONOR = Neighbourhood(best_identity=40.0, donor_is_experimental=False)


class TestThePairedRestriction:
    def test_a_homology_band_is_the_windows_whatever_the_baseline_retrieved(self) -> None:
        placement = {"A": _NEAR, "B": _FAR, "C": _NONE}
        for hoods in ({}, {"A": _DONOR, "B": _DONOR, "C": _DONOR}):
            keep, unplaceable = _place(placement, hoods, {"homology": ">90"}, needs_donor=False)
            assert (keep, unplaceable) == ({"A"}, 0)
        keep, _ = _place(placement, {}, {"homology": "none", "length": ">2048"}, needs_donor=False)
        assert keep == {"C"}

    def test_a_coverage_band_is_the_windows_too(self) -> None:
        placement = {"A": _NEAR, "B": _FAR, "C": _NONE}
        for band, members in (("<=50", {"B"}), (">80", {"A"}), ("none", {"C"}), ("50-80", set())):
            keep, unplaceable = _place(placement, {}, {"coverage": band}, needs_donor=False)
            assert (keep, unplaceable) == (members, 0)

    def test_a_retrieval_axis_reads_the_baseline_and_counts_who_it_cannot_place(self) -> None:
        placement = {"A": _NEAR, "B": _FAR}
        keep, unplaceable = _place(
            placement, {"A": _DONOR}, {"donor_evidence": "other"}, needs_donor=True
        )
        assert (keep, unplaceable) == ({"A"}, 1)

    def test_a_baseline_with_no_window_is_refused(self) -> None:
        with pytest.raises(PanelComparabilityError, match="names no window"):
            stratum_population(
                None, {"homology": ">90"}, {"prediction_set_id": "p"}, lambda *a, **k: None
            )


class TestThePairedRestrictionToAGainOrigin:
    """The gain origin varies with the panel's category and aspect, so it is matched per panel."""

    #: A graph-only in P, B in F and C, C in none, D not a partial-knowledge target at all.
    GRAPH_ONLY = {"A": frozenset("P"), "B": frozenset("FC"), "C": frozenset(), "D": frozenset()}
    PLACEMENT = {"A": _NEAR, "B": _FAR, "C": _NEAR, "D": _NONE}
    PANELS = ("NK:BPO", "LK:MFO", "PK:MFO", "PK:BPO", "PK:CCO")

    @pytest.fixture()
    def events(self, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
        monkeypatch.setattr(paired_stratum, "placement_of_window", lambda _s, _w: self.PLACEMENT)
        monkeypatch.setattr(
            paired_stratum, "kept_graph_only_aspects", lambda _s, _w: self.GRAPH_ONLY
        )
        return []

    def _members(self, events: list[dict[str, Any]], restrict: dict[str, str]) -> dict:
        baseline = {"evaluation_set_id": "w", "prediction_set_id": "p"}
        return stratum_population(
            None, restrict, baseline, lambda *a, **_k: events.append(a[2]), self.PANELS
        )

    def test_the_placement_alone_leaves_the_axis_to_each_panel(self) -> None:
        keep, unplaceable = _place(
            self.PLACEMENT, {}, {"gain_origin": "graph_only"}, needs_donor=False
        )
        assert (keep, unplaceable) == (set(self.PLACEMENT), 0)

    def test_graph_only_keeps_the_targets_each_partial_knowledge_panel_names(
        self, events: list[dict[str, Any]]
    ) -> None:
        members = self._members(events, {"gain_origin": "graph_only"})
        assert members == {
            "NK:BPO": frozenset(),
            "LK:MFO": frozenset(),
            "PK:MFO": frozenset({"B"}),
            "PK:BPO": frozenset({"A"}),
            "PK:CCO": frozenset({"B"}),
        }
        assert events[0]["n_in_stratum_by_panel"] == {
            panel: len(found) for panel, found in members.items()
        }

    def test_a_new_annotation_is_the_rest_of_each_partial_knowledge_panel(
        self, events: list[dict[str, Any]]
    ) -> None:
        """The panel's own arrays hold its partial-knowledge targets only, so D drops there."""
        members = self._members(events, {"gain_origin": "new_annotation"})
        assert members["PK:BPO"] == frozenset({"B", "C", "D"})
        assert members["PK:MFO"] == members["PK:CCO"] == frozenset({"A", "C", "D"})
        assert members["NK:BPO"] == members["LK:MFO"] == frozenset()

    def test_the_other_categories_sit_in_a_band_of_their_own(
        self, events: list[dict[str, Any]]
    ) -> None:
        members = self._members(events, {"gain_origin": "not_partial_knowledge"})
        assert members["NK:BPO"] == members["LK:MFO"] == frozenset(self.PLACEMENT)
        assert members["PK:BPO"] == members["PK:MFO"] == members["PK:CCO"] == frozenset()

    def test_it_crosses_the_placements_axes(self, events: list[dict[str, Any]]) -> None:
        members = self._members(events, {"gain_origin": "graph_only", "homology": ">90"})
        assert members["PK:BPO"] == frozenset({"A"})
        assert members["PK:MFO"] == members["PK:CCO"] == frozenset()

    def test_without_the_axis_every_panel_holds_the_same_members(
        self, events: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def unread(_s: Any, _w: Any) -> dict[str, frozenset[str]]:
            raise AssertionError("a restriction without a gain origin reads no graph-only aspect")

        monkeypatch.setattr(paired_stratum, "kept_graph_only_aspects", unread)
        members = self._members(events, {"homology": ">90"})
        assert set(members.values()) == {frozenset({"A", "C"})}

    def test_a_restriction_every_panel_leaves_empty_is_refused(
        self, events: list[dict[str, Any]]
    ) -> None:
        baseline = {"evaluation_set_id": "w", "prediction_set_id": "p"}
        with pytest.raises(PanelComparabilityError, match="no protein sits in stratum"):
            stratum_population(
                None,
                {"gain_origin": "graph_only"},
                baseline,
                lambda *a, **_k: None,
                ("NK:BPO", "LK:CCO"),
            )


class TestTheMembersRoute:
    def test_it_walks_the_windows_targets_and_shows_the_arms_donor_beside(self) -> None:
        from protea.api.routers.stratum_members import _walk, _Where

        at = _Where(
            category="NK",
            aspect="F",
            evaluation_set_id=uuid.uuid4(),
            length=None,
            homology=">90",
            coverage=None,
        )
        placement = {"A": _NEAR, "B": _FAR}
        members, population = _walk(placement, {"A": _DONOR}, at, "F", limit=10)
        assert population == 1
        assert members == [
            {
                "accession": "A",
                "residues": 300,
                "length_band": "<=512",
                "homology_band": ">90",
                "identity": 95.0,
                "coverage_band": ">80",
                "coverage": 100.0,
                "best_identity": 40.0,
                "donor_is_experimental": False,
                "taxonomic_relation": None,
            }
        ]

    def test_it_filters_on_the_windows_coverage_band_and_shows_it(self) -> None:
        from protea.api.routers.stratum_members import _walk, _Where

        at = _Where(
            category="NK",
            aspect="F",
            evaluation_set_id=uuid.uuid4(),
            length=None,
            homology=None,
            coverage="<=50",
        )
        members, population = _walk({"A": _NEAR, "B": _FAR, "C": _NONE}, {}, at, "F", limit=10)
        assert population == 1
        assert [(m["accession"], m["coverage_band"], m["coverage"]) for m in members] == [
            ("B", "<=50", 40.0)
        ]

    def test_the_population_is_counted_before_the_page_is_cut(self) -> None:
        from protea.api.routers.stratum_members import _walk, _Where

        at = _Where(
            category="NK",
            aspect="F",
            evaluation_set_id=uuid.uuid4(),
            length=None,
            homology=None,
            coverage=None,
        )
        placement = {f"P{i}": _FAR for i in range(5)}
        members, population = _walk(placement, {}, at, "F", limit=2)
        assert (population, [m["accession"] for m in members]) == (5, ["P0", "P1"])


class _OneValue:
    def __init__(self, value: Any) -> None:
        self._value = value

    def scalar_one_or_none(self) -> Any:
        return self._value


class _ResultRow:
    def __init__(self, window: str | None) -> None:
        self.window = window

    def execute(self, *_a: Any, **_k: Any) -> _OneValue:
        return _OneValue(self.window)


class TestTheStratificationsWindow:
    def _payload(self, **extra: Any) -> StratifyEvaluationPayload:
        return StratifyEvaluationPayload(prediction_set_id="p", variant="unweighted", **extra)

    def test_a_result_names_its_own_window(self) -> None:
        window = str(uuid.uuid4())
        payload = self._payload(evaluation_result_id=str(uuid.uuid4()))
        assert _window_of(_ResultRow(window), payload) == window

    def test_a_payload_naming_another_window_than_the_results_is_refused(self) -> None:
        payload = self._payload(
            evaluation_result_id=str(uuid.uuid4()), evaluation_set_id=str(uuid.uuid4())
        )
        with pytest.raises(ValueError, match="was scored on window"):
            _window_of(_ResultRow(str(uuid.uuid4())), payload)

    def test_a_local_root_must_name_its_window(self) -> None:
        with pytest.raises(ValueError, match="give evaluation_set_id"):
            _window_of(_ResultRow(None), self._payload(artifacts_root="/tmp"))


@pytest.mark.integration
class TestTheReaderAgainstPostgres:
    @pytest.fixture()
    def pg(self, postgres_url: str):
        engine = create_engine(postgres_url, future=True)
        Base.metadata.drop_all(engine)
        Base.metadata.create_all(engine)
        yield engine
        Base.metadata.drop_all(engine)
        engine.dispose()

    def _store(self, engine: Any, window: uuid.UUID, rows: list[tuple[Any, ...]]) -> None:
        placement = uuid.uuid4()
        with Session(engine, future=True) as session:
            session.execute(text("SET session_replication_role = 'replica'"))
            session.execute(
                text(
                    "INSERT INTO window_placement (id, evaluation_set_id, cut_photo_id, "
                    "homology_table_id, rule, targets, targets_with_twin, targets_with_hit, "
                    "targets_without_homolog, short_name, description) VALUES (:id, :w, :p, "
                    ":h, 'closest_truth_member', :n, 0, :hits, :none, :s, 'a placement')"
                ),
                {
                    "id": placement,
                    "w": window,
                    "p": uuid.uuid4(),
                    "h": uuid.uuid4(),
                    "n": len(rows),
                    "hits": sum(1 for r in rows if r[2] is not None),
                    "none": sum(1 for r in rows if r[2] is None),
                    "s": f"placement-{str(window)[:8]}",
                },
            )
            for accession, residues, by, identity, qcov in rows:
                session.execute(
                    text(
                        "INSERT INTO window_placement_target (placement_id, accession, "
                        "sequence_md5, residues, closest_by, closest_identity, closest_md5, "
                        "bits, qcov) VALUES (:p, :a, :m, :r, :by, :i, :cm, :b, :q)"
                    ),
                    {
                        "p": placement,
                        "a": accession,
                        "m": "a" * 32,
                        "r": residues,
                        "by": by,
                        "i": identity,
                        # A twin's closest member is its own sequence; a hit's is another one.
                        "cm": {None: None, "twin": "a" * 32, "hit": "b" * 32}[by],
                        "b": 50.0 if by == "hit" else None,
                        "q": qcov,
                    },
                )
            session.commit()

    def test_it_reads_one_windows_placement_by_accession(self, pg: Any) -> None:
        window, other = uuid.uuid4(), uuid.uuid4()
        # MMseqs2 prints qcov with three decimals and the table stores float32, so A's 0.800
        # arrives as 0.800000011920929: read at the printed precision it is 80.0, in the
        # partial band, not above the edge of full length.
        self._store(
            pg,
            window,
            [
                ("A", 300, "hit", 95.0, 0.800000011920929),
                ("B", 900, None, None, None),
                ("T", 450, "twin", 100.0, None),
            ],
        )
        self._store(pg, other, [("A", 300, "hit", 12.0, 0.5)])
        with Session(pg, future=True) as session:
            assert placement_of_window(session, str(window)) == {
                "A": TargetPlacement(300, 95.0, 80.0),
                "B": TargetPlacement(900, None, None),
                "T": TargetPlacement(450, 100.0, 100.0),
            }

    def test_a_hit_with_no_coverage_is_refused_as_a_damaged_row(self, pg: Any) -> None:
        window = uuid.uuid4()
        self._store(pg, window, [("A", 300, "hit", 95.0, None)])
        with Session(pg, future=True) as session:
            # A subclass of the unplaced window's error, so every reader answers it as one.
            with pytest.raises(DamagedPlacementError, match="no coverage recorded"):
                placement_of_window(session, str(window))

    def test_a_window_with_no_placement_is_refused_with_what_to_run(self, pg: Any) -> None:
        with Session(pg, future=True) as session:
            with pytest.raises(WindowNotPlacedError, match="place_window_targets"):
                placement_of_window(session, str(uuid.uuid4()))
            with pytest.raises(WindowNotPlacedError, match="has no placement"):
                kept_graph_only_aspects(session, str(uuid.uuid4()))

    def _keep(self, engine: Any, window: uuid.UUID, aspects: dict[str, str | None]) -> None:
        with Session(engine, future=True) as session:
            for accession, value in aspects.items():
                session.execute(
                    text(
                        "UPDATE window_placement_target t SET graph_only_aspects = :v "
                        "FROM window_placement p WHERE t.placement_id = p.id "
                        "AND p.evaluation_set_id = :w AND t.accession = :a"
                    ),
                    {"v": value, "w": window, "a": accession},
                )
            session.commit()

    def test_it_reads_one_windows_graph_only_aspects_by_accession(self, pg: Any) -> None:
        window, other = uuid.uuid4(), uuid.uuid4()
        self._store(pg, window, [("A", 300, "hit", 95.0, 0.8), ("B", 900, None, None, None)])
        self._store(pg, other, [("A", 300, "hit", 12.0, 0.5)])
        self._keep(pg, window, {"A": "PC", "B": ""})
        self._keep(pg, other, {"A": "F"})
        with Session(pg, future=True) as session:
            assert kept_graph_only_aspects(session, str(window)) == {
                "A": frozenset({"P", "C"}),
                "B": frozenset(),
            }

    def test_a_placement_that_keeps_none_is_refused_with_what_to_run(self, pg: Any) -> None:
        """Written before the column: a subclass of the unplaced window's error."""
        window = uuid.uuid4()
        self._store(pg, window, [("A", 300, "hit", 95.0, 0.8), ("B", 900, None, None, None)])
        self._keep(pg, window, {"A": "P"})
        with Session(pg, future=True) as session:
            with pytest.raises(GraphOnlyAspectsNotKeptError, match="1 of its 2 targets") as err:
                kept_graph_only_aspects(session, str(window))
        assert "run place_window_targets on it again" in str(err.value)
        assert isinstance(err.value, WindowNotPlacedError)

    def test_the_database_holds_the_aspects_in_their_order_or_nothing(self, pg: Any) -> None:
        from sqlalchemy.exc import IntegrityError

        window = uuid.uuid4()
        self._store(pg, window, [("A", 300, "hit", 95.0, 0.8)])
        for value in ("PFC", "", None):
            self._keep(pg, window, {"A": value})
        for value in ("CP", "X", "PP"):
            with pytest.raises(IntegrityError, match="graph_only_aspects"):
                self._keep(pg, window, {"A": value})


class _Profile:
    def __init__(self, profile: str | None) -> None:
        self.profile = profile

    def execute(self, *_a: Any, **_k: Any) -> _OneValue:
        return _OneValue(self.profile)


def test_a_window_of_another_truth_profile_is_told_why_it_keeps_none() -> None:
    from protea.core.window_placement import _why_not_kept

    assert "'as_closed' profile" in _why_not_kept(_Profile("as_closed"), "w")
    assert "run place_window_targets on it again" in _why_not_kept(_Profile("own_graph"), "w")


def test_the_recorded_membership_names_both_sources() -> None:
    """A restricted delta says where each half of its stratum came from."""
    import inspect

    from protea.core.operations import compare_paired_panels

    source = inspect.getsource(compare_paired_panels)
    assert '"window_axes": "window_placement"' in source
    assert '"retrieval_axes": "baseline"' in source
