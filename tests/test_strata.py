"""The nine axes, and the refusal to report a number that names no stratum."""

from __future__ import annotations

import pytest

from protea.core.domain.aspect import Aspect
from protea.core.domain.category import Category
from protea.core.strata import (
    AXIS_BANDS,
    NEIGHBOURHOOD_AXES,
    WINDOW_AXES,
    CoverageBand,
    DonorEvidence,
    GainOrigin,
    HomologyBand,
    LengthBand,
    Neighbourhood,
    PropagationBand,
    Stratum,
    TaxonomyBand,
    UnstratifiedResultError,
    all_strata,
    assert_stratified,
    coverage_band_for,
    gain_origin_for,
    gain_origin_in_cell,
    homology_band_for,
    length_band_for,
    pooled_mean,
    propagation_band_for,
    report_order,
    reportable_strata,
    stratum_for,
    taxonomy_band_for,
    with_gain_origin,
)


class TestLengthBandsFollowTheContextLimit:
    """The bands separate what the representation saw whole from what it did not."""

    @pytest.mark.parametrize(
        ("residues", "expected"),
        [
            (1, LengthBand.SHORT),
            (512, LengthBand.SHORT),
            (513, LengthBand.MEDIUM),
            (1024, LengthBand.MEDIUM),
            (1025, LengthBand.LONG),
            (2048, LengthBand.LONG),
            (2049, LengthBand.TRUNCATED),
            (40_000, LengthBand.TRUNCATED),
        ],
    )
    def test_the_boundaries_are_the_context_limits(
        self, residues: int, expected: LengthBand
    ) -> None:
        assert length_band_for(residues) is expected

    def test_the_label_agrees_with_the_cut(self) -> None:
        """A protein of exactly 512 residues belongs to the band labelled <=512."""
        assert length_band_for(512).value == "<=512"

    @pytest.mark.parametrize("residues", [0, -1])
    def test_an_impossible_length_is_refused(self, residues: int) -> None:
        with pytest.raises(ValueError, match="cannot have"):
            length_band_for(residues)


class TestHomologyBandsAndTheirLabels:
    @pytest.mark.parametrize(
        ("identity", "expected"),
        [
            (0.0, HomologyBand.TWILIGHT),
            (30.0, HomologyBand.TWILIGHT),
            (30.1, HomologyBand.DISTANT),
            (60.0, HomologyBand.DISTANT),
            (60.1, HomologyBand.CLOSE),
            (90.0, HomologyBand.CLOSE),
            (90.1, HomologyBand.NEAR_IDENTICAL),
            (100.0, HomologyBand.NEAR_IDENTICAL),
        ],
    )
    def test_the_bands_are_half_open(self, identity: float, expected: HomologyBand) -> None:
        assert homology_band_for(identity) is expected

    def test_every_label_agrees_with_its_own_cut(self) -> None:
        """A mislabelled boundary mis-titles a column in every table."""
        assert homology_band_for(30.0).value == "<=30"
        assert homology_band_for(90.0).value == "60-90"
        assert homology_band_for(90.1).value == ">90"

    def test_no_donor_is_a_band_not_a_missing_value(self) -> None:
        """Folding it into the lowest band hides retrieval failures in the model."""
        assert homology_band_for(None) is HomologyBand.NONE
        assert homology_band_for(0.0) is not HomologyBand.NONE

    @pytest.mark.parametrize("identity", [-0.1, 100.1, 1000.0])
    def test_a_non_percentage_is_refused(self, identity: float) -> None:
        with pytest.raises(ValueError, match="percentage"):
            homology_band_for(identity)


class TestCoverageBandsAndTheirLabels:
    @pytest.mark.parametrize(
        ("coverage", "expected"),
        [
            (0.0, CoverageBand.ONE_REGION),
            (50.0, CoverageBand.ONE_REGION),
            (50.1, CoverageBand.PARTIAL),
            (80.0, CoverageBand.PARTIAL),
            (80.1, CoverageBand.FULL_LENGTH),
            (100.0, CoverageBand.FULL_LENGTH),
        ],
    )
    def test_the_bands_are_half_open(self, coverage: float, expected: CoverageBand) -> None:
        assert coverage_band_for(coverage) is expected

    def test_every_label_agrees_with_its_own_cut(self) -> None:
        assert coverage_band_for(50.0).value == "<=50"
        assert coverage_band_for(80.0).value == "50-80"
        assert coverage_band_for(80.1).value == ">80"

    def test_no_closest_protein_is_a_band_not_a_missing_value(self) -> None:
        assert coverage_band_for(None) is CoverageBand.NONE
        assert coverage_band_for(0.0) is not CoverageBand.NONE

    def test_a_coverage_printed_at_the_edge_stays_below_it(self) -> None:
        """MMseqs2 prints 0.800 and the homology table stores float32, 0.800000011920929.

        Read raw, that is above eighty and would cross into full length; read at the
        printed precision, it is eighty, the top of the partial band.
        """
        import numpy as np

        from protea.core.window_placement import coverage_percent

        raw = float(np.float32(0.8))
        assert raw * 100.0 > 80.0
        assert coverage_band_for(coverage_percent(raw)) is CoverageBand.PARTIAL
        assert coverage_band_for(coverage_percent(float(np.float32(0.801)))) is (
            CoverageBand.FULL_LENGTH
        )

    @pytest.mark.parametrize("coverage", [-0.1, 100.1, 1000.0])
    def test_a_non_percentage_is_refused(self, coverage: float) -> None:
        with pytest.raises(ValueError, match="percentage"):
            coverage_band_for(coverage)

    @pytest.mark.parametrize(("identity", "coverage"), [(45.0, None), (None, 100.0)])
    def test_the_placement_must_agree_on_whether_a_closest_protein_exists(
        self, identity: float | None, coverage: float | None
    ) -> None:
        with pytest.raises(ValueError, match="identity and coverage disagree"):
            stratum_for(
                category="NK",
                aspect="F",
                residues=300,
                identity=identity,
                coverage=coverage,
                retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
            )

    def test_the_stratum_names_its_coverage(self) -> None:
        s = stratum_for(
            category="NK",
            aspect="F",
            residues=300,
            identity=45.0,
            coverage=40.0,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        assert (s.homology, s.coverage) == (HomologyBand.DISTANT, CoverageBand.ONE_REGION)
        assert "/30-60/<=50/" in str(s)


class TestPlacingAnObservation:
    def test_it_lands_on_all_four_axes(self) -> None:
        s = stratum_for(
            category="NK",
            aspect="P",
            residues=3000,
            identity=25.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=25.0, donor_is_experimental=True),
        )
        assert s.category is Category.NO_KNOWLEDGE
        assert s.aspect is Aspect.BIOLOGICAL_PROCESS
        assert s.length is LengthBand.TRUNCATED
        assert s.homology is HomologyBand.TWILIGHT
        assert s.donor_evidence is DonorEvidence.EXPERIMENTAL

    def test_typed_axes_are_accepted_as_well_as_codes(self) -> None:
        by_code = stratum_for(
            category="LK",
            aspect="F",
            residues=100,
            identity=None,
            coverage=None,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        by_enum = stratum_for(
            category=Category.LIMITED_KNOWLEDGE,
            aspect=Aspect.MOLECULAR_FUNCTION,
            residues=100,
            identity=None,
            coverage=None,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        assert by_code == by_enum

    def test_a_donor_verdict_without_a_donor_is_refused(self) -> None:
        """Silently resolving the contradiction would invent a population."""
        with pytest.raises(ValueError, match="disagree about whether a donor exists"):
            stratum_for(
                category="NK",
                aspect="P",
                residues=100,
                identity=None,
                coverage=None,
                retrieval=Neighbourhood(best_identity=None, donor_is_experimental=True),
            )

    def test_a_donor_without_a_verdict_is_refused_too(self) -> None:
        with pytest.raises(ValueError, match="disagree about whether a donor exists"):
            stratum_for(
                category="NK",
                aspect="P",
                residues=100,
                identity=55.0,
                coverage=100.0,
                retrieval=Neighbourhood(best_identity=55.0, donor_is_experimental=None),
            )

    def test_the_string_form_names_every_axis(self) -> None:
        s = stratum_for(
            category="PK",
            aspect="C",
            residues=100,
            identity=95.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=95.0, donor_is_experimental=False),
        )
        assert str(s) == "PK/C/<=512/>90/>80/unread/other/none/none"
        assert str(with_gain_origin(s, frozenset("C"))) == (
            "PK/C/<=512/>90/>80/graph_only/other/none/none"
        )

    def test_a_target_that_is_not_partial_knowledge_names_its_gain_origin_band(self) -> None:
        s = stratum_for(
            category="NK",
            aspect="F",
            residues=100,
            identity=None,
            coverage=None,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        assert str(s) == "NK/F/<=512/none/none/not_partial_knowledge/none/none/none"


class TestTheGridIsDerivedNotEnumerated:
    def test_no_stratum_repeats(self) -> None:
        assert len(set(all_strata())) == len(all_strata())

    def test_homology_and_donor_evidence_are_crossed_freely(self) -> None:
        """The homology band is the window's and the evidence one arm's retrieval.

        They used to be coupled, when both were read from the same retrieval. A
        target with a measured homolog can be one whose arm retrieved no donor,
        so every pair is a stratum that can be occupied.
        """
        pairs = {(s.homology, s.donor_evidence) for s in all_strata()}
        assert pairs == {(h, e) for h in HomologyBand for e in DonorEvidence}

    def test_every_axis_value_appears(self) -> None:
        grid = all_strata()
        assert {s.category for s in grid} == set(Category)
        assert {s.aspect for s in grid} == set(Aspect)
        assert {s.length for s in grid} == set(LengthBand)
        assert {s.homology for s in grid} == set(HomologyBand)
        assert {s.coverage for s in grid} == set(CoverageBand)
        assert {s.gain_origin for s in grid} == set(GainOrigin)
        assert {s.donor_evidence for s in grid} == set(DonorEvidence)
        assert {s.taxonomy for s in grid} == set(TaxonomyBand)
        assert {s.propagation for s in grid} == set(PropagationBand)

    def test_the_size_is_what_the_axes_imply(self) -> None:
        """3 categories x 3 aspects x 4 lengths x 5 homology bands x 4 coverage
        bands x 3 gain origins x 3 donor evidences x 6 taxonomy bands x 5
        propagation bands. Large on purpose: it is an ordering key, and
        ``reportable_strata`` says what is occupied.
        """
        assert len(all_strata()) == 3 * 3 * 4 * 5 * 4 * 3 * 3 * 6 * 5

    def test_the_docstring_quotes_the_count_the_grid_produces(self) -> None:
        """The defect this guards against was prose, so the prose is asserted.

        ``all_strata`` was correct while its docstring claimed a count that was
        neither the coupled one nor the free product. Nothing failed, because no
        code reads a docstring. This reads it.
        """
        doc = all_strata.__doc__ or ""
        assert len(all_strata()) == 194400
        assert "194,400" in doc
        assert "1,080" not in doc and "9,720" not in doc and "16,200" not in doc
        assert "64,800" not in doc

    def test_a_placed_observation_is_in_the_grid(self) -> None:
        s = stratum_for(
            category="LK",
            aspect="F",
            residues=700,
            identity=45.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=45.0, donor_is_experimental=False),
        )
        assert s in set(all_strata())

    def test_report_order_is_stable(self) -> None:
        sample = list(all_strata()[:10])
        assert report_order(list(reversed(sample))) == tuple(sample)

    def test_report_order_is_the_grids_order_across_every_axis(self) -> None:
        """The order is read off each axis's bands, so it is the grid's whatever the sample."""
        grid = all_strata()
        sample = [grid[i] for i in range(0, len(grid), 997)]
        assert report_order(list(reversed(sample))) == tuple(sample)

    def test_a_stratum_not_yet_placed_on_the_gain_origin_still_sorts(self) -> None:
        """A partial-knowledge stratum holds no gain origin until its window's is read."""
        unread = stratum_for(
            category="PK",
            aspect="P",
            residues=100,
            identity=50.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        placed = with_gain_origin(unread, frozenset())
        assert unread.gain_origin is None and unread not in set(all_strata())
        assert placed in set(all_strata())
        assert report_order([placed, unread]) == (unread, placed)


class TestTheAxesAreOneVocabulary:
    def test_every_axis_has_its_bands_in_field_order(self) -> None:
        assert tuple(AXIS_BANDS) == Stratum._fields

    def test_every_axis_is_the_windows_or_a_retrievals(self) -> None:
        assert WINDOW_AXES | NEIGHBOURHOOD_AXES == set(Stratum._fields)
        assert not WINDOW_AXES & NEIGHBOURHOOD_AXES
        assert "gain_origin" in WINDOW_AXES


class TestTheGainOriginIsReadFromTheWindowsEnd:
    """Partial knowledge split by what made its gains; the rest in a band of their own."""

    @pytest.mark.parametrize("category", [Category.NO_KNOWLEDGE, Category.LIMITED_KNOWLEDGE])
    def test_a_target_that_is_not_partial_knowledge_needs_no_graph_only_aspects(
        self, category: Category
    ) -> None:
        for graph_only in (None, frozenset(), frozenset("PFC")):
            got = gain_origin_for(category, Aspect.BIOLOGICAL_PROCESS, graph_only)
            assert got is GainOrigin.NOT_PARTIAL_KNOWLEDGE

    def test_a_partial_knowledge_target_is_graph_only_in_the_aspects_its_window_keeps(
        self,
    ) -> None:
        graph_only = frozenset("P")
        pk = Category.PARTIAL_KNOWLEDGE
        assert gain_origin_for(pk, Aspect.BIOLOGICAL_PROCESS, graph_only) is GainOrigin.GRAPH_ONLY
        assert (
            gain_origin_for(pk, Aspect.MOLECULAR_FUNCTION, graph_only) is GainOrigin.NEW_ANNOTATION
        )
        assert gain_origin_for(pk, Aspect.CELLULAR_COMPONENT, frozenset()) is (
            GainOrigin.NEW_ANNOTATION
        )

    def test_a_partial_knowledge_target_with_nothing_read_is_refused(self) -> None:
        """Reading "not read" as "no graph-only aspect" would file every one as new."""
        with pytest.raises(ValueError, match="none were read"):
            gain_origin_for(Category.PARTIAL_KNOWLEDGE, Aspect.MOLECULAR_FUNCTION, None)

    @pytest.mark.parametrize(
        ("cell", "expected"),
        [
            ("PK:BPO", GainOrigin.GRAPH_ONLY),
            ("PK:MFO", GainOrigin.NEW_ANNOTATION),
            ("PK:CCO", GainOrigin.GRAPH_ONLY),
            ("NK:BPO", GainOrigin.NOT_PARTIAL_KNOWLEDGE),
            ("LK:CCO", GainOrigin.NOT_PARTIAL_KNOWLEDGE),
        ],
    )
    def test_an_evaluator_cell_names_the_category_and_the_aspect(
        self, cell: str, expected: GainOrigin
    ) -> None:
        assert gain_origin_in_cell(cell, frozenset("PC")) is expected

    def test_the_category_alone_places_every_target_but_partial_knowledge(self) -> None:
        def placed(category: str) -> Stratum:
            return stratum_for(
                category=category,
                aspect="F",
                residues=300,
                identity=95.0,
                coverage=100.0,
                retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
            )

        assert placed("NK").gain_origin is GainOrigin.NOT_PARTIAL_KNOWLEDGE
        assert placed("LK").gain_origin is GainOrigin.NOT_PARTIAL_KNOWLEDGE
        assert placed("PK").gain_origin is None
        assert with_gain_origin(placed("PK"), frozenset("F")).gain_origin is GainOrigin.GRAPH_ONLY
        assert with_gain_origin(placed("PK"), frozenset("P")).gain_origin is (
            GainOrigin.NEW_ANNOTATION
        )
        assert with_gain_origin(placed("NK"), None).gain_origin is (
            GainOrigin.NOT_PARTIAL_KNOWLEDGE
        )

    def test_a_table_that_asks_for_an_axis_not_read_is_refused(self) -> None:
        from protea.core.operations._evaluate_prediction_set_strata import project

        s = stratum_for(
            category="PK",
            aspect="F",
            residues=300,
            identity=95.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=None, donor_is_experimental=None),
        )
        assert project(s, ["category", "length"]) == (Category.PARTIAL_KNOWLEDGE, LengthBand.SHORT)
        with pytest.raises(ValueError, match="not placed on the axes"):
            project(s, ["category", "gain_origin"])
        assert project(with_gain_origin(s, frozenset()), ["gain_origin"]) == (
            GainOrigin.NEW_ANNOTATION,
        )


class TestPoolingIsRefusedRatherThanDiscouraged:
    def _stratum(self, category: str = "NK") -> Stratum:
        return stratum_for(
            category=category,
            aspect="P",
            residues=100,
            identity=50.0,
            coverage=100.0,
            retrieval=Neighbourhood(best_identity=50.0, donor_is_experimental=True),
        )

    def test_an_empty_report_raises(self) -> None:
        with pytest.raises(UnstratifiedResultError, match="no stratum was reported"):
            assert_stratified({}, context="the headline")

    def test_a_report_naming_a_stratum_passes(self) -> None:
        assert_stratified({self._stratum(): 0.5}, context="the headline")

    def test_combining_without_populations_raises(self) -> None:
        """The population sizes are what make it a mean of the population."""
        with pytest.raises(UnstratifiedResultError, match="no population size"):
            pooled_mean({self._stratum(): 0.5}, {}, context="the headline")

    def test_the_mean_is_weighted_by_population(self) -> None:
        big, small = self._stratum("NK"), self._stratum("PK")
        got = pooled_mean({big: 0.2, small: 0.8}, {big: 900, small: 100}, context="c")
        assert got == pytest.approx(0.26)

    def test_it_differs_from_the_unweighted_mean(self) -> None:
        """The whole point: the unweighted mean promotes the smallest stratum."""
        big, small = self._stratum("NK"), self._stratum("PK")
        weighted = pooled_mean({big: 0.2, small: 0.8}, {big: 900, small: 100}, context="c")
        assert weighted != pytest.approx((0.2 + 0.8) / 2)

    def test_an_empty_population_raises_rather_than_dividing_by_zero(self) -> None:
        s = self._stratum()
        with pytest.raises(UnstratifiedResultError, match="no observations"):
            pooled_mean({s: 0.5}, {s: 0}, context="c")


class TestTaxonomyIsResolvedOverNonSelfDonors:
    """The stored relation is usable as-is; the reduction rule is the choice."""

    def test_the_five_common_relations_map_to_their_own_band(self) -> None:
        for relation in ("same", "close", "intermediate", "distant", "root-only"):
            assert taxonomy_band_for(relation).value == relation

    def test_lineal_relations_join_the_band_that_claims_least(self) -> None:
        """ancestor and descendant are 0.04 percent of donor rows each.

        Too few to carry a band, and DISTANT would overstate the separation.
        """
        assert taxonomy_band_for("ancestor") is TaxonomyBand.INTERMEDIATE
        assert taxonomy_band_for("descendant") is TaxonomyBand.INTERMEDIATE

    def test_no_donor_is_a_band_and_not_a_missing_value(self) -> None:
        assert taxonomy_band_for(None) is TaxonomyBand.NONE

    def test_an_unknown_relation_raises_rather_than_defaulting(self) -> None:
        with pytest.raises(ValueError, match="unknown taxonomic relation"):
            taxonomy_band_for("sibling")


class TestPropagationSeparatesTheZeroMassFirst:
    """53.5 percent of proteins have a gap of exactly zero, so it is a band."""

    def test_a_gap_of_zero_is_its_own_band(self) -> None:
        assert propagation_band_for(0.05, 0.05) is PropagationBand.ZERO

    def test_the_positive_tail_is_cut_at_the_fixed_boundaries(self) -> None:
        assert propagation_band_for(0.05, 0.07) is PropagationBand.NEAR
        assert propagation_band_for(0.05, 0.15) is PropagationBand.MID
        assert propagation_band_for(0.05, 0.30) is PropagationBand.FAR

    def test_no_experimental_donor_is_censored_and_not_infinite(self) -> None:
        """Right-censored at K. Folding it into FAR would invent a distance."""
        assert propagation_band_for(0.05, None) is PropagationBand.NONE
        assert propagation_band_for(None, None) is PropagationBand.NONE

    def test_a_negative_gap_means_two_different_donor_sets(self) -> None:
        with pytest.raises(ValueError, match="different donor sets"):
            propagation_band_for(0.20, 0.05)


class TestReportableStrataNamesWhatItWithholds:
    def _stratum(self, category: str = "NK") -> Stratum:
        return stratum_for(
            category=category,
            aspect="F",
            residues=400,
            identity=55.0,
            coverage=100.0,
            retrieval=Neighbourhood(
                best_identity=55.0,
                donor_is_experimental=True,
                taxonomic_relation="close",
                nearest_any=0.05,
                nearest_experimental=0.12,
            ),
        )

    def test_thin_strata_are_returned_as_withheld_rather_than_dropped(self) -> None:
        big, small = self._stratum("NK"), self._stratum("LK")
        reportable, withheld = reportable_strata({big: 120, small: 4}, min_population=30)
        assert reportable == (big,)
        assert withheld == (small,)

    def test_both_halves_are_in_canonical_order(self) -> None:
        a, b = self._stratum("NK"), self._stratum("PK")
        reportable, _ = reportable_strata({b: 50, a: 50}, min_population=1)
        assert reportable == report_order([a, b])

    def test_a_floor_below_one_is_refused(self) -> None:
        with pytest.raises(ValueError, match="at least 1"):
            reportable_strata({}, min_population=0)


def test_the_docstring_counts_the_axes_it_names() -> None:
    """The unit every result is reported for must not miscount itself.

    It read "six axes" while the tuple carried seven fields and ``__str__``
    printed all seven. A number in prose cannot be checked, so it drifted; this
    reads the number out of the sentence and compares it with the tuple, which
    makes the next drift a failing test instead of a sentence nobody re-reads.
    """
    import re

    from protea.core.strata import Stratum

    words = {"six": 6, "seven": 7, "eight": 8, "nine": 9}
    doc = Stratum.__doc__ or ""
    match = re.search(r"\b(six|seven|eight|nine)\b\s+axes", doc)
    assert match, f"the Stratum docstring no longer states how many axes it has: {doc[:80]!r}"
    assert words[match.group(1)] == len(Stratum._fields), (
        f"the docstring says {match.group(1)} axes and the tuple has "
        f"{len(Stratum._fields)}: {list(Stratum._fields)}"
    )
