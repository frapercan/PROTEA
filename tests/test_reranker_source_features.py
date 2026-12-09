"""The source families of the trees over the sources, computed on a synthetic window.

Four candidates of one window and a stack shaped like the regime calibration's
first version: the own annotations over the recipe's channels (a channel mask per
row), the homology vote split into its truth and curated channels, the nearest
neighbour's phylogenetic channel and the term-frequency prior. Every column is
checked against the value the contract's ``FeatureDoc`` defines for that row, by
hand. Cells a sub-source does not propose hold 0.99, which no column may read.
"""

from __future__ import annotations

import math

import numpy as np
import pytest
from protea_contracts import CATEGORICAL_FEATURES, FEATURE_FAMILIES
from protea_contracts.feature_docs import FEATURE_DOCS, FeatureStatus

from protea.core.cut_photo.channels import CHANNELS
from protea.core.reranker_sources.columns import (
    SOURCE_CATEGORICAL_COLUMNS,
    SOURCE_FEATURE_COLUMNS,
    SOURCE_FEATURE_FAMILIES,
    SOURCES,
    declared_absent_source_fields,
)
from protea.core.reranker_sources.features import (
    BANDS,
    LOG10_EVALUE_FLOOR,
    ROUTES,
    SEVERAL_CHANNELS,
    DonorColumns,
    HomologyColumns,
    SourceRows,
    SourceRowsRefused,
    SubSource,
    source_features,
)

NAN = math.nan
#: What a cell no sub-source proposes holds: a value no column may read.
UNREAD = 0.99

OWN = SubSource("own_annotations:recipe_channels", "own_annotations", SEVERAL_CHANNELS)
VOTE_TRUTH = SubSource("homology_vote:truth", "homology_vote", "truth")
VOTE_CURATED = SubSource("homology_vote:curated", "homology_vote", "curated")
NEIGHBOUR = SubSource("nearest_neighbour:phylogenetic", "neighbor", "phylogenetic")
PRIOR = SubSource("prior:truth", "term_frequency", "truth")
STACK = (OWN, VOTE_TRUTH, VOTE_CURATED, NEIGHBOUR, PRIOR)


def _bit(channel: str) -> int:
    return 1 << CHANNELS.index(channel)


def _band(value: str) -> int:
    return BANDS.index(value)


def _route(value: str) -> int:
    return ROUTES.index(value)


def _rows(**over: object) -> SourceRows:
    """The window's four candidates; ``over`` replaces any field."""
    u = UNREAD
    fields: dict[str, object] = {
        "sub_sources": STACK,
        "calibrated": np.array(
            [
                [0.9, 0.6, 0.8, 0.3, 0.05],
                [u, u, u, u, 0.02],
                [u, 0.7, 0.7, u, 0.01],
                [0.95, u, u, 0.4, 0.03],
            ]
        ),
        "proposed": np.array(
            [
                [True, True, True, True, True],
                [False, False, False, False, True],
                [False, True, True, False, True],
                [True, False, False, True, True],
            ]
        ),
        "raw": np.array(
            [
                [1.0, 0.5, 0.7, 0.25, 0.01],
                [u, u, u, u, 0.004],
                [u, 0.4, 0.9, u, 0.002],
                [1.0, u, u, 0.33, 0.006],
            ]
        ),
        "placement_band": np.array([_band("60-90"), _band("<=30"), _band(">90"), _band("none")]),
        "information_accretion": np.array([1.5, 0.0, 3.2, 0.7]),
        "channel_masks": {
            OWN.label: np.array(
                [
                    _bit("truth") | _bit("curated"),
                    0,
                    0,
                    _bit("signature_electronic") | _bit("orthology_electronic"),
                ]
            )
        },
        "homology": {
            VOTE_TRUTH.label: HomologyColumns(
                identity_local=np.array([0.55, NAN, 1.0, NAN]),
                identity_global=np.array([0.5, NAN, 1.0, NAN]),
                bits=np.array([200.0, NAN, 650.0, NAN]),
                evalue=np.array([1e-50, NAN, NAN, NAN]),
                twin=np.array([0.0, 0.0, 1.0, 0.0]),
                total_weight=np.array([12.0, NAN, 30.0, NAN]),
                hits_carrying=np.array([3.0, NAN, 5.0, NAN]),
            ),
            VOTE_CURATED.label: HomologyColumns(
                identity_local=np.array([0.42, NAN, 0.9, NAN]),
                identity_global=np.array([0.4, NAN, 0.85, NAN]),
                bits=np.array([150.0, NAN, 400.0, NAN]),
                evalue=np.array([0.0, NAN, 1e-5, NAN]),
                twin=np.array([0.0, 0.0, 0.0, 0.0]),
                total_weight=np.array([12.0, NAN, 30.0, NAN]),
                hits_carrying=np.array([2.0, NAN, 4.0, NAN]),
            ),
        },
        "donors": {
            VOTE_TRUTH.label: DonorColumns(
                route=np.array([_route("experimental"), -1, _route("reviewed"), -1]),
                band=np.array([_band("30-60"), -1, _band(">90"), -1]),
            ),
            VOTE_CURATED.label: DonorColumns(
                route=np.array([_route("curated_inference"), -1, _route("experimental"), -1]),
                band=np.array([_band("30-60"), -1, _band("60-90"), -1]),
            ),
            NEIGHBOUR.label: DonorColumns(
                route=np.array([_route("uniref_neighbour"), -1, -1, _route("uniref_neighbour")]),
                band=np.array([_band("<=30"), -1, -1, _band("none")]),
            ),
        },
    }
    fields.update(over)
    return SourceRows(**fields)  # type: ignore[arg-type]


def _same(actual: np.ndarray, expected: list[object]) -> None:
    assert len(actual) == len(expected)
    for got, want in zip(actual.tolist(), expected, strict=True):
        if isinstance(want, float) and math.isnan(want):
            assert isinstance(got, float) and math.isnan(got), (got, want)
        elif isinstance(want, float):
            assert got == pytest.approx(want), (got, want)
        else:
            assert got == want, (got, want)


class TestTheColumnsAreTheContracts:
    def test_the_nine_families_and_their_57_columns(self) -> None:
        assert set(SOURCE_FEATURE_FAMILIES) <= FEATURE_FAMILIES.keys()
        expected = [c for f in SOURCE_FEATURE_FAMILIES for c in FEATURE_FAMILIES[f]]
        assert list(SOURCE_FEATURE_COLUMNS) == expected and len(expected) == 57
        assert len(set(expected)) == 57
        assert set(SOURCE_CATEGORICAL_COLUMNS) == set(expected) & set(CATEGORICAL_FEATURES)
        assert len(SOURCE_CATEGORICAL_COLUMNS) == 6

    def test_every_column_is_documented_declared_absent_and_produced_here(self) -> None:
        for column in SOURCE_FEATURE_COLUMNS:
            doc = FEATURE_DOCS[column]
            assert doc.status is FeatureStatus.DECLARED_ABSENT
            assert doc.producer.startswith("protea.core.reranker_sources.features.source_features")

    def test_the_thirteen_sources(self) -> None:
        assert len(SOURCES) == 13
        assert SOURCES[:3] == ("own_annotations", "homology_vote", "neighbor")
        assert SOURCES[-3:] == ("theme_count_map", "residue_words_neighbor", "theme_mass_neighbor")

    def test_the_declared_absent_record(self) -> None:
        fields = declared_absent_source_fields()
        assert list(fields) == list(SOURCE_FEATURE_COLUMNS)
        for column, value in fields.items():
            if column in SOURCE_CATEGORICAL_COLUMNS:
                assert value is None
            else:
                assert isinstance(value, float) and math.isnan(value)

    def test_the_output_has_every_column_with_its_type(self) -> None:
        out = source_features(_rows())
        assert list(out) == list(SOURCE_FEATURE_COLUMNS)
        for column, values in out.items():
            assert values.shape == (4,)
            kind = object if column in SOURCE_CATEGORICAL_COLUMNS else np.float64
            assert values.dtype == kind, column


class TestEachColumnOnTheSyntheticWindow:
    def test_calibrated_raw_and_presence(self) -> None:
        out = source_features(_rows())
        _same(out["calibrated_own_annotations"], [0.9, 0.0, 0.0, 0.95])
        _same(out["present_own_annotations"], [1.0, 0.0, 0.0, 1.0])
        _same(out["calibrated_homology_vote"], [0.8, 0.0, 0.7, 0.0])
        # the tie of row 2 goes to the first sub-source in the stack's order, truth
        _same(out["raw_homology_vote"], [0.7, NAN, 0.4, NAN])
        _same(out["present_homology_vote"], [1.0, 0.0, 1.0, 0.0])
        _same(out["calibrated_neighbor"], [0.3, 0.0, 0.0, 0.4])
        _same(out["raw_neighbor"], [0.25, NAN, NAN, 0.33])
        _same(out["present_neighbor"], [1.0, 0.0, 0.0, 1.0])
        _same(out["calibrated_term_frequency"], [0.05, 0.02, 0.01, 0.03])
        _same(out["raw_term_frequency"], [0.01, 0.004, 0.002, 0.006])
        _same(out["sources_proposing"], [4.0, 1.0, 2.0, 3.0])

    def test_a_source_outside_the_stack_is_missing_not_zero(self) -> None:
        out = source_features(_rows())
        for source in SOURCES[4:]:
            for prefix in ("calibrated", "raw", "present"):
                column = f"{prefix}_{source}"
                if column in out:
                    _same(out[column], [NAN] * 4)

    def test_the_channels(self) -> None:
        out = source_features(_rows())
        # truth and curated recorded: the first; signature_electronic is not read
        _same(out["channel_own_annotations"], ["truth", None, None, "orthology_electronic"])
        _same(out["channels_proposing_own_annotations"], [2.0, 0.0, 0.0, 1.0])
        _same(out["channel_homology_vote"], ["curated", None, "truth", None])
        _same(out["channels_proposing_homology_vote"], [2.0, 0.0, 2.0, 0.0])
        _same(out["channel_neighbor"], ["phylogenetic", None, None, "phylogenetic"])
        _same(out["channels_proposing_neighbor"], [1.0, 0.0, 0.0, 1.0])

    def test_a_sub_source_of_several_channels_without_masks_reads_recipe_channels(self) -> None:
        out = source_features(_rows(channel_masks={}))
        _same(out["channel_own_annotations"], [SEVERAL_CHANNELS, None, None, SEVERAL_CHANNELS])
        _same(out["channels_proposing_own_annotations"], [1.0, 0.0, 0.0, 1.0])

    def test_the_homology_evidence_of_the_winning_vote(self) -> None:
        out = source_features(_rows())
        _same(out["homology_identity_local"], [0.42, NAN, 1.0, NAN])
        _same(out["homology_identity_global"], [0.4, NAN, 1.0, NAN])
        _same(out["homology_bits"], [150.0, NAN, 650.0, NAN])
        # an e-value of zero and a twin read the floor
        _same(out["homology_log10_evalue"], [LOG10_EVALUE_FLOOR, NAN, LOG10_EVALUE_FLOOR, NAN])
        _same(out["homology_total_weight"], [12.0, NAN, 30.0, NAN])
        _same(out["homology_hits_carrying"], [2.0, NAN, 5.0, NAN])
        _same(out["homology_twin"], [0.0, NAN, 1.0, NAN])

    def test_an_evalue_reads_its_decimal_logarithm(self) -> None:
        rows = _rows()
        curated = rows.homology[VOTE_CURATED.label]
        evidence = HomologyColumns(
            **{**curated.__dict__, "evalue": np.array([1e-5, NAN, NAN, NAN])}
        )
        out = source_features(_rows(homology={**rows.homology, VOTE_CURATED.label: evidence}))
        assert out["homology_log10_evalue"][0] == pytest.approx(-5.0)

    def test_the_donor(self) -> None:
        out = source_features(_rows())
        _same(out["donor_route"], ["curated_inference", "no_donor", "reviewed", "uniref_neighbour"])
        # no donor proposes row 1: the protein's placement band
        _same(out["donor_identity_band"], ["30-60", "<=30", ">90", "none"])

    def test_the_calibrated_maximum(self) -> None:
        out = source_features(_rows())
        _same(out["maximum_calibrated"], [0.9, 0.02, 0.7, 0.95])
        _same(
            out["maximum_winner"],
            ["own_annotations", "term_frequency", "homology_vote", "own_annotations"],
        )
        # a tie leaves the other sub-source as the runner-up; one proposer leaves none
        _same(out["maximum_runner_up"], [0.8, NAN, 0.7, 0.4])

    def test_the_information_accretion_is_the_tables(self) -> None:
        _same(source_features(_rows())["information_accretion"], [1.5, 0.0, 3.2, 0.7])


class TestAStackWithoutVotesOrDonors:
    def test_the_vote_and_donor_columns_are_missing_and_the_band_is_the_placement(self) -> None:
        rows = _rows()
        keep = [0, 4]
        out = source_features(
            SourceRows(
                sub_sources=(OWN, PRIOR),
                calibrated=rows.calibrated[:, keep],
                proposed=rows.proposed[:, keep],
                raw=rows.raw[:, keep],
                placement_band=rows.placement_band,
                information_accretion=rows.information_accretion,
                channel_masks=rows.channel_masks,
            )
        )
        _same(out["calibrated_homology_vote"], [NAN] * 4)
        _same(out["channel_homology_vote"], [None] * 4)
        _same(out["channels_proposing_neighbor"], [NAN] * 4)
        _same(out["homology_identity_local"], [NAN] * 4)
        _same(out["donor_route"], ["no_donor"] * 4)
        _same(out["donor_identity_band"], ["60-90", "<=30", ">90", "none"])
        _same(out["sources_proposing"], [2.0, 1.0, 1.0, 2.0])

    def test_an_empty_batch_gives_empty_columns(self) -> None:
        rows = _rows()
        out = source_features(
            SourceRows(
                sub_sources=(PRIOR,),
                calibrated=np.zeros((0, 1)),
                proposed=np.zeros((0, 1), dtype=bool),
                raw=np.zeros((0, 1)),
                placement_band=np.zeros(0, dtype=np.int64),
                information_accretion=np.zeros(0),
            )
        )
        assert list(out) == list(SOURCE_FEATURE_COLUMNS)
        assert all(values.shape == (0,) for values in out.values())
        assert rows.n == 4


class TestReadingsThatCannotBeAWindowAreRefused:
    @pytest.mark.parametrize(
        ("over", "reason"),
        [
            ({"sub_sources": (OWN, OWN, VOTE_CURATED, NEIGHBOUR, PRIOR)}, "names two"),
            (
                {
                    "sub_sources": (
                        OWN,
                        VOTE_TRUTH,
                        VOTE_CURATED,
                        NEIGHBOUR,
                        SubSource("x", "x", "truth"),
                    )
                },
                "is not one of",
            ),
            (
                {
                    "sub_sources": (
                        OWN,
                        VOTE_TRUTH,
                        VOTE_CURATED,
                        NEIGHBOUR,
                        SubSource("p", "term_frequency", "x"),
                    )
                },
                "is not a channel",
            ),
            ({"raw": np.zeros((4, 4))}, "raw is"),
            ({"placement_band": np.zeros(3, dtype=np.int64)}, "placement_band has"),
            ({"proposed": np.ones((4, 5))}, "not bool"),
            ({"proposed": np.zeros((4, 5), dtype=bool)}, "no sub-source proposes"),
            ({"channel_masks": {PRIOR.label: np.zeros(4)}}, "only a sub-source of several"),
            ({"channel_masks": {OWN.label: np.zeros(3)}}, "channel mask has"),
            ({"homology": {}}, "needs its evidence"),
            ({"donors": {}}, "needs its donors"),
        ],
    )
    def test_refused(self, over: dict[str, object], reason: str) -> None:
        with pytest.raises(SourceRowsRefused, match=reason):
            _rows(**over)

    def test_a_winning_donor_without_a_route_is_refused(self) -> None:
        rows = _rows()
        donors = {
            **rows.donors,
            VOTE_CURATED.label: DonorColumns(
                route=np.array([-1, -1, 0, -1]), band=rows.donors[VOTE_CURATED.label].band
            ),
        }
        with pytest.raises(SourceRowsRefused, match="names no donor route or band"):
            source_features(_rows(donors=donors))
