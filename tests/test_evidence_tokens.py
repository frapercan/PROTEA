"""The evidence tokens' pure pieces, on hand-built windows (rung 11b, WP-28).

- the tokens of a synthetic batch equal a hand-built table, every evidence channel kept
  (a signature-electronic row is a token, tagged so, outside the rows behind the score);
- no query is its own donor, nor any row's closest donor; a donor named twice is refused;
  the closest donor splits the ledger;
- a token's links are the support its row's restored score carries;
- the trees' columns (every one but the information accretion), recomputed from the records
  and the scores with the trees' own functions, equal the trees' columns on a synthetic
  window, whole or slice by slice, and a changed score is a difference;
- the extras' tables (own summary, donor detail, expansion, pair alignments, parity tables)
  and the classes every file carries;
- the trees' export's rows and the rows read are held equal, in order.
"""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from protea.core.evidence_tokens import (
    EXTRAS,
    FILE_CLASSES,
    NEIGHBOUR_TOKENS,
    OTHER_NEIGHBOUR_DONORS,
    RETRIEVAL_DEPTH_DONORS,
    SAME_AS_TREES,
    extra_class,
    files_of,
)
from protea.core.evidence_tokens.alignments import (
    ALIGNED_FROM,
    ALIGNMENT_COLUMNS,
    PairAlignmentsRefused,
    computed,
    from_file,
)
from protea.core.evidence_tokens.coverage import TOKEN_FIELDS, Tally
from protea.core.evidence_tokens.donor_detail import donor_detail
from protea.core.evidence_tokens.expansion import children_of, expanded_rows
from protea.core.evidence_tokens.links import Closure, codes_of, links, pair_keys, reached
from protea.core.evidence_tokens.own_summary import SUMMARY_CHANNELS, own_summary
from protea.core.evidence_tokens.recompute import (
    COMPARED_COLUMNS,
    HOMOLOGY_VALUES,
    CandidateScores,
    Records,
    WinnerColumns,
    band_codes,
    differences,
    recomputed_columns,
    route_codes,
)
from protea.core.evidence_tokens.tokens import (
    homology_tokens,
    known_leaves,
    neighbour_tokens,
    own_tokens,
    policy_admits,
)
from protea.core.hierarchy_restoration import Ancestry
from protea.core.operating_point.hierarchy import restore_with_counts
from protea.core.operations._calibration_attribute_columns import inheriting_rows
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import Vocabulary
from protea.core.operations._evidence_token_extras import by_accession
from protea.core.operations._evidence_token_reads import entries_of
from protea.core.operations._evidence_token_sources import split_closest
from protea.core.operations._evidence_token_window import _same_rows
from protea.core.operations.run_own_annotations import RECIPE_OWN_CHANNELS
from protea.core.reranker_sources.encoding import as_floats
from protea.core.reranker_sources.features import (
    BANDS,
    ROUTES,
    DonorColumns,
    HomologyColumns,
    SourceRows,
    SubSource,
    source_features,
)
from protea.core.row_alignment import RowAlignmentError

ROOT, MIDDLE, LEAF, SIDE = "GO:0000001", "GO:0000002", "GO:0000003", "GO:0000004"
#: ROOT above MIDDLE above LEAF; SIDE under ROOT; an alternative id of LEAF.
ANCESTRY = Ancestry(
    terms=(ROOT, MIDDLE, LEAF, SIDE),
    ancestors=(
        np.array([0]),
        np.array([0, 1]),
        np.array([0, 1, 2]),
        np.array([0, 3]),
    ),
    primaries={"GO:0000099": (LEAF,)},
)


def _closure() -> Closure:
    return Closure.of(ANCESTRY, [*ANCESTRY.terms, *ANCESTRY.primaries])


# --- tokens -----------------------------------------------------------------------------


def test_neighbour_tokens_are_one_per_donor_row_of_every_channel() -> None:
    entries = pd.DataFrame(
        {
            "accession": ["Q1", "Q1"],
            "go_id": [LEAF, SIDE],
            "donor": ["D1", "D2"],
            "rank": [1, 2],
            "sequence_rank": [1, 2],
            "distance": [0.1, 0.2],
            "route": ["experimental", "reviewed"],
            "identity_band": [">90", "60-90"],
            "raw_score": [0.9, np.nan],
            "sub_source": "neighbour-truth",
        }
    )
    rows = pd.DataFrame(
        {
            "donor": ["D1", "D1", "D3"],
            "go_id": [LEAF, LEAF, LEAF],
            "evidence_code": ["IDA", "IEA", "IDA"],
            "db_reference": ["PMID:1", "GO_REF:0000002", "PMID:2"],
            "evidence_channel": ["truth", "signature_electronic", "truth"],
        }
    )
    found = neighbour_tokens(entries, rows, {"evidence_channels": ["truth"]})
    expected = [
        ("Q1", LEAF, "D1", "IDA", "truth", True),
        ("Q1", LEAF, "D1", "IEA", "signature_electronic", False),
        ("Q1", SIDE, "D2", None, None, True),
    ]
    columns = ["accession", "go_id", "donor", "evidence_code", "evidence_channel"]
    got = [
        (*(None if pd.isna(v) else v for v in row[:-1]), bool(row[-1]))
        for row in found[[*columns, "behind_the_score"]].itertuples(index=False)
    ]
    assert got == expected


def test_a_donor_serves_every_query_and_an_entry_listed_twice_is_refused() -> None:
    entries = pd.DataFrame(
        {
            "accession": ["Q1", "Q2"],
            "go_id": [LEAF, LEAF],
            "donor": ["D1", "D1"],
            "rank": [1, 3],
            "sequence_rank": [1, 2],
            "distance": [0.1, 0.3],
            "route": ["experimental", "experimental"],
            "identity_band": [">90", "30-60"],
            "raw_score": [0.9, 0.4],
            "sub_source": "neighbour-truth",
        }
    )
    rows = pd.DataFrame(
        {
            "donor": ["D1", "D1"],
            "go_id": [LEAF, LEAF],
            "evidence_code": ["IDA", "TAS"],
            "db_reference": ["PMID:1", "PMID:3"],
            "evidence_channel": ["truth", "curated"],
        }
    )
    found = neighbour_tokens(entries, rows, None)
    assert found[["accession", "evidence_code", "rank"]].values.tolist() == [
        ["Q1", "IDA", 1],
        ["Q1", "TAS", 1],
        ["Q2", "IDA", 3],
        ["Q2", "TAS", 3],
    ]
    assert found["behind_the_score"].all()
    with pytest.raises(RowAlignmentError, match="listed twice"):
        neighbour_tokens(pd.concat([entries, entries.iloc[[0]]], ignore_index=True), rows, None)


def test_members_are_read_by_accession_a_missing_value_as_none_and_a_repeat_refused() -> None:
    found = pd.DataFrame(
        [("P1", 9606, "m1"), ("P2", None, "m2")], columns=["accession", "taxon_id", "md5"]
    )
    assert by_accession(found, "taxon_id") == {"P1": 9606, "P2": None}
    assert by_accession(found, "md5") == {"P1": "m1", "P2": "m2"}
    with pytest.raises(RowAlignmentError):
        by_accession(pd.concat([found, found.iloc[[0]]], ignore_index=True), "md5")


def test_a_signature_electronic_row_is_a_token_tagged_so_and_not_behind_the_score() -> None:
    channel = "signature_electronic"
    rows = pd.DataFrame(
        {
            "accession": ["Q1", "Q1", "Q1"],
            "go_id": [LEAF, SIDE, SIDE],
            "evidence_channel": [channel, "truth", "truth"],
            "negated": [False, False, True],
        }
    )
    found = own_tokens(rows, frozenset(RECIPE_OWN_CHANNELS))
    assert found[["go_id", "evidence_channel", "behind_the_score"]].values.tolist() == [
        [LEAF, "signature_electronic", False],
        [SIDE, "truth", False],
    ]


def test_a_policy_admits_as_the_retrieval_did() -> None:
    rows = pd.DataFrame(
        {
            "evidence_code": ["IDA", "IEA", "TAS", None],
            "db_reference": ["PMID:1", "GO_REF:0000002", "Reactome:R-1", None],
            "evidence_channel": ["truth", "signature_electronic", "curated", None],
        }
    )
    every = policy_admits(rows, None)
    assert every.tolist() == [True] * 4
    policy = {"evidence_codes": ["IDA", "TAS"], "exclude_reference_prefixes": ["Reactome:"]}
    assert policy_admits(rows, policy).tolist() == [True, False, False, True]


def test_a_channel_policy_admits_the_rows_of_its_channels_and_every_entry_without_a_row() -> None:
    rows = pd.DataFrame(
        {
            "evidence_code": ["IDA", "IEA", "TAS", "IEA", None],
            "db_reference": ["PMID:1", "GO_REF:0000002", "PMID:2", "GO_REF:0000107", None],
            "evidence_channel": ["truth", "signature_electronic", "curated", None, None],
        }
    )
    truth = {"evidence_channels": ["truth"]}
    assert policy_admits(rows, truth).tolist() == [True, False, False, False, True]
    two = {"evidence_channels": ["truth", "curated"]}
    assert policy_admits(rows, two).tolist() == [True, False, True, False, True]
    # Every restriction applies: the channel and the codes together.
    both = {"evidence_channels": ["truth", "curated"], "evidence_codes": ["TAS"]}
    assert policy_admits(rows, both).tolist() == [False, False, True, False, True]
    # A row the channel table does not classify is admitted by no channel policy.
    assert not policy_admits(rows.iloc[[3]], {"evidence_channels": ["truth"]}).any()


def test_homology_tokens_are_every_evidence_row_of_the_sets_channel() -> None:
    evidence = pd.DataFrame({"accession": ["Q1"], "go_id": [LEAF]})
    found = homology_tokens(evidence, "truth")
    assert found["evidence_channel"].tolist() == ["truth"]
    assert found["behind_the_score"].tolist() == [True]
    assert homology_tokens(evidence, None)["evidence_channel"].tolist() == [None]


# --- ledgers --------------------------------------------------------------------------


def _ledger_row(query: str, donors: list[str] | None) -> tuple:
    if donors is None:
        return (query, LEAF, "D9", 3, 2, 0.4, None, None, None, None)
    ranks = list(range(1, len(donors) + 1))
    return (query, LEAF, donors[0], 1, 1, 0.1, donors, ranks, ranks, [0.1 * r for r in ranks])


def test_no_query_is_its_own_donor() -> None:
    entries = entries_of([_ledger_row("Q1", ["D1", "D2"]), _ledger_row("Q2", None)], "set")
    assert entries[["accession", "donor", "rank"]].values.tolist() == [
        ["Q1", "D1", 1],
        ["Q1", "D2", 2],
        ["Q2", "D9", 3],
    ]
    with pytest.raises(CalibrationRefused, match="own donor"):
        entries_of([_ledger_row("Q1", ["D1", "Q1"])], "set")


def test_a_ledger_naming_a_donor_twice_for_a_row_is_refused() -> None:
    with pytest.raises(CalibrationRefused, match="names donor D1 twice for Q1"):
        entries_of([_ledger_row("Q1", ["D1", "D2", "D1"])], "set")
    with pytest.raises(CalibrationRefused, match="twice"):
        entries_of([_ledger_row("Q1", ["D1"]), _ledger_row("Q1", ["D1"])], "set")
    # One donor behind two terms, or two queries, is two entries.
    found = entries_of([_ledger_row("Q1", ["D1"]), _ledger_row("Q2", ["D1"])], "set")
    assert found["donor"].tolist() == ["D1", "D1"]


def test_the_closest_donor_splits_the_ledger() -> None:
    entries = entries_of([_ledger_row("Q1", ["D1", "D2", "D3"])], "set")
    first, others, added = split_closest(entries, {("Q1", LEAF): "D2", ("Q2", LEAF): "D7"})
    assert first[["accession", "donor"]].values.tolist() == [["Q1", "D2"], ["Q2", "D7"]]
    assert others["donor"].tolist() == ["D1", "D3"] and added == 1


def test_a_closest_donor_that_is_its_own_query_is_refused_named_or_added() -> None:
    entries = entries_of([_ledger_row("Q1", ["D1", "D2"])], "set")
    with pytest.raises(CalibrationRefused, match="their own query"):
        split_closest(entries, {("Q1", LEAF): "D1", ("Q2", LEAF): "Q2"})


# --- links ----------------------------------------------------------------------------


def test_the_links_are_the_support_of_the_restored_scores() -> None:
    closure = _closure()
    proteins: dict[str, int] = {}
    tokens = pd.DataFrame({"accession": ["Q1", "Q1", "Q2"], "go_id": [LEAF, SIDE, "GO:0000099"]})
    scores = pa.table(
        {
            "protein_accession": ["Q1", "Q1", "Q2"],
            "go_id": [LEAF, SIDE, LEAF],
            "score": [0.5, 0.4, 0.3],
        }
    )
    restored, _ = restore_with_counts(scores, ANCESTRY)
    support = np.unique(
        pair_keys(
            codes_of(restored["protein_accession"].to_numpy(zero_copy_only=False), proteins),
            closure.code(restored["go_id"].to_numpy(zero_copy_only=False)),
        )
    )
    token_proteins = codes_of(tokens["accession"].to_numpy(dtype=object), proteins)
    assert np.array_equal(reached(closure, token_proteins, tokens["go_id"].tolist()), support)
    candidates = (
        codes_of(np.array(["Q1", "Q1", "Q2"], dtype=object), proteins),
        [ROOT, MIDDLE, SIDE],
    )
    found = links(closure, candidates, (token_proteins, tokens["go_id"].tolist()))
    assert list(zip(*(a.tolist() for a in found), strict=True)) == [(0, 0), (0, 1), (1, 0)]


# --- the same information ------------------------------------------------------------

STACK = (
    SubSource("homology-truth", "homology_vote", "truth"),
    SubSource("homology-curated", "homology_vote", "curated"),
    SubSource("neighbour-truth", "neighbor", "truth"),
)
#: Each sub-source's kept restored raw rows: (protein, term, raw score).
RAW = {
    "homology-truth": [
        ("Q1", ROOT, 0.9),
        ("Q1", MIDDLE, 0.9),
        ("Q1", LEAF, 0.9),
        ("Q1", SIDE, 0.5),
        ("Q2", ROOT, 0.7),
        ("Q2", MIDDLE, 0.7),
    ],
    "homology-curated": [
        ("Q1", ROOT, 0.6),
        ("Q1", MIDDLE, 0.6),
        ("Q2", ROOT, 0.8),
        ("Q2", SIDE, 0.8),
    ],
    "neighbour-truth": [
        ("Q1", ROOT, 0.4),
        ("Q1", SIDE, 0.4),
        ("Q2", ROOT, 0.3),
        ("Q2", MIDDLE, 0.3),
    ],
}
#: Each sub-source's records: (protein, term, donor or None, route, band, evidence values).
RECORDS = {
    "homology-truth": [
        ("Q1", LEAF, "D1", "experimental", ">90", 0.95),
        ("Q1", SIDE, "D2", "reviewed", "30-60", 0.4),
        ("Q2", MIDDLE, None, "experimental", "<=30", 0.2),
        ("Q2", ROOT, "D3", "curated_inference", "60-90", 0.7),
    ],
    "homology-curated": [
        ("Q1", MIDDLE, "D4", "reviewed", "60-90", 0.65),
        ("Q2", SIDE, "D5", "experimental", ">90", 0.99),
        ("Q2", ROOT, "D6", "uniref_neighbour", "none", 0.3),
    ],
    "neighbour-truth": [
        ("Q1", SIDE, "D7", "experimental", ">90", None),
        ("Q2", MIDDLE, "D8", "reviewed", "30-60", None),
    ],
}
CANDIDATES = [
    ("Q1", ROOT),
    ("Q1", MIDDLE),
    ("Q1", LEAF),
    ("Q1", SIDE),
    ("Q2", ROOT),
    ("Q2", MIDDLE),
    ("Q2", SIDE),
]
#: Calibrated probabilities (NaN: not proposed), candidates by sub-sources.
CALIBRATED = np.array(
    [
        [0.50, 0.60, 0.20],
        [0.50, 0.40, np.nan],
        [0.70, np.nan, np.nan],
        [0.30, np.nan, 0.35],
        [0.40, 0.45, 0.10],
        [0.20, np.nan, 0.25],
        [np.nan, 0.80, np.nan],
    ]
)


def _records(label: str) -> Records:
    rows = RECORDS[label]
    raw = dict(((p, t), s) for p, t, s in RAW[label])
    values = {
        name: np.array([r[5] if r[5] is not None else np.nan for r in rows], dtype=np.float64)
        for name in HOMOLOGY_VALUES
    }
    if label.startswith("neighbour"):
        values = {}
    values["route"] = route_codes([r[3] for r in rows])
    values["band"] = band_codes([r[4] for r in rows])
    return Records(
        accessions=np.array([r[0] for r in rows], dtype=object),
        go_ids=np.array([r[1] for r in rows], dtype=object),
        raw_score=np.array([raw.get((r[0], r[1]), np.nan) for r in rows]),
        values=values,
        names_donor=np.array([r[2] is not None for r in rows]),
    )


def _scores() -> CandidateScores:
    raw = np.full(CALIBRATED.shape, np.nan)
    for j, sub in enumerate(STACK):
        held = {(p, t): s for p, t, s in RAW[sub.label]}
        raw[:, j] = [held.get(key, np.nan) for key in CANDIDATES]
    return CandidateScores(
        accessions=np.array([p for p, _ in CANDIDATES], dtype=object),
        go_ids=np.array([t for _, t in CANDIDATES], dtype=object),
        placement_band=np.array([BANDS.index("30-60")] * len(CANDIDATES), dtype=np.int64),
        calibrated=np.nan_to_num(CALIBRATED, nan=0.0),
        proposed=~np.isnan(CALIBRATED),
        raw=raw,
    )


def _read_as_the_trees_read(label: str, has_of: str) -> np.ndarray:
    """Each candidate's record, read on the raw rows as the trees' export reads it."""
    terms = Vocabulary()
    proteins: dict[str, int] = {}
    rows = RAW[label]
    keys = pair_keys(
        codes_of([p for p, _, _ in rows], proteins), np.array([terms.code(t) for _, t, _ in rows])
    )
    records = RECORDS[label]
    where = {(r[0], r[1]): i for i, r in enumerate(records)}
    own = np.array([where.get((p, t), -1) for p, t, _ in rows], dtype=np.int64)
    if has_of == "donor":
        own = np.where(own >= 0, [records[i][2] is not None for i in own], False) * (own + 1) - 1
    batch = (keys >> 32, keys & 0xFFFFFFFF, np.array([s for _, _, s in rows]))
    taken = inheriting_rows(batch, own >= 0, terms, ANCESTRY)
    by_row = np.where(taken >= 0, own[np.maximum(taken, 0)], -1)
    held = {(p, t): by_row[i] for i, (p, t, _) in enumerate(rows)}
    return np.array([held.get(key, -1) for key in CANDIDATES], dtype=np.int64)


def _trees_columns() -> dict[str, np.ndarray]:
    """The trees' columns: each sub-source's evidence and donors at every candidate."""
    homology: dict[str, HomologyColumns] = {}
    donors: dict[str, DonorColumns] = {}
    for sub in STACK:
        records = RECORDS[sub.label]
        read = _read_as_the_trees_read(sub.label, "donor")
        route = np.array([ROUTES.index(records[i][3]) if i >= 0 else -1 for i in read])
        band = np.array([BANDS.index(records[i][4]) if i >= 0 else -1 for i in read])
        donors[sub.label] = DonorColumns(route=route, band=band)
        if sub.source == "homology_vote":
            read = _read_as_the_trees_read(sub.label, "record")
            value = np.array([records[i][5] if i >= 0 else np.nan for i in read], dtype=float)
            homology[sub.label] = HomologyColumns(**dict.fromkeys(HOMOLOGY_VALUES, value))
    scores = _scores()
    return source_features(
        SourceRows(
            sub_sources=STACK,
            calibrated=scores.calibrated,
            proposed=scores.proposed,
            raw=scores.raw,
            placement_band=scores.placement_band,
            information_accretion=np.zeros(len(CANDIDATES)),
            homology=homology,
            donors=donors,
        )
    )


def test_the_record_derived_columns_are_recomputed_from_the_records() -> None:
    trees = as_floats(_trees_columns())
    records = {sub.label: _records(sub.label) for sub in STACK}
    found = recomputed_columns(STACK, _scores(), records, ANCESTRY)
    keys = [f"{p}|{t}" for p, t in CANDIDATES]
    reference = {c: trees[c] for c in COMPARED_COLUMNS}
    assert differences(found, reference, keys) == {}
    assert "information_accretion" not in COMPARED_COLUMNS and len(COMPARED_COLUMNS) == 56
    # A restored row reads its descendant's record: Q1's middle term reads the leaf's.
    assert found["homology_identity_local"][1] == 0.95
    # A record that names no donor gives its row's evidence, not its route and band.
    assert found["homology_identity_local"][5] == 0.2 and found["donor_route"][5] == "reviewed"


def test_slices_of_whole_proteins_read_what_the_whole_window_reads() -> None:
    scores = _scores()
    whole = recomputed_columns(STACK, scores, {s.label: _records(s.label) for s in STACK}, ANCESTRY)
    winners = WinnerColumns.of(STACK, scores)
    for rows in (slice(0, 4), slice(4, 7)):
        for column, sub in enumerate(STACK):
            records = _records(sub.label)
            mine = np.isin(records.accessions, np.unique(scores.accessions[rows]))
            part = Records(
                accessions=records.accessions[mine],
                go_ids=records.go_ids[mine],
                raw_score=records.raw_score[mine],
                values={k: v[mine] for k, v in records.values.items()},
                names_donor=records.names_donor[mine],
            )
            winners.fill(column, scores, part, ANCESTRY, rows)
    assert not winners.unread().any()
    sliced = winners.recomputed(STACK, scores)
    keys = [f"{p}|{t}" for p, t in CANDIDATES]
    assert differences(sliced, as_floats(whole), keys) == {}


def test_a_missing_record_is_a_counted_difference_not_a_refusal() -> None:
    records = {sub.label: _records(sub.label) for sub in STACK}
    winners = WinnerColumns.of(STACK, _scores())
    for column, sub in enumerate(STACK[:2]):
        winners.fill(column, _scores(), records[sub.label], ANCESTRY)
    assert winners.unread().any()
    found = winners.recomputed(STACK, _scores())
    trees = as_floats(_trees_columns())
    keys = [f"{p}|{t}" for p, t in CANDIDATES]
    assert "donor_route" in differences(found, {c: trees[c] for c in COMPARED_COLUMNS}, keys)


def test_a_score_that_is_not_the_trees_is_a_difference() -> None:
    trees = as_floats(_trees_columns())
    records = {sub.label: _records(sub.label) for sub in STACK}
    keys = [f"{p}|{t}" for p, t in CANDIDATES]
    reference = {c: trees[c] for c in COMPARED_COLUMNS}
    scores = _scores()
    halved = dataclasses.replace(scores, calibrated=scores.calibrated / 2)
    found = differences(recomputed_columns(STACK, halved, records, ANCESTRY), reference, keys)
    assert "maximum_calibrated" in found
    assert {c for c in found if c.startswith("calibrated_")}
    raw = dataclasses.replace(scores, raw=scores.raw / 2)
    found = differences(recomputed_columns(STACK, raw, records, ANCESTRY), reference, keys)
    assert {c for c in found if c.startswith("raw_")}


# --- extras ---------------------------------------------------------------------------


def test_the_known_leaves_and_the_rows_below_them() -> None:
    closure = _closure()
    leaves = known_leaves({"Q1": {"P": {ROOT, MIDDLE}}, "Q2": {"P": set()}}, closure)
    assert leaves == [("Q1", "P", MIDDLE)]
    children = children_of({MIDDLE: {ROOT}, LEAF: {MIDDLE}, SIDE: {ROOT}, "GO:0000005": {LEAF}})
    rows = expanded_rows([("Q1", "P", ROOT)], children, {("Q1", MIDDLE)})
    assert rows[["go_id", "depth"]].values.tolist() == [[LEAF, 2], [SIDE, 1]]
    assert expanded_rows([("Q1", "P", ROOT)], children, set(), pairs={("Q1", "F")}).empty


def test_the_own_summary_reads_the_proteins_rows_by_channel() -> None:
    candidates = pd.DataFrame(
        {
            "candidate": [0, 1, 2],
            "accession": ["Q1"] * 3,
            "aspect": ["P"] * 3,
            "go_id": [ROOT, LEAF, SIDE],
        }
    )
    rows = pd.DataFrame(
        {
            "accession": ["Q1", "Q1"],
            "aspect": ["P", "P"],
            "go_id": [MIDDLE, SIDE],
            "evidence_channel": ["curated", "signature_electronic"],
            "negated": [False, True],
        }
    )
    found = own_summary(candidates, rows, _closure())
    assert found["curated_descendant"].tolist() == [True, False, False]
    assert found["curated_ancestor"].tolist() == [False, True, False]
    assert found["negated"].tolist() == [False, False, True]
    assert "truth_term" not in found and "signature_electronic_term" in found
    assert set(SUMMARY_CHANNELS) >= {"curated", "signature_electronic"}


def test_donor_detail_reads_the_reference_size_and_the_taxa() -> None:
    tokens = pd.DataFrame(
        {
            "token_file": [NEIGHBOUR_TOKENS] * 2,
            "token": [0, 1],
            "accession": ["Q1", "Q1"],
            "donor": ["D1", "D2"],
            "evidence_code": ["IDA", None],
            "db_reference": ["PMID:1", None],
        }
    )
    found = donor_detail(tokens, {"PMID:1": 99}, {"Q1": 9606, "D1": 9606, "D2": None})
    assert found["log_reference_size"].tolist()[0] == pytest.approx(2.0)
    assert np.isnan(found["log_reference_size"].tolist()[1])
    assert found["shared_taxon"].tolist()[0] is True and found["shared_taxon"].isna().tolist()[1]


def test_the_cluster_stages_pair_alignments_are_read_when_present() -> None:
    pairs = pd.DataFrame(
        {
            "accession": ["Q1", "Q1"],
            "donor": ["D1", "D2"],
            "query_md5": ["a", "a"],
            "donor_md5": ["b", "c"],
        }
    )
    values = {name: [0.5] for name in ALIGNMENT_COLUMNS}
    table = pa.table({"query_md5": ["a"], "donor_md5": ["b"], **values})
    found = from_file(pairs, table)
    assert found["aligned"].tolist() == [True, False]
    with pytest.raises(PairAlignmentsRefused, match="no column"):
        from_file(pairs, table.drop([ALIGNMENT_COLUMNS[0]]))
    with pytest.raises(PairAlignmentsRefused, match="twice"):
        from_file(pairs, pa.concat_tables([table, table]))
    aligned = computed(
        pairs, {"a": "MK", "b": "MK"}, lambda s, t: dict.fromkeys(ALIGNED_FROM.values(), 1.0)
    )
    assert aligned["aligned"].tolist() == [True, False]
    # The values are named by the alignment they measure, read from compute_alignment's keys.
    assert ALIGNED_FROM["identity_global"] == "identity_nw"
    assert ALIGNED_FROM["gaps_percent_local"] == "gaps_pct_sw"
    assert not [c for c in ALIGNMENT_COLUMNS if c.endswith(("_nw", "_sw")) or "pct" in c]


def test_the_exports_rows_and_the_rows_read_are_the_same_rows_in_order() -> None:
    window = SimpleNamespace(
        accessions=np.array(["Q1", "Q2"], dtype=object),
        aspects=np.array(["P", "P"], dtype=object),
        go_ids=np.array([LEAF, MIDDLE], dtype=object),
        side=SimpleNamespace(window=SimpleNamespace(id="window")),
    )
    same = pa.table({"accession": ["Q1", "Q2"], "aspect": ["P", "P"], "go_id": [LEAF, MIDDLE]})
    _same_rows(window, same)
    swapped = pa.table({"accession": ["Q2", "Q1"], "aspect": ["P", "P"], "go_id": [LEAF, MIDDLE]})
    with pytest.raises(CalibrationRefused, match="column accession"):
        _same_rows(window, swapped)
    with pytest.raises(CalibrationRefused, match="1 against 2"):
        _same_rows(window, same.slice(0, 1))
    other = pa.table({"accession": ["Q1", "Q2"], "aspect": ["P", "P"], "go_id": [LEAF, ROOT]})
    with pytest.raises(CalibrationRefused, match="column go_id"):
        _same_rows(window, other)


def test_every_file_carries_its_class() -> None:
    assert set(files_of(())) == {n for n, c in FILE_CLASSES.items() if c == SAME_AS_TREES}
    every = files_of(EXTRAS)
    assert set(every) == set(FILE_CLASSES)
    assert FILE_CLASSES[RETRIEVAL_DEPTH_DONORS] == extra_class("retrieval_depth_donors")
    assert FILE_CLASSES[OTHER_NEIGHBOUR_DONORS] == extra_class("other_neighbour_donors")
    with pytest.raises(ValueError, match="not an extra"):
        extra_class("term_codes")


def test_a_parity_table_counts_its_tokens_by_stratum() -> None:
    tally = Tally("own_tokens", "token", TOKEN_FIELDS["own_tokens"])
    tally.add(
        pd.DataFrame(
            {"evidence_channel": ["truth", "curated", None], "stratum": ["NK:BPO", "NK:BPO", None]}
        )
    )
    tally.add(pd.DataFrame({"evidence_channel": ["truth"], "stratum": ["LK:MFO"]}))
    document = tally.document("window")
    strata = document["windows"]["window"]
    assert strata["NK:BPO"]["units"] == 2 and strata["LK:MFO"]["units"] == 1
    assert strata["NK:BPO"]["categories"]["evidence_channel"] == {"curated": 1, "truth": 1}
