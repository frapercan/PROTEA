"""The calibration fits' columns give, bit for bit, what the row-object code they replace gave.

Differential tests: each piece of the columnar fit is run beside the code it replaces on
random inputs built to hit its edge cases (ties, repeated rows, unknown terms, keys first
seen in a later batch or window, more rows than a row group), and the two must agree
exactly:

- a row without a donor of its own takes its highest-scoring descendant's donor, the
  smallest term on a tie: :func:`inheriting_rows` against :func:`inherited`, the rule the
  applies read;
- rung 8's rows side by side: :func:`coded_side_by_side` against :func:`side_by_side`;
- a window's scoring rows, their fitting flags and labels, and the numbering of their
  stratum keys in order of first appearance over windows and batches:
  :func:`scoring_columns` and :class:`StratumKeys` against the list code the fit used
  before them (``benchmark_rows``, ``scoring_slice`` and ``SourceSlices.frame`` at
  63529a51, written out below as :func:`_kept_as_lists`);
- the out-of-fold artifact written from ordered batches, row group by row group:
  :func:`ordered_artifact_bytes` against :func:`artifact_bytes`, over more rows than a row
  group holds.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.calibration.artifacts import (
    OUT_OF_FOLD_SCHEMA,
    ROW_GROUP_ROWS,
    artifact_bytes,
    ordered_artifact_bytes,
)
from protea.core.calibration.calibration_stratum import StratumKey
from protea.core.hierarchy_restoration import Ancestry
from protea.core.operations._calibration_attribute_columns import inheriting_rows
from protea.core.operations._calibration_fit import (
    THREE_LETTER_CODE_OF,
    FitCodes,
    StratumKeys,
    WindowLookups,
    scoring_columns,
)
from protea.core.operations._calibration_rows import RestoredRows, Vocabulary, inherited
from protea.core.operations._maximum_rows import coded_side_by_side, side_by_side
from protea.core.term_frequency import ROOTS

# ---------------------------------------------------------------------------
# A row without a donor takes its highest-scoring descendant's
# ---------------------------------------------------------------------------


def _ancestry(rng: np.random.Generator, size: int) -> Ancestry:
    """A random DAG: each term's ancestors (itself included), and a few alternative ids."""
    terms = tuple(f"GO:{i:07d}" for i in range(size))
    ancestors: list[np.ndarray] = []
    for i in range(size):
        parents = rng.choice(i, size=min(i, int(rng.integers(0, 4))), replace=False) if i else []
        found = {i}
        for parent in parents:
            found |= set(ancestors[int(parent)].tolist())
        ancestors.append(np.array(sorted(found), dtype=np.int64))
    primaries = {f"GO:alt{i}": (terms[int(rng.integers(0, size))],) for i in range(5)}
    return Ancestry(terms, tuple(ancestors), primaries)


def _inheritance_agrees(seed: int) -> bool:
    rng = np.random.default_rng(seed)
    ancestry = _ancestry(rng, 40)
    n = int(rng.integers(1, 200))
    proteins = [f"P{int(p)}" for p in rng.integers(0, 6, n)]
    pool = [*ancestry.terms, "GO:alt1", "GO:unknown1", "GO:unknown2"]
    terms = [pool[int(t)] for t in rng.integers(0, len(pool), n)]
    scores = np.round(rng.random(n), 1)  # many ties between a row's descendants
    has = rng.random(n) < 0.6
    rows = RestoredRows(proteins, terms, scores, None)  # type: ignore[arg-type]
    donors: list[Any] = [i if h else None for i, h in enumerate(has)]
    by_lists, _ = inherited(rows, donors, list(donors), ancestry)
    protein_words, term_words = Vocabulary(), Vocabulary()
    batch = (
        protein_words.codes(pa.array(proteins, pa.string())),
        term_words.codes(pa.array(terms, pa.string())),
        scores,
    )
    by_columns = inheriting_rows(batch, has, term_words, ancestry)
    return [-1 if d is None else d for d in by_lists] == by_columns.tolist()


def test_a_row_takes_the_donor_the_lists_give_it() -> None:
    differing = [seed for seed in range(400) if not _inheritance_agrees(seed)]
    assert differing == []


# ---------------------------------------------------------------------------
# Rung 8's rows side by side
# ---------------------------------------------------------------------------


def _side_by_side_agrees(seed: int) -> bool:
    rng = np.random.default_rng(seed)
    aspects = ["F", "P", "C"]
    every_term = [f"GO:{i:07d}" for i in range(30)]
    aspect_of = {t: aspects[i % 3] for i, t in enumerate(every_term[:25])}  # 5 without aspect
    drawn = rng.integers(0, 3, (12, 3))

    def category(protein: str, aspect: str) -> str:
        return ["NK", "LK", "PK"][int(drawn[int(protein[1:]), "FPC".index(aspect)])]

    side = SimpleNamespace(aspect_of=aspect_of, t0=SimpleNamespace(category=category))
    labels = ["b-source", "a-source", "c-source"]
    protein_words, term_words = Vocabulary(), Vocabulary()
    columns: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    mappings: dict[str, dict[tuple[str, str], float]] = {}
    for label in labels:
        n = int(rng.integers(0, 60))
        proteins = [f"Q{int(p):03d}" for p in rng.integers(0, 12, n)]
        terms = [every_term[int(t)] for t in rng.integers(0, 30, n)]  # repeats: the last kept
        scores = rng.random(n)
        columns[label] = (
            protein_words.codes(pa.array(proteins, pa.string())),
            term_words.codes(pa.array(terms, pa.string())),
            scores,
        )
        mappings[label] = {
            (p, t): float(s) for p, t, s in zip(proteins, terms, scores, strict=True)
        }
    old = side_by_side(side, mappings, labels)
    new = coded_side_by_side(side, columns, labels, (protein_words.values, term_words.values))
    return bool(
        [protein_words.values[c] for c in new.proteins] == old.proteins
        and [term_words.values[c] for c in new.terms] == old.terms
        and new.rows.matrix.scores.tobytes() == old.rows.matrix.scores.tobytes()
        and np.array_equal(new.rows.matrix.proposed, old.rows.matrix.proposed)
        and list(new.rows.cells) == list(old.rows.cells)
        and list(new.rows.aspects) == list(old.rows.aspects)
    )


def test_rung_8_rows_side_by_side_are_the_mappings_rows() -> None:
    differing = [seed for seed in range(300) if not _side_by_side_agrees(seed)]
    assert differing == []


# ---------------------------------------------------------------------------
# Scoring rows and the numbering of their stratum keys
# ---------------------------------------------------------------------------


def _kept_as_lists(
    fit: Any,
    rows: tuple[list[str], list[str], np.ndarray],
    attributes: tuple[list[str], list[str]],
    numbering: dict[StratumKey, int],
) -> tuple[list[str], list[str], np.ndarray, list[bool], list[bool], list[int]]:
    """``benchmark_rows``, ``scoring_slice`` and ``SourceSlices.frame`` at 63529a51, in one.

    The rows of the window's benchmark pairs (a term with an aspect, the pair in the
    benchmark), each one's fitting flag (a term of interest, not a root, not a known term
    of a partial-knowledge pair) and label (a gain), and its stratum key's number in a
    dictionary filled in row order over every window.
    """
    proteins, terms, scores = rows
    keep = [
        i
        for i, (p, t) in enumerate(zip(proteins, terms, strict=True))
        if fit.side.aspect_of.get(t) is not None and (p, fit.side.aspect_of[t]) in fit.benchmark
    ]
    kept = [(proteins[i], terms[i], fit.side.aspect_of[terms[i]]) for i in keep]
    fitting = [
        t in fit.toi
        and t not in ROOTS
        and not (fit.benchmark[(p, a)] == "PK" and t in fit.pk_known.get(p, frozenset()))
        for p, t, a in kept
    ]
    labels = [t in fit.gains.get(p, frozenset()) for p, t, _ in kept]
    routes, bands = attributes
    numbers = [
        numbering.setdefault(
            StratumKey(
                fit.side.t0.category(p, a).code, THREE_LETTER_CODE_OF[a], "src", "chan", r, b
            ),
            len(numbering),
        )
        for (p, _, a), r, b in zip(kept, routes, bands, strict=True)
    ]
    return (
        [p for p, _, _ in kept],
        [t for _, t, _ in kept],
        scores[keep],
        fitting,
        labels,
        numbers,
    )


def _scoring_rows_agree(seed: int) -> bool:
    rng = np.random.default_rng(seed)
    aspects = ["F", "P", "C"]
    every_term = [f"GO:{i:07d}" for i in range(40)] + sorted(ROOTS)[:1]
    aspect_of = {t: aspects[i % 3] for i, t in enumerate(every_term) if i % 7 != 6}
    toi = {t for i, t in enumerate(every_term) if i % 5 != 4}
    every_protein = [f"P{i:03d}" for i in range(15)]
    buckets = ["NK", "LK", "PK"]
    numbering: dict[StratumKey, int] = {}
    codes = FitCodes()
    keys = StratumKeys("src", "chan", codes, codes.categories)
    old: list[Any] = []
    new: list[Any] = []
    for _window in range(3):
        benchmark = {
            (p, a): buckets[int(rng.integers(0, 3))]
            for p in every_protein
            for a in aspects
            if rng.random() < 0.6
        }
        category = {
            (p, a): buckets[int(rng.integers(0, 3))] for p in every_protein for a in aspects
        }
        fit = SimpleNamespace(
            side=SimpleNamespace(
                aspect_of=aspect_of,
                t0=SimpleNamespace(
                    category=lambda p, a, c=category: SimpleNamespace(code=c[(p, a)])
                ),
            ),
            toi=toi,
            benchmark=benchmark,
            gains={p: {t for t in every_term if rng.random() < 0.2} for p in every_protein},
            pk_known={p: {t for t in every_term if rng.random() < 0.2} for p in every_protein},
        )
        lookups = WindowLookups(fit, codes, codes.categories)  # type: ignore[arg-type]
        for _batch in range(int(rng.integers(1, 4))):
            n = int(rng.integers(0, 80))
            proteins = sorted(every_protein[int(p)] for p in rng.integers(0, 15, n))
            terms = [every_term[int(t)] for t in rng.integers(0, len(every_term), n)]
            scores = np.round(rng.random(n), 2)
            table = pa.table(
                {
                    "protein_accession": pa.array(proteins, pa.string()),
                    "go_id": pa.array(terms, pa.string()),
                    "score": pa.array(scores, pa.float64()),
                }
            )
            columns = scoring_columns(lookups, table)
            routes = [
                ["truth", "curated", "none"][int(x)] for x in rng.integers(0, 3, columns.size)
            ]
            bands = [
                ["0-30", "30-60", "60-90", "90-100"][int(x)]
                for x in rng.integers(0, 4, columns.size)
            ]
            p_old, t_old, s_old, f_old, l_old, k_old = _kept_as_lists(
                fit, (proteins, terms, scores), (routes, bands), numbering
            )
            route_codes = np.array([codes.words.routes.code(r) for r in routes], dtype=np.int32)
            band_codes = np.array([codes.words.bands.code(b) for b in bands], dtype=np.int32)
            old += [p_old, t_old, s_old.tobytes(), f_old, l_old, k_old]
            new += [
                [codes.proteins.values[c] for c in columns.proteins],
                [codes.terms.values[c] for c in columns.terms],
                columns.scores.tobytes(),
                columns.fitting.tolist(),
                columns.labels.tolist(),
                keys.indices(columns, route_codes, band_codes).tolist(),
            ]
    return old == new and list(numbering) == keys.keys


def test_scoring_rows_and_their_keys_are_the_lists_rows_and_keys() -> None:
    differing = [seed for seed in range(300) if not _scoring_rows_agree(seed)]
    assert differing == []


# ---------------------------------------------------------------------------
# The out-of-fold artifact, written row group by row group
# ---------------------------------------------------------------------------


def _piece(rng: np.random.Generator, source: str, window: str, size: int) -> pa.Table:
    """One source's out-of-fold rows on one window, in the artifact's order, pairs distinct."""
    pairs = np.sort(rng.choice(8 * size, size=size, replace=False)) if size else np.zeros(0, int)
    accession, term = pairs // 8_000, pairs % 8_000
    return pa.table(
        {
            "window": [window] * size,
            "accession": [f"A{a:09d}" for a in accession.tolist()],
            "aspect": [("BPO", "CCO", "MFO")[t % 3] for t in term.tolist()],
            "term": [f"GO:{t:07d}" for t in term.tolist()],
            "score": np.round(rng.random(size), 4),
            "fold": (accession % 5).astype(np.int16),
            "source": [source] * size,
        },
        schema=OUT_OF_FOLD_SCHEMA,
    )


def test_the_artifact_written_in_order_is_the_artifact_sorted_whole() -> None:
    rng = np.random.default_rng(5)
    pieces = {
        (source, window): _piece(rng, source, window, size)
        for source, window, size in (
            ("term-frequency", "9a1b-window", 260_000),
            ("homology", "51f0-window", 400_000),
            ("homology", "2e0c-window", 0),
            ("term-frequency", "2e0c-window", 333_333),
            ("homology", "9a1b-window", 250_001),
            ("term-frequency", "51f0-window", 7),
        )
    }
    assert sum(p.num_rows for p in pieces.values()) > ROW_GROUP_ROWS
    whole = artifact_bytes(list(pieces.values()))
    batches = (
        pieces[key].slice(start, 131_071)
        for key in sorted(pieces)
        for start in range(0, max(pieces[key].num_rows, 1), 131_071)
    )
    assert pq.ParquetFile(pa.BufferReader(whole)).metadata.num_row_groups == 2
    assert ordered_artifact_bytes(batches) == whole


@pytest.mark.parametrize("rows", [0, 1, ROW_GROUP_ROWS - 1])
def test_an_artifact_of_at_most_one_row_group_is_the_same_bytes(rows: int) -> None:
    rng = np.random.default_rng(rows)
    piece = _piece(rng, "term-frequency", "2e0c-window", rows)
    assert ordered_artifact_bytes(iter([piece])) == artifact_bytes([piece])
