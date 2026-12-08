"""The calibration apply records the restoration its input goes through before the map.

An apply reads each input's stored rows on the window's targets and restores them under the
window's ancestry before it keys and maps them (``_calibration_apply.window_input``): every
ancestor of a stored term takes the maximum of its own score and the term's, and an ancestor
the input left out is added. Its ``written_counts`` record that restoration
(``restoration_before_the_map``) beside the one after the map, and ``rows_read`` is the
stored rows, not the restored ones (``_calibration_apply.input_counts``).

The hierarchy is worked by hand: ``R`` is the root, ``A`` and ``C`` are its children and
``B`` is a child of ``A``; ``X`` is a term the window's ontology does not hold.

====  ====================  ===========================================
      stored                restored
====  ====================  ===========================================
P1    B 0.8, A 0.3          B 0.8, A 0.8 (raised), R 0.8 (added)
P2    C 0.4, R 0.6, X 0.9   C 0.4, R 0.6, X 0.9 (kept, of no aspect)
P3    A 0.5                 A 0.5, R 0.5 (added)
====  ====================  ===========================================

Six stored rows, eight restored: one raised and two added. ``X`` is kept by the restoration
and then left out, since its term has no aspect on the window's snapshot.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

from protea.core.hierarchy_restoration import Ancestry
from protea.core.operations import _calibration_apply as apply

R, A, B, C, X = "GO:0000001", "GO:0000002", "GO:0000003", "GO:0000004", "GO:0000099"

#: Each term's ancestors, itself included, as the window's ontology file gives them.
ANCESTORS: dict[str, tuple[str, ...]] = {R: (R,), A: (A, R), B: (B, A, R), C: (C, R)}


def _side() -> Any:
    """The part of a window's t0 side the read of an input uses: targets, ancestry, aspects."""
    terms = tuple(ANCESTORS)
    where = {term: index for index, term in enumerate(terms)}
    ancestry = Ancestry(
        terms=terms,
        ancestors=tuple(
            np.array([where[a] for a in ANCESTORS[term]], dtype=np.int64) for term in terms
        ),
        primaries={},
    )
    return SimpleNamespace(
        targets=("P1", "P2", "P3"), ancestry=ancestry, aspect_of=dict.fromkeys(terms, "P")
    )


def _stored(rows: list[tuple[str, str, float]]) -> pa.Table:
    proteins, terms, scores = zip(*rows, strict=True)
    return pa.table(
        {
            "protein_accession": pa.array(proteins, pa.string()),
            "go_id": pa.array(terms, pa.string()),
            "score": pa.array(scores, pa.float64()),
        }
    )


def _read(monkeypatch: pytest.MonkeyPatch, rows: list[tuple[str, str, float]]) -> Any:
    """The input as an apply reads it on the window, its stored rows being ``rows``."""
    side = _side()

    def stored_scores(_session: Any, set_id: str, targets: Any) -> pa.Table:
        assert set_id == "input" and tuple(targets) == side.targets
        return _stored(rows)

    monkeypatch.setattr(apply, "stored_scores", stored_scores)
    return apply.window_input(None, side, "input")  # type: ignore[arg-type]


def test_the_written_counts_record_the_stored_rows_and_the_restoration_before_the_map(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stored = [
        ("P1", B, 0.8),
        ("P1", A, 0.3),
        ("P2", C, 0.4),
        ("P2", R, 0.6),
        ("P2", X, 0.9),
        ("P3", A, 0.5),
    ]
    data = _read(monkeypatch, stored)

    assert apply.input_counts(data) == {
        "rows_read": 6,
        "restoration_before_the_map": {"rows_in": 6, "rows_out": 8, "raised": 1, "added": 2},
        "rows_without_an_aspect": 1,
    }
    # The rows the apply keys and maps: the restored rows of an aspect.
    mapped = sorted(
        zip(data.rows.proteins, data.rows.terms, data.rows.scores.tolist(), strict=True)
    )
    assert mapped == sorted(
        [
            ("P1", A, 0.8),
            ("P1", B, 0.8),
            ("P1", R, 0.8),
            ("P2", C, 0.4),
            ("P2", R, 0.6),
            ("P3", A, 0.5),
            ("P3", R, 0.5),
        ]
    )
    assert data.aspects == ["P"] * 7


def test_an_input_already_consistent_records_a_restoration_that_changed_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stored = [("P1", B, 0.8), ("P1", A, 0.8), ("P1", R, 0.8), ("P2", C, 0.4), ("P2", R, 0.6)]
    data = _read(monkeypatch, stored)

    assert apply.input_counts(data) == {
        "rows_read": 5,
        "restoration_before_the_map": {"rows_in": 5, "rows_out": 5, "raised": 0, "added": 0},
        "rows_without_an_aspect": 0,
    }
