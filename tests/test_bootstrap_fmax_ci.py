"""Unit tests for ``scripts/bootstrap_fmax_ci.py``.

Cover the pure functions only (per-protein Fmax compute + the two
bootstrap helpers); the CLI itself is a thin orchestrator that hits
MinIO and is exercised at integration time.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import numpy as np
import pytest

# The module lives under scripts/, not the package, so import by path.
_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "bootstrap_fmax_ci.py"
_spec = importlib.util.spec_from_file_location("bootstrap_fmax_ci", _SCRIPT_PATH)
assert _spec is not None and _spec.loader is not None
boot = importlib.util.module_from_spec(_spec)
sys.modules["bootstrap_fmax_ci"] = boot
_spec.loader.exec_module(boot)


def test_per_protein_fmax_perfect_match():
    preds = [("P1", "GO:1", 1.0), ("P1", "GO:2", 1.0)]
    gt = [("P1", "GO:1"), ("P1", "GO:2")]
    out = boot.per_protein_fmax(preds, gt, n_thresholds=10)
    assert out == {"P1": 1.0}


def test_per_protein_fmax_no_overlap():
    preds = [("P1", "GO:1", 1.0)]
    gt = [("P1", "GO:9")]
    out = boot.per_protein_fmax(preds, gt, n_thresholds=10)
    assert out == {"P1": 0.0}


def test_per_protein_fmax_partial_threshold_picks_best():
    # P1: 1 of 2 GT terms predicted at score 1.0; nothing at 0.5.
    # The best F1 across thresholds is at the high tau (precision=1, recall=0.5).
    preds = [("P1", "GO:1", 1.0)]
    gt = [("P1", "GO:1"), ("P1", "GO:2")]
    out = boot.per_protein_fmax(preds, gt, n_thresholds=10)
    # F1 = 2 * 1 * 0.5 / 1.5 = 0.6667
    assert out["P1"] == pytest.approx(2 / 3, abs=1e-4)


def test_per_protein_fmax_protein_with_gt_no_preds_zero():
    preds = [("P1", "GO:1", 1.0)]
    gt = [("P2", "GO:1")]
    out = boot.per_protein_fmax(preds, gt, n_thresholds=10)
    assert out == {"P2": 0.0}


def test_bootstrap_ci_zero_variance():
    arr = np.full(50, 0.5, dtype=float)
    mean, lo, hi = boot.bootstrap_ci(arr, n_resamples=200, seed=1)
    assert mean == 0.5
    assert lo == 0.5 and hi == 0.5


def test_bootstrap_ci_brackets_truth():
    rng = np.random.default_rng(0)
    arr = rng.normal(loc=0.4, scale=0.05, size=500)
    _, lo, hi = boot.bootstrap_ci(arr, n_resamples=300, seed=42)
    assert lo < 0.4 < hi
    assert hi - lo < 0.05  # tight for a normal sample of 500


def test_paired_bootstrap_delta_zero_when_equal():
    rng = np.random.default_rng(0)
    arr = rng.uniform(0.2, 0.8, size=200)
    point, lo, hi = boot.paired_bootstrap_delta(arr, arr, n_resamples=200, seed=7)
    assert point == 0.0
    assert lo == 0.0 and hi == 0.0


def test_paired_bootstrap_delta_positive_when_a_better():
    rng = np.random.default_rng(0)
    n = 300
    base = rng.uniform(0.0, 0.5, size=n)
    boost = base + 0.05  # paired uplift on every protein
    point, lo, hi = boot.paired_bootstrap_delta(boost, base, n_resamples=300, seed=11)
    assert point == pytest.approx(0.05, abs=1e-9)
    assert lo == pytest.approx(0.05, abs=1e-9) and hi == pytest.approx(0.05, abs=1e-9)


def test_paired_bootstrap_delta_length_mismatch_raises():
    a = np.array([0.1, 0.2])
    b = np.array([0.1])
    with pytest.raises(ValueError, match="paired bootstrap"):
        boot.paired_bootstrap_delta(a, b)


# ---------------------------------------------------------------------------
# Aspect filter
# ---------------------------------------------------------------------------


def test_load_aspect_map_normalises_letter_codes(tmp_path):
    p = tmp_path / "a.tsv"
    p.write_text("GO:0000001\tP\nGO:0000002\tF\nGO:0000003\tC\n")
    out = boot._load_aspect_map(str(p))
    assert out == {
        "GO:0000001": "BPO",
        "GO:0000002": "MFO",
        "GO:0000003": "CCO",
    }


def test_load_aspect_map_keeps_three_letter_codes(tmp_path):
    p = tmp_path / "a.tsv"
    p.write_text("GO:1\tBPO\nGO:2\tMFO\n")
    out = boot._load_aspect_map(str(p))
    assert out["GO:1"] == "BPO"
    assert out["GO:2"] == "MFO"


def test_load_aspect_map_skips_blank_or_short_lines(tmp_path):
    p = tmp_path / "a.tsv"
    p.write_text("\nGO:1\nGO:2\tF\n\n")
    out = boot._load_aspect_map(str(p))
    assert out == {"GO:2": "MFO"}


def test_filter_by_aspect_keeps_matching_only():
    aspect_map = {"GO:1": "MFO", "GO:2": "BPO", "GO:3": "MFO"}
    preds = [("P1", "GO:1", 0.9), ("P1", "GO:2", 0.7), ("P2", "GO:3", 0.5)]
    gt = [("P1", "GO:1"), ("P1", "GO:2"), ("P2", "GO:3")]
    p_out, g_out = boot.filter_by_aspect(preds, gt, aspect_map, "MFO")
    assert {(p, g) for (p, g, _) in p_out} == {("P1", "GO:1"), ("P2", "GO:3")}
    assert set(g_out) == {("P1", "GO:1"), ("P2", "GO:3")}


def test_filter_by_aspect_drops_unmapped_terms():
    aspect_map = {"GO:1": "MFO"}
    preds = [("P1", "GO:1", 0.9), ("P1", "GO:UNKNOWN", 0.8)]
    gt = [("P1", "GO:1"), ("P1", "GO:UNKNOWN")]
    p_out, g_out = boot.filter_by_aspect(preds, gt, aspect_map, "MFO")
    assert len(p_out) == 1 and p_out[0][1] == "GO:1"
    assert g_out == [("P1", "GO:1")]


# ---------------------------------------------------------------------------
# OBO parent map + ancestor walk (cafaeval-parity prep)
# ---------------------------------------------------------------------------


def _write_obo(tmp_path, terms: list[str]) -> str:
    """Helper: write an OBO file with ``[Term]`` blocks from a list of strings."""
    p = tmp_path / "tiny.obo"
    p.write_text("format-version: 1.2\n\n" + "\n\n".join(terms) + "\n")
    return str(p)


def test_parse_obo_parents_is_a_only(tmp_path):
    obo = _write_obo(
        tmp_path,
        [
            "[Term]\nid: GO:0000001\nname: root\nnamespace: biological_process",
            "[Term]\nid: GO:0000002\nname: child\nnamespace: biological_process\nis_a: GO:0000001 ! root",
        ],
    )
    out = boot.parse_obo_parents(obo)
    assert out["GO:0000001"] == []
    assert out["GO:0000002"] == ["GO:0000001"]


def test_parse_obo_parents_part_of_relationship(tmp_path):
    obo = _write_obo(
        tmp_path,
        [
            "[Term]\nid: GO:0000010\nname: process",
            "[Term]\nid: GO:0000011\nname: subprocess\nrelationship: part_of GO:0000010 ! process",
        ],
    )
    out = boot.parse_obo_parents(obo)
    assert out["GO:0000011"] == ["GO:0000010"]


def test_parse_obo_parents_skips_obsolete(tmp_path):
    obo = _write_obo(
        tmp_path,
        [
            "[Term]\nid: GO:0000020\nname: live",
            "[Term]\nid: GO:0000021\nname: dead\nis_a: GO:0000020 ! live\nis_obsolete: true",
        ],
    )
    out = boot.parse_obo_parents(obo)
    assert "GO:0000020" in out
    assert "GO:0000021" not in out


def test_parse_obo_parents_ignores_unrelated_relationships(tmp_path):
    obo = _write_obo(
        tmp_path,
        [
            "[Term]\nid: GO:0000030\nname: x",
            "[Term]\nid: GO:0000031\nname: y\nrelationship: regulates GO:0000030 ! x",
        ],
    )
    out = boot.parse_obo_parents(obo)
    assert out["GO:0000031"] == []


def test_all_ancestors_includes_self_for_root():
    parents = {"GO:1": [], "GO:2": ["GO:1"], "GO:3": ["GO:2"]}
    assert boot.all_ancestors("GO:1", parents) == {"GO:1"}


def test_all_ancestors_walks_chain():
    parents = {"GO:1": [], "GO:2": ["GO:1"], "GO:3": ["GO:2"]}
    assert boot.all_ancestors("GO:3", parents) == {"GO:1", "GO:2", "GO:3"}


def test_all_ancestors_handles_diamond():
    # GO:4 has two parents that share an ancestor
    parents = {
        "GO:1": [],
        "GO:2": ["GO:1"],
        "GO:3": ["GO:1"],
        "GO:4": ["GO:2", "GO:3"],
    }
    assert boot.all_ancestors("GO:4", parents) == {"GO:1", "GO:2", "GO:3", "GO:4"}


def test_all_ancestors_unknown_term_returns_self_only():
    parents = {"GO:1": []}
    assert boot.all_ancestors("GO:UNKNOWN", parents) == {"GO:UNKNOWN"}


# ---------------------------------------------------------------------------
# Propagation helpers
# ---------------------------------------------------------------------------


def test_propagate_predictions_emits_ancestors():
    parents = {"GO:1": [], "GO:2": ["GO:1"]}
    preds = [("P1", "GO:2", 0.7)]
    out = sorted(boot.propagate_predictions(preds, parents))
    assert out == [("P1", "GO:1", 0.7), ("P1", "GO:2", 0.7)]


def test_propagate_predictions_takes_max_score_per_ancestor():
    parents = {"GO:1": [], "GO:2": ["GO:1"], "GO:3": ["GO:1"]}
    preds = [("P1", "GO:2", 0.4), ("P1", "GO:3", 0.9)]
    out = {(p, g): s for (p, g, s) in boot.propagate_predictions(preds, parents)}
    assert out[("P1", "GO:1")] == 0.9
    assert out[("P1", "GO:2")] == 0.4
    assert out[("P1", "GO:3")] == 0.9


def test_propagate_predictions_separate_proteins_dont_collide():
    parents = {"GO:1": [], "GO:2": ["GO:1"]}
    preds = [("P1", "GO:2", 0.3), ("P2", "GO:2", 0.8)]
    out = {(p, g): s for (p, g, s) in boot.propagate_predictions(preds, parents)}
    assert out[("P1", "GO:1")] == 0.3
    assert out[("P2", "GO:1")] == 0.8


def test_propagate_gt_dedupes_ancestors():
    parents = {"GO:1": [], "GO:2": ["GO:1"], "GO:3": ["GO:1"]}
    gt = [("P1", "GO:2"), ("P1", "GO:3")]
    out = set(boot.propagate_gt(gt, parents))
    assert out == {("P1", "GO:1"), ("P1", "GO:2"), ("P1", "GO:3")}


def test_propagate_predictions_unknown_go_keeps_self_only():
    parents = {"GO:1": []}
    preds = [("P1", "GO:UNKNOWN", 0.5)]
    out = list(boot.propagate_predictions(preds, parents))
    assert out == [("P1", "GO:UNKNOWN", 0.5)]


def test_propagation_changes_per_protein_fmax():
    # Without propagation: pred=GO:2, gt=GO:1 — no overlap → F=0.
    # With propagation: pred set is now {GO:1, GO:2} (the parent inherits
    # the leaf's score). gt stays {GO:1} since it has no ancestors.
    # → tp=1 (GO:1), pr=1/2=0.5, rc=1/1=1.0, F = 2 * 0.5 * 1 / 1.5 = 0.667.
    parents = {"GO:1": [], "GO:2": ["GO:1"]}
    preds = [("P1", "GO:2", 0.9)]
    gt = [("P1", "GO:1")]
    fmax_raw = boot.per_protein_fmax(preds, gt, n_thresholds=10)
    assert fmax_raw["P1"] == 0.0
    fmax_prop = boot.per_protein_fmax(
        boot.propagate_predictions(preds, parents),
        boot.propagate_gt(gt, parents),
        n_thresholds=10,
    )
    assert fmax_prop["P1"] == pytest.approx(2 / 3, abs=1e-6)


class _Files:
    """The files a result recorded, as the API's single-file route would serve them."""

    def __init__(self, files: dict[tuple[str, str], str]) -> None:
        self.files = files
        self.asked: list[tuple[str, str]] = []

    def text(self, eval_id: str, relpath: str) -> str | None:
        self.asked.append((eval_id, relpath))
        return self.files.get((eval_id, relpath))


def test_the_files_are_read_through_the_api_not_from_a_key_under_the_result():
    # Since 2026-11-30 a result keeps its window's truth once and rebuilds its
    # prediction file, so only the API's route names both.
    files = _Files(
        {
            ("A", "predictions/predictions.tsv"): "P1\tGO:1\t0.9\n",
            ("A", "gt_NK.tsv"): "P1\tGO:1\n",
        }
    )
    out = boot._fmax_for_eval(files, "A", "NK", n_thresholds=10)
    assert out == {"P1": 1.0}
    assert files.asked == [
        ("A", "predictions_NK/predictions.tsv"),
        ("A", "predictions/predictions.tsv"),
        ("A", "gt_NK.tsv"),
    ]


def test_a_per_tier_prediction_file_is_preferred_when_the_result_recorded_one():
    files = _Files(
        {
            ("A", "predictions_PK/predictions.tsv"): "per tier",
            ("A", "predictions/predictions.tsv"): "shared",
        }
    )
    assert boot._predictions_text(files, "A", "PK") == "per tier"


def test_a_result_with_no_truth_for_the_tier_stops_with_its_name():
    files = _Files({("A", "predictions/predictions.tsv"): "P1\tGO:1\t0.9\n"})
    with pytest.raises(SystemExit, match="recorded no gt_LK.tsv"):
        boot._fmax_for_eval(files, "A", "LK", n_thresholds=10)
