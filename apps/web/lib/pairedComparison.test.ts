// How the window page reads a paired comparison.

import { describe, expect, it } from "vitest";

import {
  baselinesOf,
  deltaText,
  intervalFamily,
  intervalFamilyText,
  panelNote,
  percent,
  verdictTone,
  type PairedComparison,
  type PanelComparison,
} from "@/lib/pairedComparison";

const PANEL: PanelComparison = {
  delta: 0.012,
  ci_low: 0.004,
  ci_high: 0.02,
  interval_method: "bca",
  verdict: "a_greater",
  status: "ok",
  n_paired: 22681,
};

function comparison(a: string, b: string): PairedComparison {
  return {
    job_id: "job",
    evaluation_result_id: a,
    baseline_evaluation_result_id: b,
    finished_at: null,
    method_axis: ["embedding_config_id"],
    operating_point: "reselected_per_resample",
    weighting: "ia_weighted",
    n_resamples: 2000,
    seed: 0,
    confidence: 0.95,
    panels: { "PK:BPO": PANEL },
  };
}

describe("a panel", () => {
  it("prints the difference with its interval, signed", () => {
    expect(deltaText(PANEL)).toBe("+0.012 [+0.004, +0.020]");
    expect(deltaText({ ...PANEL, delta: -0.03, ci_low: -0.05, ci_high: -0.01 })).toBe(
      "−0.030 [−0.050, −0.010]",
    );
    expect(deltaText({ ...PANEL, delta: null })).toBe("—");
  });

  it("reads its verdict as a direction", () => {
    expect(verdictTone(PANEL)).toBe("higher");
    expect(verdictTone({ ...PANEL, verdict: "b_greater" })).toBe("lower");
    expect(verdictTone({ ...PANEL, verdict: "not_resolved", status: "null_unread" })).toBe("unresolved");
  });

  it("says in its tooltip what was compared and how", () => {
    const note = panelNote(PANEL, comparison("a", "b"));
    expect(note).toContain("95 % BCa interval");
    expect(note).toContain("22,681 paired proteins");
    expect(note).toContain("2,000 resamples, seed 0");
    expect(note).toContain("varies embedding_config_id");
  });
});

describe("baselinesOf", () => {
  it("lists the baselines, the most used first", () => {
    const all = [comparison("a", "x"), comparison("b", "y"), comparison("c", "y")];
    expect(baselinesOf(all)).toEqual(["y", "x"]);
  });
});

/**
 * The early cross-family test of the ladder's toy (stage S4), as GET
 * .../paired-comparisons answered for the toy window 211 -> 227: the homology
 * vote under the toy recipe against own annotations through the recipe channels,
 * nine cells read as one simultaneous family.
 */
const SIMULTANEOUS: PairedComparison = {
  ...comparison("8c9c55ac", "03800bd7"),
  method_axis: ["donor_policy", "exclude_self_neighbour", "method_id", "self_exclusion"],
  n_resamples: 32000,
  interval_family: "simultaneous",
  simultaneous_level: 0.005812499999999887,
  joint_coverage: 0.95009375,
  monte_carlo_error: 0.0008002315646783997,
  ladder_declaration: {
    rung: "homology_vote",
    role: "axis_check",
    label: "cross_family",
    variant: null,
    stack_version: null,
    choice_pick_job_id: null,
  },
  panels: Object.fromEntries(
    ["NK", "LK", "PK"].flatMap((c) =>
      ["BPO", "MFO", "CCO"].map((a) => [
        `${c}:${a}`,
        {
          delta: -0.0098,
          ci_low: -0.0481,
          ci_high: 0.0355,
          interval_method: "percentile",
          verdict: "not_resolved",
          status: "underpowered",
          n_paired: 334,
          effect_of_interest: 0.01,
          minimum_detectable_effect: 0.0602,
          monte_carlo_error: { low: 0.00048, high: 0.00051 },
        },
      ]),
    ),
  ),
};

describe("how a comparison's intervals hold", () => {
  it("reads a simultaneous family as one joint level over its cells, each at a wider level", () => {
    const family = intervalFamily(SIMULTANEOUS);
    expect(family).toEqual({
      kind: "simultaneous",
      joint: 0.95,
      perCell: 1 - 0.005812499999999887,
      reached: 0.95009375,
      cells: 9,
      method: "percentile",
    });
    expect(intervalFamilyText(family)).toBe(
      "joint 95 % over the 9 cells (per-cell level 99.42 %), percentile, joint coverage reached 95.01 %",
    );
  });

  it("never prints a simultaneous interval as a lone 95 % one", () => {
    const note = panelNote(SIMULTANEOUS.panels["LK:BPO"], SIMULTANEOUS);
    expect(note).toContain("joint 95 % over the 9 cells (per-cell level 99.42 %), percentile");
    expect(note).not.toContain("95 % percentile interval");
    expect(note).toContain("verdict: not_resolved (underpowered)");
  });

  it("reads a comparison made before the families as one interval per cell", () => {
    expect(intervalFamily(comparison("a", "b"))).toEqual({ kind: "per_panel", level: 0.95, method: "BCa" });
    expect(intervalFamilyText(intervalFamily(comparison("a", "b")))).toBe("95 % BCa interval per cell");
  });

  it("writes a share with the decimals it needs", () => {
    expect(percent(0.95)).toBe("95");
    expect(percent(0.9941875)).toBe("99.42");
  });
});
