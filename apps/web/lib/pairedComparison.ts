// The paired comparisons of a window's results, as the window page shows them.
//
// compare_paired_panels writes no row of its own; its job is its record, and the
// API reads the latest whole-panel comparison of each pair of the window's
// results from those jobs. Per panel it keeps the difference of f_micro_w (the
// arm under test minus the baseline), its interval, the interval's method, the
// verdict and the number of proteins both arms were paired on. Per comparison it
// keeps how the intervals were read (each panel alone, or the nine as one family
// whose intervals hold together), the thresholds each arm was read at when they
// were declared, and the rung of the literature ladder the comparison was
// declared to belong to before it was read.

export type PanelComparison = {
  delta: number | null;
  ci_low: number | null;
  ci_high: number | null;
  interval_method: string | null;
  verdict: string | null;
  status: string | null;
  n_paired: number | null;
  /** The difference declared worth detecting, and the smallest one this comparison could detect. */
  effect_of_interest?: number | null;
  minimum_detectable_effect?: number | null;
  /** Under a simultaneous family, the Monte Carlo error of each of the two bounds. */
  monte_carlo_error?: { low: number; high: number } | null;
};

/**
 * The rung of the literature ladder a comparison belongs to, declared before the
 * read (protea.core.ladder_declaration): the rung's concept, what the comparison
 * answers within it (its role), the label that tells it from its siblings, the
 * stack version for the rungs whose arms read one, and, for a choice's
 * confirmation, the job of the pick it confirms. A comparison declares a role and
 * never a variant; a reading the other way round.
 */
export type LadderDeclaration = {
  rung: string;
  role: string | null;
  variant: string | null;
  label: string | null;
  stack_version: number | null;
  choice_pick_job_id: string | null;
};

/**
 * What a comparison may answer within its rung, in display order, as
 * protea.core.ladder_declaration.COMPARISON_ROLES lists them.
 */
export const COMPARISON_ROLES = [
  "against_reference",
  "against_secondary_reference",
  "axis",
  "lexicon_comparison",
  "data_scale_comparison",
  "choice_confirmation",
  "sub_source_calibration",
  "comparator",
  "against_previous_stack_version",
  "coverage_guarantee_cost",
  "axis_check",
  "diagnostic",
  "reported_only",
] as const;

/** The roles whose verdict can adopt something (ADOPTION_ROLES); every other role decides nothing. */
export const ADOPTION_ROLES = [
  "against_reference",
  "choice_confirmation",
  "sub_source_calibration",
  "comparator",
  "against_previous_stack_version",
] as const;

/** The kind and sha256 of a weights row that declared an arm's thresholds. */
export type DeclaringWeights = { kind: string; sha256: string };

export type PairedComparison = {
  job_id: string;
  evaluation_result_id: string;
  baseline_evaluation_result_id: string;
  finished_at: string | null;
  method_axis: string[] | null;
  operating_point: string | null;
  weighting: string | null;
  n_resamples: number | null;
  seed: number | null;
  confidence: number | null;
  /**
   * How the intervals were read: "per_panel" resamples each panel alone (every
   * comparison before the field, which records none), "simultaneous" reads the
   * panels as one family with one stream of resamples and balanced percentile
   * bounds whose joint coverage reaches ``confidence``.
   */
  interval_family?: "per_panel" | "simultaneous" | null;
  /** Under a simultaneous family: the two-sided level every panel's bounds are read at. */
  simultaneous_level?: number | null;
  /** Under a simultaneous family: the share of resamples with every panel inside its interval. */
  joint_coverage?: number | null;
  /** Under a simultaneous family: the largest Monte Carlo error of any bound. */
  monte_carlo_error?: number | null;
  /** The weights whose artifacts declare each arm's threshold per panel, when it was read at them. */
  declared_threshold_id?: string | null;
  baseline_declared_threshold_id?: string | null;
  /** Each declared threshold's weights by id, with its kind and sha256; null for an id with no row. */
  model_weights?: Record<string, DeclaringWeights | null>;
  ladder_declaration?: LadderDeclaration | null;
  panels: Record<string, PanelComparison>;
};

/** The baselines the comparisons were run against, the most used first. */
export function baselinesOf(comparisons: PairedComparison[]): string[] {
  const counts = new Map<string, number>();
  for (const c of comparisons) {
    counts.set(c.baseline_evaluation_result_id, (counts.get(c.baseline_evaluation_result_id) ?? 0) + 1);
  }
  return [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).map(([id]) => id);
}

const signed = (v: number) => `${v >= 0 ? "+" : "−"}${Math.abs(v).toFixed(3)}`;

/** The difference and its interval, as a cell prints them: "+0.012 [+0.004, +0.020]". */
export function deltaText(p: PanelComparison): string {
  if (p.delta == null) return "—";
  const interval = p.ci_low != null && p.ci_high != null ? ` [${signed(p.ci_low)}, ${signed(p.ci_high)}]` : "";
  return `${signed(p.delta)}${interval}`;
}

/** Which way a panel came out: the arm higher, the baseline higher, or neither resolved. */
export function verdictTone(p: PanelComparison): "higher" | "lower" | "unresolved" {
  if (p.verdict === "a_greater") return "higher";
  if (p.verdict === "b_greater") return "lower";
  return "unresolved";
}

/** A share as a percentage, with the decimals it needs and at most two: 95, 99.42. */
export function percent(share: number): string {
  return String(Math.round(share * 10000) / 100);
}

/**
 * How a comparison's intervals hold, read from its record.
 *
 * A simultaneous family holds at one joint level over the cells it resampled
 * (the panels whose bounds carry a Monte Carlo error), each cell read at a wider
 * per-cell level, with percentile bounds. A per-panel comparison is one interval
 * per cell at the comparison's level, each read alone. Printing a simultaneous
 * interval as a lone "95 % interval" told a reader that each cell held at 95 %,
 * when each holds at about 99.4 % so that the nine hold at 95 % together.
 */
export type IntervalFamily =
  | {
      kind: "simultaneous";
      /** The joint level asked for, the per-cell level read, and the joint coverage reached. */
      joint: number | null;
      perCell: number | null;
      reached: number | null;
      cells: number;
      method: string;
    }
  | { kind: "per_panel"; level: number | null; method: string };

/** The interval's method as people name it: BCa or percentile. */
function methodWord(method: string | null | undefined): string {
  return method === "bca" ? "BCa" : (method ?? "");
}

export function intervalFamily(c: PairedComparison): IntervalFamily {
  const panels = Object.values(c.panels);
  const method = methodWord(panels.find((p) => p.interval_method)?.interval_method);
  if (c.interval_family === "simultaneous") {
    const resampled = panels.filter((p) => p.monte_carlo_error != null).length;
    return {
      kind: "simultaneous",
      joint: c.confidence,
      perCell: c.simultaneous_level != null ? 1 - c.simultaneous_level : null,
      reached: c.joint_coverage ?? null,
      cells: resampled || panels.length,
      method: method || "percentile",
    };
  }
  return { kind: "per_panel", level: c.confidence, method };
}

/** The interval family in English, for a tooltip: "joint 95 % over the 9 cells (per-cell level 99.42 %), percentile". */
export function intervalFamilyText(f: IntervalFamily): string {
  if (f.kind === "simultaneous") {
    const joint = f.joint != null ? `joint ${percent(f.joint)} %` : "joint";
    const perCell = f.perCell != null ? ` (per-cell level ${percent(f.perCell)} %)` : "";
    const reached = f.reached != null ? `, joint coverage reached ${percent(f.reached)} %` : "";
    return `${joint} over the ${f.cells} cells${perCell}, ${f.method}${reached}`;
  }
  const level = f.level != null ? `${percent(f.level)} %` : null;
  return [level, f.method || null, "interval per cell"].filter(Boolean).join(" ");
}

/** Everything a cell's tooltip says about one panel of one comparison. */
export function panelNote(p: PanelComparison, c: PairedComparison): string {
  const parts = [`f_micro_w of the arm minus the baseline: ${deltaText(p)}`, intervalFamilyText(intervalFamily(c))];
  if (p.n_paired != null) parts.push(`${p.n_paired.toLocaleString("en-US")} paired proteins`);
  if (p.effect_of_interest != null) parts.push(`effect of interest ${p.effect_of_interest}`);
  if (p.minimum_detectable_effect != null) parts.push(`smallest detectable ${p.minimum_detectable_effect.toFixed(3)}`);
  parts.push(`verdict: ${p.verdict ?? "none"}${p.status && p.status !== "ok" ? ` (${p.status})` : ""}`);
  if (c.n_resamples != null) parts.push(`${c.n_resamples.toLocaleString("en-US")} resamples, seed ${c.seed}`);
  if (c.operating_point) parts.push(`operating point ${c.operating_point.replaceAll("_", " ")}`);
  if (c.method_axis) parts.push(c.method_axis.length ? `varies ${c.method_axis.join(", ")}` : "method held still");
  return parts.join("; ");
}

/** An identifier of the record in words: "axis_check" reads "axis check". */
export function inWords(identifier: string): string {
  return identifier.replaceAll("_", " ");
}
