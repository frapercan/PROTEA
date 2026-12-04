// What a window's panel reads and how it reads it, apart from how it is drawn.
//
// The data is the window summary (GET /annotations/evaluation-sets/{id}/summary):
// per result its arm, its nine cells and the strata profiles its stratification
// left on it. Everything here is a pure function of that summary and of the
// panel's state, so the views stay drawings and the rules are tested once.

import type { PairedComparison, PanelComparison } from "./pairedComparison";

export const SETTINGS = ["NK", "LK", "PK"] as const;
export const NAMESPACES = ["BPO", "MFO", "CCO"] as const;
export const CELLS = SETTINGS.flatMap((s) => NAMESPACES.map((n) => `${s}:${n}`));
/** The profiles are keyed by aspect letter, the cells by namespace. */
export const ASPECT_LETTER: Record<string, string> = { BPO: "P", MFO: "F", CCO: "C" };
export const HOMOLOGY_BANDS = [">90", "60-90", "30-60", "<=30", "none"] as const;
export const LENGTH_BANDS = ["<=512", "512-1024", "1024-2048", ">2048"] as const;
export const DEPTHS = [1, 2, 3, 5, 10, 20, 30] as const;
export const SCORINGS = [
  "embedding_only",
  "vote_fraction",
  "embedding_plus_vote",
  "evidence_veto",
] as const;
/** A band shows its number only from this many proteins (the strata floor). */
export const MIN_PROTEINS = 30;

export type PanelCell = {
  f: number | null;
  tau: number | null;
  edge: string | null;
  targets: number | null;
};
/** ``[proteins, tp, pred, n_gt, f_micro]`` under the stratification's variant. */
export type Pool = [number, number, number, number, number];
export type AspectProfiles = {
  placed?: Pool;
  homology?: Record<string, Pool>;
  length?: Record<string, Pool>;
  /** Absent on a result stratified before the coverage band existed. */
  coverage?: Record<string, Pool>;
};
/** Whether an arm may be read on its window (protea.core.leakage_guard.training_cut_verdict). */
export type LeakVerdict = "not_fitted" | "undeclared" | "contaminated" | "clean";

export type PanelArm = {
  model: string | null;
  embedding_config_id: string | null;
  scoring: string | null;
  method: string | null;
  depth: number | null;
  exclude_self: boolean | null;
  /** Which annotations it transferred; two donor policies of one model are two arms. */
  donors?: "experimental" | "all" | null;
  /** The declared set of photo members its donors were restricted to; null when any member could donate. */
  donor_set?: { id: string; name: string | null } | null;
  /** The evidence channels a donation could come through, in the platform's order; null for every channel. */
  evidence_channels?: string[] | null;
  /** Who left the query's neighbourhood with it: its twins too ("sequence"),
   *  nobody ("accession"), or nobody once the asked depth was retrieved
   *  ("accession_after_retrieval", LAFA's search). Null when the run left the rule to the flag. */
  self_exclusion?: string | null;
  /** The space its search ran in, as its receipt records it (``embedding_transform``): the
   *  transform, and the statistics of the configuration's space at the cut that define it.
   *  Null when it searched the configuration's own space. */
  search_space?: {
    name: string;
    statistics_id: string;
    statistics_sha256: string;
    n: number;
    d: number;
    shrinkage: number;
    removed_directions: number;
  } | null;
  reading: string;
  /** Null when the window's ends are not releases or the arm names no producer. */
  leak?: LeakVerdict | null;
  /** The release the arm was fitted at: its configuration's cut or its method's instance. */
  training_release?: number | null;
};
export type SummaryResult = {
  id: string;
  created_at: string | null;
  prediction_set_id: string;
  job_id: string | null;
  arm: PanelArm;
  cells: Record<string, PanelCell>;
  strata: {
    job_id: string | null;
    variant: string | null;
    profiles: Record<string, Record<string, AspectProfiles>>;
  } | null;
};
export type WindowSummary = {
  evaluation_set_id: string;
  /** The window's t0 and t1 as release ordinals, or null when they are not. */
  window_releases?: [number, number] | null;
  results: SummaryResult[];
};

/** An arm that has seen the window's answers, or cannot show it has not: fitted after t0 or silent. */
export function mayNotBeRead(r: SummaryResult): boolean {
  return r.arm.leak === "contaminated" || r.arm.leak === "undeclared";
}

/** Message keys for the bands, whose own names carry characters a key should not. */
export const BAND_KEY: Record<string, string> = {
  ">90": "above90",
  "60-90": "from60to90",
  "30-60": "from30to60",
  "<=30": "upTo30",
  none: "none",
  "<=512": "upTo512",
  "512-1024": "from512to1024",
  "1024-2048": "from1024to2048",
  ">2048": "above2048",
};

export type Axis = "homology" | "length";
export const BANDS: Record<Axis, readonly string[]> = {
  homology: HOMOLOGY_BANDS,
  length: LENGTH_BANDS,
};

/** A model as people name it: "facebook/esm2_t33_650M_UR50D" is ESM-2 650M. */
export function modelName(model: string | null): string {
  if (!model) return "";
  const name = model.split("/").pop() ?? model;
  const esm2 = /^esm2_t\d+_(\d+[MB])_/i.exec(name);
  if (esm2) return `ESM-2 ${esm2[1].toUpperCase()}`;
  const esmc = /^esmc_(\d+[mb])$/i.exec(name);
  if (esmc) return `ESM C ${esmc[1].toUpperCase()}`;
  const ankh = /^ankh[-_](base|large)$/i.exec(name);
  if (ankh) return `Ankh ${ankh[1].toLowerCase()}`;
  if (/^prot_t5_xl/i.test(name)) return "ProtT5-XL";
  return name;
}

/**
 * The own-graph frame's marker on a method's code, and the marker it had until
 * 2026-11-30, which the methods written before still carry.
 */
const FRAME_MARKERS: readonly string[] = ["own-graph", "lafa"];

/** A method's identifier without its cut and frame: the code and the variant. */
function bareMethod(method: string): string {
  const bare = method.replace(/-\d+$/, "");
  const marker = FRAME_MARKERS.find((m) => bare.endsWith(`-${m}`));
  return marker ? bare.slice(0, -(marker.length + 1)) : bare;
}

/**
 * The platform's own-annotations method, and only it: a method built on its rows
 * (ranked by a fitted model, or with a retrieval's terms added) has its own name.
 */
const OWN_ANNOTATIONS = /^own-annotations(?:-nonexp)?$/;

/**
 * A method as people name it. The short name is an identifier (code, variant,
 * cut: ``own-annotations-nonexp-own-graph-211``); the panel shows what it is: "own
 * annotations", "count map: themes". The cut is the window's start and the
 * frame is the window's, so neither says anything a row of one window needs.
 */
export function methodName(method: string | null): string {
  if (!method) return "";
  const bare = bareMethod(method);
  if (OWN_ANNOTATIONS.test(bare)) return "own annotations";
  const map = /^count-map-(themes|families)(?:-(permissive|strict))?-/.exec(bare);
  if (map) return `count map: ${map[1]}${map[2] ? ` (${map[2]})` : ""}`;
  return bare;
}

export const SCORING_SHORT: Record<string, string> = {
  embedding_only: "emb",
  vote_fraction: "vote",
  embedding_plus_vote: "emb+vote",
  evidence_veto: "veto",
};

export function isNeighbour(r: SummaryResult): boolean {
  return r.arm.method == null && r.arm.model != null;
}

/**
 * The channels the recipe reads, restated from protea.core.cut_photo.channels.RECIPE_CHANNELS
 * (tests/test_the_window_summary.py holds the two equal).
 */
export const RECIPE_CHANNELS = [
  "truth",
  "curated",
  "phylogenetic",
  "orthology_electronic",
  "reviewed_field_electronic",
] as const;

/**
 * The channels an arm admitted, as people name them: "recipe channels", the mirror
 * arm's "recipe channels + mirror channel", one channel by its name, or the list.
 */
export function channelsLabel(channels: readonly string[] | null | undefined): string | null {
  if (!channels || channels.length === 0) return null;
  const admitted = new Set(channels);
  const recipe = RECIPE_CHANNELS.every((c) => admitted.has(c));
  if (recipe && admitted.size === RECIPE_CHANNELS.length) return "recipe channels";
  if (recipe && admitted.size === RECIPE_CHANNELS.length + 1 && admitted.has("signature_electronic")) {
    return "recipe channels + mirror channel";
  }
  return channels.length === 1 ? `${channels[0]} channel` : `channels ${channels.join(", ")}`;
}

/**
 * A donor set by its declared name, or by the first characters of its id.
 *
 * The platform names a set of photo members after the name its declaration asked
 * for and the first twelve characters of its sha256 (``declare_photo_member_set``);
 * the digest is dropped here, since the set's id already identifies it and the
 * asked name is the one that says its breadth: "donors-level-1-experimental-211".
 */
export function donorSetLabel(set: PanelArm["donor_set"]): string | null {
  if (!set) return null;
  return set.name ? set.name.replace(/-[0-9a-f]{12}$/, "") : `donor set ${set.id.slice(0, 8)}`;
}

/** What separates the factors of an arm's name, on every surface that names one. */
export const ARM_SEPARATOR = " / ";

/**
 * Who could donate to an arm and how its search ran, whatever produced it: "exp"
 * when its donors were experimental annotations only, the donor set and the
 * evidence channels it was restricted to, and the transform of the space its
 * search ran in. A neighbour arm and a method arm read them alike: a homology
 * vote at two breadth levels, or through two channel sets, is two arms just as
 * two donor policies of one model are.
 */
export function donorFactors(arm: PanelArm): string[] {
  const parts: string[] = [];
  if (arm.donors === "experimental") parts.push("exp");
  const set = donorSetLabel(arm.donor_set);
  if (set) parts.push(set);
  const channels = channelsLabel(arm.evidence_channels);
  if (channels) parts.push(channels);
  if (arm.search_space) parts.push(arm.search_space.name);
  return parts;
}

/**
 * The model as the panel tells arms apart: the PLM and its donor factors. Keyed
 * by the PLM alone, two donor policies of one model drew as one series and
 * filtered as one model (2026-11-25); a breadth level or a channel set is a donor
 * policy too, and a raw and a whitened search of one model are two series as well.
 */
export function armModel(r: SummaryResult): string {
  return [modelName(r.arm.model), ...donorFactors(r.arm)].join(ARM_SEPARATOR);
}

/** Who left with the query, when it is not the default: "self by accession", "query left after retrieval". */
export const EXCLUSION_LABEL: Record<string, { long: string; short: string }> = {
  accession: { long: "self by accession", short: "acc" },
  accession_after_retrieval: { long: "query left after retrieval", short: "after" },
};

/**
 * A method's arm by the method and its donor factors: "homology-bits-identity /
 * donors-level-2-experimental-or-reviewed-211 / recipe channels". Named by the
 * method alone, ten of the nineteen arms of the ladder's first toy reading (stage
 * S4) read "homology-bits-identity": one method code, ten donor policies.
 */
function methodArm(r: SummaryResult): string {
  const name = methodName(r.arm.method) || r.prediction_set_id.slice(0, 8);
  return [name, ...donorFactors(r.arm)].join(ARM_SEPARATOR);
}

/**
 * The arm in full, as every surface names it: "ESM-2 650M / embedding_only / k=1"
 * for a neighbour arm, the method and its donor factors for a method's arm.
 */
export function armLabel(r: SummaryResult): string {
  if (!isNeighbour(r)) return methodArm(r);
  const parts = [armModel(r), r.arm.scoring ?? "candidates"];
  if (r.arm.depth != null) parts.push(`k=${r.arm.depth}`);
  const exclusion = EXCLUSION_LABEL[r.arm.self_exclusion ?? ""];
  if (exclusion) parts.push(exclusion.long);
  return parts.join(ARM_SEPARATOR);
}

/**
 * Two arms that differ only in who left with the query, in who could donate, or in
 * the space their search ran in (its transform and the statistics that define it,
 * as the platform's cache tells two spaces apart) are two arms.
 */
export function sameExclusion(a: SummaryResult["arm"], b: SummaryResult["arm"]): boolean {
  return (
    a.exclude_self === b.exclude_self &&
    (a.self_exclusion ?? null) === (b.self_exclusion ?? null) &&
    (a.donors ?? null) === (b.donors ?? null) &&
    (a.donor_set?.id ?? null) === (b.donor_set?.id ?? null) &&
    (a.evidence_channels ?? []).join(",") === (b.evidence_channels ?? []).join(",") &&
    (a.search_space?.name ?? null) === (b.search_space?.name ?? null) &&
    (a.search_space?.statistics_sha256 ?? null) === (b.search_space?.statistics_sha256 ?? null)
  );
}

/** The arm in a few characters, for rows and cells: "650M emb k=1"; a method's arm in full. */
export function armShort(r: SummaryResult): string {
  if (!isNeighbour(r)) return methodArm(r);
  const model = armModel(r).replace(/^ESM-2 /, "");
  const scoring = r.arm.scoring ? (SCORING_SHORT[r.arm.scoring] ?? r.arm.scoring) : "cand";
  const exclusion = EXCLUSION_LABEL[r.arm.self_exclusion ?? ""];
  const self = exclusion ? ` ${exclusion.short}` : "";
  return `${model} ${scoring}${r.arm.depth != null ? ` k=${r.arm.depth}` : ""}${self}`;
}

/** Superseded by the protocol: an arm whose targets' own sequences could vote. */
export function isSuperseded(r: SummaryResult): boolean {
  return r.arm.exclude_self === false;
}

/** The own-annotations arm is the default reference (the panel's decision a). */
export function isOwnAnnotations(r: SummaryResult): boolean {
  return OWN_ANNOTATIONS.test(bareMethod(r.arm.method ?? ""));
}

export function cellF(r: SummaryResult | undefined, cell: string): number | null {
  return r?.cells[cell]?.f ?? null;
}

export function cellEdge(r: SummaryResult | undefined, cell: string): string | null {
  return r?.cells[cell]?.edge ?? null;
}

/** One band of one cell: its proteins and its F, or null where nothing was pooled. */
export function bandOf(
  r: SummaryResult | undefined,
  cell: string,
  axis: Axis,
  band: string,
): { n: number; f: number } | null {
  const [setting, namespace] = cell.split(":");
  const pool = r?.strata?.profiles?.[setting]?.[ASPECT_LETTER[namespace]]?.[axis]?.[band];
  return pool ? { n: pool[0], f: pool[4] } : null;
}

export type PanelFilters = {
  reading: string;
  superseded: boolean;
  models: string[];
  scorings: string[];
  depths: number[];
};

/** The results the panel shows: one reading, filtered by factor; methods always.
 *
 * An arm that kept the query as its own neighbour is superseded only where the window
 * ALSO holds arms that excluded it. Where keeping it is the design -- the public
 * ablation keeps the first hit on purpose, and 112 of its 114 arms do -- hiding them
 * left the panel showing one arm of 114. The rule lives here, once: the panel's own
 * pool reads it from this function so the two cannot drift apart again. */
export function visibleResults(results: SummaryResult[], f: PanelFilters): SummaryResult[] {
  const replaced = results.some((r) => r.arm.exclude_self === true);
  return results.filter((r) => {
    if (r.arm.reading !== f.reading) return false;
    if (!f.superseded && replaced && isSuperseded(r)) return false;
    if (!isNeighbour(r)) return true;
    if (f.models.length && !f.models.includes(armModel(r))) return false;
    if (f.scorings.length && !f.scorings.includes(r.arm.scoring ?? "")) return false;
    if (f.depths.length && (r.arm.depth == null || !f.depths.includes(r.arm.depth))) return false;
    return true;
  });
}

/** The reference: the one asked for if it is shown, else own annotations, else the first. */
export function referenceOf(shown: SummaryResult[], asked: string | null): SummaryResult | undefined {
  return (
    shown.find((r) => r.id === asked) ?? shown.find(isOwnAnnotations) ?? shown[0]
  );
}

/** The models present, in the order the window first met them. */
export function modelsOf(results: SummaryResult[]): string[] {
  const seen: string[] = [];
  for (const r of results) {
    const name = isNeighbour(r) ? armModel(r) : null;
    if (name && !seen.includes(name)) seen.push(name);
  }
  return seen;
}

/** Each time the best so far improved: who, from what, to what. */
export function championSteps<T>(
  points: { item: T; value: number }[],
): { item: T; before: number | null; now: number; at: number }[] {
  const steps: { item: T; before: number | null; now: number; at: number }[] = [];
  let best: number | null = null;
  points.forEach((p, at) => {
    if (best == null || p.value > best) {
      steps.push({ item: p.item, before: best, now: p.value, at });
      best = p.value;
    }
  });
  return steps;
}

/** A band's ranking, and the winner's margin over the best arm of the other family. */
export function bandRanking(
  shown: SummaryResult[],
  cell: string,
  axis: Axis,
  band: string,
): {
  ranked: { result: SummaryResult; n: number; f: number }[];
  rival: { result: SummaryResult; n: number; f: number } | null;
} {
  const ranked = shown
    .map((result) => ({ result, band: bandOf(result, cell, axis, band) }))
    .filter((x): x is { result: SummaryResult; band: { n: number; f: number } } =>
      x.band != null && x.band.n >= MIN_PROTEINS,
    )
    .map((x) => ({ result: x.result, n: x.band.n, f: x.band.f }))
    .sort((a, b) => b.f - a.f);
  const winner = ranked[0];
  const rival = winner
    ? (ranked.find((x) => isNeighbour(x.result) !== isNeighbour(winner.result)) ?? null)
    : null;
  return { ranked, rival };
}

/**
 * A trajectory step's paired comparison on one cell, read as the new best minus
 * the one before it. A comparison run the other way round is read turned over:
 * its difference and interval negated and its verdict swapped. Null when the
 * pair was never compared on that cell.
 */
export function stepComparison(
  comparisons: PairedComparison[],
  newer: string,
  before: string,
  cell: string,
): { panel: PanelComparison; comparison: PairedComparison } | null {
  const direct = comparisons.find(
    (c) => c.evaluation_result_id === newer && c.baseline_evaluation_result_id === before && c.panels[cell],
  );
  if (direct) return { panel: direct.panels[cell], comparison: direct };
  const reverse = comparisons.find(
    (c) => c.evaluation_result_id === before && c.baseline_evaluation_result_id === newer && c.panels[cell],
  );
  if (!reverse) return null;
  const p = reverse.panels[cell];
  const negated = (v: number | null) => (v == null ? null : -v);
  const verdict = p.verdict === "a_greater" ? "b_greater" : p.verdict === "b_greater" ? "a_greater" : p.verdict;
  return {
    panel: { ...p, delta: negated(p.delta), ci_low: negated(p.ci_high), ci_high: negated(p.ci_low), verdict },
    comparison: reverse,
  };
}
