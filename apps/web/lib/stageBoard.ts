/**
 * A stage board: what one stage of the literature ladder's toy read, as one JSON file
 * per stage (`lib/stageBoards/<stage>.json`).
 *
 * The ladder driver's board generator writes the file from the stage's verified records
 * only (its report, its strata check, its readings and comparison records, its failure
 * reviews), after the stage's gates hold: the strata check passed with no cell missing,
 * the report is generated and each failure review is written. It refuses a board that
 * fails a check (the n of every reading sums to the window's targets, every figure equals
 * its record field, every table names its metric, a flat mean is labelled flat, no other
 * window, no held-out data, no local path) and prints the file's sha256, which the front
 * page's status keeps beside the stage (`latestStage.boardSha256` in ladderStatus.json).
 *
 * Nothing here reads the API: the toy readings live in the development store, which is
 * not public, and the board is a document generated from its records. A toy reading
 * decides nothing (ADR-D67, decision 14); the board says so.
 *
 * The functions below are the web's own check of a board, run by the tests on every
 * board the site carries: what the generator refused to write must not appear here by
 * hand.
 */

import type { LatestStage } from "@/lib/ladderStatus";

export const SETTINGS = ["NK", "LK", "PK"] as const;
export type Setting = (typeof SETTINGS)[number];

export const ASPECTS = ["MFO", "BPO", "CCO"] as const;
export type Aspect = (typeof ASPECTS)[number];

export type Cell = `${Setting}:${Aspect}`;

/** The nine cells in the order the board lists them: setting, then aspect. */
export const CELLS: readonly Cell[] = SETTINGS.flatMap((s) => ASPECTS.map((a) => `${s}:${a}` as Cell));

/** The sentence every board carries, as the generator writes it. */
export const DECIDES_NOTHING = "toy: decides nothing";

/** The four toy windows, by the label the boards give them. */
export const TOY_WINDOW_LABELS = ["160->194", "177->205", "194->211", "211->227"] as const;

/** The metrics a reading's cells carry, by the field names of the records. */
export const CELL_METRICS = ["fmax_w", "f_w", "f_micro_w"] as const;
export type CellMetric = (typeof CELL_METRICS)[number];

/** The verdicts of the adoption rule, as the comparisons record them. */
export const VERDICTS = ["for", "against", "underpowered", "below_effect"] as const;
export type Verdict = (typeof VERDICTS)[number];

export type MeanWithN = { mean: number | null; n: number };

/** n-weighted means over the window and over each setting, each with its n, and the flat mean of the nine cells. */
export type Means = Record<"all" | Setting, MeanWithN> & { flatMean: number | null };

export type ReadingCell = {
  n: number;
  n_w: number;
  fmax_w: number | null;
  /** The threshold the maximum was found at, read on the window itself: an oracle, reported and never deciding. */
  fmax_w_tau: number | null;
  fmax_w_at_grid_edge: "top" | "bottom" | null;
  /** The declared threshold, fitted on the fitting windows before the toy was read. */
  tau: number | null;
  tau_at_grid_edge: boolean | null;
  f_w: number | null;
  f_micro_w: number | null;
  cov_w: number | null;
};

/** One margin row: cell, band, n, then the strata's figures at the declared threshold. */
export type MarginRow = [Cell, string, number, number | null, number | null];

export type Margins = {
  columns: string[];
  /** A band with fewer targets than this is flagged small. */
  smallBelow: number;
  homology: MarginRow[];
  length: MarginRow[];
  coverage: MarginRow[];
};

export const MARGIN_AXES = ["homology", "length", "coverage"] as const;
export type MarginAxis = (typeof MARGIN_AXES)[number];

export type GraphOnlyFigures = {
  n: number;
  n_w: number;
  tau: number | null;
  f_w: number | null;
  f_micro_w: number | null;
  cov_w: number | null;
  fmax_w: number | null;
  fmax_w_tau: number | null;
};

export type GraphOnlySplit = {
  with: GraphOnlyFigures;
  without: GraphOnlyFigures;
  graphOnlyGains: GraphOnlyFigures;
  reproducesTheStoredReading: boolean;
};

export type ReadingKind = "reading" | "sub-source" | "maximum" | "guarantee";

export type StageReading = {
  key: string;
  slug: string;
  name: string;
  kind: ReadingKind;
  rung: { position: string; concept: string; family: string | null };
  declaration: Record<string, unknown> | null;
  /** The part of the stage that read it: the stage itself or its follow-up. */
  readIn: string;
  revision: string;
  ids: { evaluationResult: string; operatingPoint: string; declaredThreshold: string; job: string };
  strataSha256: string;
  label: string | null;
  /** The embedding configuration the reading searched, when it searched one. */
  configuration: string | null;
  inputStage: string | null;
  cells: Record<Cell, ReadingCell>;
  means: Record<CellMetric, Means>;
  fitting: { of: string; fmax_w: { cells: Partial<Record<Cell, number>>; flatMean: number | null } } | null;
  margins: Margins;
  graphOnlyGains: Partial<Record<Cell, GraphOnlySplit>> | null;
};

export type ComparisonCell = {
  delta: number | null;
  ci_low: number | null;
  ci_high: number | null;
  verdict: string | null;
  status: string | null;
  n_paired: number | null;
};

export type StageComparison = {
  key: string;
  readIn: string;
  revision: string;
  deploy: string;
  metric: string;
  verdict: string;
  rung: string | null;
  role: string | null;
  label: string | null;
  axis: string[];
  operatingPoint: string | null;
  nResamples: number | null;
  monteCarloError: number | null;
  ids: {
    job: string;
    evaluationResult: string | null;
    baselineEvaluationResult: string | null;
    declaredThreshold: string | null;
    baselineDeclaredThreshold: string | null;
  };
  payloadSha256: string;
  declaredPayloadSha256: string | null;
  declaredPayloadDiffersIn: string[];
  /** The stratum the comparison was read in (for example homology=30-60), or null for the whole cells. */
  stratum?: string | null;
  cells: Partial<Record<Cell, ComparisonCell>>;
  secondary: { job: string; cellStatuses: Record<string, number> } | null;
  readAgainAfterRefusal: string | null;
};

export type StageRefusal = {
  label: string;
  kind: string;
  comparison: string;
  part: string;
  revision: string;
  job: string;
  refusedWith: string;
  fieldsNotDeclared: string[];
  then:
    | { readAgainIn: string; job: string; setAsideJobs?: number }
    | { standsAsRead: string; job: string; nResamples: number | null };
};

export type PickCandidate = {
  label: string;
  arm: string | null;
  order: number | null;
  out: boolean;
  cellsGaining: number | null;
  f_micro_w: {
    fittingImage: { cells: Partial<Record<Cell, number>>; flatMean: number | null };
    gains: Partial<Record<Cell, number>>;
    smallestGain: number | null;
  };
  /** Its toy reading's weighted Fmax, when the candidate was read on the toy in all nine cells; the means are null otherwise. */
  fmax_w: { toy: { cells: Partial<Record<Cell, number>>; means: Means | null } };
};

export type StagePick = {
  choice: string;
  reference: string;
  picked: string;
  pickedIn: string;
  rule: string;
  job: string;
  metric: string;
  confirmation:
    | { comparison: string; verdict: string; job: string; nResamples: number | null }
    | { notNeeded: string };
  candidates: PickCandidate[];
};

export type ReviewSummary = {
  record: string;
  sha256: string;
  title: string;
  findings: Array<{ order: number; title: string; lead: string; points: string[] }>;
  workedProteins: Array<{
    order: number;
    accession: string;
    cell: string;
    criterion: string | null;
    matches: number | null;
    /** The review's "Cause:" line for the protein, when it gives one. */
    cause: string | null;
  }>;
  levers: Array<{ rank: number; title: string }>;
};

export type StagePart = {
  part: string;
  deploy: string;
  revision: string;
  startedAt: string;
  endedAt: string;
  jobs: number;
  byStatus: Record<string, number>;
  planned: { jobs: number; basis: string } | null;
  firstAttemptSetAside?: { jobs: number; byStatus: Record<string, number>; stoppedOnJob: string };
};

export type StageBoard = {
  schemaVersion: 1;
  stage: string;
  decidesNothing: string;
  generatedAt: string;
  window: {
    id: string;
    label: string;
    cells: Record<Cell, { n: number }>;
    n: number;
    nBySetting: Record<Setting, number>;
  };
  fittingWindows: Array<{ id: string; label: string }>;
  parts: StagePart[];
  exitCheck: { passed: boolean; items: Array<{ name: string; part: string; ok: boolean }> };
  sources: Array<{ record: string; role: string; sha256: string }>;
  /** What each metric is, as the generator states it. */
  metrics: Record<string, string>;
  readings: StageReading[];
  comparisons: StageComparison[];
  refusals: StageRefusal[];
  picks: StagePick[];
  failureReviews: ReviewSummary[];
};

/** The n-weighted mean of the cells given, with their n; null when a cell has no figure. */
export function weightedMean(values: Partial<Record<Cell, number | null>>, n: Record<Cell, number>, cells: readonly Cell[]): MeanWithN {
  let total = 0;
  let sum = 0;
  for (const cell of cells) {
    const value = values[cell];
    if (value === null || value === undefined) return { mean: null, n: cells.reduce((s, c) => s + n[c], 0) };
    sum += value * n[cell];
    total += n[cell];
  }
  return { mean: total > 0 ? sum / total : null, n: total };
}

/** The mean of the nine cells with every cell counted once: the flat mean, never the headline. */
export function flatMean(values: Partial<Record<Cell, number | null>>): number | null {
  const present = CELLS.map((c) => values[c]);
  if (present.some((v) => v === null || v === undefined)) return null;
  return (present as number[]).reduce((s, v) => s + v, 0) / CELLS.length;
}

/** A reading's means, recomputed from its cells. */
export function meansOf(reading: StageReading, metric: CellMetric): Means {
  const values = Object.fromEntries(CELLS.map((c) => [c, reading.cells[c]?.[metric] ?? null])) as Record<Cell, number | null>;
  const n = Object.fromEntries(CELLS.map((c) => [c, reading.cells[c]?.n ?? 0])) as Record<Cell, number>;
  return {
    all: weightedMean(values, n, CELLS),
    NK: weightedMean(values, n, CELLS.filter((c) => c.startsWith("NK"))),
    LK: weightedMean(values, n, CELLS.filter((c) => c.startsWith("LK"))),
    PK: weightedMean(values, n, CELLS.filter((c) => c.startsWith("PK"))),
    flatMean: flatMean(values),
  };
}

/** Rounded the way the generator rounds a mean (six places), so a recomputed mean can be compared. */
const MEAN_TOLERANCE = 5e-7 + 1e-12;

function closeTo(a: number | null, b: number | null): boolean {
  if (a === null || b === null) return a === b;
  return Math.abs(a - b) <= MEAN_TOLERANCE;
}

/** Text no board may carry: the held-out test window, a cut after 227, or a local path. */
const FORBIDDEN: ReadonlyArray<[RegExp, string]> = [
  [/\b227\s*(?:->|-|to|\u2192)\s*230\b/, "the held-out test window"],
  [/held[\s_-]?out|holdout|test[\s_-]?230/i, "a held-out role"],
  [/\b(?:cut|release|snapshot|photo|instance)\s+(?:at\s+)?2(?:2[89]|[3-9]\d)\b/i, "a cut after 227"],
  [/(?:^|[\s"'(])(?:\/home\/|\/tmp\/|\/Users\/|\/mnt\/|\/root\/|~\/|file:)/, "a local path"],
];

/** Every window a board's text names, as `a->b` pairs of releases. */
function windowsNamed(text: string): string[] {
  // Identifiers and digests are not windows: mask them before reading.
  const masked = text
    .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, "")
    .replace(/\b[0-9a-f]{40,64}\b/gi, "");
  const found = new Set<string>();
  for (const m of masked.matchAll(/(?<![\w.])([12]\d\d)\s*(?:->|\u2192)\s*([12]\d\d)(?![\w.])/g)) {
    found.add(`${m[1]}->${m[2]}`);
  }
  return [...found];
}

/**
 * What is wrong with a board, as sentences; an empty list when nothing is. The checks a
 * board must pass on the web, whatever wrote it: its schema, its n, its means, its
 * verdicts and its text.
 */
export function boardProblems(board: StageBoard): string[] {
  const problems: string[] = [];
  const say = (ok: boolean, problem: string) => {
    if (!ok) problems.push(problem);
  };

  say(board.schemaVersion === 1, `schema version ${String(board.schemaVersion)} is not 1`);
  say(/^S\d+[a-z]?$/.test(board.stage), `stage ${board.stage} is not a stage name`);
  say(board.decidesNothing === DECIDES_NOTHING, "the board does not say it decides nothing");
  say((TOY_WINDOW_LABELS as readonly string[]).includes(board.window.label), `window ${board.window.label} is not a toy window`);
  for (const fitting of board.fittingWindows) {
    say((TOY_WINDOW_LABELS as readonly string[]).includes(fitting.label), `fitting window ${fitting.label} is not a toy window`);
  }

  // The window's n: nine cells, summing to the window and to each setting.
  const windowN = board.window.cells;
  say(CELLS.every((c) => Number.isInteger(windowN[c]?.n) && windowN[c].n > 0), "the window does not give n for each of the nine cells");
  const total = CELLS.reduce((s, c) => s + (windowN[c]?.n ?? 0), 0);
  say(total === board.window.n, `the window's cells sum to ${total}, not ${board.window.n}`);
  for (const setting of SETTINGS) {
    const sum = CELLS.filter((c) => c.startsWith(setting)).reduce((s, c) => s + (windowN[c]?.n ?? 0), 0);
    say(sum === board.window.nBySetting[setting], `${setting} sums to ${sum}, not ${board.window.nBySetting[setting]}`);
  }

  // Every reading: nine cells with the window's n, and means that are its cells'.
  const keys = new Set<string>();
  const slugs = new Set<string>();
  for (const reading of board.readings) {
    const name = reading.key;
    say(!keys.has(name), `${name} is listed twice`);
    say(!slugs.has(reading.slug) && /^[a-z0-9][a-z0-9_-]*$/.test(reading.slug), `${name}: its slug ${reading.slug} is not a unique path segment`);
    keys.add(name);
    slugs.add(reading.slug);
    for (const cell of CELLS) {
      const figures = reading.cells[cell];
      say(figures !== undefined, `${name}: ${cell} is missing`);
      if (!figures) continue;
      say(figures.n === windowN[cell]?.n, `${name}: ${cell} has n ${figures.n}, the window ${windowN[cell]?.n}`);
      say(figures.n_w <= figures.n, `${name}: ${cell} weighs more targets than it has`);
      for (const metric of [...CELL_METRICS, "cov_w"] as const) {
        const value = figures[metric];
        say(value === null || (value >= 0 && value <= 1), `${name}: ${cell} ${metric} ${String(value)} is not a fraction`);
      }
    }
    for (const metric of CELL_METRICS) {
      const stated = reading.means[metric];
      const recomputed = meansOf(reading, metric);
      say(stated !== undefined, `${name}: no ${metric} means`);
      if (!stated) continue;
      for (const part of ["all", ...SETTINGS] as const) {
        say(stated[part].n === recomputed[part].n, `${name}: the ${metric} ${part} mean has n ${stated[part].n}, its cells ${recomputed[part].n}`);
        say(closeTo(stated[part].mean, recomputed[part].mean), `${name}: the ${metric} ${part} mean is not its cells' n-weighted mean`);
      }
      say(closeTo(stated.flatMean, recomputed.flatMean), `${name}: the ${metric} flat mean is not its cells' flat mean`);
    }
    for (const axis of MARGIN_AXES) {
      for (const cell of CELLS) {
        const rows = reading.margins[axis].filter((row) => row[0] === cell);
        if (rows.length === 0) continue;
        const sum = rows.reduce((s, row) => s + row[2], 0);
        say(sum === windowN[cell]?.n, `${name}: the ${axis} bands of ${cell} sum to ${sum}, not ${windowN[cell]?.n}`);
      }
    }
    for (const [cell, split] of Object.entries(reading.graphOnlyGains ?? {})) {
      say(cell.startsWith("PK"), `${name}: graph-only gains in ${cell}, outside partial knowledge`);
      if (!split) continue;
      say(split.with.n === split.without.n + split.graphOnlyGains.n, `${name}: the graph-only split of ${cell} does not sum to the cell`);
      say(split.with.n === windowN[cell as Cell]?.n, `${name}: the graph-only split of ${cell} is not the whole cell`);
    }
  }

  // Comparisons: a named metric, a verdict of the adoption rule, a payload digest, and pairs within the cell.
  for (const comparison of board.comparisons) {
    const name = comparison.key;
    say(Boolean(comparison.metric), `${name}: no metric named`);
    say((VERDICTS as readonly string[]).includes(comparison.verdict), `${name}: ${comparison.verdict} is not a verdict of the adoption rule`);
    say(/^[0-9a-f]{64}$/.test(comparison.payloadSha256), `${name}: no payload sha256`);
    for (const [cell, panel] of Object.entries(comparison.cells)) {
      if (!panel) continue;
      const cellN = windowN[cell as Cell]?.n;
      say(cellN !== undefined, `${name}: ${cell} is not a cell`);
      say(panel.n_paired !== null && panel.n_paired > 0 && panel.n_paired <= (cellN ?? 0), `${name}: ${cell} pairs ${String(panel.n_paired)} of ${cellN} targets`);
    }
  }

  // Refusals are refusals: each says what refused it and what came of it.
  for (const refusal of board.refusals) {
    say(refusal.refusedWith.trim().length > 0, `${refusal.label}: says nothing of what refused it`);
    say(refusal.then !== null && typeof refusal.then === "object", `${refusal.label}: says nothing of what came of it`);
  }

  // Each source and each failure review is named by its sha256.
  for (const source of board.sources) say(/^[0-9a-f]{64}$/.test(source.sha256), `${source.record}: no sha256`);
  say(board.failureReviews.length > 0, "no failure review");
  for (const review of board.failureReviews) {
    say(/^[0-9a-f]{64}$/.test(review.sha256), `${review.record}: no sha256`);
    for (const protein of review.workedProteins) {
      say(/^(?:[OPQ][0-9][A-Z0-9]{3}[0-9]|[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})$/.test(protein.accession), `${review.record}: ${protein.accession} is not a UniProt accession`);
    }
  }

  // The text: no other window, nothing held out, no local path.
  const text = JSON.stringify(board);
  for (const window of windowsNamed(text)) {
    say((TOY_WINDOW_LABELS as readonly string[]).includes(window), `the board names the window ${window}`);
  }
  for (const [pattern, what] of FORBIDDEN) say(!pattern.test(text), `the board names ${what}`);
  return problems;
}

/**
 * What is wrong with the front page's summary of a stage (`latestStage` in
 * ladderStatus.json) against the stage's board and the digest of the board's file; an
 * empty list when nothing is. The generator writes both from the same records, so any
 * difference means one of them was edited by hand.
 */
export function latestStageProblems(latest: LatestStage, board: StageBoard, boardSha256: string): string[] {
  const problems: string[] = [];
  const say = (ok: boolean, problem: string) => {
    if (!ok) problems.push(problem);
  };
  say(latest.stage === board.stage && latest.board === board.stage, `the summary names ${latest.stage}, the board ${board.stage}`);
  say(latest.window.id === board.window.id && latest.window.label === board.window.label, "the summary names another window");
  say(latest.boardSha256 === boardSha256, `the board's file is not the one summarised (sha256 ${boardSha256})`);
  say(latest.readings === board.readings.length, `the summary counts ${latest.readings} readings, the board ${board.readings.length}`);
  say(latest.refusals === board.refusals.length, `the summary counts ${latest.refusals} refusals, the board ${board.refusals.length}`);
  const counts = verdictCounts(board);
  say(latest.comparisons.read === board.comparisons.length, "the summary counts other comparisons");
  for (const verdict of new Set([...Object.keys(counts), ...Object.keys(latest.comparisons).filter((k) => k !== "read")])) {
    say((latest.comparisons[verdict] ?? 0) === (counts[verdict] ?? 0), `the summary counts ${verdict} differently`);
  }
  say(
    JSON.stringify(latest.parts) === JSON.stringify(board.parts.map((p) => ({ part: p.part, deploy: p.deploy, revision: p.revision }))),
    "the summary's parts are not the board's",
  );
  for (const reading of board.readings) {
    say(latest.rungs.includes(reading.rung.position), `${reading.key} reads rung ${reading.rung.position}, which the summary does not name`);
  }
  for (const headline of latest.headline) {
    const reading = board.readings.find((r) => r.key === headline.key);
    say(reading !== undefined, `the summary's ${headline.role} reading ${headline.key} is not on the board`);
    if (!reading) continue;
    say(headline.slug === reading.slug, `${headline.key}: another page (${headline.slug}, the board ${reading.slug})`);
    say(headline.evaluationResult === reading.ids.evaluationResult, `${headline.key}: another evaluation result`);
    say(headline.revision === reading.revision, `${headline.key}: another revision`);
    say(JSON.stringify(headline.fmax_w) === JSON.stringify(reading.means.fmax_w), `${headline.key}: its fmax_w means are not the board's`);
  }
  return problems;
}

/** The readings of a board grouped by rung, in ladder order as the board lists them. */
export function readingsByRung(board: StageBoard): Array<{ rung: StageReading["rung"]; readings: StageReading[] }> {
  const groups: Array<{ rung: StageReading["rung"]; readings: StageReading[] }> = [];
  for (const reading of board.readings) {
    const group = groups.find((g) => g.rung.concept === reading.rung.concept);
    if (group) group.readings.push(reading);
    else groups.push({ rung: reading.rung, readings: [reading] });
  }
  return groups;
}

/** How many comparisons reached each verdict. */
export function verdictCounts(board: StageBoard): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const comparison of board.comparisons) counts[comparison.verdict] = (counts[comparison.verdict] ?? 0) + 1;
  return counts;
}

/** A figure as the board shows it: three places, or a dash when there is none. */
export function figure(value: number | null | undefined, places = 3): string {
  return value === null || value === undefined ? "-" : value.toFixed(places);
}

/** A signed difference, as a comparison shows it. */
export function signed(value: number | null | undefined, places = 3): string {
  if (value === null || value === undefined) return "-";
  const text = value.toFixed(places);
  return value > 0 ? `+${text}` : text;
}

/** The UniProt entry of an accession. */
export function uniprotUrl(accession: string): string {
  return `https://www.uniprot.org/uniprotkb/${accession}/entry`;
}
