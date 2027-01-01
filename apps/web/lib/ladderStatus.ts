/**
 * Where each rung of the literature ladder stands: the front page's status
 * block, driven by one small data file (`ladderStatus.json`).
 *
 * The file holds states and provenance only: which pull requests built a rung's
 * method, and whether the rung has been read on the toy windows or on the full
 * corpus. A rung's name is the semantic model's concept (the rung cards of
 * frapercan/protein-function-prediction-semantic-model); its words are the model's
 * labels in the five locales, which scripts/build_model_labels.py generates from the
 * platform's pinned copy into `messages/model/<locale>.json`, the `model` namespace.
 *
 * Nothing here is read from the API: no route serves the ladder yet (the
 * surfaces design plans `GET /ladder`), so the file is updated by hand with the
 * pull request that moves a rung, the way a record is, and its `asOf` moves with
 * it. At the end of a stage the ladder driver's board generator writes the
 * stage's board (lib/stageBoards, lib/stageBoard.ts) and updates this file from
 * the same verified records: `latestStage`, the rungs the stage read, `asOf`.
 */

import status from "./ladderStatus.json";

export type StageState = "not_started" | "running" | "read";

export type MethodFamily = "explainable-units" | "embedding-reranker" | "world-model";

export type RungStatus = {
  /** The rung card's concept id in the semantic model. */
  concept: string;
  /** The rung's display position on the ladder, as the model gives it. */
  position: string;
  /** The family of the rung's method (ADR-D60); null for the reading of an arm, which has none. */
  family: MethodFamily | null;
  /** Pull requests on develop that built the rung's method; empty while it is not built. */
  builtBy: number[];
  /**
   * Its reading on the toy windows, with the stage of the toy driver that reads it, or
   * the stages, in the order they read it, when more than one did. A rung read outside
   * the driver's stages names no stage and carries a note that says how it was read.
   */
  toy: { state: StageState; stage?: string | string[]; note?: string };
  /** Its reading on the full corpus, in the public store. */
  corpus: { state: StageState };
};

export type ToyReading = {
  stage: string;
  firstRung: string;
  lastRung: string;
  arms: number;
  windows: number;
  cells: number;
  readings: number;
  targetsPerWindow: number;
  /** The code revision the readings were produced at. */
  revision: string;
  /** The earlier revision whose readings they reproduce exactly. */
  reproducedFrom: string;
  largestOracleDifference: string;
  notRuleDeviationPairs: { fewest: number; most: number };
  pairsPerWindow: { fewest: number; most: number };
  /**
   * A stage declared running on the toy, with its first and last rung. A file kept by
   * hand cannot know what runs now, so it is left out unless a stage is declared
   * running, and the front page then claims nothing runs.
   */
  running?: { stage: string; firstRung: string; lastRung: string };
};

/** n-weighted means of one metric over the window and each setting, each with its n, and the flat mean. */
export type MeansWithN = Record<"all" | "NK" | "LK" | "PK", { mean: number | null; n: number }> & {
  flatMean: number | null;
};

/**
 * The last stage of the toy whose board is published, as the board generator writes it
 * from the stage's verified records: the parts that ran it and their revisions, the
 * rungs it read, how many readings, comparisons (by verdict) and refusals, and three
 * readings by role (ours, the calibrated maximum, the coverage guarantee) with their
 * weighted Fmax, n-weighted per setting. `boardSha256` is the digest of the board's file.
 */
export type LatestStage = {
  stage: string;
  /** The board's name in lib/stageBoards. */
  board: string;
  endedAt: string;
  window: { id: string; label: string };
  parts: Array<{ part: string; deploy: string; revision: string }>;
  rungs: string[];
  readings: number;
  comparisons: { read: number } & Record<string, number>;
  refusals: number;
  headline: Array<{
    role: "ours" | "calibratedMaximum" | "coverageGuarantee";
    key: string;
    /** The reading's page under its stage's board. */
    slug: string;
    evaluationResult: string;
    revision: string;
    fmax_w: MeansWithN;
  }>;
  boardSha256: string;
};

export type LadderStatus = {
  asOf: string;
  semanticModelVersion: string;
  toyReading: ToyReading;
  rungs: RungStatus[];
  /** Absent until a stage's board is published. */
  latestStage?: LatestStage;
};

export const LADDER_STATUS = status as LadderStatus;

/** The repository the platform's pull requests and revisions live in. */
export const REPOSITORY = "https://github.com/frapercan/PROTEA";

/** The semantic model, whose rung cards name the rungs. */
export const SEMANTIC_MODEL = "https://github.com/frapercan/protein-function-prediction-semantic-model";

/** ADR-D67, the ladder's protocol, as published in the repository. */
export const LADDER_PROTOCOL = `${REPOSITORY}/blob/develop/docs/source/adr/D67-the-literature-ladder.rst`;

export function pullRequestUrl(n: number): string {
  return `${REPOSITORY}/pull/${n}`;
}

export function revisionUrl(sha: string): string {
  return `${REPOSITORY}/commit/${sha}`;
}

/** A revision as people quote it: its first seven characters. */
export function shortRevision(sha: string): string {
  return sha.slice(0, 7);
}

/** Whether a pull request on develop has built the rung's method. */
export function isBuilt(rung: RungStatus): boolean {
  return rung.builtBy.length > 0;
}

/** The stages of the toy driver a rung names, in the order they read it. */
export function toyStages(rung: RungStatus): string[] {
  const { stage } = rung.toy;
  if (stage === undefined) return [];
  return typeof stage === "string" ? [stage] : stage;
}

/** The rungs the table says a stage of the toy read, in ladder order. */
export function rungsReadIn(rungs: readonly RungStatus[], stage: string): RungStatus[] {
  return rungs.filter((r) => r.toy.state === "read" && toyStages(r).includes(stage));
}

/** How many rungs have reached each milestone, for the block's summary line. */
export function ladderCounts(rungs: readonly RungStatus[]): {
  total: number;
  built: number;
  readOnToy: number;
  runningOnToy: number;
  readOnCorpus: number;
} {
  return {
    total: rungs.length,
    built: rungs.filter(isBuilt).length,
    readOnToy: rungs.filter((r) => r.toy.state === "read").length,
    runningOnToy: rungs.filter((r) => r.toy.state === "running").length,
    readOnCorpus: rungs.filter((r) => r.corpus.state === "read").length,
  };
}
