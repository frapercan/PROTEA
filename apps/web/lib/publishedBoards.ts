import type { StageBoard } from "@/lib/stageBoard";
import { STAGE_BOARDS } from "@/lib/stageBoards";

/**
 * The stage boards the site publishes (lib/stageBoards, written by the ladder driver's
 * board generator). Only the board pages import this module: a board is a few hundred
 * kilobytes, and the front page reads its stage's summary from lib/ladderStatus.json.
 */

/** The board of a stage, or nothing when the site publishes none for it. */
export function publishedBoard(stage: string): StageBoard | undefined {
  return Object.hasOwn(STAGE_BOARDS, stage) ? STAGE_BOARDS[stage] : undefined;
}

/** Every published board, the newest first. */
export function publishedBoards(): StageBoard[] {
  return Object.values(STAGE_BOARDS).sort((a, b) => b.generatedAt.localeCompare(a.generatedAt));
}
