// The stage boards published so far, by stage: one JSON per toy stage, generated from the
// stage's verified records by the ladder driver's board generator, which also writes this file.
// Do not edit by hand; run the generator again.
//
// A JSON import is typed wider than a board (a margin row reads as an array, not a tuple), so
// each board is cast through unknown; tests/stageBoards.test.tsx checks every board's shape.
import type { StageBoard } from "@/lib/stageBoard";

/** Every board, by its stage. */
export const STAGE_BOARDS: Record<string, StageBoard> = {};
