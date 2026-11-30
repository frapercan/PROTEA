// A window as people name it: its two releases, its use in the ladder's protocol
// and the population it scores.
//
// The window list labelled a window by its two releases, its delta and the date
// it was built, so the toy window 211 -> 227 and the full one over the same two
// releases read alike, and nothing said which windows fit the methods and which
// one selects among them. A window's role is the use a study allows for it
// (semantic model, window_role): training windows fit, the validation window
// selects, and the held-out test is read once, at the end, by the author's word.

/** What a window may be used for, as the reader is told it. */
export type WindowUse = "fitting" | "selection" | "heldOutTest" | "none";

/**
 * The use a window's role allows, read from the role the record holds: ADR-D60's
 * three (training, validation, held_out_test) and ADR D40's legacy valid and test.
 */
export function windowUse(role: string | null | undefined): WindowUse {
  switch (role) {
    case "training":
      return "fitting";
    case "validation":
    case "valid":
      return "selection";
    case "held_out_test":
    case "test":
      return "heldOutTest";
    default:
      return "none";
  }
}

/** What a window label is made of; the page puts it in its reader's words. */
export type WindowLabelParts = {
  /** The GOA releases that open and close the window, when its ends are releases. */
  from: string | null;
  to: string | null;
  use: WindowUse;
  /** Whether the window is kept to a declared sample of its targets (a toy window). */
  sampled: boolean;
  /** How many targets it scores: its delta, restricted to the sample on a toy window. */
  targets: number | null;
};

export function windowLabelParts(window: {
  window_role?: string | null;
  target_query_set_id?: string | null;
  stats?: { delta_proteins?: number } | null;
}, ends: { from: string | number | null | undefined; to: string | number | null | undefined }): WindowLabelParts {
  return {
    from: ends.from == null ? null : String(ends.from),
    to: ends.to == null ? null : String(ends.to),
    use: windowUse(window.window_role),
    sampled: !!window.target_query_set_id,
    targets: window.stats?.delta_proteins ?? null,
  };
}
