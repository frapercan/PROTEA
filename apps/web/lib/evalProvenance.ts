// Pure resolvers for an evaluation result's provenance strip
// (slice F-METHOD-EVAL-SURFACE): from a result's record to the chips it draws.
//
// Two generations of results record different things. The earlier one carried
// four markers a harness wrote:
//
//   - frame:           "parity" | "internal"  (the harness label; "parity" is the
//                      frame held at parity with the reference pipeline, which a
//                      result stored before 2026-11-30 spells "lafa")
//   - temporal_window: free text, e.g. "SELECT_220_227" | "FINAL_227_230"
//   - arms_enabled:    flag dict { knn, reranker, mlp_tower, interpro }
//   - leakage_role:    "select" | "test" | "probe"  (ADR D40)
//
// The current generation records none of the first three. Each of its results
// carries a seal instead (`frame_digest`), a digest of the fields that make two
// numbers comparable, which the API resolves back to those fields
// (`frame_material`) when it can, and it is measured on the window it is listed
// under. A chip for a field a result does not record reads as an error: "frame ?",
// "window ?" and "arms ?" stood on every current result of the public window,
// 341 of 341, on 2026-11-30. So a resolver returns null for a field its result
// does not record, and the strip draws what is known in its place.
//
// The words are the catalogue's, under `resultProvenance`, in the five locales:
// every resolver takes that namespace's translator.

export type EvalArms = Record<string, boolean>;

/**
 * The fields a seal stands for, as the API resolved them: the material its
 * digest was taken over (protea/core/operations/seal_evaluation_frames.py).
 * Every field optional, so a record from before a field joined the frame reads.
 */
export type FrameMaterial = {
  evaluation_set_id?: string | null;
  pivot_snapshot_id?: string | null;
  information_accretion_set_id?: string | null;
  temporal_window?: string | null;
  max_terms?: number | string | null;
  max_distance?: number | string | null;
  restrict_gt_to_predicted?: boolean | null;
  th_step?: number | string | null;
  toi_file?: string | null;
  toi_rule?: string | null;
  /** Absent when the scores were read raw: the field joined the frame later and
   *  is left out of it at that value, so no earlier seal moved. */
  score_reading?: string | null;
};

/** The fields of a result the strip reads. Every one optional: a result of one
 *  generation lacks the fields of the other. */
export type EvalProvenance = {
  /** The earlier generation's harness label: which harness wrote the number. */
  frame?: string | null;
  /** The frame seal: a digest of the window, the pivot, the accretion set and the
   *  evaluation's settings. `frame` says which harness wrote the number; this
   *  says whether it may be read beside another one. */
  frame_digest?: string | null;
  /** What the seal stands for, when the API could resolve it. */
  frame_material?: FrameMaterial | null;
  temporal_window?: string | null;
  arms_enabled?: EvalArms | null;
  leakage_role?: string | null;
};

export type Badge = {
  label: string;
  className: string;
  title: string;
};

/** The translator of the catalogue's `resultProvenance` namespace. */
export type Translate = (key: string, values?: Record<string, string | number>) => string;

const NEUTRAL = "bg-slate-100 text-slate-700 ring-1 ring-inset ring-slate-300";
const FRAME = "bg-violet-50 text-violet-800 ring-1 ring-inset ring-violet-200";
const AMBER = "bg-amber-50 text-amber-800 ring-1 ring-inset ring-amber-200";
const EMERALD = "bg-emerald-50 text-emerald-800 ring-1 ring-inset ring-emerald-200";
const SKY = "bg-sky-50 text-sky-800 ring-1 ring-inset ring-sky-200";

function recorded(value: string | null | undefined): string | null {
  const v = (value ?? "").trim();
  return v === "" ? null : v;
}

/** `table[key]` when the table itself holds the key: a recorded value is data,
 *  and "constructor" must not find a function on the prototype. */
function own<T>(table: Record<string, T>, key: string): T | undefined {
  return Object.prototype.hasOwnProperty.call(table, key) ? table[key] : undefined;
}

// --- Harness label (earlier generation) ---

/** Each stored harness label, a value of the record, with the catalogue key its words
 *  are under. A result stored before 2026-11-30 spells the parity frame by its earlier
 *  name. */
const HARNESS: Record<string, { key: string; className: string }> = {
  "parity": { key: "parity", className: FRAME },
  "lafa": { key: "parity", className: FRAME },
  "internal": { key: "internal", className: NEUTRAL },
};

/** The harness label an earlier result recorded, or null when it recorded none. */
export function frameBadge(frame: string | null | undefined, t: Translate): Badge | null {
  const value = recorded(frame);
  if (value === null) return null;
  const known = own(HARNESS, value);
  if (known) {
    return { label: t(`harness.${known.key}.label`), title: t(`harness.${known.key}.title`), className: known.className };
  }
  return { label: t("harness.other.label", { frame: value }), title: t("harness.other.title"), className: NEUTRAL };
}

// --- Frame, from its seal ---

/** Each score reading and each terms rule the evaluator writes, with its catalogue key. */
const READINGS: Record<string, string> = { raw: "raw", percentile_rank: "percentileRank" };
const TERMS_RULES: Record<string, string> = { live_in_both_ends: "liveInBothEnds", pivot_terms: "pivotTerms" };

function shortId(id: string): string {
  return id.slice(0, 8);
}

function readingWords(m: FrameMaterial, t: Translate): string {
  const reading = recorded(m.score_reading) ?? "raw";
  const key = own(READINGS, reading);
  return key ? t(`frame.reading.${key}`) : reading;
}

function populationWords(m: FrameMaterial, t: Translate): string {
  if (m.restrict_gt_to_predicted == null) return t("frame.notRecorded");
  return t(m.restrict_gt_to_predicted ? "frame.population.predicted" : "frame.population.all");
}

function termsWords(m: FrameMaterial, t: Translate): string {
  if (recorded(m.toi_file)) return t("frame.terms.file");
  const rule = recorded(m.toi_rule);
  if (rule === null) return t("frame.notRecorded");
  const key = own(TERMS_RULES, rule);
  return key ? t(`frame.terms.${key}`) : t("frame.terms.rule", { rule });
}

function capsWords(m: FrameMaterial, t: Translate): string {
  const terms = m.max_terms ?? null;
  const distance = m.max_distance ?? null;
  if (terms !== null && distance !== null) return t("frame.caps.both", { terms, distance });
  if (terms !== null) return t("frame.caps.terms", { terms });
  if (distance !== null) return t("frame.caps.distance", { distance });
  return t("frame.caps.none");
}

/**
 * The frame a current result's seal stands for, in words, or null when the API
 * could not resolve the seal. The label names the score reading and the
 * population, the two settings that tell the frames of one window apart; the
 * title names every field the seal was taken over.
 */
export function resolvedFrameBadge(material: FrameMaterial | null | undefined, t: Translate): Badge | null {
  if (!material) return null;
  const reading = readingWords(material, t);
  const population = populationWords(material, t);
  const accretion = recorded(material.information_accretion_set_id);
  const pivot = recorded(material.pivot_snapshot_id);
  const step = material.th_step ?? null;
  return {
    label: t("frame.label", { reading, population }),
    title: t("frame.title", {
      reading,
      population,
      terms: termsWords(material, t),
      weighting: accretion
        ? t("frame.weighting.weighted", { id: shortId(accretion) })
        : t("frame.weighting.unweighted"),
      step: step === null ? t("frame.notRecorded") : String(step),
      caps: capsWords(material, t),
      pivot: pivot ? shortId(pivot) : t("frame.notRecorded"),
    }),
    className: FRAME,
  };
}

// --- Seal ---
//
// The frame says what a number was measured under. The seal says whether it may
// be read beside another one, which is the question the page exists to answer:
// two results are comparable when their digests match, and an unsealed result is
// comparable with nothing, including itself scored again.

/** The frame seal, shortened for display but never to the point of ambiguity:
 *  the digest is 24 hex characters after the `f-` prefix and the first ten tell
 *  every frame the record holds apart. */
export function sealBadge(digest: string | null | undefined, t: Translate): Badge {
  const d = recorded(digest);
  if (d === null) {
    return { label: t("seal.unsealed.label"), title: t("seal.unsealed.title"), className: AMBER };
  }
  return { label: d.slice(0, 12), title: t("seal.sealed.title", { digest: d }), className: EMERALD };
}

// --- Window ---

export type WindowKind = "select" | "final" | "other";

export type WindowLabel = Badge & { kind: WindowKind };

/** An earlier result's window token, classified, or null when it recorded none.
 *  Tokens conventionally read `SELECT_<t-1>_<t0>` (selection window) or
 *  `FINAL_<t0>_<t1>` (report-once test window); anything else is "other". The
 *  raw token is the label, so the exact band stays visible. */
export function windowLabel(token: string | null | undefined, t: Translate): WindowLabel | null {
  const value = recorded(token);
  if (value === null) return null;
  const upper = value.toUpperCase();
  if (upper.startsWith("SELECT")) {
    return { kind: "select", label: value, className: AMBER, title: t("window.selection.title") };
  }
  if (upper.startsWith("FINAL") || upper.startsWith("TEST")) {
    return { kind: "final", label: value, className: EMERALD, title: t("window.test.title") };
  }
  return { kind: "other", label: value, className: NEUTRAL, title: t("window.other.title") };
}

/** The evaluation window a result was measured on: its evaluation set, by the
 *  name the page gives it, or by its id while the name is not known. */
export type MeasuredWindow = { id: string; name: string | null };

export function measuredWindowBadge(window: MeasuredWindow | null | undefined, t: Translate): Badge | null {
  if (!window) return null;
  return {
    label: t("window.measured.label", { name: window.name ?? shortId(window.id) }),
    title: t("window.measured.title", { id: window.id }),
    className: NEUTRAL,
  };
}

// --- Method arms (earlier generation) ---

/** Canonical arm order, each arm's key in the record with the catalogue key its
 *  name is under. Driven by a constant (not the payload keys) so the chips keep
 *  their order and a new arm slots in here and in the catalogue. */
export const ARM_ORDER: readonly { key: string; name: string }[] = [
  { key: "knn", name: "nearestNeighbours" },
  { key: "reranker", name: "reranker" },
  { key: "mlp_tower", name: "perceptronTower" },
  { key: "interpro", name: "interPro" },
];

export type ArmBadge = { key: string; label: string; title: string; enabled: boolean };

/** One chip per canonical arm with its enabled flag, or null when the result
 *  recorded no composition. */
export function armsList(arms: EvalArms | null | undefined, t: Translate): ArmBadge[] | null {
  if (arms == null || typeof arms !== "object") return null;
  return ARM_ORDER.map(({ key, name }) => {
    const label = t(`arms.names.${name}`);
    const enabled = Boolean(arms[key]);
    return { key, label, enabled, title: t(enabled ? "arms.enabled" : "arms.disabled", { arm: label }) };
  });
}

// --- Leakage role ---

const ROLES: Record<string, string> = { select: AMBER, test: EMERALD, probe: SKY };

/** The ADR D40 leakage-hygiene role a result recorded, or null when it recorded none. */
export function leakageBadge(role: string | null | undefined, t: Translate): Badge | null {
  const value = recorded(role);
  if (value === null) return null;
  const className = own(ROLES, value);
  if (className) {
    return { label: t(`role.${value}.label`), title: t(`role.${value}.title`), className };
  }
  return { label: t("role.other.label", { role: value }), title: t("role.other.title"), className: NEUTRAL };
}

/** True when at least one provenance field is populated. Lets callers skip
 *  the badge strip entirely on rows that record none. */
export function hasAnyProvenance(p: EvalProvenance | null | undefined): boolean {
  if (!p) return false;
  return (
    (p.frame ?? null) !== null ||
    (p.frame_digest ?? null) !== null ||
    (p.temporal_window ?? null) !== null ||
    (p.leakage_role ?? null) !== null ||
    (p.arms_enabled != null && typeof p.arms_enabled === "object")
  );
}
