// An evaluation result's provenance strip (slice F-METHOD-EVAL-SURFACE).
//
// Draws what the result's record says it was measured under, as compact chips:
// the frame (the harness label an earlier result recorded, or what a current
// result's seal stands for), the seal itself, the window, the leakage-hygiene
// role and, on an earlier result, its method arms.
//
// A field the result does not record gets no chip. Each current result carried
// "frame ?", "window ?" and "arms ?" for three fields its generation never
// records, which read as errors; the window it was measured on and the frame
// its seal resolves to stand in their place. A result of the earlier generation
// shows its own fields as it always did.
//
// Pure presentation over the resolvers in lib/evalProvenance.ts, in the words
// of the catalogue's `resultProvenance` namespace; no data fetching, so it
// never blocks render.

import { useTranslations } from "next-intl";

import {
  armsList,
  frameBadge,
  hasAnyProvenance,
  leakageBadge,
  measuredWindowBadge,
  resolvedFrameBadge,
  sealBadge,
  windowLabel,
  type Badge,
  type EvalProvenance,
  type MeasuredWindow,
} from "@/lib/evalProvenance";

const CHIP = "inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[10px] font-medium";

const ARM_ON = "bg-blue-50 text-blue-800 ring-1 ring-inset ring-blue-200";
const ARM_OFF = "bg-slate-50 text-slate-400 ring-1 ring-inset ring-slate-200 line-through";

type Props = {
  provenance: EvalProvenance | null | undefined;
  /** The evaluation window the result was measured on, drawn when the result
   *  records no window token of its own. */
  measuredOn?: MeasuredWindow | null;
  /** When true, render nothing if the result records no provenance field (used
   *  in dense tables, where an empty strip would just be noise). */
  hideWhenEmpty?: boolean;
  className?: string;
};

function Chip({ badge, testId }: { badge: Badge | null; testId?: string }) {
  if (!badge) return null;
  return (
    <span className={`${CHIP} ${badge.className}`} title={badge.title} data-testid={testId}>
      {badge.label}
    </span>
  );
}

/** Compact provenance strip for one EvaluationResult. */
export function EvalProvenanceBadges({
  provenance,
  measuredOn = null,
  hideWhenEmpty = false,
  className = "",
}: Props) {
  const t = useTranslations("resultProvenance");
  if (hideWhenEmpty && !hasAnyProvenance(provenance)) return null;

  const p = provenance ?? {};
  const arms = armsList(p.arms_enabled, t);

  return (
    <div
      className={`flex flex-wrap items-center gap-1 ${className}`}
      data-testid="eval-provenance-badges"
    >
      {/* The window a result was measured on: its own token when it recorded
          one, the evaluation set it is listed under otherwise. */}
      <Chip badge={windowLabel(p.temporal_window, t) ?? measuredWindowBadge(measuredOn, t)} testId="window-badge" />
      <Chip badge={frameBadge(p.frame, t)} testId="harness-badge" />
      <Chip badge={resolvedFrameBadge(p.frame_material, t)} testId="frame-badge" />
      {/* Beside the frame, never instead of it: one says what the number was
          measured under, the other whether it may be read beside another. */}
      <Chip badge={sealBadge(p.frame_digest, t)} testId="seal-badge" />
      <Chip badge={leakageBadge(p.leakage_role, t)} testId="role-badge" />
      {arms ? (
        <span className="inline-flex flex-wrap items-center gap-0.5" aria-label={t("arms.group")}>
          {arms.map((a) => (
            <span key={a.key} className={`${CHIP} ${a.enabled ? ARM_ON : ARM_OFF}`} title={a.title}>
              {a.label}
            </span>
          ))}
        </span>
      ) : null}
    </div>
  );
}
