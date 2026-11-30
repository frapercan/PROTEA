"use client";

// The paired comparisons of a window's results against one baseline, per cell.
//
// Each cell is the arm's f_micro_w minus the baseline's, with the interval of a
// paired bootstrap over proteins (compare_paired_panels, read from its job). A
// cell where either side's headline peaks at an edge of the threshold grid is
// marked, since no verdict is read from an edge (ADR-D55).
//
// Each row says what its comparison is before its numbers: the rung of the
// literature ladder it was declared to belong to, how its intervals hold (each
// cell alone, or the nine together with a wider level per cell), and, when the
// arms were read at declared thresholds, the weights that declared them. The
// comparisons are read once by the window page, which hands the same list to the
// panel above; the arms are the window summary's, named as the panel names them.

import Link from "next/link";
import { useMemo, useState } from "react";
import { useTranslations } from "next-intl";
import { LadderDeclarationChip } from "@/components/LadderDeclarationChip";
import { edgeMark } from "@/lib/headlineMaximum";
import {
  baselinesOf,
  deltaText,
  intervalFamily,
  panelNote,
  percent,
  verdictTone,
  type PairedComparison,
} from "@/lib/pairedComparison";
import { ARM_SEPARATOR, armLabel, type SummaryResult } from "@/lib/windowPanel";

const CATEGORIES = ["NK", "LK", "PK"] as const;
const NAMESPACES = ["BPO", "MFO", "CCO"] as const;

/** A result as the baseline picker names it: its arm, its reading and its id. */
function resultLabel(r: SummaryResult | undefined, id: string): string {
  if (!r) return id.slice(0, 8);
  const reading = r.arm.reading === "percentile_rank" ? "percentile" : r.arm.reading;
  return [armLabel(r), reading, r.id.slice(0, 8)].filter(Boolean).join(ARM_SEPARATOR);
}

/** The mark beside a figure when either side's headline sits at an edge of the grid. */
function edgeOf(r: SummaryResult | undefined, cell: string): string {
  const found = r?.cells[cell];
  return found?.tau != null ? edgeMark({ tau: found.tau, edge: found.edge === "top" || found.edge === "bottom" ? found.edge : null }) : "";
}

const TONE = {
  higher: "text-emerald-700",
  lower: "text-rose-700",
  unresolved: "text-slate-500",
} as const;

/** How a comparison's intervals hold, in the reader's language. */
function IntervalLine({ comparison }: { comparison: PairedComparison }) {
  const t = useTranslations("evaluation.paired");
  const family = intervalFamily(comparison);
  const text =
    family.kind === "simultaneous"
      ? t("intervals.simultaneous", {
          joint: family.joint != null ? percent(family.joint) : "?",
          cells: family.cells,
          perCell: family.perCell != null ? percent(family.perCell) : "?",
          method: family.method,
        })
      : t("intervals.perPanel", {
          level: family.level != null ? percent(family.level) : "?",
          method: family.method || "?",
        });
  return <span className="block text-[10px] text-slate-500">{text}</span>;
}

/** The weights each arm was read at, when the comparison read declared thresholds. */
function DeclaredThresholds({ comparison, locale }: { comparison: PairedComparison; locale: string }) {
  const t = useTranslations("evaluation.paired");
  const ids = [comparison.declared_threshold_id, comparison.baseline_declared_threshold_id];
  if (!ids[0] || !ids[1]) return null;
  const link = (id: string) => {
    const weights = comparison.model_weights?.[id];
    return (
      <Link href={`/${locale}/instrument/weights#${id}`} className="font-mono text-blue-700 hover:underline" title={id}>
        {weights ? `${weights.kind} ${weights.sha256.slice(0, 8)}` : id.slice(0, 8)}
      </Link>
    );
  };
  return (
    <span className="block text-[10px] text-slate-500">
      {t.rich("thresholds", { arm: () => link(ids[0] as string), baseline: () => link(ids[1] as string) })}
    </span>
  );
}

export default function PairedComparisons({
  results,
  comparisons,
  locale,
}: {
  /** The window's results, as its summary reads them. */
  results: SummaryResult[];
  /** The window's comparisons: null while they are read, "failed" if they could not be. */
  comparisons: PairedComparison[] | null | "failed";
  locale: string;
}) {
  const t = useTranslations("evaluation");
  const [baseline, setBaseline] = useState<string>("");
  const listed = useMemo(() => (Array.isArray(comparisons) ? comparisons : []), [comparisons]);

  const byId = useMemo(() => new Map(results.map((r) => [r.id, r])), [results]);
  const baselines = useMemo(() => baselinesOf(listed), [listed]);
  const chosen = baseline || baselines[0] || "";
  const rows = listed.filter((c) => c.baseline_evaluation_result_id === chosen);

  return (
    <section className="mt-6 rounded-lg border bg-white shadow-sm" id="paired-comparisons">
      <header className="border-b px-4 py-3">
        <h2 className="text-sm font-semibold uppercase tracking-wide text-slate-600">
          {t("pairedTitle")}
        </h2>
      </header>
      {comparisons === "failed" ? (
        <p className="px-4 py-3 text-xs text-rose-600">{t("pairedFailed")}</p>
      ) : comparisons === null ? null : baselines.length === 0 ? (
        <p className="px-4 py-6 text-center text-sm text-slate-600">{t("pairedNone")}</p>
      ) : (
        <>
          <p className="border-b px-4 py-2 text-xs text-slate-600">{t("pairedLegend")}</p>
          <div className="flex flex-wrap items-center gap-2 border-b px-4 py-2 text-xs">
            <label htmlFor="paired-baseline" className="text-slate-600">
              {t("pairedBaseline")}
            </label>
            <select
              id="paired-baseline"
              value={chosen}
              onChange={(e) => setBaseline(e.target.value)}
              className="max-w-full rounded-md border bg-white px-2 py-1 font-mono text-xs text-slate-700"
            >
              {baselines.map((b) => (
                <option key={b} value={b}>
                  {resultLabel(byId.get(b), b)}
                </option>
              ))}
            </select>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b bg-slate-50 font-semibold uppercase tracking-wide text-slate-600">
                  <th className="px-3 py-2 text-left">{t("paired.arm")}</th>
                  {CATEGORIES.flatMap((cat) =>
                    NAMESPACES.map((ns) => (
                      <th key={`${cat}-${ns}`} className="px-2 py-2 text-right">
                        {cat}/{ns}
                      </th>
                    )),
                  )}
                </tr>
              </thead>
              <tbody>
                {rows.map((c) => {
                  const arm = byId.get(c.evaluation_result_id);
                  const base = byId.get(c.baseline_evaluation_result_id);
                  return (
                    <tr key={c.job_id} className="border-b align-top text-slate-700">
                      <td className="min-w-[16rem] px-3 py-2">
                        <div className="flex flex-col items-start gap-1">
                          <LadderDeclarationChip comparison={c} />
                          <span className="font-mono">{resultLabel(arm, c.evaluation_result_id)}</span>
                          <IntervalLine comparison={c} />
                          <DeclaredThresholds comparison={c} locale={locale} />
                          <Link
                            href={`/${locale}/instrument/jobs/${c.job_id}`}
                            className="font-mono text-[10px] text-blue-600 hover:underline"
                            title={c.job_id}
                          >
                            {t("paired.job", { job: c.job_id.slice(0, 8) })}
                          </Link>
                        </div>
                      </td>
                      {CATEGORIES.flatMap((cat) =>
                        NAMESPACES.map((ns) => {
                          const cell = `${cat}:${ns}`;
                          const panel = c.panels[cell];
                          if (!panel) {
                            return (
                              <td key={`${c.job_id}-${cell}`} className="px-2 py-2 text-right">
                                {"—"}
                              </td>
                            );
                          }
                          const edge = edgeOf(arm, cell) || edgeOf(base, cell);
                          return (
                            <td
                              key={`${c.job_id}-${cell}`}
                              className={`px-2 py-2 text-right font-mono tabular-nums ${TONE[verdictTone(panel)]}`}
                              title={panelNote(panel, c)}
                            >
                              {deltaText(panel)}
                              {edge ? <span className="text-amber-700"> {edge}</span> : null}
                            </td>
                          );
                        }),
                      )}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  );
}
