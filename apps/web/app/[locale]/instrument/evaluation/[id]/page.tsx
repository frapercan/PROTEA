"use client";

// One evaluation window: its panel, its results and its paired comparisons.
//
// Three reads open the page, each once: the window, its summary (every result's
// arm and nine cells) and its whole-cell paired comparisons. The page used to
// read the window's whole result records next to the summary and the comparisons
// twice, one copy for the panel and one for the table below it: about 10.9 MB of
// JSON on the full 211 -> 227 window, 6.9 MB of it records nobody had opened. A
// result's record (the files it wrote, its provenance, the revision that
// evaluated it) is now read when its row is opened.

import Link from "next/link";
import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useParams, useSearchParams } from "next/navigation";
import { useTranslations } from "next-intl";
import { baseUrl, errorText, getEvaluationResult } from "@/lib/api";
import { EvalProvenanceBadges } from "@/components/EvalProvenanceBadges";
import { HistoryMark } from "@/components/HistoryMark";
import { isResultBeforeTheLadder } from "@/lib/history";
import type { FrameMaterial } from "@/lib/evalProvenance";
import StrataPanel from "@/components/StrataPanel";
import PairedComparisons from "@/components/PairedComparisons";
import WindowPanel from "@/components/window-panel/WindowPanel";
import { RunReceipt } from "@/components/RunReceipt";
import {
  GRID_FILE,
  HEADLINE_FILE,
  describeSource,
  fileSource,
  type ArtifactsRecord,
  type FileSource,
} from "@/lib/cellSource";
import { edgeMark, headlineMaximum, maximumNote, type Maximum } from "@/lib/headlineMaximum";
import { PRIMARY_METRIC, metricTooltip, metricValue } from "@/lib/metrics";
import type { PairedComparison } from "@/lib/pairedComparison";
import { armLabel, type PanelCell, type SummaryResult, type WindowSummary } from "@/lib/windowPanel";
import { windowLabelParts } from "@/lib/windowLabel";
import { useWindowName } from "@/lib/useWindowName";

type NsMetrics = {
  /**
   * The IA-weighted micro-averaged F: ``PRIMARY_METRIC``, and the only figure
   * in this cell comparable to the LAFA / CAFA leaderboards. Optional because
   * the ``_w`` keys are written only when a real IA table reached cafaeval.
   */
  f_micro?: number;
  precision?: number;
  recall?: number;
  /** The largest IA-weighted coverage over every threshold (cafaeval's cov_max). */
  coverage_w?: number;
  /**
   * The IA-weighted coverage at the threshold f_micro_w was reported at: LAFA's
   * cov_w, the coverage printed beside the headline. Absent on results made
   * before 2026-11-21.
   */
  coverage_w_at_tau?: number;
  /** The cell's size, unweighted and weighted: the denominators of its coverage. */
  n_targets?: number;
  n_targets_w?: number;
  /**
   * Unweighted, kept for history and NOT LAFA-comparable -- the
   * EvaluationResult model says exactly that in its own docstring. This page
   * printed it as the cell value.
   */
  fmax: number;
  aupr?: number;
  smin?: number;
  coverage: number;
  n_proteins?: number;
  /**
   * Per F variant, the threshold its curve peaks at and whether that is an edge
   * of the grid (ADR-D55). The cell's `tau` belongs to the unweighted fmax; the
   * headline's own threshold is `maxima.f_micro_w.tau`.
   */
  maxima?: Record<string, Maximum | undefined>;
};

type SettingResults = Record<string, NsMetrics>;

/**
 * The two numbers LAFA prints beside the headline: its coverage at the reported
 * threshold and the cell's size, both in the weighted variant, read from the
 * result's record once its row is opened.
 */
function cellCompanions(cell: NsMetrics): string {
  const cov = metricValue(cell, "coverage_w_at_tau");
  const n = cell.n_targets_w ?? null;
  const parts = [];
  if (cov !== null) parts.push(`cov ${cov.toFixed(3)}`);
  if (n !== null) parts.push(`n_w ${n.toLocaleString("en-US")}`);
  return parts.join(", ");
}

/** Every figure the record's cell holds, each named for what it is and the file it was read from. */
function cellTooltip(cell: NsMetrics, sources: CategorySources): string {
  const parts = [metricTooltip(PRIMARY_METRIC)];
  const maximum = headlineMaximum(cell);
  if (maximum) parts.push(maximumNote(maximum));
  const cov = metricValue(cell, "coverage_w_at_tau");
  if (cov !== null) parts.push(`coverage at the reported threshold (cov_w) = ${cov.toFixed(3)}`);
  const largest = metricValue(cell, "coverage_w");
  if (largest !== null) parts.push(`largest coverage over thresholds = ${largest.toFixed(3)}`);
  if (cell.n_targets_w != null) parts.push(`cell size, weighted = ${cell.n_targets_w}`);
  if (cell.n_targets != null) parts.push(`cell size, unweighted = ${cell.n_targets}`);
  parts.push(`fmax = ${cell.fmax.toFixed(4)} (unweighted, not LAFA-comparable)`);
  if (sources.headline) parts.push(`f_micro_w and cov_w read from ${describeSource(sources.headline)}`);
  if (sources.grid) parts.push(`cell size read from ${describeSource(sources.grid)}`);
  return parts.join("; ");
}

/** What the summary's cell says, before the result's record is opened. */
function summaryTooltip(cell: PanelCell): string {
  const parts = [metricTooltip(PRIMARY_METRIC)];
  if (cell.tau != null) parts.push(maximumNote({ tau: cell.tau, edge: edgeOf(cell) }));
  if (cell.targets != null) parts.push(`cell size, unweighted = ${cell.targets}`);
  return parts.join("; ");
}

function edgeOf(cell: PanelCell): Maximum["edge"] {
  return cell.edge === "top" || cell.edge === "bottom" ? cell.edge : null;
}

/** The two files a category's cells are read from, when the result wrote them. */
type CategorySources = { headline: FileSource | null; grid: FileSource | null };

function categorySources(r: EvaluationResult, cat: Category): CategorySources {
  const record = r.results?.artifacts;
  const source = (file: string) =>
    fileSource(baseUrl(), r.evaluation_set_id, r.id, record, `${cat}/${file}`);
  return { headline: source(HEADLINE_FILE), grid: source(GRID_FILE) };
}

/** The headline file of each category, as links that name the digest. */
function CellFiles({ r, label, hint }: { r: EvaluationResult; label: string; hint: string }) {
  const heads = CATEGORIES.flatMap((cat) => {
    const { headline } = categorySources(r, cat);
    return headline ? [{ cat, headline }] : [];
  });
  if (heads.length === 0) return null;
  return (
    <>
      <span
        className="ml-2 text-[10px] font-semibold uppercase tracking-wider text-slate-400"
        title={hint}
      >
        {label}
      </span>
      {heads.map(({ cat, headline }) => (
        <a
          key={cat}
          href={headline.href}
          className="font-mono text-[10px] text-blue-600 hover:underline"
          title={describeSource(headline)}
        >
          {cat} {headline.sha256 ? headline.sha256.slice(0, 8) : "no digest"}
        </a>
      ))}
    </>
  );
}

/** A result's whole record, as GET .../results/{id} serves it. */
type EvaluationResult = {
  id: string;
  evaluation_set_id: string;
  prediction_set_id: string;
  scoring_config_id: string | null;
  reranker_model_id: string | null;
  reranker_config: Record<string, Record<string, string>> | null;
  job_id: string | null;
  /** The code revision the evaluating job recorded when it started. */
  code_revision: string | null;
  /**
   * How the scores were read before cafaeval thresholded them (ADR-D55): ``raw``,
   * LAFA's reading, or ``percentile_rank``, the comparison reading.
   */
  score_reading: string | null;
  created_at: string;
  // Method-surface provenance (slice F-METHOD-EVAL-SURFACE). The earlier
  // generation of results recorded the harness label, the window token, the
  // arms and the role; the current one records its seal, which the API
  // resolves to the fields it stands for. A field a result does not record is
  // null, and the strip draws no chip for it.
  frame: string | null;
  frame_digest: string | null;
  frame_material?: FrameMaterial | null;
  temporal_window: string | null;
  arms_enabled: Record<string, boolean> | null;
  leakage_role: string | null;
  results: ResultsRecord;
};

/** A result's record: one entry per category, and the files it wrote. */
type ResultsRecord = Partial<Record<Category, SettingResults>> & {
  artifacts?: ArtifactsRecord;
};

/** A record once read, or why it could not be; an open row with neither is being read. */
type RecordState = EvaluationResult | { failed: string };

/** What a read of this window gave, or why it failed, named by the window it was for. */
type Loaded<T> = { window: string; value?: T; error?: string };

type EvaluationSet = {
  id: string;
  old_annotation_set_id: string;
  new_annotation_set_id: string;
  job_id: string | null;
  created_at: string;
  /** What the window is, in the sentence its build derived. */
  description?: string | null;
  window_role?: string | null;
  /** The declared sample of its targets a toy window is kept to. */
  target_query_set_id?: string | null;
  stats: {
    delta_proteins?: number;
    nk_proteins?: number;
    lk_proteins?: number;
    pk_proteins?: number;
    nk_annotations?: number;
    lk_annotations?: number;
    pk_annotations?: number;
    known_terms_count?: number;
  };
};

async function fetchJson<T>(path: string): Promise<T> {
  const res = await fetch(`${baseUrl()}${path}`, { cache: "no-store" });
  if (!res.ok) throw new Error(`HTTP ${res.status} on ${path}`);
  return res.json();
}

function shortId(id: string): string {
  return id.slice(0, 8);
}

function isRecord(state: RecordState | undefined): state is EvaluationResult {
  return state !== undefined && "id" in state;
}

const CATEGORIES = ["NK", "LK", "PK"] as const;
type Category = (typeof CATEGORIES)[number];
const NAMESPACES = ["BPO", "MFO", "CCO"] as const;

/** Newest first, as the table always listed the window's results. */
function newestFirst(a: SummaryResult, b: SummaryResult): number {
  return (b.created_at ?? "").localeCompare(a.created_at ?? "");
}

export default function EvaluationDetailPage() {
  const params = useParams<{ locale: string; id: string }>();
  const search = useSearchParams();
  const t = useTranslations("evaluation");
  const tPanel = useTranslations("windowPanel");
  const tHistory = useTranslations("history");
  const nameWindow = useWindowName();
  const highlightId = search.get("result");
  // Each read is kept with the window it was for, so the page of another window
  // never shows this one's while its own are read.
  const [windowRead, setWindowRead] = useState<Loaded<EvaluationSet> | null>(null);
  const [summaryRead, setSummaryRead] = useState<Loaded<WindowSummary> | null>(null);
  const [comparisonsRead, setComparisonsRead] = useState<Loaded<PairedComparison[]> | null>(null);
  const [records, setRecords] = useState<Record<string, RecordState>>({});
  const highlightRef = useRef<HTMLTableRowElement | null>(null);
  // Which result has its record open. Separate from `highlightId`, which comes
  // from the ?result= query param and exists so another page can link INTO a
  // row; the highlighted row opens with its record.
  const [openRow, setOpenRow] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    const windowId = params.id;
    const read = <T,>(path: string, keep: (loaded: Loaded<T>) => void) =>
      fetchJson<T>(path)
        .then((value) => !cancelled && keep({ window: windowId, value }))
        .catch((e) => !cancelled && keep({ window: windowId, error: errorText(e) }));
    read<EvaluationSet>(`/annotations/evaluation-sets/${windowId}`, setWindowRead);
    read<WindowSummary>(`/annotations/evaluation-sets/${windowId}/summary`, setSummaryRead);
    read<PairedComparison[]>(`/annotations/evaluation-sets/${windowId}/paired-comparisons`, setComparisonsRead);
    return () => {
      cancelled = true;
    };
  }, [params.id]);

  const current = <T,>(loaded: Loaded<T> | null) => (loaded?.window === params.id ? loaded : null);
  const loading = current(windowRead) === null;
  const evalSet = current(windowRead)?.value ?? null;
  const error = current(windowRead)?.error ?? null;
  const summary = current(summaryRead)?.value ?? null;
  const summaryError = current(summaryRead)?.error ?? null;
  const comparisonsLoaded = current(comparisonsRead);
  const comparisons: PairedComparison[] | null | "failed" = comparisonsLoaded
    ? (comparisonsLoaded.value ?? "failed")
    : null;

  // The records asked for, so a row opened twice is read once; a record that
  // could not be read is asked for again when its row is reopened. Result ids
  // are unique across windows, so one set serves every window the page shows.
  const requested = useRef(new Set<string>());
  const loadRecord = useCallback(
    (resultId: string) => {
      if (requested.current.has(resultId)) return;
      requested.current.add(resultId);
      getEvaluationResult<EvaluationResult>(params.id, resultId)
        .then((found) => setRecords((now) => ({ ...now, [resultId]: found })))
        .catch((e) => {
          requested.current.delete(resultId);
          setRecords((now) => ({ ...now, [resultId]: { failed: errorText(e) } }));
        });
    },
    [params.id],
  );

  useEffect(() => {
    if (highlightId) loadRecord(highlightId);
  }, [highlightId, loadRecord]);

  const toggleRow = (resultId: string) => {
    const opening = openRow !== resultId;
    setOpenRow(opening ? resultId : null);
    if (!opening) return;
    const before = records[resultId];
    if (before !== undefined && !isRecord(before)) {
      // Reopened after a failed read: say it is being read again, not that it failed.
      setRecords((now) => Object.fromEntries(Object.entries(now).filter(([id]) => id !== resultId)));
    }
    loadRecord(resultId);
  };

  const sortedResults = useMemo(() => [...(summary?.results ?? [])].sort(newestFirst), [summary]);
  // The results computed before the ladder's protocol, kept as a record (lib/history.ts).
  const keptAsHistory = sortedResults.filter((r) => isResultBeforeTheLadder(params.id, r.created_at)).length;

  useEffect(() => {
    if (highlightRef.current) {
      highlightRef.current.scrollIntoView({ behavior: "smooth", block: "center" });
    }
  }, [sortedResults.length, highlightId]);

  // Whether any headline on the page sits at an edge of the threshold grid, so
  // the legend explains the mark only where there is one to explain.
  const anyEdge = useMemo(
    () => sortedResults.some((r) => Object.values(r.cells).some((cell) => edgeOf(cell) !== null)),
    [sortedResults],
  );

  const windowName =
    evalSet && summary
      ? nameWindow(
          windowLabelParts(evalSet, {
            from: summary.window_releases?.[0],
            to: summary.window_releases?.[1],
          }),
        )
      : null;
  const highlighted = highlightId ? records[highlightId] : undefined;
  const highlightedRow = highlightId ? sortedResults.find((r) => r.id === highlightId) : undefined;

  return (
    <main className="mx-auto max-w-6xl px-4 py-6">
      <div className="mb-4 flex items-center gap-3 text-sm">
        <Link
          href={`/${params.locale}/instrument/evaluation`}
          className="text-blue-600 hover:underline"
        >
          {t("backToList")}
        </Link>
        <span className="text-slate-400">/</span>
        <span className="font-mono text-slate-600" title={params.id}>
          {t("setId", { id: shortId(params.id) })}
        </span>
      </div>

      <h1 className="text-2xl font-semibold text-slate-900">{windowName ?? t("detailTitle")}</h1>
      {evalSet?.description ? (
        <p className="mt-1 max-w-4xl text-xs text-slate-500">{evalSet.description}</p>
      ) : null}
      <div className="mb-4" />

      {loading && (
        <div className="rounded-lg border bg-white px-4 py-12 text-center text-sm text-slate-600 shadow-sm">
          {t("loading")}
        </div>
      )}

      {error && (
        <div className="rounded-lg border border-red-200 bg-red-50 px-4 py-4 text-sm text-red-700">
          {error}
        </div>
      )}

      {!loading && !error && evalSet && (
        <>
          <section className="mb-6 rounded-lg border bg-white px-4 py-4 shadow-sm">
            <h2 className="mb-3 text-sm font-semibold uppercase tracking-wide text-slate-600">
              {t("statsTitle")}
            </h2>
            <dl className="grid grid-cols-2 gap-x-6 gap-y-2 text-sm text-slate-700 md:grid-cols-4">
              <div>
                <dt className="text-xs text-slate-500">{t("statDelta")}</dt>
                <dd className="font-mono">{evalSet.stats.delta_proteins ?? 0}</dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500">NK</dt>
                <dd className="font-mono">
                  {evalSet.stats.nk_proteins ?? 0} / {evalSet.stats.nk_annotations ?? 0}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500">LK</dt>
                <dd className="font-mono">
                  {evalSet.stats.lk_proteins ?? 0} / {evalSet.stats.lk_annotations ?? 0}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500">PK</dt>
                <dd className="font-mono">
                  {evalSet.stats.pk_proteins ?? 0} / {evalSet.stats.pk_annotations ?? 0}
                </dd>
              </div>
            </dl>
          </section>

          {/* Highlighted-result quick-jump cards: when the page is reached
              from another page with ?result=<id>, two shortcut links name the
              model and the prediction set behind the row. */}
          {highlightedRow ? (
            <section className="mb-6 flex flex-wrap gap-3" aria-label={t("jumpToContext")}>
              {isRecord(highlighted) && highlighted.reranker_model_id ? (
                <Link
                  href={`/${params.locale}/reranker#${highlighted.reranker_model_id}`}
                  className="group min-w-[220px] flex-1 rounded-lg border border-blue-200 bg-blue-50/60 px-4 py-3 transition-colors hover:bg-blue-50"
                >
                  <p className="text-[10px] font-semibold uppercase tracking-wider text-blue-700">
                    {t("modelUsed")}
                  </p>
                  <p className="mt-1 font-mono text-sm text-slate-900 group-hover:text-blue-700">
                    {shortId(highlighted.reranker_model_id)} <span aria-hidden>→</span>
                  </p>
                </Link>
              ) : null}
              <Link
                href={`/${params.locale}/instrument/functional-annotation/${highlightedRow.prediction_set_id}`}
                className="group min-w-[220px] flex-1 rounded-lg border border-blue-200 bg-blue-50/60 px-4 py-3 transition-colors hover:bg-blue-50"
              >
                <p className="text-[10px] font-semibold uppercase tracking-wider text-blue-700">
                  {t("proteinExamples")}
                </p>
                <p className="mt-1 font-mono text-sm text-slate-900 group-hover:text-blue-700">
                  {shortId(highlightedRow.prediction_set_id)} <span aria-hidden>→</span>
                </p>
              </Link>
            </section>
          ) : null}

          {/* The strata were one small toggle per result row; the reader who comes for
              them gets a plain way in (the author, 2026-11-25). */}
          <Link
            href={`/${params.locale}/instrument/evaluation/${params.id}?tab=strata`}
            className="mb-4 flex items-center justify-between gap-4 rounded-lg border border-blue-200 bg-blue-50 px-4 py-3 hover:bg-blue-100"
          >
            <span>
              <span className="block text-sm font-semibold text-blue-900">{t("strataCta.title")}</span>
              <span className="block text-xs text-blue-800">{t("strataCta.body")}</span>
            </span>
            <span aria-hidden className="text-lg text-blue-700">→</span>
          </Link>

          {keptAsHistory > 0 ? (
            <p role="note" className="mb-4 rounded-lg border border-amber-300 bg-amber-50 px-4 py-3 text-sm text-amber-900">
              {tHistory.rich("windowNotice", {
                count: keptAsHistory,
                link: (chunks) => (
                  <Link href={`/${params.locale}/history#results-before-the-ladder`} className="font-semibold underline">
                    {chunks}
                  </Link>
                ),
              })}
            </p>
          ) : null}

          {summaryError ? (
            <p className="mb-6 rounded-lg border border-rose-200 bg-rose-50 p-4 text-sm text-rose-800">
              {tPanel("error", { message: summaryError })}
            </p>
          ) : !summary ? (
            <p className="mb-6 rounded-lg border bg-white p-4 text-sm text-slate-500">{tPanel("loading")}</p>
          ) : (
            <WindowPanel evaluationSetId={params.id} summary={summary} comparisons={comparisons} />
          )}

          <section className="rounded-lg border bg-white shadow-sm">
            <header className="border-b px-4 py-3">
              <h2 className="text-sm font-semibold uppercase tracking-wide text-slate-600">
                {t("resultsTitle", { count: sortedResults.length })}
              </h2>
            </header>
            {sortedResults.length > 0 ? (
              <p className="border-b px-4 py-2 text-xs text-slate-600">
                {t("cellLegend")}
                {anyEdge ? ` ${t("edgeLegend")}` : null}
              </p>
            ) : null}
            {summary && sortedResults.length === 0 ? (
              <div className="px-4 py-10 text-center text-sm text-slate-600">{t("noResults")}</div>
            ) : sortedResults.length > 0 ? (
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b bg-slate-50 text-xs font-semibold uppercase tracking-wide text-slate-600">
                      <th className="px-3 py-2 text-left">{t("columns.result")}</th>
                      <th className="px-3 py-2 text-left">{t("columns.arm")}</th>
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
                    {sortedResults.map((r) => {
                      const isHighlight = highlightId === r.id;
                      const isOpen = isHighlight || openRow === r.id;
                      const state = records[r.id];
                      const record = isRecord(state) ? state : null;
                      return (
                        <Fragment key={r.id}>
                          <tr
                            ref={isHighlight ? highlightRef : null}
                            className={`align-top text-slate-700 ${isOpen ? "" : "border-b"} ${isHighlight ? "bg-amber-50 ring-2 ring-amber-300" : "hover:bg-slate-50"}`}
                          >
                            <td className="px-3 py-2 font-mono text-xs" title={r.id}>
                              <div className="flex flex-col gap-0.5">
                                <span>{shortId(r.id)}</span>
                                {r.job_id ? (
                                  <Link
                                    href={`/${params.locale}/instrument/jobs/${r.job_id}`}
                                    className="text-[10px] text-blue-600 hover:underline"
                                    title={r.job_id}
                                  >
                                    {t("jobLink", { job: shortId(r.job_id) })}
                                  </Link>
                                ) : null}
                              </div>
                            </td>
                            <td className="min-w-[14rem] px-3 py-2 text-xs">
                              <div className="flex flex-wrap items-center gap-2 text-slate-800">
                                {armLabel(r)}
                                {isResultBeforeTheLadder(params.id, r.created_at) ? <HistoryMark /> : null}
                              </div>
                              <div className="mt-0.5 flex flex-wrap items-center gap-x-2 text-[10px] text-slate-500">
                                <Link
                                  href={`/${params.locale}/instrument/functional-annotation/${r.prediction_set_id}`}
                                  className="font-mono text-blue-600 hover:underline"
                                  title={`${r.prediction_set_id}: ${t("openPredictionSet")}`}
                                >
                                  {shortId(r.prediction_set_id)}
                                </Link>
                                <span>
                                  {r.arm.reading === "percentile_rank" ? t("readByPercentile") : t("readAs", { reading: r.arm.reading })}
                                </span>
                                <button
                                  type="button"
                                  onClick={() => toggleRow(r.id)}
                                  className="rounded px-1.5 py-0.5 font-medium text-slate-600 ring-1 ring-inset ring-slate-300 hover:bg-slate-50"
                                  aria-expanded={isOpen}
                                >
                                  {isOpen ? t("record.close") : t("record.open")}
                                </button>
                              </div>
                            </td>
                            {CATEGORIES.flatMap((cat) => {
                              const sources = record ? categorySources(record, cat) : null;
                              return NAMESPACES.map((ns) => {
                                const cell = r.cells[`${cat}:${ns}`];
                                const full = record?.results?.[cat]?.[ns];
                                const title = full && sources ? cellTooltip(full, sources) : cell ? summaryTooltip(cell) : t("noData");
                                return (
                                  <td
                                    key={`${r.id}-${cat}-${ns}`}
                                    className="px-2 py-2 text-right font-mono tabular-nums"
                                    title={title}
                                  >
                                    {cell === undefined ? (
                                      "-"
                                    ) : (
                                      <div className="flex flex-col items-end leading-tight">
                                        {/* A cell scored without an IA table says so instead of
                                          borrowing the unweighted figure and reading as the headline. */}
                                        <span>
                                          {cell.f != null ? cell.f.toFixed(3) : t("noIa")}
                                          {/* A maximum at an edge of the threshold grid is an edge,
                                            not a maximum: marked here, said in full in the tooltip. */}
                                          <span className="text-amber-700">
                                            {cell.tau != null ? edgeMark({ tau: cell.tau, edge: edgeOf(cell) }) : ""}
                                          </span>
                                        </span>
                                        <span className="text-[10px] text-slate-500">
                                          {full ? cellCompanions(full) || "\u00a0" : cell.targets != null ? `n ${cell.targets.toLocaleString("en-US")}` : "\u00a0"}
                                        </span>
                                      </div>
                                    )}
                                  </td>
                                );
                              });
                            })}
                          </tr>
                          {isOpen ? (
                            <tr className={`border-b ${isHighlight ? "bg-amber-50" : "bg-slate-50/60"}`}>
                              <td colSpan={2 + CATEGORIES.length * NAMESPACES.length} className="px-3 pb-3 pt-1">
                                {state === undefined ? (
                                  <p className="text-[11px] text-slate-500">{t("record.loading")}</p>
                                ) : !isRecord(state) ? (
                                  <p className="text-[11px] text-rose-700">{t("record.failed", { error: state.failed })}</p>
                                ) : (
                                  <ResultRecord record={state} locale={params.locale} windowName={windowName} />
                                )}
                                {/* What it was measured with, before where it holds. A
                                    reader who opens a row is asking both, and the strata
                                    answer only the second: a per-stratum table of a run
                                    whose K and donor policy are unknown is a
                                    decomposition of an unknown. */}
                                <div className="my-3">
                                  <RunReceipt predictionSetId={r.prediction_set_id} />
                                </div>
                                <StrataPanel
                                  evaluationResultId={r.id}
                                  predictionSetId={r.prediction_set_id}
                                  evaluationSetId={params.id}
                                  locale={params.locale}
                                />
                              </td>
                            </tr>
                          ) : null}
                        </Fragment>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            ) : null}
          </section>
          {/* Each arm against a baseline, per cell, with a paired interval. */}
          {summary ? (
            <PairedComparisons results={summary.results} comparisons={comparisons} locale={params.locale} />
          ) : null}
        </>
      )}
    </main>
  );
}

/** A result's record once its row is opened: its provenance, its files, the code and scoring behind it. */
function ResultRecord({
  record,
  locale,
  windowName,
}: {
  record: EvaluationResult;
  locale: string;
  /** The page's name for the window, which is the result's evaluation set. */
  windowName: string | null;
}) {
  const t = useTranslations("evaluation");
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-slate-600">
      <span className="text-[10px] font-semibold uppercase tracking-wider text-slate-400">{t("provenanceLabel")}</span>
      <EvalProvenanceBadges
        provenance={{
          frame: record.frame,
          frame_digest: record.frame_digest,
          frame_material: record.frame_material,
          temporal_window: record.temporal_window,
          arms_enabled: record.arms_enabled,
          leakage_role: record.leakage_role,
        }}
        measuredOn={{ id: record.evaluation_set_id, name: windowName }}
      />
      {/* The file each category's cells are read from, served by itself, with
          the sha256 the result recorded for it. */}
      <CellFiles r={record} label={t("sourcesLabel")} hint={t("sourcesHint")} />
      {record.code_revision ? (
        <a
          href={`https://github.com/frapercan/PROTEA/commit/${record.code_revision}`}
          target="_blank"
          rel="noreferrer"
          className="font-mono text-[10px] text-slate-500 hover:underline"
          title={record.code_revision}
        >
          {t("record.revision", { revision: record.code_revision.slice(0, 7) })}
        </a>
      ) : null}
      {record.scoring_config_id ? (
        <span className="font-mono text-[10px]" title={record.scoring_config_id}>
          {t("record.scoring", { id: shortId(record.scoring_config_id) })}
        </span>
      ) : null}
      {record.reranker_model_id ? (
        <Link
          href={`/${locale}/reranker#${record.reranker_model_id}`}
          className="font-mono text-[10px] text-blue-600 hover:underline"
          title={`${record.reranker_model_id}: ${t("openReranker")}`}
        >
          {t("record.reranker", { id: shortId(record.reranker_model_id) })}
        </Link>
      ) : null}
    </div>
  );
}
