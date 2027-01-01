"use client";

import { formatCount, formatDate, formatDateTime } from "@/lib/format";

import Link from "next/link";
import { useEffect, useState } from "react";
import { useLocale, useTranslations } from "next-intl";
import { ContextBanner } from "@/components/ContextBanner";
import { HistoryMark } from "@/components/HistoryMark";
import { GoaReleaseTimeline } from "@/components/GoaReleaseTimeline";
import { OperatorOnlyNotice, useMayLaunchJobs } from "@/components/OperatorOnly";
import {
  listAnnotationSets, listPredictionSets, listScoringConfigs,
  listRerankers, baseUrl, deleteEvaluationResult, deleteEvaluationSet, errorText, runEvaluation,
} from "@/lib/api";
import type { AnnotationSet, PredictionSet, ScoringConfig, RerankerModel } from "@/lib/api";
import { isResultBeforeTheLadder } from "@/lib/history";
import { KNOWLEDGE_DEFINITION } from "@/lib/knowledgeRegimes";
import { useWindowName } from "@/lib/useWindowName";
import { windowLabelParts } from "@/lib/windowLabel";

const labelClass = "block text-sm font-medium text-slate-700 mb-1";
const selectClass =
  "w-full rounded-md border border-slate-300 px-3 py-2 text-sm focus:outline-none focus:ring-2 focus:ring-blue-500";
const btnPrimary =
  "rounded-md bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 disabled:opacity-50 transition-colors";
const btnSecondary =
  "rounded-md border border-slate-300 bg-white px-4 py-2 text-sm font-medium text-slate-700 hover:bg-slate-50 disabled:opacity-50 transition-colors";

function InfoTooltip({ text }: { text: string }) {
  return (
    <span className="relative inline-block group ml-1 align-middle">
      <span
        aria-label={text}
        className="inline-flex items-center justify-center w-4 h-4 rounded-full bg-slate-200 text-slate-500 text-[10px] font-bold cursor-help select-none"
      >
        ?
      </span>
      <span className="pointer-events-none absolute bottom-full left-1/2 -translate-x-1/2 mb-1.5 z-10 hidden group-hover:block w-64 rounded-md border border-slate-200 bg-white px-3 py-2 text-[13px] text-slate-600 shadow-lg leading-relaxed">
        {text}
      </span>
    </span>
  );
}

function RichTooltip({ children }: { children: React.ReactNode }) {
  return (
    <span className="relative inline-block group ml-1 align-middle">
      <span className="inline-flex items-center justify-center w-4 h-4 rounded-full bg-blue-100 text-blue-500 text-[10px] font-bold cursor-help select-none">
        ℹ
      </span>
      <span className="pointer-events-none absolute bottom-full left-1/2 -translate-x-1/2 mb-1.5 z-10 hidden group-hover:block w-72 rounded-md border border-slate-200 bg-white px-3 py-2.5 text-[13px] text-slate-600 shadow-xl leading-relaxed">
        {children}
      </span>
    </span>
  );
}

type NsMetrics = {
  fmax: number;
  precision: number;
  recall: number;
  tau: number;
  coverage: number;
  n_proteins?: number;
};

type SettingResults = Record<string, NsMetrics>; // BPO | MFO | CCO

type EvaluationResult = {
  id: string;
  evaluation_set_id: string;
  prediction_set_id: string;
  scoring_config_id: string | null;
  reranker_model_id: string | null;
  reranker_config: Record<string, Record<string, string>> | null;
  job_id: string | null;
  created_at: string;
  results: Record<string, SettingResults>; // NK | LK | PK
};

type EvaluationSet = {
  id: string;
  old_annotation_set_id: string;
  new_annotation_set_id: string;
  job_id: string | null;
  created_at: string;
  /** What the window is, in a sentence its writer derives. */
  description?: string | null;
  /** The use the ladder's protocol allows for it: training, validation, held_out_test (or a legacy role). */
  window_role?: string | null;
  /** The declared sample of its targets a toy window is kept to; null for a full window. */
  target_query_set_id?: string | null;
  /** The window that replaces this one, when it has been superseded. */
  superseded_by_id?: string | null;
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

async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${baseUrl()}${path}`, { cache: "no-store", ...init });
  if (!res.ok) throw new Error(await res.text());
  return res.json();
}

const listEvaluationSets = () => apiFetch<EvaluationSet[]>("/annotations/evaluation-sets");
const listResults = (evalId: string) =>
  apiFetch<EvaluationResult[]>(`/annotations/evaluation-sets/${evalId}/results`);

function setLabel(s: AnnotationSet) {
  const date = s.source_published_at
    ? new Date(s.source_published_at).toISOString().slice(0, 10)
    : formatDate(s.created_at);
  const count = s.annotation_count != null ? ` · ${formatCount(s.annotation_count)} ann.` : "";
  const version = s.source_version != null ? `v${s.source_version}` : "?";
  return `[${s.source.toUpperCase()}] ${version} · ${date}${count}`;
}

function predLabel(p: PredictionSet) {
  const parts: string[] = [];
  if (p.embedding_config_name) parts.push(p.embedding_config_name);
  if (p.annotation_set_label) parts.push(p.annotation_set_label);
  if (p.limit_per_entry != null) parts.push(`k=${p.limit_per_entry}`);
  if (p.prediction_count != null) parts.push(`${formatCount(p.prediction_count)} preds`);
  const date = formatDate(p.created_at);
  return `${parts.join(" · ")} · ${date} (${p.id.slice(0, 8)}…)`;
}

/**
 * What a window is made of for its name: the releases of its two annotation sets,
 * its role and its population (lib/windowLabel), named by ``useWindowName``.
 */
function windowParts(e: EvaluationSet, annotationSets: AnnotationSet[]) {
  const oldSet = annotationSets.find((a) => a.id === e.old_annotation_set_id);
  const newSet = annotationSets.find((a) => a.id === e.new_annotation_set_id);
  return windowLabelParts(e, { from: oldSet?.source_version, to: newSet?.source_version });
}

function DownloadLink({ href, label, filename }: { href: string; label: string; filename: string }) {
  return (
    <a
      href={href}
      download={filename}
      className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm hover:bg-slate-50 transition-colors"
    >
      ↓ {label}
    </a>
  );
}

function StatBadge({ label, value, tooltip }: { label: string; value: number | undefined; tooltip?: string }) {
  return (
    <div className="rounded-lg border border-slate-200 bg-slate-50 px-4 py-3 text-center">
      <div className="text-lg font-semibold text-slate-900">
        {value != null ? formatCount(value) : "—"}
      </div>
      <div className="text-[13px] text-slate-500 mt-0.5">
        {label}
        {tooltip && <InfoTooltip text={tooltip} />}
      </div>
    </div>
  );
}

const SETTING_COLORS: Record<string, string> = {
  NK: "bg-purple-50 border-purple-200",
  LK: "bg-blue-50 border-blue-200",
  PK: "bg-green-50 border-green-200",
};

function ResultsTable({ results }: { results: Record<string, SettingResults> }) {
  const t = useTranslations("evaluation");
  const settings = ["NK", "LK", "PK"].filter((s) => results[s] && Object.keys(results[s]).length > 0);
  if (settings.length === 0) return <p className="text-sm text-slate-600">{t("evaluationSetCard.noEvaluations")}</p>;

  const NS_LABELS: Record<string, string> = {
    BPO: t("resultMetrics.biologicalProcess"),
    MFO: t("resultMetrics.molecularFunction"),
    CCO: t("resultMetrics.cellularComponent"),
  };

  // These were the most accurate of the five copies -- the only ones that
  // named the -known consequence -- so lib/knowledgeRegimes was written
  // from them, and they now come from there.
  const SETTING_TOOLTIPS: Record<string, string> = KNOWLEDGE_DEFINITION;

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-2">
        <span className="inline-flex items-center rounded-md bg-slate-100 px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-slate-600 ring-1 ring-inset ring-slate-200">
          Fmax
        </span>
        <span className="text-[11px] text-slate-500">
          Per-cell threshold-optimal F1 (not IA-weighted). For the
          IA-weighted f_micro_w used on the LAFA / CAFA leaderboards, open the
          window&apos;s panel.
        </span>
      </div>
      {settings.map((setting) => (
        <div key={setting} className={`rounded-lg border p-4 ${SETTING_COLORS[setting] ?? ""}`}>
          <div className="text-sm font-semibold text-slate-700 mb-3">
            {setting}
            {SETTING_TOOLTIPS[setting] && <InfoTooltip text={SETTING_TOOLTIPS[setting]} />}
          </div>
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
            {["BPO", "MFO", "CCO"].map((ns) => {
              const m = results[setting]?.[ns];
              if (!m) return null;
              return (
                <div key={ns} className="rounded-md bg-white border border-slate-200 p-3">
                  <div className="text-xs font-medium text-slate-500 mb-2">{NS_LABELS[ns]}</div>
                  <div className="space-y-1 text-sm">
                    <div className="flex justify-between">
                      <span className="text-slate-500">{t("resultMetrics.fmax")}</span>
                      <span className="font-semibold text-slate-900">{m.fmax.toFixed(3)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-500">{t("resultMetrics.precision")}</span>
                      <span className="text-slate-700">{m.precision.toFixed(3)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-500">{t("resultMetrics.recall")}</span>
                      <span className="text-slate-700">{m.recall.toFixed(3)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-500 flex items-center gap-1">
                        {t("resultMetrics.coverage")}
                        <InfoTooltip text="Fraction of benchmark proteins for which at least one prediction was submitted at the Fmax threshold. Values above 100% can occur in the PK setting: cafaeval shrinks the PK denominator by removing proteins whose new terms are excluded via the -known file, while PROTEA already subtracts those terms when building the ground truth — this double-accounting inflates the ratio. NK and LK coverage is always ≤ 100%." />
                      </span>
                      <span className="text-slate-700">{(m.coverage * 100).toFixed(1)}%</span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-500">{t("resultMetrics.tau")}</span>
                      <span className="text-slate-700">{m.tau.toFixed(2)}</span>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      ))}
    </div>
  );
}

function EvaluationSetCard({
  e,
  annotationSets,
  predictionSets,
  scoringConfigs,
  rerankers,
  isSelected,
  onSelect,
  onDeleted,
}: {
  e: EvaluationSet;
  annotationSets: AnnotationSet[];
  predictionSets: PredictionSet[];
  scoringConfigs: ScoringConfig[];
  // Only to name the reranker a result written before 2026-11-20 was scored with.
  rerankers: RerankerModel[];
  isSelected: boolean;
  onSelect: () => void;
  onDeleted: () => void;
}) {
  const t = useTranslations("evaluation");
  const locale = useLocale();
  const nameWindow = useWindowName();
  // Deleting a window or a result and running the evaluator are operator actions:
  // a visitor's press was answered 401 and, for a delete, the card went away anyway.
  const mayOperate = useMayLaunchJobs();
  const [deleteError, setDeleteError] = useState("");
  const [results, setResults] = useState<EvaluationResult[]>([]);
  const [loadingResults, setLoadingResults] = useState(false);
  const [predSetId, setPredSetId] = useState("");
  const [running, setRunning] = useState(false);
  const [runError, setRunError] = useState("");
  const [pendingJobId, setPendingJobId] = useState<string | null>(null);
  const [pollingResults, setPollingResults] = useState(false);

  useEffect(() => {
    if (!isSelected) return;
    setLoadingResults(true);
    listResults(e.id).then(setResults).finally(() => setLoadingResults(false));
  }, [isSelected, e.id]);

  useEffect(() => {
    if (!pendingJobId) return;

    setPollingResults(true);
    let attempts = 0;
    const MAX_ATTEMPTS = 30;

    const interval = setInterval(async () => {
      if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
      attempts++;
      try {
        const fresh = await listResults(e.id);
        if (fresh.length > results.length) {
          setResults(fresh);
          setPendingJobId(null);
          setPollingResults(false);
          clearInterval(interval);
          return;
        }
      } catch {
        // Ignore transient errors during polling.
      }
      if (attempts >= MAX_ATTEMPTS) {
        setPollingResults(false);
        clearInterval(interval);
      }
    }, 10_000);

    return () => clearInterval(interval);
  }, [pendingJobId]);

  async function refreshResults() {
    setLoadingResults(true);
    try {
      setResults(await listResults(e.id));
    } finally {
      setLoadingResults(false);
    }
  }

  async function handleRun() {
    if (!predSetId) return;
    setRunning(true);
    setRunError("");
    setPendingJobId(null);
    try {
      const res = await runEvaluation(e.id, predSetId);
      setPendingJobId(res.id ?? res.status ?? null);
    } catch (err: unknown) {
      setRunError(errorText(err));
    } finally {
      setRunning(false);
    }
  }

  return (
    <div
      className={`rounded-lg border transition-colors ${
        isSelected ? "border-blue-400" : "border-slate-200"
      }`}
    >
      {/* Header */}
      <div
        className="cursor-pointer p-4 hover:bg-slate-50 rounded-t-lg"
        onClick={onSelect}
      >
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div className="min-w-0">
            <div className="text-sm font-medium text-slate-800" title={e.window_role ? t("evaluationSetCard.role", { role: e.window_role }) : undefined}>
              {nameWindow(windowParts(e, annotationSets))}
            </div>
            {e.description ? <div className="mt-0.5 text-xs text-slate-500">{e.description}</div> : null}
            <Link
              href={`/${locale}/instrument/evaluation/${e.id}`}
              onClick={(ev) => ev.stopPropagation()}
              className="mt-2 inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-sm font-semibold text-white hover:bg-blue-700"
            >
              {t("evaluationSetCard.openPanel")} <span aria-hidden>→</span>
            </Link>
          </div>
          {mayOperate ? (
            <div className="flex flex-col items-end gap-1">
              <button
                onClick={async (ev) => {
                  ev.stopPropagation();
                  if (!confirm(t("evaluationSetCard.deleteConfirm"))) return;
                  setDeleteError("");
                  try {
                    await deleteEvaluationSet(e.id);
                    onDeleted();
                  } catch (err: unknown) {
                    setDeleteError(errorText(err));
                  }
                }}
                className="rounded border border-red-200 px-2 py-1 text-xs text-red-600 hover:bg-red-50 transition-colors"
              >
                {t("evaluationSetCard.delete")}
              </button>
              {deleteError ? (
                <p role="alert" className="max-w-xs text-right text-[11px] text-red-700">
                  {t("evaluationSetCard.deleteFailed", { error: deleteError })}
                </p>
              ) : null}
            </div>
          ) : null}
        </div>
        <div className="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-2">
          <StatBadge
            label={t("evaluationSetCard.deltaProteins")}
            value={e.stats.delta_proteins}
            tooltip="Proteins that gained ≥1 new experimental GO annotation between the old and new snapshot."
          />
          <StatBadge
            label={t("evaluationSetCard.nkProteins")}
            value={e.stats.nk_proteins}
            tooltip="No-Knowledge: proteins with no experimental annotations in any namespace at t0. All new annotations form the ground truth."
          />
          <StatBadge
            label={t("evaluationSetCard.lkProteins")}
            value={e.stats.lk_proteins}
            tooltip="Limited-Knowledge: proteins annotated in some namespaces at t0, but which gained new terms in a namespace where they had nothing. Only the new terms in that empty namespace are evaluated."
          />
          <StatBadge
            label={t("evaluationSetCard.pkProteins")}
            value={e.stats.pk_proteins}
            tooltip="Partial-Knowledge: proteins that already had annotations in a namespace at t0 and gained new terms in that same namespace. Only the novel terms are evaluated; old terms are excluded via -known. A protein can be LK in one namespace and PK in another simultaneously."
          />
        </div>
      </div>

      {isSelected && (
        <div className="border-t border-slate-200 p-4 space-y-5 bg-slate-50 rounded-b-lg">

          {/* Downloads */}
          <div>
            <p className="text-xs font-medium text-slate-500 mb-2">
              {t("evaluationSetCard.groundTruthFiles")}
              <InfoTooltip text="2-column TSV files (protein accession → GO term) used as input to the cafaeval evaluator. Each file contains only the novel experimental annotations for that category." />
            </p>
            <div className="flex flex-wrap gap-2">
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/ground-truth-NK.tsv`}
                label={t("evaluationSetCard.downloadNK")}
                filename="ground_truth_NK.tsv"
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/ground-truth-LK.tsv`}
                label={t("evaluationSetCard.downloadLK")}
                filename="ground_truth_LK.tsv"
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/ground-truth-PK.tsv`}
                label={t("evaluationSetCard.downloadPK")}
                filename="ground_truth_PK.tsv"
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/known-terms.tsv`}
                label={t("evaluationSetCard.downloadKnownTerms")}
                filename="known_terms.tsv"
              />
            </div>
            <p className="text-xs text-slate-600 mt-1">
              {t("evaluationSetCard.downloadKnownTerms")}
              <InfoTooltip text="All experimental annotations from the old snapshot for PK proteins in the relevant namespace. Passed to cafaeval with -known to exclude them from scoring — this penalises methods that simply repeat prior annotations." />
              : passed to cafaeval as <code className="font-mono">-known</code> for the PK pass only.
            </p>
          </div>

          {/* FASTA downloads */}
          <div>
            <p className="text-xs font-medium text-slate-500 mb-2">
              {t("evaluationSetCard.deltaProteinSequences")}
              <InfoTooltip text="Sequences of proteins that gained new experimental GO annotations (delta proteins). Download the full set or per-category subsets to compute embeddings and run predictions before evaluation." />
            </p>
            <div className="flex flex-wrap gap-2">
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/delta-proteins.fasta?category=all`}
                label={t("evaluationSetCard.allDelta")}
                filename={`delta_proteins_all_${e.id.slice(0, 8)}.fasta`}
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/delta-proteins.fasta?category=nk`}
                label={t("evaluationSetCard.nkOnly")}
                filename={`delta_proteins_nk_${e.id.slice(0, 8)}.fasta`}
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/delta-proteins.fasta?category=lk`}
                label={t("evaluationSetCard.lkOnly")}
                filename={`delta_proteins_lk_${e.id.slice(0, 8)}.fasta`}
              />
              <DownloadLink
                href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/delta-proteins.fasta?category=pk`}
                label={t("evaluationSetCard.pkOnly")}
                filename={`delta_proteins_pk_${e.id.slice(0, 8)}.fasta`}
              />
            </div>
          </div>

          {/* Run evaluation */}
          <div className="space-y-3">
            <p className="text-xs font-medium text-slate-500">{t("evaluationSetCard.runEvaluator")}</p>
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <div>
                <label htmlFor={`eval-pred-set-${e.id}`} className={labelClass}>{t("evaluationSetCard.predictionSetLabel")}</label>
                <select
                  id={`eval-pred-set-${e.id}`}
                  value={predSetId}
                  onChange={(ev) => setPredSetId(ev.target.value)}
                  className={selectClass}
                >
                  <option value="">{t("generateSection.selectSet")}</option>
                  {predictionSets.map((p) => (
                    <option key={p.id} value={p.id}>{predLabel(p)}</option>
                  ))}
                </select>
              </div>
            </div>

            <p className="text-xs text-slate-500">
              The evaluator scores the set&apos;s stored scores, as they are. A nearest-neighbour or
              InterPro set stores candidates: score it first with{" "}
              <code className="font-mono">score_prediction_set</code>, which names the scoring
              configuration and the depth, and evaluate the scored set. A reranker runs when the
              method predicts.
            </p>
            {runError && (
              <p className="rounded border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">
                {runError}
              </p>
            )}

            {pendingJobId && (
              <div className="rounded border border-blue-200 bg-blue-50 px-3 py-2.5 text-sm text-blue-800 flex items-center justify-between gap-3">
                <span>
                  {t("evaluationSetCard.jobQueued")}{" "}
                  {pollingResults
                    ? "Checking for results every 10 s…"
                    : "Results will appear below when the job completes."}
                </span>
                <a
                  href={`/${locale}/instrument/jobs/${pendingJobId}`}
                  className="shrink-0 rounded border border-blue-300 bg-white px-2 py-1 text-xs font-medium text-blue-700 hover:bg-blue-100 transition-colors"
                >
                  {t("evaluationSetCard.viewJob")}
                </a>
              </div>
            )}

            <button
              onClick={handleRun}
              disabled={!mayOperate || !predSetId || running}
              className={btnPrimary}
            >
              {running ? t("generateSection.generating") : t("evaluationSetCard.runEvaluation")}
            </button>
            {mayOperate ? null : <OperatorOnlyNotice />}
          </div>

          {/* Results */}
          <div>
            <div className="flex items-center justify-between mb-3">
              <p className="text-xs font-medium text-slate-500">
                {t("evaluationSetCard.resultsHeading")}
                {pollingResults && (
                  <span className="ml-2 text-blue-500 animate-pulse">{t("evaluationSetCard.pollingResults")}</span>
                )}
              </p>
              <button
                onClick={refreshResults}
                disabled={loadingResults}
                className="text-xs text-slate-600 hover:text-slate-700 border rounded px-2 py-0.5 disabled:opacity-40"
              >
                {loadingResults ? t("evaluationSetCard.refreshing") : t("evaluationSetCard.refreshResults")}
              </button>
            </div>
            {loadingResults ? (
              <p className="text-sm text-slate-600">Loading…</p>
            ) : results.length === 0 ? (
              <p className="text-sm text-slate-600">{t("evaluationSetCard.noEvaluations")}</p>
            ) : (
              <div className="space-y-6">
                {results.map((r) => {
                  const pred = predictionSets.find((p) => p.id === r.prediction_set_id);
                  const sc = scoringConfigs.find((c) => c.id === r.scoring_config_id);
                  const hasReranker = !!r.reranker_model_id;
                  const rr = rerankers.find((m) => m.id === r.reranker_model_id);
                  return (
                    <div key={r.id} className="rounded-lg border border-slate-200 bg-white p-4 space-y-3">
                      {/* Meta header */}
                      <div className="flex flex-col sm:flex-row sm:items-start sm:justify-between gap-2">
                        <div className="space-y-0.5 text-[13px] text-slate-500 min-w-0">
                          <div className="flex items-center gap-0.5">
                            <span className="font-medium text-slate-700">{t("evaluationSetCard.predictionSet")} </span>
                            {pred
                              ? <span title={r.prediction_set_id}>{r.prediction_set_id.slice(0, 8)}… · {formatDate(pred.created_at)}{pred.prediction_count != null ? ` · ${formatCount(pred.prediction_count)} preds.` : ""}</span>
                              : <span className="font-mono">{r.prediction_set_id.slice(0, 8)}…</span>
                            }
                            {pred && (
                              <RichTooltip>
                                <div className="space-y-1.5">
                                  <div className="font-semibold text-slate-700 border-b border-slate-100 pb-1 mb-1">Prediction Set</div>
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Config</span>
                                    <span className="text-right">{pred.embedding_config_name ?? (pred.embedding_config_id ? pred.embedding_config_id.slice(0, 8) + "…" : "method")}</span>
                                  </div>
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Annotations</span>
                                    <span className="text-right">{pred.annotation_set_label ?? pred.annotation_set_id.slice(0, 8) + "…"}</span>
                                  </div>
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Ontology</span>
                                    <span className="text-right">{pred.ontology_snapshot_version ?? pred.ontology_snapshot_id.slice(0, 8) + "…"}</span>
                                  </div>
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Max dist.</span>
                                    <span>{pred.distance_threshold ?? "—"}</span>
                                  </div>
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Limit/entry</span>
                                    <span>{pred.limit_per_entry ?? "-"}</span>
                                  </div>
                                </div>
                              </RichTooltip>
                            )}
                          </div>
                          <div className="flex items-center gap-0.5 flex-wrap">
                            <span className="font-medium text-slate-700">{t("evaluationSetCard.scoring")} </span>
                            {r.reranker_config ? (
                              <span className="inline-flex items-center gap-1 flex-wrap">
                                <span className="rounded-full bg-indigo-50 border border-indigo-100 px-1.5 py-0.5 text-[10px] font-medium text-indigo-700">Re-ranker</span>
                                {Object.entries(r.reranker_config).map(([cat, aspMap]) => (
                                  <span key={cat} className="text-[10px] text-slate-500">
                                    {cat.toUpperCase()}({Object.keys(aspMap).map(a => a.toUpperCase()).join(",")})
                                  </span>
                                ))}
                              </span>
                            ) : hasReranker ? (
                              <span className="inline-flex items-center gap-1">
                                <span className="rounded-full bg-indigo-50 border border-indigo-100 px-1.5 py-0.5 text-[10px] font-medium text-indigo-700">Re-ranker</span>
                                {rr ? rr.name : "model"}
                              </span>
                            ) : sc ? sc.name : <span className="italic text-slate-600">{t("evaluationSetCard.fallbackFormula")}</span>}
                            {sc && !hasReranker && (
                              <RichTooltip>
                                <div className="space-y-1.5">
                                  <div className="font-semibold text-slate-700 border-b border-slate-100 pb-1 mb-1">{sc.name}</div>
                                  {sc.description && <div className="italic text-slate-500 mb-1">{sc.description}</div>}
                                  <div className="flex justify-between gap-3">
                                    <span className="text-slate-600">Formula</span>
                                    <code className="text-blue-600 text-[10px]">{sc.formula}</code>
                                  </div>
                                  {Object.keys(sc.weights).length > 0 && (
                                    <div>
                                      <div className="text-slate-600 mb-0.5">Weights</div>
                                      {Object.entries(sc.weights).map(([k, v]) => (
                                        <div key={k} className="flex justify-between gap-3 pl-2">
                                          <span className="text-slate-500">{k}</span>
                                          <span className="font-mono">{v}</span>
                                        </div>
                                      ))}
                                    </div>
                                  )}
                                </div>
                              </RichTooltip>
                            )}
                          </div>
                          <div className="flex items-center gap-2 text-slate-600">
                            {formatDateTime(r.created_at)}
                            {/* Computed before the ladder's protocol: a record, marked as such. */}
                            {isResultBeforeTheLadder(e.id, r.created_at) ? <HistoryMark /> : null}
                          </div>
                        </div>
                        <div className="flex items-center gap-2 shrink-0">
                          <a
                            href={`${baseUrl()}/annotations/evaluation-sets/${e.id}/results/${r.id}/artifacts.zip`}
                            download={`cafaeval_${r.id.slice(0, 8)}.zip`}
                            className="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-3 py-1 text-xs hover:bg-slate-50 transition-colors"
                          >
                            {t("evaluationSetCard.artifactsDownload")}
                          </a>
                          {mayOperate ? (
                            <button
                              onClick={async () => {
                                if (!confirm(t("evaluationSetCard.deleteResultConfirm"))) return;
                                setDeleteError("");
                                try {
                                  await deleteEvaluationResult(e.id, r.id);
                                  setResults((prev) => prev.filter((x) => x.id !== r.id));
                                } catch (err: unknown) {
                                  setDeleteError(errorText(err));
                                }
                              }}
                              className="rounded-md border border-red-200 bg-white px-3 py-1 text-xs text-red-600 hover:bg-red-50 transition-colors"
                            >
                              {t("evaluationSetCard.resultDelete")}
                            </button>
                          ) : null}
                        </div>
                      </div>
                      <ResultsTable results={r.results} />
                    </div>
                  );
                })}
              </div>
            )}
          </div>

        </div>
      )}
    </div>
  );
}

export default function EvaluationPage() {
  const t = useTranslations("evaluation");
  const locale = useLocale();
  const nameWindow = useWindowName();
  const [annotationSets, setAnnotationSets] = useState<AnnotationSet[]>([]);
  const [predictionSets, setPredictionSets] = useState<PredictionSet[]>([]);
  const [evaluationSets, setEvaluationSets] = useState<EvaluationSet[]>([]);
  const [scoringConfigs, setScoringConfigs] = useState<ScoringConfig[]>([]);
  const [rerankers, setRerankers] = useState<RerankerModel[]>([]);
  const [loading, setLoading] = useState(true);

  const [oldSetId, setOldSetId] = useState("");
  const [newSetId, setNewSetId] = useState("");
  const [generating, setGenerating] = useState(false);
  const [genError, setGenError] = useState("");
  const [selectedEvalId, setSelectedEvalId] = useState("");
  const [refreshingDates, setRefreshingDates] = useState(false);
  const [refreshError, setRefreshError] = useState("");

  // Evaluation-set list pagination: every card is tall (GOA timeline +
  // downloads + run controls), so the un-paginated list runs ~15k px and a
  // single down-arrow on a projector scrolls past interesting items. Show
  // the most recent EVAL_PAGE_SIZE first with a "Load more" reveal.
  const EVAL_PAGE_SIZE = 5;
  const [visibleEvalCount, setVisibleEvalCount] = useState(EVAL_PAGE_SIZE);

  const reload = () =>
    Promise.all([listAnnotationSets(), listPredictionSets(), listEvaluationSets(), listScoringConfigs(), listRerankers()])
      .then(([ann, pred, ev, sc, rr]) => {
        setAnnotationSets(ann);
        setPredictionSets(pred);
        setEvaluationSets(ev);
        setScoringConfigs(sc);
        setRerankers(rr);
      })
      .finally(() => setLoading(false));

  useEffect(() => { reload(); }, []);

  const goaSets = annotationSets.filter((s) => s.source === "goa");
  // The live windows first; a superseded one is folded with a link to its successor.
  const liveSets = evaluationSets.filter((e) => !e.superseded_by_id);
  const supersededSets = evaluationSets.filter((e) => e.superseded_by_id);
  const canGenerate = oldSetId && newSetId && oldSetId !== newSetId;

  async function handleGenerate() {
    setGenerating(true);
    setGenError("");
    try {
      await apiFetch("/annotations/evaluation-sets/generate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ old_annotation_set_id: oldSetId, new_annotation_set_id: newSetId }),
      });
      setOldSetId("");
      setNewSetId("");
      await reload();
    } catch (e: any) {
      setGenError(e.message ?? "Unknown error");
    } finally {
      setGenerating(false);
    }
  }

  async function handleRefreshReleaseDates() {
    setRefreshingDates(true);
    setRefreshError("");
    try {
      await apiFetch("/jobs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          operation: "refresh_goa_release_dates",
          queue_name: "protea.jobs",
          payload: {},
        }),
      });
      // Re-fetch after a short delay so the just-queued job has time
      // to run (small HTTP+SQL op, completes in seconds).
      await new Promise((r) => setTimeout(r, 3500));
      await reload();
    } catch (e: any) {
      setRefreshError(e.message ?? "Unknown error");
    } finally {
      setRefreshingDates(false);
    }
  }

  if (loading) return <div className="p-8 text-sm text-slate-500">Loading…</div>;

  return (
    <div className="px-4 sm:px-8 py-6 sm:py-8 max-w-3xl space-y-8 sm:space-y-10">
      <h1 className="text-xl font-semibold text-slate-900">{t("title")}</h1>

      <ContextBanner
        title="Benchmark prediction quality with CAFA metrics"
        description="Compare two dated GOA releases (a temporal holdout window, e.g. 2024-04-16 -> 2025-12-04) to evaluate prediction accuracy, LAFA-style rather than on random splits. Computes Fmax, precision, recall, and coverage per aspect and category."
        prerequisites={[
          { label: `${annotationSets.length} annotation set(s)`, met: annotationSets.length >= 2, href: "/instrument/annotations" },
          { label: `${predictionSets.length} prediction set(s)`, met: predictionSets.length > 0, href: "/instrument/functional-annotation" },
        ]}
        nextStep={{ label: "Scoring configs", href: "/instrument/scoring" }}
      />

      {/* The ladder's toy readings live in the development store; their boards are published as documents. */}
      <p className="rounded-lg border border-slate-200 bg-slate-50 px-4 py-3 text-sm text-slate-700">
        {t.rich("stageBoards", {
          link: (chunks) => (
            <Link href={`/${locale}/ladder/stages`} className="font-semibold text-blue-700 underline hover:text-blue-800">
              {chunks}
            </Link>
          ),
        })}
      </p>

      {/* ── Loaded releases (temporal axis) ───────────────────────── */}
      {annotationSets.length > 0 && (
        <section className="space-y-2">
          <GoaReleaseTimeline
            sets={annotationSets}
            headingLevel="h2"
            selectedId={oldSetId || newSetId}
            onSelect={(s) => {
              if (!oldSetId) setOldSetId(s.id);
              else if (!newSetId && s.id !== oldSetId) setNewSetId(s.id);
              else {
                setOldSetId(s.id);
                setNewSetId("");
              }
            }}
            refreshing={refreshingDates}
            onRefresh={handleRefreshReleaseDates}
          />
          {refreshError && (
            <p className="rounded border border-red-200 bg-red-50 px-3 py-2 text-xs text-red-700">
              {refreshError}
            </p>
          )}
        </section>
      )}


      {/* ── Evaluation Sets ───────────────────────────────────────── */}
      {liveSets.length > 0 && (
        <section className="space-y-4">
          <h2 className="text-base font-semibold text-slate-800">{t("evaluationSetsSection.heading")}</h2>
          {liveSets.slice(0, visibleEvalCount).map((e) => (
            <EvaluationSetCard
              key={e.id}
              e={e}
              annotationSets={annotationSets}
              predictionSets={predictionSets}
              scoringConfigs={scoringConfigs}
              rerankers={rerankers}
              isSelected={selectedEvalId === e.id}
              onSelect={() => setSelectedEvalId(e.id === selectedEvalId ? "" : e.id)}
              onDeleted={() => setEvaluationSets((prev) => prev.filter((x) => x.id !== e.id))}
            />
          ))}
          {liveSets.length > visibleEvalCount && (
            <div className="flex flex-col items-center gap-1.5 pt-1">
              <button
                type="button"
                onClick={() => setVisibleEvalCount((c) => c + EVAL_PAGE_SIZE)}
                className="rounded-md border border-slate-300 bg-white px-4 py-2 text-sm font-medium text-slate-700 shadow-sm hover:bg-slate-50 transition-colors"
              >
                Load more evaluation sets
              </button>
              <span className="text-xs text-slate-500 tabular-nums">
                Showing {Math.min(visibleEvalCount, liveSets.length)} of {liveSets.length}
              </span>
            </div>
          )}
        </section>
      )}

      {/* ── Generate Evaluation Set ───────────────────────────────── */}
      <section className="rounded-lg border border-slate-200 p-6 space-y-5">
        <div>
          <h2 className="text-base font-semibold text-slate-800">{t("generateSection.heading")}</h2>
          <p className="mt-1 text-sm text-slate-500">
            {t("generateSection.description")}
          </p>
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <div>
            <label className={labelClass}>{t("generateSection.oldSetLabel")}</label>
            <select value={oldSetId} onChange={(e) => setOldSetId(e.target.value)} className={selectClass}>
              <option value="">{t("generateSection.selectSet")}</option>
              {goaSets.map((s) => (
                <option key={s.id} value={s.id}>{setLabel(s)}</option>
              ))}
            </select>
          </div>
          <div>
            <label className={labelClass}>{t("generateSection.newSetLabel")}</label>
            <select value={newSetId} onChange={(e) => setNewSetId(e.target.value)} className={selectClass}>
              <option value="">{t("generateSection.selectSet")}</option>
              {goaSets.map((s) => (
                <option key={s.id} value={s.id}>{setLabel(s)}</option>
              ))}
            </select>
          </div>
        </div>
        {oldSetId && newSetId && oldSetId === newSetId && (
          <p className="text-xs text-red-500">{t("generateSection.errorSameSets")}</p>
        )}
        {genError && (
          <p className="rounded border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">{genError}</p>
        )}
        <button onClick={handleGenerate} disabled={!canGenerate || generating} className={btnPrimary}>
          {generating ? t("generateSection.generating") : t("generateSection.generateEvaluationSet")}
        </button>
      </section>

      {/* ── Superseded windows, folded ─────────────────────────────── */}
      {supersededSets.length > 0 && (
        <details className="rounded-lg border border-slate-200 bg-white px-4 py-3">
          <summary className="cursor-pointer text-sm font-medium text-slate-700">
            {t("evaluationSetsSection.superseded", { count: supersededSets.length })}
          </summary>
          <ul className="mt-3 space-y-2">
            {supersededSets.map((e) => {
              const successor = evaluationSets.find((x) => x.id === e.superseded_by_id);
              return (
                <li key={e.id} className="text-xs text-slate-600">
                  <Link href={`/${locale}/instrument/evaluation/${e.id}`} className="font-medium text-slate-800 hover:underline">
                    {nameWindow(windowParts(e, annotationSets))}
                  </Link>
                  {e.description ? <span className="text-slate-500"> · {e.description}</span> : null}
                  {successor ? (
                    <>
                      {" · "}
                      {t("evaluationSetsSection.supersededBy")}{" "}
                      <Link href={`/${locale}/instrument/evaluation/${successor.id}`} className="text-blue-700 hover:underline">
                        {nameWindow(windowParts(successor, annotationSets))}
                      </Link>
                    </>
                  ) : null}
                </li>
              );
            })}
          </ul>
        </details>
      )}

      {/* ── Evaluator command reference ───────────────────────────── */}
      <section className="rounded-lg border border-slate-100 bg-slate-50 p-5">
        <h2 className="text-sm font-semibold text-slate-700 mb-2">{t("manualEvaluatorSection.heading")}</h2>
        <pre className="text-[13px] text-slate-600 overflow-x-auto whitespace-pre-wrap leading-relaxed">
{`python -m cafaeval go-basic.obo predictions/ ground_truth_NK.tsv -out_dir results/NK
python -m cafaeval go-basic.obo predictions/ ground_truth_LK.tsv -out_dir results/LK
python -m cafaeval go-basic.obo predictions/ ground_truth_PK.tsv -known known_terms.tsv -out_dir results/PK`}
        </pre>
      </section>
    </div>
  );
}
