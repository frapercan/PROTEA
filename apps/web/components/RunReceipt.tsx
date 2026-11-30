// What this prediction was measured with.
//
// The complaint that produced this: "me molesta que no sé qué es lo que se
// está evaluando". A reader looking at a score could see the model as a
// UUID and could not see the search backend, the distance metric, or which
// evidence a donor needed before it was allowed to vote. Two rows a few
// points apart might differ in any of those and nothing on the surface
// said which.
//
// A set produced by a method (ADR-D60) has no model and searched nothing: its
// receipt names the method row (its code, family, instance and runtime), and
// reading it as a neighbour search printed "model: not recorded" and "K = 1474",
// the method's own cap on terms per protein, beside a method it never named.
// So the search block is shown only for a set that searched neighbours.
//
// Everything here is read from the prediction set's own receipt. Nothing
// is defaulted: a field the record does not carry is shown as not
// recorded, because a set written before the receipt existed must not
// appear to have used values it never used.

"use client";

import { useEffect, useState } from "react";
import { useTranslations } from "next-intl";

import { errorText, getPredictionSetReceipt } from "@/lib/api";
import { recordsDonorPolicy, searchedNeighbours, type Receipt } from "@/lib/receipt";
import { channelsLabel, EXCLUSION_LABEL } from "@/lib/windowPanel";

/**
 * Who left the query's neighbourhood with it: the rule the run named, or the one
 * the flag means when it named none ("sequence" when true, "none" when false).
 * Null when the receipt records neither.
 */
function selfExclusion(search: Receipt["search"]): string | null {
  const rule =
    search.self_exclusion ??
    (search.exclude_self_neighbour == null ? null : search.exclude_self_neighbour ? "sequence" : "none");
  return rule == null ? null : (EXCLUSION_LABEL[rule]?.long ?? rule);
}

/** A value the record does not carry, drawn as absent rather than blank. */
function Field({ label, value }: { label: string; value: React.ReactNode }) {
  const t = useTranslations("receipt");
  const missing = value === null || value === undefined || value === "";
  return (
    <div className="min-w-[7rem]">
      <dt className="text-[10px] uppercase tracking-wider text-slate-400">{label}</dt>
      <dd className={missing ? "text-[12px] italic text-slate-400" : "text-[12px] text-slate-800"}>
        {missing ? t("notRecorded") : value}
      </dd>
    </div>
  );
}

/** A job status in the reader's words, or the stored word when the catalogue has none. */
const STATUSES = ["queued", "running", "succeeded", "failed", "cancelled"] as const;

/**
 * Why the run did not finish, from the evidence the receipt names: the batches
 * it counted short of its total, its child jobs that did not succeed, or its
 * status alone. When the run that stopped short wrote a set this one was
 * derived from (the candidates a cut set was scored from), it says so.
 */
function Unfinished({ r }: { r: Receipt }) {
  const t = useTranslations("receipt");
  const raw = r.run.status?.toLowerCase() ?? null;
  const status =
    raw === null
      ? t("incomplete")
      : (STATUSES as readonly string[]).includes(raw)
        ? t(`status.${raw}`)
        : raw;
  const b = (chunks: React.ReactNode) => <span className="font-semibold">{chunks}</span>;
  const children = r.run.child_jobs ?? 0;
  const failed = children - (r.run.child_jobs_succeeded ?? 0);
  const upstream = r.run.prediction_set_id && r.run.prediction_set_id !== r.prediction_set_id ? r.run.prediction_set_id : null;
  return (
    <>
      {children > 0 && failed > 0
        ? t.rich("unfinishedChildJobs", { b, failed, total: children })
        : r.run.batches_total != null
          ? t.rich("unfinished", { b, status, done: r.run.batches_done ?? 0, total: r.run.batches_total })
          : t.rich("unfinishedStatus", { b, status })}
      {upstream ? <span className="block">{t("unfinishedUpstream", { set: upstream.slice(0, 8) })}</span> : null}
    </>
  );
}

/** The method row that produced a method's set: its code, family, instance and runtime. */
function MethodFields({ method }: { method: NonNullable<Receipt["method"]> }) {
  const t = useTranslations("receipt");
  return (
    <>
      <Field label={t("fields.method")} value={method.code} />
      <Field label={t("fields.family")} value={method.family} />
      <Field
        label={t("fields.instance")}
        value={method.instance_release != null ? t("instanceRelease", { release: method.instance_release }) : null}
      />
      <Field label={t("fields.runtime")} value={method.runtime} />
      <Field
        label={t("fields.explains")}
        value={method.explains == null ? null : method.explains ? t("yes") : t("no")}
      />
    </>
  );
}

/**
 * The neighbours a set read. A scored set read the depth its scoring recorded,
 * of the depth its search returned: a set cut at 20 from a search to 30 said
 * "K = 30" (Ankh base, vote_fraction, k = 20 on the public window,
 * 2026-11-30). A set that was not scored read what its search returned.
 */
function neighboursRead(r: Receipt, t: ReturnType<typeof useTranslations>): string | null {
  const searched = r.search.neighbours;
  const neighbours = r.search.scoring_depth?.max_k_position ?? null;
  const sequences = r.search.scoring_depth?.max_sequence_rank ?? null;
  if (neighbours != null) {
    return searched != null ? t("depthOfSearch", { depth: neighbours, searched }) : `K = ${neighbours}`;
  }
  if (sequences != null) {
    return searched != null
      ? t("sequenceDepthOfSearch", { depth: sequences, searched })
      : t("sequenceDepth", { depth: sequences });
  }
  return searched != null ? `K = ${searched}` : null;
}

/** The donor distance a set read: its scoring's cut beside its search's threshold, or the search's alone. */
function thresholdRead(r: Receipt, t: ReturnType<typeof useTranslations>): React.ReactNode {
  const searched = r.search.distance_threshold;
  const cut = r.search.scoring_depth?.max_distance ?? null;
  if (cut != null) return t("distanceCut", { distance: cut, searched: searched ?? t("none") });
  return searched ?? (r.has_receipt ? t("none") : null);
}

/** The neighbour search a set read: its model, depth, metric, backend, space and threshold. */
function SearchFields({ r }: { r: Receipt }) {
  const t = useTranslations("receipt");
  const space = r.search.search_space;
  return (
    <>
      <Field label={t("fields.model")} value={r.model.display_name} />
      <Field label={t("fields.neighbours")} value={neighboursRead(r, t)} />
      <Field label={t("fields.distance")} value={r.search.metric} />
      <Field label={t("fields.search")} value={r.search.backend} />
      <Field
        label={t("fields.searchSpace")}
        value={
          space ? (
            <>
              {space.name}
              <span className="block break-all text-[10px] text-slate-400">
                {t("statistics", { id: space.statistics_id.slice(0, 8), sha256: space.statistics_sha256 })}
              </span>
            </>
          ) : r.has_receipt ? (
            t("none")
          ) : null
        }
      />
      <Field label={t("fields.threshold")} value={thresholdRead(r, t)} />
    </>
  );
}

export function RunReceipt({ predictionSetId }: { predictionSetId: string }) {
  const t = useTranslations("receipt");
  // The receipt read, or why it could not be, with the set it is for: a receipt
  // of another set is never shown while this one's is read.
  const [read, setRead] = useState<{ set: string; receipt?: Receipt; error?: string } | null>(null);

  useEffect(() => {
    let cancelled = false;
    getPredictionSetReceipt(predictionSetId)
      .then((receipt) => !cancelled && setRead({ set: predictionSetId, receipt }))
      .catch((e) => !cancelled && setRead({ set: predictionSetId, error: errorText(e) }));
    return () => {
      cancelled = true;
    };
  }, [predictionSetId]);

  const current = read?.set === predictionSetId ? read : null;
  if (current?.error) return <p className="text-[11px] text-rose-600">{t("failed", { error: current.error })}</p>;
  const r = current?.receipt;
  if (!r) return <p className="text-[11px] text-slate-400">{t("loading")}</p>;

  const searched = searchedNeighbours(r);
  const exclusion = selfExclusion(r.search);
  return (
    <section className="rounded-lg border border-slate-200 bg-slate-50 px-3 py-2" data-testid="run-receipt">
      <header className="flex flex-wrap items-baseline justify-between gap-2">
        <h3 className="text-[10px] font-semibold uppercase tracking-wider text-slate-400">{t("title")}</h3>
        {r.campaign?.rung ? (
          // Written on the job by the nearest-neighbour arm sweep, which called its
          // steps rungs; they are not the rungs of the literature ladder.
          <span className="text-[10px] text-slate-500">
            {[
              t("campaignStep", { step: r.campaign.rung }),
              r.campaign.window ? t("campaignWindow", { window: r.campaign.window }) : null,
              r.campaign.scorer,
            ]
              .filter(Boolean)
              .join(", ")}
          </span>
        ) : null}
      </header>

      {r.run.finished === false ? (
        // Loudest thing on the panel, and first. A cancelled run leaves
        // its written batches behind and the prediction set carries no
        // mark saying so, which is how a partial run gets read as a
        // finished one: every other field below looks completely normal.
        // Drawn only on evidence that the run stopped short: a job that
        // never splits counts no batches, and its missing count is no
        // evidence (179 of the public window's 192 receipts read "succeeded
        // after 0 of ? batches" under this banner on 2026-11-30).
        <p
          className="mt-1.5 rounded border border-rose-300 bg-rose-50 px-2 py-1 text-[11px] leading-snug text-rose-800"
          data-testid="run-unfinished"
        >
          <Unfinished r={r} />
        </p>
      ) : r.run.finished === null && r.has_receipt ? (
        // The record cannot tell, which is not a warning: said quietly, once.
        <p className="mt-1 text-[11px] italic text-slate-500" data-testid="run-completion-unknown">
          {t("completionUnknown")}
        </p>
      ) : null}

      {!r.has_receipt ? (
        // Said plainly rather than filled in. This set predates the
        // receipt, and showing defaults would claim it used them.
        <p className="mt-1 text-[11px] italic text-slate-500">{t("noParameters")}</p>
      ) : null}

      <dl className="mt-1.5 flex flex-wrap gap-x-6 gap-y-2">
        {r.method ? <MethodFields method={r.method} /> : null}
        {searched ? <SearchFields r={r} /> : null}
        <Field
          label={t("fields.donorBank")}
          value={
            r.donors.bank_release
              ? `GOA ${r.donors.bank_release}${r.donors.bank_published_at ? ` (${r.donors.bank_published_at})` : ""}`
              : null
          }
        />
        {searched || exclusion ? <Field label={t("fields.selfExclusion")} value={exclusion} /> : null}
      </dl>

      {searched || recordsDonorPolicy(r) ? (
        <p className="mt-2 text-[11px] leading-snug text-slate-600">
          <span className="text-slate-400">{t("donors")} </span>
          {r.donors.regime}
          {r.donors.evidence_codes ? (
            <span className="text-slate-400"> ({t("evidenceCodes", { count: r.donors.evidence_codes.length })})</span>
          ) : null}
          {r.donors.donor_set_id ? (
            <span className="text-slate-400"> ({t("donorSet", { id: r.donors.donor_set_id.slice(0, 8) })})</span>
          ) : null}
          {r.donors.evidence_channels?.length ? (
            <span className="text-slate-400"> ({channelsLabel(r.donors.evidence_channels)})</span>
          ) : null}
        </p>
      ) : null}
    </section>
  );
}
