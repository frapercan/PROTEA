"use client";

import { useEffect, useId, useRef, useState, type ReactNode } from "react";
import Link from "next/link";
import { ExternalLink } from "lucide-react";
import { useLocale, useTranslations } from "next-intl";
import { getProtein, type Prediction } from "@/lib/api";
import {
  countHiddenByMinimumIdentity,
  donorIdentity,
  donorsAtZeroDistance,
  formatIdentity,
  identicalPositions,
  mostSimilarDonor,
  queryTaxonKnown,
  relationReading,
  taxonomyBrowserUrl,
  type RelationReading,
} from "@/lib/donorSimilarity";

/**
 * A measured relation keeps the colour the page gave it; a missing taxon measured
 * nothing and is grey, where the stored "unrelated" used to be red.
 */
const RELATION_STYLE: Record<RelationReading, string> = {
  same: "bg-blue-50 text-blue-700",
  lineage: "bg-violet-50 text-violet-700",
  close: "bg-green-50 text-green-700",
  intermediate: "bg-yellow-50 text-yellow-700",
  distant: "bg-orange-50 text-orange-700",
  rootOnly: "bg-slate-50 text-slate-600",
  queryTaxonUnknown: "bg-slate-50 text-slate-600",
  donorTaxonUnknown: "bg-slate-50 text-slate-600",
  notMeasured: "bg-slate-50 text-slate-600",
  other: "bg-slate-50 text-slate-600",
};

/**
 * A donor's global identity to the query: the figure, and a bar as long as the
 * identity. The bar is continuous and marks no threshold; the reader judges. The
 * alignment behind the figure is the hover title and, for a screen reader, part
 * of the sentence it reads.
 *
 * Inline, the bar sits before the figure on one line, for a card. Stacked, the
 * figure sits over a bar as wide as its column, so a table column needs no more
 * width than the figure and every row's bar starts at the same edge.
 */
export function DonorIdentity({
  prediction,
  layout = "inline",
}: {
  prediction: Prediction;
  layout?: "inline" | "stacked";
}) {
  const t = useTranslations("functionalAnnotation.donor");
  const identity = donorIdentity(prediction);
  if (identity == null) return null;
  const percent = formatIdentity(identity);
  const positions = identicalPositions(prediction);
  const alignment = positions ? t("alignment", positions) : undefined;
  const stacked = layout === "stacked";
  const bar = (
    <span
      className={`block shrink-0 overflow-hidden rounded-full bg-blue-100 ${stacked ? "h-1 w-full" : "h-1.5 w-8"}`}
    >
      <span
        className="block h-full rounded-full bg-blue-500"
        style={{ width: `${Math.min(1, Math.max(0, identity)) * 100}%` }}
      />
    </span>
  );
  const figure = <span className="font-mono tabular-nums text-slate-700">{percent}</span>;
  return (
    <span className={stacked ? "flex w-full flex-col" : "inline-flex items-center"} data-testid="donor-identity">
      <span
        aria-hidden
        className={stacked ? "flex w-full flex-col gap-0.5" : "inline-flex items-center gap-1.5"}
        title={alignment}
      >
        {stacked ? figure : bar}
        {stacked ? bar : figure}
      </span>
      <span className="sr-only">
        {positions ? t("identityWithAlignment", { identity: percent, ...positions }) : t("identity", { identity: percent })}
      </span>
    </span>
  );
}

/** The global alignment behind a donor's identity, as visible text, for a screen with no hover. */
export function AlignmentSupport({ prediction }: { prediction: Prediction }) {
  const t = useTranslations("functionalAnnotation.donor");
  const positions = identicalPositions(prediction);
  if (positions == null) return null;
  return (
    <span aria-hidden className="text-slate-500">
      {t("alignment", positions)}
    </span>
  );
}

/**
 * The taxonomic relation between the donor's taxon and the query's, as
 * relationReading reads the stored value. A table row omits "query taxon
 * unknown": it is the same on every row of a query, and the protein's own line
 * above its terms states it once.
 */
export function TaxonomicRelation({
  prediction,
  omitUnknownQueryTaxon = false,
}: {
  prediction: Prediction;
  omitUnknownQueryTaxon?: boolean;
}) {
  const t = useTranslations("functionalAnnotation.donor.relation");
  const reading = relationReading(prediction);
  if (reading == null || (omitUnknownQueryTaxon && reading === "queryTaxonUnknown")) return null;
  return (
    <span
      className={`inline-block rounded px-1.5 py-0.5 text-[10px] font-medium leading-tight ${RELATION_STYLE[reading]}`}
      data-testid="taxonomic-relation"
    >
      {reading === "other" ? prediction.taxonomic_relation : t(reading)}
    </span>
  );
}

/**
 * The reader's minimum donor identity, in whole percent, and what it hides. Zero,
 * the default, hides nothing; the page fixes no threshold of its own.
 */
export function MinimumIdentityFilter({
  predictions,
  minimum,
  onChange,
}: {
  predictions: Prediction[];
  minimum: number;
  onChange: (minimum: number) => void;
}) {
  const t = useTranslations("functionalAnnotation.donor.filter");
  const id = useId();
  const slider = useRef<HTMLInputElement>(null);
  const { total, hidden, hiddenWithoutIdentity } = countHiddenByMinimumIdentity(predictions, minimum);
  const showAll = () => {
    onChange(0);
    // The button leaves once nothing is hidden, and the focus would fall to the
    // page's body: it goes to the slider the button reset.
    slider.current?.focus();
  };
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5 text-xs text-slate-600" data-testid="minimum-identity-filter">
      <span className="inline-flex items-center gap-2">
        <label htmlFor={id} className="font-medium text-slate-700">
          {t("label")}
        </label>
        <input
          ref={slider}
          id={id}
          type="range"
          min={0}
          max={100}
          step={1}
          value={minimum}
          onChange={(e) => onChange(Number(e.target.value))}
          aria-valuetext={`${minimum}%`}
          className="h-4 w-32 cursor-pointer accent-blue-600 sm:w-40"
        />
        <span aria-hidden className="w-9 font-mono tabular-nums text-slate-700">
          {minimum}%
        </span>
      </span>
      <span role="status" data-testid="minimum-identity-statement">
        {hidden === 0
          ? t("showingAll", { total })
          : t("hiding", { hidden, total, minimum, withoutIdentity: hiddenWithoutIdentity })}
      </span>
      {hidden > 0 && (
        <button
          type="button"
          onClick={showAll}
          className="rounded border bg-white px-2 py-0.5 text-slate-700 hover:bg-slate-50 focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-600"
        >
          {t("showAll")}
        </button>
      )}
    </div>
  );
}

/** The donor protein's own record, read once for the name of its taxon. */
type DonorRecord = { accession: string; taxonId: string | null; organism: string | null };

/**
 * The query's taxon, when no row carries it.
 *
 * For a query outside the store, its probable origin: the taxon of its most
 * similar donor and that donor's identity, labelled as an inference. The name of
 * the taxon is the organism the store records for that donor, shown only when its
 * taxon is the one the line names. A query the store holds without a taxon is
 * only said to have none.
 */
function QueryTaxon({ predictions, inStore }: { predictions: Prediction[]; inStore: boolean }) {
  const t = useTranslations("functionalAnnotation.donor.origin");
  const locale = useLocale();
  const known = queryTaxonKnown(predictions);
  const donor = known || inStore ? null : mostSimilarDonor(predictions);
  const donorAccession = donor?.accession ?? null;
  const [record, setRecord] = useState<DonorRecord | null>(null);

  useEffect(() => {
    if (donorAccession == null) return;
    let cancelled = false;
    getProtein(donorAccession)
      .then((protein) => {
        if (cancelled) return;
        setRecord({
          accession: donorAccession,
          taxonId: protein.taxonomy_id != null ? String(protein.taxonomy_id) : null,
          organism: protein.organism ?? null,
        });
      })
      // The line keeps the taxon id the rows give; the name is a courtesy.
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [donorAccession]);

  if (known) return null;
  const fetched = record != null && record.accession === donorAccession ? record : null;
  const taxonId = donor?.taxonId != null ? String(donor.taxonId) : (fetched?.taxonId ?? null);

  if (donor != null && taxonId != null) {
    const organism = fetched != null && fetched.taxonId === taxonId ? fetched.organism : null;
    const taxon = (chunks: ReactNode) => (
      <a
        href={taxonomyBrowserUrl(taxonId)}
        target="_blank"
        rel="noopener noreferrer"
        className="inline-flex items-center gap-0.5 font-mono text-blue-600 hover:underline"
      >
        {chunks}
        <ExternalLink aria-hidden className="h-3 w-3" />
      </a>
    );
    const donorLink = (chunks: ReactNode) => (
      <Link
        href={`/${locale}/instrument/proteins/${encodeURIComponent(donor.accession)}`}
        className="font-mono text-blue-600 hover:underline"
      >
        {chunks}
      </Link>
    );
    return (
      <div className="space-y-0.5 text-xs text-slate-600" data-testid="probable-origin">
        <p className="font-medium text-slate-800">
          {organism ? t.rich("named", { taxon, taxonId, organism }) : t.rich("unnamed", { taxon, taxonId })}
        </p>
        <p>
          {donor.identity != null
            ? t.rich("fromIdentity", {
                donor: donorLink,
                donorAccession: donor.accession,
                identity: formatIdentity(donor.identity),
              })
            : t.rich("fromDistance", {
                donor: donorLink,
                donorAccession: donor.accession,
                distance: donor.distance != null ? donor.distance.toFixed(4) : "?",
              })}
        </p>
      </div>
    );
  }

  // No donor's taxon to infer from: say why the rows carry no relation, if they were to carry one.
  if (!predictions.some((p) => p.taxonomic_relation != null)) return null;
  return (
    <p className="text-xs text-slate-600" data-testid="query-taxon-unknown">
      {t(inStore ? "unknownInStore" : "unknownOutsideStore")}
    </p>
  );
}

/** A note that donors at distance 0 tie, when two or more do. */
export function ZeroDistanceTie({ predictions }: { predictions: Prediction[] }) {
  const t = useTranslations("functionalAnnotation.donor");
  const tied = donorsAtZeroDistance(predictions);
  if (tied.length < 2) return null;
  return (
    <p className="text-xs text-slate-600" data-testid="zero-distance-tie">
      {t("tie", { count: tied.length, donors: tied.join(", ") })}
    </p>
  );
}

/**
 * What one protein's donors say as a whole, above its terms: the query's probable
 * origin when the store does not hold it, a tie at distance 0, and the reader's
 * minimum identity, which the page applies to the rows below.
 */
export function DonorSimilaritySummary({
  predictions,
  inStore,
  minimumIdentity,
  onMinimumIdentityChange,
}: {
  predictions: Prediction[];
  inStore: boolean;
  minimumIdentity: number;
  onMinimumIdentityChange: (minimum: number) => void;
}) {
  const aligned = predictions.some((p) => donorIdentity(p) != null);
  const queryTaxonSaid =
    !queryTaxonKnown(predictions) &&
    ((!inStore && mostSimilarDonor(predictions) != null) || predictions.some((p) => p.taxonomic_relation != null));
  const tie = donorsAtZeroDistance(predictions).length >= 2;
  if (!aligned && !queryTaxonSaid && !tie) return null;
  return (
    <div className="mb-4 space-y-2" data-testid="donor-similarity-summary">
      <QueryTaxon predictions={predictions} inStore={inStore} />
      <ZeroDistanceTie predictions={predictions} />
      {aligned && (
        <MinimumIdentityFilter predictions={predictions} minimum={minimumIdentity} onChange={onMinimumIdentityChange} />
      )}
    </div>
  );
}
