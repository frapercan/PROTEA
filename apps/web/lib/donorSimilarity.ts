import type { Prediction } from "@/lib/api";

/**
 * How alike a transferred term's donor and its query are, read from the row the
 * API returns: the global alignment's identity, the positions behind it, and the
 * taxonomic relation the predict step stored.
 *
 * Display only: nothing here changes a prediction, its score or its order. The
 * embedding distance alone does not separate a good transfer from a spurious
 * one: on the VirD5 query of set 309356ea (Q52603, not in the store) the true
 * ortholog A9CL19 is at distance 0.0005 and 95.2% identity, and the mouse
 * protein Q8BUY8, whose six terms (nucleus, amyloid-beta binding, ...) say
 * nothing about a type IV secretion effector, at distance 0.0191 and 17.4%.
 * Both distances read as close; the identities do not.
 */

/** The global (Needleman-Wunsch) identity of a row's donor to the query, in [0, 1], or null when no alignment was stored. */
export function donorIdentity(prediction: Prediction): number | null {
  const identity = prediction.identity_nw;
  return typeof identity === "number" && Number.isFinite(identity) ? identity : null;
}

/** An identity as a percent with one decimal, the figure the page prints: 0.9521 is "95.2". */
function printedPercent(identity: number): string {
  return (identity * 100).toFixed(1);
}

/** An identity as the page prints it, with one decimal: 0.9521 reads "95.2%". */
export function formatIdentity(identity: number): string {
  return `${printedPercent(identity)}%`;
}

/**
 * The identical positions behind the identity and the columns of the alignment.
 *
 * The predict step stores the identity as identical positions over the columns of
 * the global alignment, gaps included (protea/core/feature_engineering.py), so the
 * two stored numbers give the count back.
 */
export function identicalPositions(prediction: Prediction): { identical: number; columns: number } | null {
  const identity = donorIdentity(prediction);
  const columns = prediction.alignment_length_nw;
  if (identity == null || columns == null || !(columns > 0)) return null;
  return { identical: Math.round(identity * columns), columns: Math.round(columns) };
}

/** What a row's stored taxonomic relation can say about the donor's taxon and the query's. */
export const RELATION_READINGS = [
  "same",
  "lineage",
  "close",
  "intermediate",
  "distant",
  "rootOnly",
  "queryTaxonUnknown",
  "donorTaxonUnknown",
  "notMeasured",
] as const;

/** A reading of the stored relation; "other" is a stored value this page does not know, shown as stored. */
export type RelationReading = (typeof RELATION_READINGS)[number] | "other";

const MEASURED_RELATIONS: Record<string, RelationReading> = {
  same: "same",
  // One taxon lies on the other's lineage. They are a few rows in ten thousand, and
  // which of the two holds the other is a detail of the lineages, not of the transfer.
  ancestor: "lineage",
  descendant: "lineage",
  parent: "lineage",
  child: "lineage",
  close: "close",
  intermediate: "intermediate",
  distant: "distant",
  "root-only": "rootOnly",
};

/**
 * What a row's stored taxonomic relation says.
 *
 * The predict step stores "unrelated" when either taxon is missing or a lineage
 * could not be read, before any lineage is compared (compute_taxonomy in
 * protea/core/feature_engineering.py), so it records that nothing was measured,
 * not that the taxa are far apart. It is read as which taxon was missing. A
 * query outside the store has no taxon, and every one of its rows said
 * "unrelated", its true ortholog's included.
 */
export function relationReading(prediction: Prediction): RelationReading | null {
  const stored = prediction.taxonomic_relation;
  if (stored == null) return null;
  if (stored === "unrelated") {
    if (prediction.query_taxonomy_id == null) return "queryTaxonUnknown";
    if (prediction.ref_taxonomy_id == null) return "donorTaxonUnknown";
    return "notMeasured";
  }
  return MEASURED_RELATIONS[stored] ?? "other";
}

/** Whether any row carries the query's taxon: a query the store holds has one. */
export function queryTaxonKnown(predictions: Prediction[]): boolean {
  return predictions.some((p) => p.query_taxonomy_id != null);
}

/**
 * Whether a row stays at a minimum donor identity, in whole percent.
 *
 * Zero, the default, keeps every row, those with no alignment included; any other
 * minimum keeps only rows whose identity, as printed, reaches it, so a row that
 * reads "50.0%" stays at 50 and one that reads "17.9%" goes at 18. The printed
 * figure itself is compared, because rounding the identity apart from it can settle
 * a half tenth the other way: 359 identical positions over 2000 columns print
 * "17.9%" but round to 18.0.
 */
export function meetsMinimumIdentity(prediction: Prediction, minimumPercent: number): boolean {
  if (minimumPercent <= 0) return true;
  const identity = donorIdentity(prediction);
  return identity != null && Number.parseFloat(printedPercent(identity)) >= minimumPercent;
}

/** How many rows a minimum identity hides, and how many of those have no identity at all. */
export function countHiddenByMinimumIdentity(
  predictions: Prediction[],
  minimumPercent: number,
): { total: number; hidden: number; hiddenWithoutIdentity: number } {
  let hidden = 0;
  let hiddenWithoutIdentity = 0;
  for (const p of predictions) {
    if (meetsMinimumIdentity(p, minimumPercent)) continue;
    hidden += 1;
    if (donorIdentity(p) == null) hiddenWithoutIdentity += 1;
  }
  return { total: predictions.length, hidden, hiddenWithoutIdentity };
}

/** One donor of a protein's rows: identity, distance and taxon belong to the pair, the same on each of its rows. */
export type Donor = {
  accession: string;
  identity: number | null;
  distance: number | null;
  taxonId: number | null;
};

/**
 * Every donor of the rows, once, read from its first row.
 *
 * A method's rows name the method where a donor would be, with no distance and no
 * alignment: they are not donors and are left out.
 */
export function donorsOf(predictions: Prediction[]): Donor[] {
  const donors = new Map<string, Donor>();
  for (const p of predictions) {
    const identity = donorIdentity(p);
    if (p.distance == null && identity == null) continue;
    if (p.ref_protein_accession == null) continue; // a compact row: a method's score, no donor
    if (donors.has(p.ref_protein_accession)) continue;
    donors.set(p.ref_protein_accession, {
      accession: p.ref_protein_accession,
      identity,
      distance: p.distance,
      taxonId: p.ref_taxonomy_id,
    });
  }
  return Array.from(donors.values());
}

/**
 * The donor most like the query: the highest identity, then the nearest, then by
 * accession, so the same rows always name the same donor. With no alignment
 * stored, the nearest donor.
 */
export function mostSimilarDonor(predictions: Prediction[]): Donor | null {
  const byIdentity = (a: Donor, b: Donor) => (b.identity ?? -1) - (a.identity ?? -1);
  const byDistance = (a: Donor, b: Donor) =>
    (a.distance ?? Number.POSITIVE_INFINITY) - (b.distance ?? Number.POSITIVE_INFINITY) || 0;
  const ranked = donorsOf(predictions).sort(
    (a, b) => byIdentity(a, b) || byDistance(a, b) || a.accession.localeCompare(b.accession),
  );
  return ranked[0] ?? null;
}

/**
 * The donors at distance 0, each once, in accession order.
 *
 * Identical sequences have identical embeddings, so they tie at distance 0 and
 * the search's order among them is arbitrary: which of them a term is credited
 * to says nothing about the term.
 */
export function donorsAtZeroDistance(predictions: Prediction[]): string[] {
  return donorsOf(predictions)
    .filter((d) => d.distance === 0)
    .map((d) => d.accession)
    .sort();
}

/** A taxon's page in the NCBI Taxonomy Browser. */
export function taxonomyBrowserUrl(taxonId: number | string): string {
  return `https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=${encodeURIComponent(String(taxonId))}`;
}
