// How alike a transfer's donor and its query are, read from the rows the API returns.
//
// The rows below are the public instance's own, read from
// GET /embeddings/prediction-sets/{set}/proteins/{accession}:
//  - set 309356ea, query Q52603 (VirD5 of a Ti plasmid, not in the store): one
//    excellent transfer from A9CL19, VirD5 of Agrobacterium C58, and seven
//    spurious ones from a mouse protein and a Trypanosoma one, at distances that
//    read as close as the good one's;
//  - set 05192dfc, query P01116 (KRAS): its donors are identical primate
//    orthologs at distance 0.

import { describe, expect, it } from "vitest";
import type { Prediction } from "@/lib/api";
import {
  countHiddenByMinimumIdentity,
  donorIdentity,
  donorsAtZeroDistance,
  formatIdentity,
  identicalPositions,
  meetsMinimumIdentity,
  mostSimilarDonor,
  queryTaxonKnown,
  relationReading,
  taxonomyBrowserUrl,
} from "@/lib/donorSimilarity";

function row(over: Partial<Prediction>): Prediction {
  return {
    go_id: "GO:0003674",
    name: null,
    aspect: "F",
    distance: null,
    ref_protein_accession: "P00000",
    qualifier: null,
    evidence_code: null,
    identity_nw: null,
    similarity_nw: null,
    alignment_score_nw: null,
    gaps_pct_nw: null,
    alignment_length_nw: null,
    identity_sw: null,
    similarity_sw: null,
    alignment_score_sw: null,
    gaps_pct_sw: null,
    alignment_length_sw: null,
    length_query: null,
    length_ref: null,
    query_taxonomy_id: null,
    ref_taxonomy_id: null,
    taxonomic_lca: null,
    taxonomic_distance: null,
    taxonomic_common_ancestors: null,
    taxonomic_relation: null,
    vote_count: null,
    k_position: null,
    go_term_frequency: null,
    ref_annotation_density: null,
    neighbor_distance_std: null,
    method_score: null,
    explanation: null,
    ...over,
  };
}

const ORTHOLOG = {
  ref_protein_accession: "A9CL19",
  distance: 0.0005,
  identity_nw: 0.9521640091116174,
  alignment_length_nw: 878,
  ref_taxonomy_id: 176299,
  taxonomic_relation: "unrelated",
};
const MOUSE = {
  ref_protein_accession: "Q8BUY8",
  distance: 0.0191,
  identity_nw: 0.17440660474716202,
  alignment_length_nw: 969,
  ref_taxonomy_id: 10090,
  taxonomic_relation: "unrelated",
};
const TRYPANOSOMA = {
  ref_protein_accession: "Q582N9",
  distance: 0.02,
  identity_nw: 0.18336314847942756,
  alignment_length_nw: 1118,
  ref_taxonomy_id: 185431,
  taxonomic_relation: "unrelated",
};

/** Q52603's eight rows: one from its ortholog, six from the mouse protein, one from the Trypanosoma one. */
const VIRD5 = [
  row({ ...ORTHOLOG, go_id: "GO:0030255", aspect: "P" }),
  ...["GO:0001664", "GO:0005634", "GO:0005737", "GO:0005829", "GO:0061484", "GO:0001540"].map((go_id) =>
    row({ ...MOUSE, go_id }),
  ),
  row({ ...TRYPANOSOMA, go_id: "GO:0005930", aspect: "C" }),
];

/** P01116's donors, both at distance 0 (the API returns -0.0 for both) and both identical. */
const KRAS = [
  row({ ref_protein_accession: "A0A0D9R5Y6", distance: -0, identity_nw: 1, alignment_length_nw: 189, query_taxonomy_id: 9606, ref_taxonomy_id: 60711, taxonomic_relation: "close" }),
  row({ ref_protein_accession: "A0A0D9R5Y6", go_id: "GO:0005886", distance: -0, identity_nw: 1, query_taxonomy_id: 9606, ref_taxonomy_id: 60711, taxonomic_relation: "close" }),
  row({ ref_protein_accession: "A0A2I3T6U4", go_id: "GO:0005525", distance: -0, identity_nw: 1, query_taxonomy_id: 9606, ref_taxonomy_id: 9598, taxonomic_relation: "close" }),
];

/** A method's rows name the method where a donor would be, with no distance and no alignment. */
const METHOD = [row({ ref_protein_accession: "count-map-v1", method_score: 0.4 })];

describe("a donor's identity", () => {
  it("is the global alignment's, printed with one decimal", () => {
    expect(donorIdentity(VIRD5[0])).toBeCloseTo(0.952, 3);
    expect(formatIdentity(donorIdentity(VIRD5[0])!)).toBe("95.2%");
    expect(formatIdentity(donorIdentity(VIRD5[1])!)).toBe("17.4%");
    expect(formatIdentity(1)).toBe("100.0%");
  });

  it("is absent where no alignment was stored", () => {
    expect(donorIdentity(row({ distance: 0.1 }))).toBeNull();
    expect(donorIdentity(row({ identity_nw: Number.NaN }))).toBeNull();
  });

  it("gives back the identical positions over the alignment's columns", () => {
    expect(identicalPositions(VIRD5[0])).toEqual({ identical: 836, columns: 878 });
    expect(identicalPositions(VIRD5[1])).toEqual({ identical: 169, columns: 969 });
    expect(identicalPositions(row({ identity_nw: 0.5 }))).toBeNull();
  });
});

describe("a stored taxonomic relation", () => {
  it("reads 'unrelated' as a missing taxon, never as a distance", () => {
    // Every VirD5 row was stored "unrelated", its ortholog's included: the query has no taxon.
    expect(VIRD5.map(relationReading)).toEqual(Array(8).fill("queryTaxonUnknown"));
    expect(relationReading(row({ taxonomic_relation: "unrelated", query_taxonomy_id: 9606 }))).toBe("donorTaxonUnknown");
    expect(
      relationReading(row({ taxonomic_relation: "unrelated", query_taxonomy_id: 9606, ref_taxonomy_id: 10090 })),
    ).toBe("notMeasured");
  });

  it("reads a measured relation as measured, the lineal ones together", () => {
    expect(relationReading(KRAS[0])).toBe("close");
    expect(relationReading(row({ taxonomic_relation: "same" }))).toBe("same");
    expect(relationReading(row({ taxonomic_relation: "root-only" }))).toBe("rootOnly");
    for (const lineal of ["ancestor", "descendant", "parent", "child"]) {
      expect(relationReading(row({ taxonomic_relation: lineal }))).toBe("lineage");
    }
  });

  it("keeps a value it does not know apart, and has nothing to say with no relation stored", () => {
    expect(relationReading(row({ taxonomic_relation: "sister" }))).toBe("other");
    expect(relationReading(row({}))).toBeNull();
  });

  it("knows the query's taxon only when a row carries it", () => {
    expect(queryTaxonKnown(VIRD5)).toBe(false);
    expect(queryTaxonKnown(KRAS)).toBe(true);
  });
});

describe("a minimum identity", () => {
  it("hides nothing at zero, rows with no alignment included", () => {
    expect([...VIRD5, ...METHOD].every((p) => meetsMinimumIdentity(p, 0))).toBe(true);
    expect(countHiddenByMinimumIdentity(VIRD5, 0)).toEqual({ total: 8, hidden: 0, hiddenWithoutIdentity: 0 });
  });

  it("hides the seven spurious VirD5 transfers at 50% and keeps the ortholog's", () => {
    expect(countHiddenByMinimumIdentity(VIRD5, 50)).toEqual({ total: 8, hidden: 7, hiddenWithoutIdentity: 0 });
    expect(VIRD5.filter((p) => meetsMinimumIdentity(p, 50)).map((p) => p.ref_protein_accession)).toEqual(["A9CL19"]);
  });

  it("is continuous: 18% keeps the Trypanosoma donor at 18.3% and hides the mouse one at 17.4%", () => {
    expect(countHiddenByMinimumIdentity(VIRD5, 18).hidden).toBe(6);
    expect(countHiddenByMinimumIdentity(VIRD5, 19).hidden).toBe(7);
  });

  it("agrees with the printed figure at its edge", () => {
    expect(meetsMinimumIdentity(row({ identity_nw: 0.49996 }), 50)).toBe(true); // reads 50.0%
    expect(meetsMinimumIdentity(row({ identity_nw: 0.4994 }), 50)).toBe(false); // reads 49.9%
  });

  it("agrees with the printed figure for every identity an alignment can give", () => {
    // An identity is identical positions over alignment columns. Over 2000 columns,
    // 359 identical positions read "17.9%", a half tenth that rounding the identity
    // itself would carry up to 18.
    expect(formatIdentity(359 / 2000)).toBe("17.9%");
    expect(meetsMinimumIdentity(row({ identity_nw: 359 / 2000 }), 18)).toBe(false);
    const disagreements: string[] = [];
    for (const columns of [189, 878, 969, 1118, 2000, 4000]) {
      for (let identical = 0; identical <= columns; identical++) {
        const identity = identical / columns;
        const printed = Number.parseFloat(formatIdentity(identity));
        // Only the two whole minimums around the printed figure can disagree with it.
        for (const minimum of [Math.floor(printed), Math.ceil(printed)]) {
          if (meetsMinimumIdentity(row({ identity_nw: identity }), minimum) !== printed >= minimum) {
            disagreements.push(`${identical} of ${columns} (${formatIdentity(identity)}) at ${minimum}`);
          }
        }
      }
    }
    expect(disagreements).toEqual([]);
  });

  it("hides a row with no alignment above zero and counts it apart", () => {
    const rows = [...VIRD5, row({ distance: 0.03, ref_protein_accession: "P99999" })];
    expect(countHiddenByMinimumIdentity(rows, 10)).toEqual({ total: 9, hidden: 1, hiddenWithoutIdentity: 1 });
  });
});

describe("the most similar donor", () => {
  it("is the ortholog for VirD5, with its taxon and identity", () => {
    expect(mostSimilarDonor(VIRD5)).toEqual({
      accession: "A9CL19",
      identity: ORTHOLOG.identity_nw,
      distance: 0.0005,
      taxonId: 176299,
    });
  });

  it("goes by identity before distance", () => {
    const closerButLessAlike = row({ ref_protein_accession: "P11111", distance: 0.0001, identity_nw: 0.3 });
    expect(mostSimilarDonor([closerButLessAlike, ...VIRD5])?.accession).toBe("A9CL19");
  });

  it("is the nearest with no alignment stored, and the first by accession on a full tie", () => {
    const far = row({ ref_protein_accession: "P22222", distance: 0.2 });
    const near = row({ ref_protein_accession: "P33333", distance: 0.1 });
    expect(mostSimilarDonor([far, near])?.accession).toBe("P33333");
    expect(mostSimilarDonor(KRAS)?.accession).toBe("A0A0D9R5Y6");
  });

  it("does not exist among a method's rows", () => {
    expect(mostSimilarDonor(METHOD)).toBeNull();
  });
});

describe("donors at distance 0", () => {
  it("are named once each, -0 included", () => {
    expect(donorsAtZeroDistance(KRAS)).toEqual(["A0A0D9R5Y6", "A0A2I3T6U4"]);
  });

  it("are none for VirD5 and for a method", () => {
    expect(donorsAtZeroDistance(VIRD5)).toEqual([]);
    expect(donorsAtZeroDistance(METHOD)).toEqual([]);
  });
});

describe("a taxon's page", () => {
  it("is its NCBI Taxonomy Browser entry", () => {
    expect(taxonomyBrowserUrl(176299)).toBe("https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=176299");
  });
});
