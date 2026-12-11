// A transferred term shows how alike its donor is to the query, so a reader can
// tell a good transfer from a spurious one.
//
// The page showed only the embedding distance, and on the public instance's VirD5
// query (set 309356ea, Q52603, not in the store) the true ortholog A9CL19 sits at
// 0.0005 and an unrelated mouse protein, Q8BUY8, at 0.0191: both read as close,
// and the mouse protein's nucleus and amyloid-beta binding read as transfers like
// the ortholog's type IV secretion. The global identities, 95.2% and 17.4%, do
// not. The rows here are that query's, and those of KRAS (P01116, set 05192dfc),
// whose donors are identical primate orthologs tied at distance 0.
//
// Translations come from the real catalogues with a throwing onError, so a key the
// page asks for and a catalogue lacks, or a message that does not parse, fails here.

import { Suspense } from "react";
import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { createTranslator, NextIntlClientProvider } from "next-intl";
import { beforeEach, describe, expect, it, vi } from "vitest";
import de from "@/messages/de.json";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import pt from "@/messages/pt.json";
import zh from "@/messages/zh.json";
import type { Prediction } from "@/lib/api";
import { RELATION_READINGS } from "@/lib/donorSimilarity";

vi.mock("next/link", () => ({
  default: ({ href, children }: { href: string; children?: React.ReactNode }) => <a href={href}>{children}</a>,
}));
vi.mock("next/navigation", () => ({ notFound: () => null }));
vi.mock("@/components/Toast", () => ({ useToast: () => () => undefined }));
vi.mock("@/components/RunReceipt", () => ({ RunReceipt: () => null }));

const SET = "309356ea-6f74-4e20-9961-3e5de64678c7";
const AGROBACTERIUM = "Agrobacterium fabrum (strain C58 / ATCC 33970) (Agrobacterium tumefaciens (strain C58))";

const store = vi.hoisted(() => ({
  proteins: [] as { accession: string; go_count: number; min_distance: number | null; annotation_count: number; match_count: number; in_db: boolean }[],
  rows: {} as Record<string, unknown[]>,
  getProtein: vi.fn(),
}));

vi.mock("@/lib/api", async (importOriginal) => {
  const real = await importOriginal<Record<string, unknown>>();
  return {
    ...real,
    getPredictionSet: () =>
      Promise.resolve({
        id: SET,
        annotation_set_id: "08b0b2aa-b9ae-4cf9-8605-9b1c7fc96b44",
        ontology_snapshot_id: null,
        limit_per_entry: 5,
        counts_provisional: false,
        scored_from: null,
        scored_sets: [],
      }),
    getPredictionSetProteins: () =>
      Promise.resolve({ total: store.proteins.length, offset: 0, limit: 50, items: store.proteins }),
    getGoTermDistribution: () => Promise.resolve({ by_aspect: {}, aspect_totals: {}, top_terms: [] }),
    getProteinPredictions: (_set: string, accession: string) => Promise.resolve(store.rows[accession] ?? []),
    getProteinAnnotations: () => Promise.resolve([]),
    getProtein: (accession: string) => store.getProtein(accession),
  };
});

import PredictionSetDetailPage, { PredictionTable } from "@/app/[locale]/instrument/functional-annotation/[id]/page";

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

// Every VirD5 row was stored "unrelated": the query has no taxon, so nothing was measured.
const ORTHOLOG = { ref_protein_accession: "A9CL19", distance: 0.0005, identity_nw: 0.9521640091116174, alignment_length_nw: 878, ref_taxonomy_id: 176299, taxonomic_relation: "unrelated", evidence_code: "TAS" };
const MOUSE = { ref_protein_accession: "Q8BUY8", distance: 0.0191, identity_nw: 0.17440660474716202, alignment_length_nw: 969, ref_taxonomy_id: 10090, taxonomic_relation: "unrelated", evidence_code: "IBA" };
const TRYPANOSOMA = { ref_protein_accession: "Q582N9", distance: 0.02, identity_nw: 0.18336314847942756, alignment_length_nw: 1118, ref_taxonomy_id: 185431, taxonomic_relation: "unrelated", evidence_code: "HTP" };

const VIRD5 = [
  row({ ...ORTHOLOG, go_id: "GO:0030255", aspect: "P", name: "protein secretion by the type IV secretion system" }),
  row({ ...MOUSE, go_id: "GO:0001664", aspect: "F", name: "G protein-coupled receptor binding" }),
  row({ ...MOUSE, go_id: "GO:0005634", aspect: "C", name: "nucleus" }),
  row({ ...MOUSE, go_id: "GO:0005737", aspect: "C", name: "cytoplasm" }),
  row({ ...MOUSE, go_id: "GO:0005829", aspect: "C", name: "cytosol" }),
  row({ ...MOUSE, go_id: "GO:0061484", aspect: "P", name: "hematopoietic stem cell homeostasis" }),
  row({ ...MOUSE, go_id: "GO:0001540", aspect: "F", name: "amyloid-beta binding" }),
  row({ ...TRYPANOSOMA, go_id: "GO:0005930", aspect: "C", name: "axoneme" }),
];

// KRAS's donors: the green monkey's and the chimpanzee's, identical, both at distance -0.0.
const MONKEY = { ref_protein_accession: "A0A0D9R5Y6", distance: -0, identity_nw: 1, alignment_length_nw: 189, query_taxonomy_id: 9606, ref_taxonomy_id: 60711, taxonomic_relation: "close" };
const CHIMPANZEE = { ...MONKEY, ref_protein_accession: "A0A2I3T6U4", ref_taxonomy_id: 9598 };
const KRAS = [
  row({ ...MONKEY, go_id: "GO:0005525", name: "GTP binding" }),
  row({ ...MONKEY, go_id: "GO:0005886", aspect: "C", name: "plasma membrane" }),
  row({ ...CHIMPANZEE, go_id: "GO:0003924", name: "GTPase activity" }),
];

beforeEach(() => {
  store.proteins = [
    { accession: "Q52603", go_count: 8, min_distance: 0.0005, annotation_count: 0, match_count: 0, in_db: false },
    { accession: "P01116", go_count: 3, min_distance: -0, annotation_count: 0, match_count: 0, in_db: true },
  ];
  store.rows = { Q52603: VIRD5, P01116: KRAS };
  store.getProtein.mockReset();
  store.getProtein.mockImplementation((accession: string) =>
    Promise.resolve({ accession, organism: AGROBACTERIUM, taxonomy_id: 176299 }),
  );
});

function intl(children: React.ReactNode, messages: Record<string, unknown> = en, locale = "en") {
  return (
    <NextIntlClientProvider
      locale={locale}
      messages={messages}
      onError={(e) => {
        throw e;
      }}
    >
      {children}
    </NextIntlClientProvider>
  );
}

/** Open the set's page and one protein's detail; the detail, as the reader sees it. */
async function openProtein(accession: string, messages: Record<string, unknown> = en, locale = "en") {
  const params = Promise.resolve({ id: SET });
  await act(async () => {
    render(intl(<Suspense fallback={null}><PredictionSetDetailPage params={params} /></Suspense>, messages, locale));
  });
  // The list renders as mobile cards and as desktop rows; either opens the detail.
  const [entry] = await screen.findAllByText(accession);
  await act(async () => {
    fireEvent.click(entry.closest(".cursor-pointer")!);
  });
  const [summary] = await screen.findAllByTestId("donor-similarity-summary");
  return summary.parentElement as HTMLElement;
}

/** The width of the identity bar of every row of a donor, as a number of percent. */
function barWidths(detail: HTMLElement, goId: string): number[] {
  const rows = within(detail).getAllByText(goId).map((cell) => cell.closest("div")!.parentElement!);
  return rows.flatMap((r) =>
    Array.from(r.querySelectorAll<HTMLElement>('[data-testid="donor-identity"] [style]')).map((bar) =>
      parseFloat(bar.style.width),
    ),
  );
}

describe("a transfer from the VirD5 query, which the store does not hold", () => {
  it("shows each donor's identity beside its distance, with a bar as long as the identity", async () => {
    const detail = await openProtein("Q52603");
    expect(within(detail).getAllByText("95.2%").length).toBeGreaterThan(0);
    expect(within(detail).getAllByText("17.4%").length).toBeGreaterThan(0);
    expect(within(detail).getAllByText("18.3%").length).toBeGreaterThan(0);
    const orthologBars = barWidths(detail, "GO:0030255");
    const mouseBars = barWidths(detail, "GO:0001540");
    expect(orthologBars.length).toBeGreaterThan(0);
    expect(mouseBars.length).toBeGreaterThan(0);
    for (const width of orthologBars) expect(width).toBeCloseTo(95.2, 1);
    for (const width of mouseBars) expect(width).toBeCloseTo(17.4, 1);
    // The alignment behind the figure, for a reader with no hover.
    expect(within(detail).getAllByText("836 of 878 aligned positions identical").length).toBeGreaterThan(0);
  });

  it("says nothing was measured instead of calling the true ortholog unrelated", async () => {
    const detail = await openProtein("Q52603");
    expect(within(detail).queryByText("unrelated")).toBeNull();
    // Each row leaves the unknown query taxon to the line above the terms.
    expect(within(detail).queryAllByTestId("taxonomic-relation")).toHaveLength(0);
    await act(async () => {
      fireEvent.click(within(detail).getAllByText("GO:0030255")[0]);
    });
    expect(within(detail).getByText("query taxon unknown")).toBeInTheDocument();
  });

  it("gives its probable origin as an inference from its most similar donor", async () => {
    const detail = await openProtein("Q52603");
    const origin = within(detail).getByTestId("probable-origin");
    await within(origin).findByText(new RegExp(AGROBACTERIUM.slice(0, 20)));
    expect(origin).toHaveTextContent(`Probable origin: taxon 176299, ${AGROBACTERIUM}.`);
    expect(origin).toHaveTextContent(
      "An inference, not an observation: the query is not in the store, so its own taxon is unknown, and this is the taxon of its most similar donor, A9CL19, at 95.2% identity.",
    );
    expect(within(origin).getByRole("link", { name: "taxon 176299" })).toHaveAttribute(
      "href",
      "https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=176299",
    );
    expect(within(origin).getByRole("link", { name: "A9CL19" })).toHaveAttribute("href", "/en/instrument/proteins/A9CL19");
    expect(store.getProtein).toHaveBeenCalledWith("A9CL19");
    expect(store.getProtein.mock.calls.every(([accession]) => accession === "A9CL19")).toBe(true);
  });

  it("keeps the taxon id and drops the name when the donor's record names another taxon", async () => {
    store.getProtein.mockImplementation((accession: string) =>
      Promise.resolve({ accession, organism: "Mus musculus", taxonomy_id: 10090 }),
    );
    const detail = await openProtein("Q52603");
    await act(async () => {});
    const origin = within(detail).getByTestId("probable-origin");
    expect(origin).toHaveTextContent("Probable origin: taxon 176299.");
    expect(origin).not.toHaveTextContent("Mus musculus");
  });

  it("shows every row by default, and a minimum identity hides the spurious ones and says how many", async () => {
    const detail = await openProtein("Q52603");
    const statement = within(detail).getByTestId("minimum-identity-statement");
    expect(statement).toHaveTextContent("Showing all 8 predictions.");

    await act(async () => {
      fireEvent.change(within(detail).getByLabelText("Minimum donor identity"), { target: { value: "50" } });
    });
    expect(statement).toHaveTextContent("Hiding 7 of 8 predictions: donor identity below 50%.");
    expect(within(detail).getAllByText("GO:0030255").length).toBeGreaterThan(0);
    for (const spurious of ["GO:0001664", "GO:0005634", "GO:0061484", "GO:0001540", "GO:0005930"]) {
      expect(within(detail).queryAllByText(spurious)).toHaveLength(0);
    }
    // Each aspect says what it hides: F lost both its rows, P one of two, C all four.
    expect(within(detail).getAllByTestId("hidden-in-aspect").map((p) => p.textContent)).toEqual([
      "2 predictions hidden by the minimum donor identity.",
      "1 prediction hidden by the minimum donor identity.",
      "4 predictions hidden by the minimum donor identity.",
    ]);

    const slider = within(detail).getByLabelText("Minimum donor identity");
    const showAll = within(detail).getByRole("button", { name: "Show all" });
    showAll.focus();
    await act(async () => {
      fireEvent.click(showAll);
    });
    expect(statement).toHaveTextContent("Showing all 8 predictions.");
    // The button leaves with what it hid; a keyboard reader stays on the slider it reset.
    expect(showAll).not.toBeInTheDocument();
    expect(document.activeElement).toBe(slider);
    expect(within(detail).getAllByText("GO:0001664").length).toBeGreaterThan(0);
    expect(within(detail).queryAllByTestId("hidden-in-aspect")).toHaveLength(0);
  });

  it("reads in Spanish", async () => {
    const detail = await openProtein("Q52603", es, "es");
    const statement = within(detail).getByTestId("minimum-identity-statement");
    expect(statement).toHaveTextContent("Se muestran las 8 predicciones.");
    await act(async () => {
      fireEvent.change(within(detail).getByLabelText("Identidad mínima del donante"), { target: { value: "18" } });
    });
    expect(statement).toHaveTextContent("Se ocultan 6 de 8 predicciones: identidad del donante por debajo del 18%.");
    expect(within(detail).getByTestId("probable-origin")).toHaveTextContent("Origen probable: taxón 176299");
  });
});

describe("KRAS, whose donors are identical orthologs", () => {
  it("notes that donors at distance 0 tie and their order is arbitrary", async () => {
    const detail = await openProtein("P01116");
    expect(within(detail).getByTestId("zero-distance-tie")).toHaveTextContent(
      "2 donors tie at distance 0 (A0A0D9R5Y6, A0A2I3T6U4): identical sequences tie, and their order among them is arbitrary.",
    );
  });

  it("shows each donor's measured relation, and no origin, since the store holds the query", async () => {
    const detail = await openProtein("P01116");
    expect(within(detail).getAllByText("close taxon").length).toBeGreaterThan(0);
    expect(within(detail).getAllByText("100.0%").length).toBeGreaterThan(0);
    expect(within(detail).queryByTestId("probable-origin")).toBeNull();
    expect(store.getProtein).not.toHaveBeenCalled();
  });

  it("reads in Spanish", async () => {
    const detail = await openProtein("P01116", es, "es");
    expect(within(detail).getByTestId("zero-distance-tie")).toHaveTextContent(
      "2 donantes empatan a distancia 0 (A0A0D9R5Y6, A0A2I3T6U4): las secuencias idénticas empatan, y su orden entre ellas es arbitrario.",
    );
  });
});

describe("a query with less to read", () => {
  it("outside the store and with no alignment, takes its probable origin from its nearest donor", async () => {
    store.rows = {
      Q52603: [
        row({ ref_protein_accession: "A9CL19", distance: 0.0005, go_id: "GO:0030255", aspect: "P" }),
        row({ ref_protein_accession: "Q8BUY8", distance: 0.0191, go_id: "GO:0005634", aspect: "C" }),
      ],
    };
    const detail = await openProtein("Q52603");
    const origin = await within(detail).findByTestId("probable-origin");
    expect(origin).toHaveTextContent(`Probable origin: taxon 176299, ${AGROBACTERIUM}.`);
    expect(origin).toHaveTextContent(
      "this is the taxon of its nearest donor, A9CL19, at distance 0.0005, with no alignment measured.",
    );
    expect(store.getProtein.mock.calls.every(([accession]) => accession === "A9CL19")).toBe(true);
    // Nothing to filter by: no row carries an identity.
    expect(within(detail).queryByTestId("minimum-identity-filter")).toBeNull();
  });

  it("in the store with no taxon, is only said to have none", async () => {
    store.rows = {
      P01116: [row({ ...MONKEY, query_taxonomy_id: null, taxonomic_relation: "unrelated", go_id: "GO:0005525" })],
    };
    const detail = await openProtein("P01116");
    expect(within(detail).getByTestId("query-taxon-unknown")).toHaveTextContent(
      "The store records no taxon for the query, so no taxonomic relation was measured.",
    );
    expect(within(detail).queryAllByTestId("taxonomic-relation")).toHaveLength(0);
    expect(within(detail).queryByTestId("probable-origin")).toBeNull();
    expect(store.getProtein).not.toHaveBeenCalled();
  });

  it("with one donor at distance 0, notes no tie", async () => {
    store.rows = {
      P01116: [
        row({ ...MONKEY, go_id: "GO:0005525" }),
        row({ ...CHIMPANZEE, distance: 0.0001, go_id: "GO:0003924" }),
      ],
    };
    const detail = await openProtein("P01116");
    expect(within(detail).queryByTestId("zero-distance-tie")).toBeNull();
  });
});

describe("a set with nothing to compare", () => {
  it("shows no identity when its rows carry no alignment and no taxonomy", () => {
    render(intl(<PredictionTable preds={[row({ distance: 0.2, ref_protein_accession: "P12345" })]} knownByGoId={new Map()} />));
    expect(screen.queryByText("Identity")).toBeNull();
    expect(screen.queryAllByTestId("donor-identity")).toHaveLength(0);
    expect(screen.getAllByText("0.2000").length).toBeGreaterThan(0);
  });

  it("shows no identity for a method's rows", () => {
    render(intl(<PredictionTable preds={[row({ ref_protein_accession: "count-map-v1", method_score: 0.4 })]} knownByGoId={new Map()} />));
    expect(screen.queryByText("Identity")).toBeNull();
    expect(screen.queryAllByTestId("donor-identity")).toHaveLength(0);
  });
});

describe("the statement of a minimum identity", () => {
  // The page shows one statement at a time; the translator reads the message for any count.
  const hiding = (messages: Record<string, unknown>, locale: string, hidden: number, withoutIdentity = 0) => {
    const t = createTranslator({ locale, messages, namespace: "functionalAnnotation.donor.filter" }) as unknown as (
      key: string,
      values: Record<string, number>,
    ) => string;
    return t("hiding", { hidden, total: 8, minimum: 50, withoutIdentity });
  };

  it("agrees in number with how many rows it hides", () => {
    expect(hiding(en, "en", 1)).toBe("Hiding 1 of 8 predictions: donor identity below 50%.");
    expect(hiding(es, "es", 1)).toBe("Se oculta 1 de 8 predicciones: identidad del donante por debajo del 50%.");
    expect(hiding(es, "es", 2)).toBe("Se ocultan 2 de 8 predicciones: identidad del donante por debajo del 50%.");
    expect(hiding(pt, "pt", 1)).toBe("Oculta-se 1 de 8 previsões: identidade do dador abaixo de 50%.");
    expect(hiding(pt, "pt", 2)).toBe("Ocultam-se 2 de 8 previsões: identidade do dador abaixo de 50%.");
  });

  it("counts the hidden rows that had no identity measured", () => {
    expect(hiding(en, "en", 3, 1)).toBe(
      "Hiding 3 of 8 predictions: donor identity below 50%, 1 of them with no identity measured.",
    );
    expect(hiding(es, "es", 3, 2)).toBe(
      "Se ocultan 3 de 8 predicciones: identidad del donante por debajo del 50%, 2 de ellas sin identidad medida.",
    );
  });
});

const CATALOGUES: [string, Record<string, unknown>][] = [["en", en], ["es", es], ["de", de], ["pt", pt], ["zh", zh]];

describe("every reading of a relation", () => {
  it("has a label in every catalogue", () => {
    for (const [name, catalogue] of CATALOGUES) {
      const labels = (catalogue as { functionalAnnotation: { donor: { relation: Record<string, string> } } })
        .functionalAnnotation.donor.relation;
      for (const reading of RELATION_READINGS) expect(labels[reading], `${name}: ${reading}`).toBeTruthy();
    }
  });
});

describe("every message of a donor", () => {
  // The page is rendered above in English and Spanish only. Every message is formatted
  // here in all five catalogues, with one row and with several, so a German,
  // Portuguese or Chinese message that does not parse, or asks for a value the page
  // never passes, fails here instead of on that reader's screen.
  const tag = (chunks: string) => chunks;
  const values = (rows: 1 | 2) => ({
    identity: "95.2%",
    identical: 836,
    columns: 878,
    total: rows === 1 ? 1 : 8,
    hidden: rows,
    withoutIdentity: rows - 1,
    count: rows,
    minimum: 50,
    donors: "A0A0D9R5Y6, A0A2I3T6U4",
    taxonId: "176299",
    organism: "Agrobacterium fabrum",
    donorAccession: "A9CL19",
    distance: "0.0005",
    taxon: tag,
    donor: tag,
  });
  const leaves = (node: Record<string, unknown>, prefix = ""): string[] =>
    Object.entries(node).flatMap(([key, value]) =>
      typeof value === "string"
        ? [`${prefix}${key}`]
        : leaves(value as Record<string, unknown>, `${prefix}${key}.`),
    );
  const keys = leaves((en as { functionalAnnotation: { donor: Record<string, unknown> } }).functionalAnnotation.donor);

  for (const [name, catalogue] of CATALOGUES) {
    it(`formats in ${name}`, () => {
      const t = createTranslator({
        locale: name,
        messages: catalogue,
        namespace: "functionalAnnotation.donor",
        onError: (e) => {
          throw e;
        },
      }) as unknown as { markup: (key: string, values: Record<string, unknown>) => string };
      for (const key of keys) {
        for (const rows of [1, 2] as const) {
          const text = t.markup(key, values(rows));
          expect(text, `${name}: ${key}`).toMatch(/\S/);
          expect(text, `${name}: ${key}`).not.toMatch(/[{}<>]/);
        }
      }
    });
  }
});
