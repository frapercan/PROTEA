// A scored set's receipt says the depth it read, beside the depth its search returned.
//
// The author's own example on the public window, 2026-11-30: Ankh base,
// vote_fraction, k = 20 read "vecinos: K = 30". A scored set keeps its
// candidates' depth, the 30 the search returned, and records the depth it read
// in its scoring; the receipt showed only the first. A set that was not scored
// read what its search returned and keeps saying so.

import { render, screen } from "@testing-library/react";
import { NextIntlClientProvider, createTranslator } from "next-intl";
import { describe, expect, it, vi } from "vitest";
import de from "@/messages/de.json";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import pt from "@/messages/pt.json";
import zh from "@/messages/zh.json";
import type { Receipt } from "@/lib/receipt";

const getPredictionSetReceipt = vi.fn();

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/api")>();
  return { ...actual, getPredictionSetReceipt: (id: string) => getPredictionSetReceipt(id) };
});

const { RunReceipt } = await import("@/components/RunReceipt");

const SET = "0641c2df-0000-4000-8000-000000000000";

/** Ankh base read by vote_fraction, searched to depth 30, as the public window holds it. */
function receipt(search: Partial<Receipt["search"]>): Receipt {
  return {
    prediction_set_id: SET,
    has_receipt: true,
    model: { name: "ElnaggarLab/ankh-base", display_name: "ankh-base", family: "ankh", pooling: "mean", max_length: 1022 },
    method: null,
    search: {
      neighbours: 30,
      metric: "cosine",
      backend: "numpy",
      distance_threshold: null,
      aspect_separated: true,
      ...search,
    },
    donors: {
      bank_release: "211",
      bank_published_at: "2022-09-16",
      regime: "experimental and curated only, no electronic",
      evidence_codes: ["EXP", "IDA", "IPI", "IMP", "IGI", "IEP"],
    },
    campaign: { rung: null, window: null, scorer: "vote_fraction" },
    run: { finished: true, status: "SUCCEEDED", batches_done: null, batches_total: null },
    job_id: "226a427f-0000-4000-8000-000000000000",
  };
}

async function shown(search: Partial<Receipt["search"]>, messages: Record<string, unknown> = en, locale = "en") {
  getPredictionSetReceipt.mockResolvedValue(receipt(search));
  render(
    <NextIntlClientProvider
      locale={locale}
      messages={messages}
      onError={(e) => {
        throw e;
      }}
    >
      <RunReceipt predictionSetId={SET} />
    </NextIntlClientProvider>,
  );
  return screen.findByTestId("run-receipt");
}

const NO_CUT = { max_k_position: null, max_sequence_rank: null, max_distance: null };

describe("the depth a set read", () => {
  it("is the scoring's cut for a scored set, with the depth the search returned beside it", async () => {
    const panel = await shown({ scoring_depth: { ...NO_CUT, max_k_position: 20 } });
    expect(panel).toHaveTextContent("K = 20 of the 30 the search returned");
    expect(panel).not.toHaveTextContent("K = 30");
  });

  it("is said in distinct sequences when the scoring cut in sequences", async () => {
    const panel = await shown({ scoring_depth: { ...NO_CUT, max_sequence_rank: 3 } });
    expect(panel).toHaveTextContent("the first 3 distinct sequences of the 30 neighbours the search returned");
  });

  it("is what the search returned for a set that was not scored", async () => {
    expect(await shown({ scoring_depth: null })).toHaveTextContent("K = 30");
  });

  it("is what the search returned for a set scored over every candidate", async () => {
    expect(await shown({ scoring_depth: NO_CUT })).toHaveTextContent("K = 30");
  });

  it("names a distance cut beside the search's own threshold", async () => {
    const panel = await shown({ scoring_depth: { ...NO_CUT, max_distance: 0.3 } });
    expect(panel).toHaveTextContent("0.3 (the search's: none)");
  });

  it("speaks the reader's language", async () => {
    const panel = await shown({ scoring_depth: { ...NO_CUT, max_k_position: 20 } }, es, "es");
    expect(panel).toHaveTextContent("K = 20 de los 30 que devolvió la búsqueda");
  });
});

describe("every locale", () => {
  for (const [locale, messages] of [["en", en], ["es", es], ["de", de], ["pt", pt], ["zh", zh]] as const) {
    it(`${locale} words the depth and the distance a set read`, () => {
      const t = createTranslator({
        locale,
        messages: messages as Record<string, unknown>,
        namespace: "receipt",
        onError: (error) => {
          throw error;
        },
      }) as unknown as (key: string, values?: Record<string, string | number>) => string;
      for (const words of [
        t("depthOfSearch", { depth: 20, searched: 30 }),
        t("sequenceDepthOfSearch", { depth: 3, searched: 30 }),
        t("sequenceDepth", { depth: 3 }),
        t("distanceCut", { distance: 0.3, searched: t("none") }),
      ]) {
        expect(words).not.toMatch(/[{}]|receipt\./);
      }
      expect(t("depthOfSearch", { depth: 20, searched: 30 })).toMatch(/20.*30|30.*20/);
    });
  }
});
