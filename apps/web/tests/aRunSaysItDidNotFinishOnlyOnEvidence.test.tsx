// A run's receipt says it did not finish only on evidence that it stopped short.
//
// On 2026-11-30 the public window's evaluation page drew "This run did not
// finish. The job ended succeeded after 0 of ? batches" over 179 of the 192
// receipts it could read, in English inside the Spanish page. Every one was a
// scored set, whose job never splits into batches and so counts none. The API
// now answers three ways: false on evidence of a partial run, true on evidence
// of a whole one, null when the record cannot tell. The red banner is drawn for
// false only, in the reader's language, and null gets one quiet line.

import { render, screen } from "@testing-library/react";
import { NextIntlClientProvider } from "next-intl";
import { describe, expect, it, vi } from "vitest";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import type { Receipt } from "@/lib/receipt";

const getPredictionSetReceipt = vi.fn();

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/api")>();
  return { ...actual, getPredictionSetReceipt: (id: string) => getPredictionSetReceipt(id) };
});

const { RunReceipt } = await import("@/components/RunReceipt");

const SCORED = "008b026a-cf1c-46c4-a197-69d490fbef9c";
const CANDIDATES = "1b7cbf18-101f-4f75-ae81-9344af2b37c5";

/** A set cut at depth 3 from a search to depth 30 and scored, as the public window holds it. */
function receipt(run: Receipt["run"]): Receipt {
  return {
    prediction_set_id: SCORED,
    has_receipt: true,
    model: { name: "Rostlab/ProstT5", display_name: "prostt5", family: "prostt5", pooling: "mean", max_length: 1022 },
    method: null,
    search: { neighbours: 30, metric: "cosine", backend: "numpy", distance_threshold: null, aspect_separated: true },
    donors: {
      bank_release: "211",
      bank_published_at: "2022-09-16",
      regime: "experimental and curated only, no electronic",
      evidence_codes: ["EXP", "IDA", "IPI", "IMP", "IGI", "IEP"],
    },
    campaign: { rung: null, window: null, scorer: null },
    run,
    job_id: "bcfbb04d-4441-4b30-aaf1-a849e151041d",
  };
}

const WHOLE: Receipt["run"] = {
  finished: true,
  status: "SUCCEEDED",
  batches_done: null,
  batches_total: null,
  child_jobs: 0,
  child_jobs_succeeded: 0,
  job_id: "bcfbb04d-4441-4b30-aaf1-a849e151041d",
  prediction_set_id: SCORED,
};

async function shown(run: Receipt["run"], messages: Record<string, unknown> = en, locale = "en") {
  getPredictionSetReceipt.mockResolvedValue(receipt(run));
  render(
    <NextIntlClientProvider
      locale={locale}
      messages={messages}
      onError={(e) => {
        throw e;
      }}
    >
      <RunReceipt predictionSetId={SCORED} />
    </NextIntlClientProvider>,
  );
  return screen.findByTestId("run-receipt");
}

describe("a run's receipt", () => {
  it("says nothing about completion when the record shows the run whole", async () => {
    const receiptPanel = await shown(WHOLE);
    expect(receiptPanel).not.toHaveTextContent("did not finish");
    expect(screen.queryByTestId("run-unfinished")).toBeNull();
    expect(screen.queryByTestId("run-completion-unknown")).toBeNull();
  });

  it("says quietly that the record cannot tell, with no warning", async () => {
    await shown({ ...WHOLE, finished: null });
    expect(screen.queryByTestId("run-unfinished")).toBeNull();
    expect(screen.getByTestId("run-completion-unknown")).toHaveTextContent(
      "The record does not say whether the run behind this set covered its whole query set.",
    );
  });

  it("warns, with the batches counted, when the search behind the candidates was cancelled", async () => {
    await shown({
      ...WHOLE,
      finished: false,
      status: "CANCELLED",
      batches_done: 13,
      batches_total: 37,
      job_id: "5d7b58d5-cd59-4ab5-969d-096483f8d049",
      prediction_set_id: CANDIDATES,
    });
    const banner = screen.getByTestId("run-unfinished");
    expect(banner).toHaveTextContent("This run did not finish. The job ended cancelled after 13 of 37 batches");
    expect(banner).toHaveTextContent("The run that stopped short wrote prediction set 1b7cbf18, which this set was derived from.");
    expect(banner).not.toHaveTextContent("?");
  });

  it("names the child jobs that did not succeed", async () => {
    await shown({ ...WHOLE, finished: false, child_jobs: 4, child_jobs_succeeded: 3 });
    expect(screen.getByTestId("run-unfinished")).toHaveTextContent("1 of the job's 4 child jobs did not succeed");
  });

  it("names the status alone when the job counted no batches", async () => {
    await shown({ ...WHOLE, finished: false, status: "FAILED" });
    const banner = screen.getByTestId("run-unfinished");
    expect(banner).toHaveTextContent("The job ended failed, so these predictions may cover only part of the query set.");
    expect(banner).not.toHaveTextContent("batches");
  });

  it("speaks the reader's language, status included", async () => {
    await shown(
      { ...WHOLE, finished: false, status: "CANCELLED", batches_done: 13, batches_total: 37 },
      es,
      "es",
    );
    const banner = screen.getByTestId("run-unfinished");
    expect(banner).toHaveTextContent("El trabajo acabó cancelado tras 13 de 37 lotes");
    expect(banner).not.toHaveTextContent("cancelled");
  });
});
