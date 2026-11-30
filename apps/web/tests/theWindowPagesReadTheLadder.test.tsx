// The window pages read the literature ladder's own records.
//
// Found by a review on 2026-11-30: the ladder's records reached the API and not
// the page. A comparison declared to a rung showed no rung; its intervals, which
// hold for the nine cells together at a wider level per cell, read as per-cell
// 95 % intervals; a native method's receipt read as a broken neighbour search;
// and a visitor to a toy window read an instruction to run an operation. Each
// test renders one surface with the real English catalogue and a throwing
// `onError`, so a key the surface asks for and the catalogue lacks fails here.

import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { NextIntlClientProvider } from "next-intl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import catalogue from "@/messages/en.json";
import model from "@/messages/model/en.json";
import type { PairedComparison } from "@/lib/pairedComparison";
import type { Receipt } from "@/lib/receipt";
import { LADDER_TOY_ARMS } from "./fixtures/ladderToyArms";

// The catalogue with the semantic model's labels, as i18n/request.ts merges them.
const messages = { ...catalogue, model };

const getPredictionSetReceipt = vi.fn();
const getAnnotateConfiguration = vi.fn();

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/api")>();
  return {
    ...actual,
    getPredictionSetReceipt: (id: string) => getPredictionSetReceipt(id),
    getAnnotateConfiguration: () => getAnnotateConfiguration(),
  };
});

vi.mock("next/link", () => ({
  default: ({ href, children, ...rest }: { href: string; children?: React.ReactNode }) => (
    <a href={href} {...rest}>
      {children}
    </a>
  ),
}));

const { default: PairedComparisons } = await import("@/components/PairedComparisons");
const { RunReceipt } = await import("@/components/RunReceipt");
const { default: StrataPanel } = await import("@/components/StrataPanel");
const { WhatTheToolRuns } = await import("@/components/WhatTheToolRuns");

function inEnglish(node: React.ReactNode) {
  return render(
    <NextIntlClientProvider
      locale="en"
      messages={messages}
      onError={(e) => {
        throw e;
      }}
    >
      {node}
    </NextIntlClientProvider>,
  );
}

const PANEL = {
  delta: -0.0098,
  ci_low: -0.0481,
  ci_high: 0.0355,
  interval_method: "percentile",
  verdict: "not_resolved",
  status: "underpowered",
  n_paired: 334,
  effect_of_interest: 0.01,
  minimum_detectable_effect: 0.0602,
  monte_carlo_error: { low: 0.00048, high: 0.00051 },
};

/** The early cross-family test of the toy, as the API reads it from its job. */
const CROSS_FAMILY: PairedComparison = {
  job_id: "cae3e30d-2e36-4858-81c0-96b387bbf2bd",
  evaluation_result_id: "8c9c55ac-2ff9-4f0b-b0b7-e01bd00ab6a5",
  baseline_evaluation_result_id: "03800bd7-2396-4ad8-a257-01912ef84af3",
  finished_at: "2026-11-29T15:39:55.304282+00:00",
  method_axis: ["donor_policy", "exclude_self_neighbour", "method_id", "self_exclusion"],
  operating_point: "reselected_per_resample",
  weighting: "ia_weighted",
  n_resamples: 32000,
  seed: 0,
  confidence: 0.95,
  interval_family: "simultaneous",
  simultaneous_level: 0.005812499999999887,
  joint_coverage: 0.95009375,
  monte_carlo_error: 0.0008002315646783997,
  declared_threshold_id: null,
  baseline_declared_threshold_id: null,
  ladder_declaration: {
    rung: "homology_vote",
    role: "axis_check",
    label: "cross_family",
    variant: null,
    stack_version: null,
    choice_pick_job_id: null,
  },
  model_weights: {},
  panels: Object.fromEntries(
    ["NK", "LK", "PK"].flatMap((c) => ["BPO", "MFO", "CCO"].map((a) => [`${c}:${a}`, PANEL])),
  ),
};

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_API_URL", "http://api.test");
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
  getPredictionSetReceipt.mockReset();
  getAnnotateConfiguration.mockReset();
  window.location.hash = "";
});

describe("a paired comparison of the ladder", () => {
  it("names its rung, its role, its axis and its family, and how its intervals hold", () => {
    const fetchSpy = vi.fn();
    vi.stubGlobal("fetch", fetchSpy);
    inEnglish(<PairedComparisons results={LADDER_TOY_ARMS} comparisons={[CROSS_FAMILY]} locale="en" />);

    const chip = screen.getByTestId("ladder-declaration");
    expect(chip).toHaveTextContent("Rung 2b, homology vote");
    expect(chip).toHaveTextContent("axis check: cross family");
    expect(chip).toHaveTextContent("axis: donor_policy, exclude_self_neighbour, method_id, self_exclusion");
    expect(chip).toHaveTextContent("explainable-units family");
    expect(chip).toHaveAttribute("title", "A comparison in this role decides nothing: it is read and reported.");
    expect(
      screen.getByText("Intervals: joint 95 % over the 9 cells (per-cell level 99.42 %), percentile."),
    ).toBeInTheDocument();
    // The arm and the baseline by the names the panel gives them.
    expect(screen.getByText("homology-bits-identity / recipe channels / raw / 8c9c55ac")).toBeInTheDocument();
    expect(screen.getByRole("combobox")).toHaveDisplayValue("own-annotations-recipe-channels / raw / 03800bd7");
    // Handed down by the page, never fetched a second time here.
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("links each arm's declared threshold to the weights that declared it", () => {
    const arm = "0d3f6c1e-2b7a-4f0e-9a51-3c2d1e0f9b8a";
    const baseline = "7a1c2e3f-0000-4000-8000-000000000000";
    const declared: PairedComparison = {
      ...CROSS_FAMILY,
      operating_point: "fixed",
      declared_threshold_id: arm,
      baseline_declared_threshold_id: baseline,
      model_weights: { [arm]: { kind: "operating_threshold", sha256: "06fed75ca76d17be".padEnd(64, "0") }, [baseline]: null },
    };
    inEnglish(<PairedComparisons results={LADDER_TOY_ARMS} comparisons={[declared]} locale="en" />);

    expect(screen.getByRole("link", { name: "operating_threshold 06fed75c" })).toHaveAttribute(
      "href",
      `/en/instrument/weights#${arm}`,
    );
    expect(screen.getByRole("link", { name: baseline.slice(0, 8) })).toHaveAttribute(
      "href",
      `/en/instrument/weights#${baseline}`,
    );
  });

  it("says when the comparisons could not be read", () => {
    inEnglish(<PairedComparisons results={LADDER_TOY_ARMS} comparisons="failed" locale="en" />);
    expect(screen.getByText("The paired comparisons of this window could not be read.")).toBeInTheDocument();
  });
});

const METHOD_RECEIPT: Receipt = {
  prediction_set_id: "32942122-fdb3-426a-91c6-79657a90436e",
  has_receipt: true,
  model: { name: null, display_name: null, family: null, pooling: null, max_length: null },
  method: {
    id: "7dced193-4f86-561f-a614-9d331f625c0f",
    family: "explainable-units",
    code: "homology-bits-identity",
    instance_release: 211,
    runtime: "native",
    explains: false,
  },
  search: {
    neighbours: 1657,
    metric: null,
    backend: null,
    distance_threshold: null,
    aspect_separated: null,
    exclude_self_neighbour: true,
    self_exclusion: "accession",
    search_space: null,
  },
  donors: {
    bank_release: "211",
    bank_published_at: "2022-09-16",
    regime: "the annotations of the channels truth at the cut",
    evidence_codes: null,
    donor_set_id: "111f2936-26bb-4914-aa99-98e2190a1ee7",
    evidence_channels: ["truth"],
  },
  campaign: null,
  run: { finished: null, status: null, batches_done: null, batches_total: null },
  job_id: null,
};

describe("the receipt of a set", () => {
  it("names the method that produced it, and no neighbour search it never ran", async () => {
    getPredictionSetReceipt.mockResolvedValue(METHOD_RECEIPT);
    inEnglish(<RunReceipt predictionSetId={METHOD_RECEIPT.prediction_set_id} />);

    const receipt = await screen.findByTestId("run-receipt");
    expect(receipt).toHaveTextContent("homology-bits-identity");
    expect(receipt).toHaveTextContent("explainable-units");
    expect(receipt).toHaveTextContent("instance 211");
    expect(receipt).toHaveTextContent("native");
    expect(receipt).toHaveTextContent("self by accession");
    expect(receipt).toHaveTextContent("GOA 211 (2022-09-16)");
    expect(receipt).toHaveTextContent("donor set 111f2936");
    expect(receipt).not.toHaveTextContent("K = 1657");
    expect(within(receipt).queryByText("model")).toBeNull();
    expect(within(receipt).queryByText("not recorded")).toBeNull();
  });

  it("reads a neighbour search's model and depth, and calls the arm sweep's rung a campaign step", async () => {
    getPredictionSetReceipt.mockResolvedValue({
      ...METHOD_RECEIPT,
      model: { name: "facebook/esm2_t33_650M_UR50D", display_name: "ESM-2 650M", family: "esm", pooling: "mean", max_length: 1022 },
      method: null,
      search: { ...METHOD_RECEIPT.search, neighbours: 30, metric: "cosine", backend: "numpy" },
      campaign: { rung: "3", window: "211-227", scorer: null },
    } satisfies Receipt);
    inEnglish(<RunReceipt predictionSetId="set" />);

    const receipt = await screen.findByTestId("run-receipt");
    expect(receipt).toHaveTextContent("ESM-2 650M");
    expect(receipt).toHaveTextContent("K = 30");
    expect(receipt).toHaveTextContent("campaign step 3, window 211-227");
    expect(receipt).not.toHaveTextContent("rung 3");
  });
});

describe("a result with no strata", () => {
  it("says it is not stratified yet, without an instruction for an operator", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("", { status: 404 })));
    inEnglish(<StrataPanel evaluationResultId="8c9c55ac-2ff9-4f0b-b0b7-e01bd00ab6a5" locale="en" />);

    expect(await screen.findByText("Not stratified yet.")).toBeInTheDocument();
    expect(screen.queryByText(/stratify_evaluation/)).toBeNull();
  });
});

describe("the annotate page", () => {
  it("says what the tool runs and why no score is shown", async () => {
    getAnnotateConfiguration.mockResolvedValue({
      embedding_config: { id: "c", model_name: "facebook/esm2_t33_650M_UR50D", display_name: null },
      default_model_name: "facebook/esm2_t33_650M_UR50D",
      depth: 5,
      self_excluded: false,
      distance_threshold: null,
      donors: {
        annotation_set_id: "a",
        source: "goa",
        release: "229",
        published_at: "2025-07-22",
        ontology_snapshot_id: "o",
      },
    });
    inEnglish(<WhatTheToolRuns />);

    const runs = await screen.findByTestId("annotate-tool-runs");
    expect(runs).toHaveTextContent("Embeddings computed with ESM-2 650M.");
    expect(runs).toHaveTextContent(
      "Neighbours: the 5 nearest annotated proteins of each sequence in that space, with no distance cut; a sequence the store already holds is its own nearest neighbour.",
    );
    expect(runs).toHaveTextContent(
      "Donors: every annotation of GOA release 229, published 2025-07-22, the newest the store holds.",
    );
    expect(runs).toHaveTextContent("none of its runs has been read under the literature ladder's protocol");
  });

  it("leaves the block out when the configuration cannot be read", async () => {
    getAnnotateConfiguration.mockResolvedValue([]);
    inEnglish(<WhatTheToolRuns />);
    await waitFor(() => expect(getAnnotateConfiguration).toHaveBeenCalled());
    expect(screen.queryByTestId("annotate-tool-runs")).toBeNull();
  });
});

describe("a weights row named by the address", () => {
  it("opens on arrival", async () => {
    const { ModelWeightsPanel } = await import("@/components/ModelWeightsPanel");
    const id = "0d3f6c1e-2b7a-4f0e-9a51-3c2d1e0f9b8a";
    window.location.hash = `#${id}`;
    const row = {
      id,
      kind: "operating_threshold",
      name: "threshold-211",
      description: null,
      format: "json",
      uri: "u",
      sha256: "0".repeat(64),
      size_bytes: 10,
      meta: {},
      trained_on_annotation_set_id: null,
      created_at: "2026-11-29T10:00:00+00:00",
      created_by: null,
      configurations: 0,
    };
    const detail = { ...row, used_by: { configurations: [], jobs: [] } };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: RequestInfo | URL) =>
        new Response(JSON.stringify(String(url).endsWith(`/model-weights/${id}`) ? detail : [row]), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      ),
    );
    inEnglish(<ModelWeightsPanel />);

    const button = await screen.findByRole("button", { name: /threshold-211/ });
    await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "true"));
    fireEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "false");
  });
});
