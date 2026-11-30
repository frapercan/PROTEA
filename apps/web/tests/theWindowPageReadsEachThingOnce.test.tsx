// A window's page reads the window, its summary and its comparisons once, and a
// result's record when its row is opened.
//
// Measured on the full 211 -> 227 window on 2026-11-30: opening the page read
// about 10.9 MB of JSON, the whole result records (6.9 MB) next to the summary
// (3.2 MB), and the paired comparisons twice (0.4 MB each), once for the panel
// and once for the table below it. The window list named the toy window and the
// full one alike and offered a visitor buttons only an operator may press.

import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { NextIntlClientProvider } from "next-intl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import catalogue from "@/messages/en.json";
import model from "@/messages/model/en.json";
import type { PairedComparison } from "@/lib/pairedComparison";
import { LADDER_TOY_ARMS } from "./fixtures/ladderToyArms";

// The catalogue with the semantic model's labels, as i18n/request.ts merges them.
const messages = { ...catalogue, model };

const WINDOW = "25beb57a-1400-4533-8b87-6c31cb8f071e";
const OPENED = LADDER_TOY_ARMS[13]; // homology-s2-toy-recipe
let operator = false;

vi.mock("next/navigation", () => ({
  useParams: () => ({ locale: "en", id: WINDOW }),
  useSearchParams: () => new URLSearchParams(""),
  useRouter: () => ({ replace: vi.fn(), push: vi.fn() }),
  usePathname: () => `/en/instrument/evaluation/${WINDOW}`,
}));

vi.mock("next/link", () => ({
  default: ({ href, children, ...rest }: { href: string; children?: React.ReactNode }) => (
    <a href={href} {...rest}>
      {children}
    </a>
  ),
}));

vi.mock("@/lib/useRole", () => ({
  useHasRole: () => operator,
  useRole: () => (operator ? "operator" : null),
}));

const TOY_WINDOW = {
  id: WINDOW,
  old_annotation_set_id: "old",
  new_annotation_set_id: "new",
  job_id: null,
  created_at: "2026-11-28T10:15:15.323402+00:00",
  description: "The window goa 211 -> goa 227: truth rules lafa, targets swissprot_same_sequence kept to the declared sample a6e6b934, role validation.",
  window_role: "validation",
  target_query_set_id: "a6e6b934-cc81-4c22-b19d-3f2710135a62",
  superseded_by_id: null,
  stats: { delta_proteins: 2116, nk_proteins: 629, lk_proteins: 786, pk_proteins: 1111 },
};

const COMPARISON: PairedComparison = {
  job_id: "cae3e30d-2e36-4858-81c0-96b387bbf2bd",
  evaluation_result_id: OPENED.id,
  baseline_evaluation_result_id: LADDER_TOY_ARMS[3].id,
  finished_at: null,
  method_axis: ["donor_policy", "exclude_self_neighbour", "method_id", "self_exclusion"],
  operating_point: "reselected_per_resample",
  weighting: "ia_weighted",
  n_resamples: 32000,
  seed: 0,
  confidence: 0.95,
  interval_family: "simultaneous",
  simultaneous_level: 0.0058125,
  joint_coverage: 0.95009375,
  ladder_declaration: { rung: "homology_vote", role: "axis_check", label: "cross_family", variant: null, stack_version: null, choice_pick_job_id: null },
  panels: {},
};

const CELL = { f: 0.2655, tau: 0.27, edge: null, targets: 420 };
const SUMMARY = {
  evaluation_set_id: WINDOW,
  window_releases: [211, 227],
  results: LADDER_TOY_ARMS.map((r) => ({ ...r, cells: { "NK:BPO": CELL } })),
};

const RECORD = {
  id: OPENED.id,
  evaluation_set_id: WINDOW,
  prediction_set_id: OPENED.prediction_set_id,
  scoring_config_id: null,
  reranker_model_id: null,
  reranker_config: null,
  job_id: null,
  code_revision: "7c2286782268970bc07aceb6e705780be0d049dd",
  score_reading: "raw",
  created_at: "2026-11-29T13:35:25+00:00",
  frame: null,
  frame_digest: "f-c353408429d4871b759c1072",
  // What the seal stands for, as the API resolves it: this generation records
  // no harness label, window token, arms or role of its own.
  frame_material: {
    evaluation_set_id: WINDOW,
    pivot_snapshot_id: "fb8fef9b-1ed6-43eb-84f7-369149285d9e",
    information_accretion_set_id: "4c77dc1e-c010-4fd3-9386-c9fc531ce65a",
    temporal_window: null,
    max_terms: null,
    max_distance: null,
    restrict_gt_to_predicted: false,
    th_step: 0.01,
    toi_file: null,
    toi_rule: "live_in_both_ends",
  },
  temporal_window: null,
  arms_enabled: null,
  leakage_role: null,
  results: { NK: { BPO: { fmax: 0.3, coverage: 0.8, f_micro: 0.2655, coverage_w_at_tau: 0.7643, n_targets_w: 401.2 } } },
};

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
  const path = new URL(String(input)).pathname;
  if (path === `/annotations/evaluation-sets/${WINDOW}`) return json(TOY_WINDOW);
  if (path === `/annotations/evaluation-sets/${WINDOW}/summary`) return json(SUMMARY);
  if (path === `/annotations/evaluation-sets/${WINDOW}/paired-comparisons`) return json([COMPARISON]);
  if (path === `/annotations/evaluation-sets/${WINDOW}/results/${OPENED.id}`) return json(RECORD);
  if (path.startsWith("/strata/")) return new Response("", { status: 404 });
  if (path.startsWith("/receipts/")) return json({ detail: "not here" }, 404);
  if (path === "/annotations/evaluation-sets") return json([TOY_WINDOW]);
  if (path === "/annotations/sets/") {
    return json([
      { id: "old", source: "goa", source_version: "211", created_at: "2026-11-20T00:00:00Z" },
      { id: "new", source: "goa", source_version: "227", created_at: "2026-11-20T00:00:00Z" },
    ]);
  }
  return json([]);
});

function asked(path: string): number {
  return fetchMock.mock.calls.filter(([input]) => new URL(String(input)).pathname === path).length;
}

function inEnglish(node: React.ReactNode) {
  return render(
    <NextIntlClientProvider locale="en" messages={messages} onError={() => {}}>
      {node}
    </NextIntlClientProvider>,
  );
}

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_API_URL", "http://api.test");
  vi.stubGlobal("fetch", fetchMock);
  fetchMock.mockClear();
  operator = false;
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("a window's page", () => {
  it("reads the window, its summary and its comparisons once, and no result's record unasked", async () => {
    const { default: EvaluationDetailPage } = await import("@/app/[locale]/instrument/evaluation/[id]/page");
    inEnglish(<EvaluationDetailPage />);

    expect(
      await screen.findByRole("heading", { level: 1, name: "211 -> 227, selection, toy sample of 2,116 targets" }),
    ).toBeInTheDocument();
    await screen.findByText("Results (19)");
    await screen.findByTestId("ladder-declaration");
    expect(asked(`/annotations/evaluation-sets/${WINDOW}`)).toBe(1);
    expect(asked(`/annotations/evaluation-sets/${WINDOW}/summary`)).toBe(1);
    expect(asked(`/annotations/evaluation-sets/${WINDOW}/paired-comparisons`)).toBe(1);
    expect(asked(`/annotations/evaluation-sets/${WINDOW}/results`)).toBe(0);
    expect(fetchMock.mock.calls.some(([input]) => String(input).includes("/results/"))).toBe(false);
  });

  it("reads a result's record when its row is opened, once", async () => {
    const { default: EvaluationDetailPage } = await import("@/app/[locale]/instrument/evaluation/[id]/page");
    inEnglish(<EvaluationDetailPage />);

    // The arm's name is in the panel above too; its row is the one with a record to open.
    const named = await screen.findAllByText("homology-bits-identity / recipe channels");
    const row = named
      .map((element) => element.closest("tr"))
      .find((tr) => tr && within(tr).queryByRole("button", { name: "open the record" })) as HTMLElement;
    fireEvent.click(within(row).getByRole("button", { name: "open the record" }));
    expect(await screen.findByText("code 7c22867")).toBeInTheDocument();
    expect(within(row).getByText("cov 0.764, n_w 401.2")).toBeInTheDocument();
    fireEvent.click(within(row).getByRole("button", { name: "close the record" }));
    fireEvent.click(within(row).getByRole("button", { name: "open the record" }));
    await screen.findByText("code 7c22867");
    expect(asked(`/annotations/evaluation-sets/${WINDOW}/results/${OPENED.id}`)).toBe(1);
  });
});

describe("a result's record", () => {
  it("shows the window and the frame its seal stands for, and no chip for a field it does not record", async () => {
    const { default: EvaluationDetailPage } = await import("@/app/[locale]/instrument/evaluation/[id]/page");
    inEnglish(<EvaluationDetailPage />);

    const named = await screen.findAllByText("homology-bits-identity / recipe channels");
    const row = named
      .map((element) => element.closest("tr"))
      .find((tr) => tr && within(tr).queryByRole("button", { name: "open the record" })) as HTMLElement;
    fireEvent.click(within(row).getByRole("button", { name: "open the record" }));

    const strip = await screen.findByTestId("eval-provenance-badges");
    expect(within(strip).getByTestId("window-badge")).toHaveTextContent(
      "window: 211 -> 227, selection, toy sample of 2,116 targets",
    );
    expect(within(strip).getByTestId("frame-badge")).toHaveTextContent("frame: raw scores, every target");
    expect(within(strip).getByTestId("seal-badge")).toHaveTextContent("f-c353408429");
    expect(within(strip).queryByTestId("harness-badge")).toBeNull();
    expect(within(strip).queryByTestId("role-badge")).toBeNull();
    expect(strip).not.toHaveTextContent("?");
  });
});

describe("the window list", () => {
  it("names a window by its releases, its role and its population, and says what it is", async () => {
    const { default: EvaluationPage } = await import("@/app/[locale]/instrument/evaluation/page");
    inEnglish(<EvaluationPage />);

    expect(await screen.findByText("211 -> 227, selection, toy sample of 2,116 targets")).toBeInTheDocument();
    expect(screen.getByText(TOY_WINDOW.description)).toBeInTheDocument();
  });

  it("offers a visitor no delete and no run", async () => {
    const { default: EvaluationPage } = await import("@/app/[locale]/instrument/evaluation/page");
    inEnglish(<EvaluationPage />);

    fireEvent.click(await screen.findByText("211 -> 227, selection, toy sample of 2,116 targets"));
    await waitFor(() => expect(screen.getByRole("button", { name: "Run Evaluation (NK + LK + PK)" })).toBeDisabled());
    expect(screen.queryByRole("button", { name: "Delete" })).toBeNull();
  });

  it("keeps a window whose delete was refused, and says why", async () => {
    operator = true;
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const { default: EvaluationPage } = await import("@/app/[locale]/instrument/evaluation/page");
    inEnglish(<EvaluationPage />);
    const name = await screen.findByText("211 -> 227, selection, toy sample of 2,116 targets");

    const refuse = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) =>
      init?.method === "DELETE"
        ? json({ type: "/problems/forbidden", title: "Forbidden", status: 403, detail: "operators only" }, 403)
        : fetchMock(input),
    );
    vi.stubGlobal("fetch", refuse);
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("The delete was refused:");
    expect(name).toBeInTheDocument();
  });
});
