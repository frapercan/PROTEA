// A compact set's download is its three columns, and the page says why.
//
// predictions.tsv writes neighbour-transfer rows (go_prediction). A set stored in
// the compact form keeps its rows in prediction_score and holds none of those, and
// its download was a file with the header line alone. The API now refuses that
// file (409), and the set's detail names the form its rows are stored in
// (stored_form): a compact set's download is the three-column export, and a wide
// set's stays the file it was.

import { Suspense } from "react";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("next-intl", () => ({
  useLocale: () => "en",
  useTranslations: () => {
    const t = (key: string) => key;
    (t as unknown as { rich: unknown }).rich = (key: string) => key;
    return t;
  },
}));

vi.mock("next/link", () => ({
  default: ({ href, children }: { href: string; children?: React.ReactNode }) => (
    <a href={href}>{children}</a>
  ),
}));

vi.mock("next/navigation", () => ({ notFound: () => null }));

vi.mock("@/components/Toast", () => ({ useToast: () => () => undefined }));

const SET = "5d0c3f1e-7a43-4c55-9d41-2f6f0d3b8a10";

const answer = vi.hoisted(() => ({ storedForm: "compact" as string | null }));

// The set's record answers; its proteins and terms are still being read.
vi.mock("@/lib/api", async (importOriginal) => {
  const real = await importOriginal<Record<string, unknown>>();
  const never = () => new Promise(() => undefined);
  return {
    ...real,
    getPredictionSet: () =>
      Promise.resolve({
        id: SET,
        embedding_config_id: null,
        annotation_set_id: "453f8cf5-90ef-4b11-8ceb-2d713d4c4997",
        ontology_snapshot_id: "fb8fef9b-1ed6-43eb-84f7-369149285d9e",
        limit_per_entry: null,
        created_at: "2026-12-13T00:00:00+00:00",
        prediction_count: 120,
        counts_provisional: false,
        scored_from: null,
        scored_sets: [],
        stored_form: answer.storedForm,
      }),
    getPredictionSetProteins: never,
    getGoTermDistribution: never,
  };
});

import PredictionSetDetailPage from "@/app/[locale]/instrument/functional-annotation/[id]/page";

async function openTheDownload(storedForm: string | null) {
  answer.storedForm = storedForm;
  const params = Promise.resolve({ id: SET });
  await act(async () => {
    render(
      <Suspense fallback={null}>
        <PredictionSetDetailPage params={params} />
      </Suspense>,
    );
  });
  fireEvent.click(screen.getByRole("button", { name: /Download TSV/ }));
  return screen.getByRole("link", { name: /^Download$/ });
}

describe("a prediction set's download", () => {
  it("is the three-column export for a compact set, says why, and stays the wide file otherwise", async () => {
    const link = await openTheDownload("compact");
    expect(link.getAttribute("href")).toBe(
      `/embeddings/prediction-sets/${SET}/predictions-three-columns.tsv`,
    );
    expect(screen.getByTestId("compact-set-download-note").textContent).toMatch(
      /compact form.*no neighbour-transfer rows/,
    );
    // The three-column export takes no distance cut.
    expect(screen.queryByText("Max distance")).toBeNull();
    cleanup();

    const wide = await openTheDownload("wide");
    expect(wide.getAttribute("href")).toBe(`/embeddings/prediction-sets/${SET}/predictions.tsv`);
    expect(screen.queryByTestId("compact-set-download-note")).toBeNull();
    expect(screen.getByText("Max distance")).toBeTruthy();
  });
});
