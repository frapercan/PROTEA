import { describe, expect, it } from "vitest";
import { NO_FIGURES, figuresFrom, mergeFigures, missingSources } from "./frontFigures";

const STATS = { total: 2_758_480, with_go_annotations: 2_500_000 };
const SETS = [
  { source: "goa", source_published_at: "2025-03-01" },
  { source: "goa", source_published_at: "2016-01-01" },
  { source: "quickgo", source_published_at: "2020-01-01" },
];
const CONFIGS = [{ embedding_count: 100 }, { embedding_count: 0 }, { embedding_count: 50 }, {}];

describe("the front page's live figures", () => {
  it("reads every figure from the three answers", () => {
    expect(figuresFrom({ stats: STATS, sets: SETS, configs: CONFIGS })).toEqual({
      proteins: 2_758_480,
      withGo: 2_500_000,
      releases: { count: 2, first: "2016", last: "2025" },
      models: 2,
      vectors: 150,
    });
  });

  it("leaves a figure null when its answer is missing or is not what the API answers", () => {
    // The hermetic mock answers [] for every path; that is no figure, not zero proteins.
    expect(figuresFrom({ stats: [], sets: undefined, configs: undefined })).toEqual(NO_FIGURES);
  });

  it("counts an empty listing as zero, which is an answer", () => {
    expect(figuresFrom({ sets: [], configs: [] })).toMatchObject({
      releases: { count: 0, first: null, last: null },
      models: 0,
      vectors: 0,
    });
  });

  it("fills in what a later read brings, and keeps what an earlier one had", () => {
    const first = figuresFrom({ sets: SETS, configs: CONFIGS });
    expect(missingSources(first)).toEqual(["stats"]);
    const later = mergeFigures(first, figuresFrom({ stats: STATS }));
    expect(missingSources(later)).toEqual([]);
    expect(later.models).toBe(2);
    expect(later.proteins).toBe(2_758_480);
  });
});
