// The provenance strip's resolvers, read through the real catalogues.
//
// A result records the fields of its generation and no others. A chip for a
// field it does not record read as an error on every current result: "frame ?",
// "window ?" and "arms ?" on 341 of the public window's 341 results
// (2026-11-30), in English on pages served in five locales. Each resolver
// returns null for a field its result does not record, the strip draws what is
// known instead, and every word comes from the catalogue.

import { createTranslator } from "next-intl";
import { describe, expect, it } from "vitest";
import de from "@/messages/de.json";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import pt from "@/messages/pt.json";
import zh from "@/messages/zh.json";
import {
  armsList,
  frameBadge,
  hasAnyProvenance,
  leakageBadge,
  measuredWindowBadge,
  resolvedFrameBadge,
  sealBadge,
  windowLabel,
  type FrameMaterial,
  type Translate,
} from "@/lib/evalProvenance";

/** The strip's translator over one catalogue; a key the catalogue lacks throws. */
function translator(locale: string, messages: Record<string, unknown>): Translate {
  const t = createTranslator({
    locale,
    messages,
    namespace: "resultProvenance",
    onError: (error) => {
      throw error;
    },
  });
  return t as unknown as Translate;
}

const t = translator("en", en);

/** A current result's frame, as the API resolves its seal on the 211 -> 227 window. */
const MATERIAL: FrameMaterial = {
  evaluation_set_id: "ebf6f6ab-baec-437a-b1b9-310e1ebc1d43",
  pivot_snapshot_id: "fb8fef9b-1ed6-43eb-84f7-369149285d9e",
  information_accretion_set_id: "4c77dc1e-c010-4fd3-9386-c9fc531ce65a",
  temporal_window: null,
  max_terms: null,
  max_distance: null,
  restrict_gt_to_predicted: false,
  th_step: 0.01,
  toi_file: null,
  toi_rule: "live_in_both_ends",
};

describe("a field the result does not record", () => {
  it("draws no chip, rather than a question mark", () => {
    for (const absent of [null, undefined, "", "   "]) {
      expect(frameBadge(absent, t)).toBeNull();
      expect(windowLabel(absent, t)).toBeNull();
      expect(leakageBadge(absent, t)).toBeNull();
    }
    expect(armsList(null, t)).toBeNull();
    expect(armsList(undefined, t)).toBeNull();
    expect(resolvedFrameBadge(null, t)).toBeNull();
    expect(measuredWindowBadge(null, t)).toBeNull();
  });
});

describe("frameBadge, the harness label an earlier result recorded", () => {
  it("names the parity frame by what it is", () => {
    const badge = frameBadge("parity", t);
    expect(badge?.label).toBe("parity frame");
    expect(badge?.className).toContain("violet");
    expect(`${badge?.label} ${badge?.title}`).not.toMatch(/lafa|cafa/i);
    expect(frameBadge("internal", t)?.label).toBe("internal frame");
  });

  it("reads a label stored under its earlier spelling as the frame it names now", () => {
    expect(frameBadge("lafa", t)).toEqual(frameBadge("parity", t));
  });

  it("shows a label it does not know as recorded", () => {
    expect(frameBadge("weird", t)?.label).toBe("frame weird");
    // A recorded value is data: a name the prototype holds is not a known label.
    expect(frameBadge("constructor", t)?.label).toBe("frame constructor");
    expect(leakageBadge("toString", t)?.label).toBe("role toString");
    expect(resolvedFrameBadge({ ...MATERIAL, score_reading: "valueOf" }, t)?.label).toBe(
      "frame: valueOf, every target",
    );
  });
});

describe("resolvedFrameBadge, what a current result's seal stands for", () => {
  it("names the reading and the population, the settings that tell one window's frames apart", () => {
    expect(resolvedFrameBadge(MATERIAL, t)?.label).toBe("frame: raw scores, every target");
    expect(resolvedFrameBadge({ ...MATERIAL, score_reading: "percentile_rank" }, t)?.label).toBe(
      "frame: percentile ranks, every target",
    );
    expect(resolvedFrameBadge({ ...MATERIAL, restrict_gt_to_predicted: true }, t)?.label).toBe(
      "frame: raw scores, only the targets with a prediction",
    );
  });

  it("names every field the seal was taken over in its title", () => {
    const title = resolvedFrameBadge(MATERIAL, t)?.title;
    expect(title).toContain("terms live at both ends of the window");
    expect(title).toContain("weighted by information accretion set 4c77dc1e");
    expect(title).toContain("threshold grid step 0.01");
    expect(title).toContain("no cap on terms or donor distance");
    expect(title).toContain("ontology pivot fb8fef9b");
  });

  it("says each cap and each terms rule the frame records", () => {
    const capped = resolvedFrameBadge({ ...MATERIAL, max_terms: 500, max_distance: 0.3 }, t)?.title;
    expect(capped).toContain("at most 500 terms per protein, donors at most 0.3 away");
    expect(resolvedFrameBadge({ ...MATERIAL, toi_rule: "pivot_terms" }, t)?.title).toContain(
      "the ontology pivot's terms",
    );
    expect(resolvedFrameBadge({ ...MATERIAL, toi_file: "/terms.tsv" }, t)?.title).toContain(
      "terms from a supplied file",
    );
    expect(resolvedFrameBadge({ ...MATERIAL, toi_rule: "a_new_rule" }, t)?.title).toContain(
      "terms by the rule a_new_rule",
    );
    expect(resolvedFrameBadge({ ...MATERIAL, information_accretion_set_id: null }, t)?.title).toContain(
      "unweighted",
    );
  });
});

describe("windowLabel, an earlier result's window token", () => {
  it("classifies SELECT windows", () => {
    const w = windowLabel("SELECT_220_227", t);
    expect(w?.kind).toBe("select");
    expect(w?.label).toBe("SELECT_220_227");
    expect(w?.className).toContain("amber");
  });

  it("classifies FINAL / TEST windows as the report-once kind", () => {
    expect(windowLabel("FINAL_227_230", t)?.kind).toBe("final");
    expect(windowLabel("TEST_227_230", t)?.kind).toBe("final");
  });

  it("treats any other token as other and keeps the raw label", () => {
    const w = windowLabel("adhoc-band", t);
    expect(w?.kind).toBe("other");
    expect(w?.label).toBe("adhoc-band");
  });
});

describe("measuredWindowBadge, the window a current result was measured on", () => {
  it("names it as the page names it, and keeps its id", () => {
    const id = "25beb57a-1400-4533-8b87-6c31cb8f071e";
    const badge = measuredWindowBadge({ id, name: "211 -> 227, selection, toy sample of 2,116 targets" }, t);
    expect(badge?.label).toBe("window: 211 -> 227, selection, toy sample of 2,116 targets");
    expect(badge?.title).toContain(id);
    expect(measuredWindowBadge({ id, name: null }, t)?.label).toBe("window: 25beb57a");
  });
});

describe("armsList", () => {
  it("returns every canonical arm in order with its enabled flag", () => {
    const arms = armsList({ knn: true, reranker: true, mlp_tower: false, interpro: false }, t);
    expect(arms?.map((a) => a.key)).toEqual(["knn", "reranker", "mlp_tower", "interpro"]);
    expect(arms?.map((a) => a.label)).toEqual(["nearest neighbours", "re-ranker", "perceptron tower", "InterPro"]);
    expect(arms?.find((a) => a.key === "knn")?.enabled).toBe(true);
    expect(arms?.find((a) => a.key === "interpro")?.title).toBe("InterPro: disabled for this evaluation");
  });

  it("defaults missing arm keys to disabled", () => {
    const arms = armsList({ knn: true }, t);
    expect(arms?.find((a) => a.key === "reranker")?.enabled).toBe(false);
  });
});

describe("leakageBadge", () => {
  it("maps known roles", () => {
    expect(leakageBadge("select", t)?.label).toBe("select");
    expect(leakageBadge("test", t)?.className).toContain("emerald");
    expect(leakageBadge("probe", t)?.className).toContain("sky");
  });

  it("shows a role it does not know as recorded", () => {
    expect(leakageBadge("nonsense", t)?.label).toBe("role nonsense");
  });
});

describe("hasAnyProvenance", () => {
  it("is false for empty / all-null payloads", () => {
    expect(hasAnyProvenance(null)).toBe(false);
    expect(hasAnyProvenance({})).toBe(false);
    expect(
      hasAnyProvenance({ frame: null, temporal_window: null, arms_enabled: null, leakage_role: null }),
    ).toBe(false);
  });

  it("is true when any single field is populated", () => {
    expect(hasAnyProvenance({ frame: "parity" })).toBe(true);
    expect(hasAnyProvenance({ frame: "lafa" })).toBe(true);
    expect(hasAnyProvenance({ frame_digest: "f-c353408429d4871b759c1072" })).toBe(true);
    expect(hasAnyProvenance({ temporal_window: "FINAL_227_230" })).toBe(true);
    expect(hasAnyProvenance({ leakage_role: "test" })).toBe(true);
    expect(hasAnyProvenance({ arms_enabled: { knn: true } })).toBe(true);
  });
});

describe("every locale", () => {
  const catalogues: ReadonlyArray<[string, Record<string, unknown>]> = [
    ["en", en],
    ["es", es],
    ["de", de],
    ["pt", pt],
    ["zh", zh],
  ];

  for (const [locale, messages] of catalogues) {
    it(`${locale} words every chip of both generations`, () => {
      const tl = translator(locale, messages);
      const badges = [
        frameBadge("lafa", tl),
        frameBadge("internal", tl),
        frameBadge("weird", tl),
        resolvedFrameBadge({ ...MATERIAL, max_terms: 500, max_distance: 0.3, score_reading: "percentile_rank" }, tl),
        resolvedFrameBadge({ ...MATERIAL, restrict_gt_to_predicted: true, toi_rule: "pivot_terms" }, tl),
        sealBadge("f-c353408429d4871b759c1072", tl),
        sealBadge(null, tl),
        windowLabel("SELECT_220_227", tl),
        windowLabel("FINAL_227_230", tl),
        windowLabel("adhoc-band", tl),
        measuredWindowBadge({ id: "25beb57a-1400-4533-8b87-6c31cb8f071e", name: "211 -> 227" }, tl),
        leakageBadge("select", tl),
        leakageBadge("test", tl),
        leakageBadge("probe", tl),
        leakageBadge("nonsense", tl),
        ...(armsList({ knn: true }, tl) ?? []),
      ];
      for (const badge of badges) {
        expect(badge?.label).toBeTruthy();
        expect(badge?.title).toBeTruthy();
        expect(`${badge?.label} ${badge?.title}`).not.toMatch(/\?|resultProvenance\./);
      }
    });
  }
});
