// The front page's story is driven by data: the rung manifest
// (lib/ladderStatus.json) and the navigation list (lib/navigation.ts). Their
// keys reach next-intl dynamically (`tModel(concept)`, `t(`families.${family}`)`),
// which the scan in everyKeyTheWebAsksForExists.test.ts cannot follow, so this file
// checks them. A rung's label is the semantic model's, in the `model` namespace that
// scripts/build_model_labels.py generates per locale (messages/model/<locale>.json).

import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import de from "@/messages/de.json";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import pt from "@/messages/pt.json";
import zh from "@/messages/zh.json";
import modelDe from "@/messages/model/de.json";
import modelEn from "@/messages/model/en.json";
import modelEs from "@/messages/model/es.json";
import modelPt from "@/messages/model/pt.json";
import modelZh from "@/messages/model/zh.json";
import { LADDER_STATUS, ladderCounts } from "@/lib/ladderStatus";
import { SURFACES, publicSurfaces, visibleSurfaces } from "@/lib/navigation";

const CATALOGUES: ReadonlyArray<[string, unknown]> = [
  ["en", { ...en, model: modelEn }],
  ["es", { ...es, model: modelEs }],
  ["de", { ...de, model: modelDe }],
  ["pt", { ...pt, model: modelPt }],
  ["zh", { ...zh, model: modelZh }],
];

function resolves(catalogue: unknown, key: string): boolean {
  let node: unknown = catalogue;
  for (const part of key.split(".")) {
    if (node === null || typeof node !== "object" || !(part in node)) return false;
    node = (node as Record<string, unknown>)[part];
  }
  return typeof node === "string" && node.trim().length > 0;
}

describe("the rung manifest", () => {
  const { rungs } = LADDER_STATUS;

  it("names each rung once, in ladder order", () => {
    expect(new Set(rungs.map((r) => r.concept)).size).toBe(rungs.length);
    expect(new Set(rungs.map((r) => r.position)).size).toBe(rungs.length);
  });

  it("names the rungs the platform declares, in the platform's order", () => {
    // The platform pins its rung vocabulary to its one copy of the semantic
    // model (protea/core/semantic_model/concepts.json at the repository root,
    // pinned to a release tag): the rungs are the cards that carry a ladder
    // order, in that order, and the manifest must name the same rungs at the
    // same positions. Skipped when the web app is checked out on its own.
    const copy = path.resolve(__dirname, "../../../protea/core/semantic_model/concepts.json");
    if (!fs.existsSync(copy)) return;
    const model = JSON.parse(fs.readFileSync(copy, "utf8")) as {
      concepts: Array<{
        id: string;
        ladder_order?: number;
        ladder_position?: string;
        method_family?: string;
      }>;
    };
    const modelRungs = model.concepts
      .filter((card) => card.ladder_order !== undefined)
      .sort((a, b) => (a.ladder_order ?? 0) - (b.ladder_order ?? 0));
    expect(rungs.map((r) => [r.concept, r.position, r.family])).toEqual(
      modelRungs.map((card) => [card.id, card.ladder_position, card.method_family ?? null]),
    );
  });

  it("states only what a rung can be: read or running on the toy only once built, on the corpus only once read on the toy", () => {
    for (const rung of rungs) {
      for (const n of rung.builtBy) expect(Number.isInteger(n) && n > 0, `${rung.concept} #${n}`).toBe(true);
      if (rung.toy.state !== "not_started") {
        expect(rung.builtBy.length, `${rung.concept} is read before it is built`).toBeGreaterThan(0);
        expect(rung.toy.stage, `${rung.concept} names no stage`).toBeTruthy();
      }
      if (rung.corpus.state !== "not_started") expect(rung.toy.state, rung.concept).toBe("read");
    }
  });

  it("agrees with the reading it reports", () => {
    // The reading block reports one stage of the toy: the rungs that stage read are its
    // first to its last, in ladder order. A rung a later stage read names that stage.
    const counts = ladderCounts(rungs);
    expect(counts.total).toBe(rungs.length);
    const { toyReading } = LADDER_STATUS;
    const positions = rungs.map((r) => r.position);
    const first = positions.indexOf(toyReading.firstRung);
    const last = positions.indexOf(toyReading.lastRung);
    expect(first, toyReading.firstRung).toBeGreaterThanOrEqual(0);
    expect(last, toyReading.lastRung).toBeGreaterThanOrEqual(first);
    const readInItsStage = rungs.filter((r) => r.toy.state === "read" && r.toy.stage === toyReading.stage);
    expect(readInItsStage.map((r) => r.position)).toEqual(positions.slice(first, last + 1));
    expect(toyReading.revision).toMatch(/^[0-9a-f]{40}$/);
    expect(toyReading.reproducedFrom).toMatch(/^[0-9a-f]{40}$/);
  });

  it("names the version of the semantic model the platform pins", () => {
    // The caption names the model's version; the platform's pin record is the source.
    // Skipped when the web app is checked out on its own.
    const pin = path.resolve(__dirname, "../../../protea/core/semantic_model/pin.json");
    if (!fs.existsSync(pin)) return;
    const { version } = JSON.parse(fs.readFileSync(pin, "utf8")) as { version: string };
    expect(LADDER_STATUS.semanticModelVersion).toBe(version);
  });

  it("has every rung, family and note in every locale", () => {
    for (const [name, catalogue] of CATALOGUES) {
      for (const rung of rungs) {
        expect(resolves(catalogue, `model.${rung.concept}`), `${name}: ${rung.concept}`).toBe(true);
        if (rung.family) expect(resolves(catalogue, `ladder.families.${rung.family}`), `${name}: ${rung.family}`).toBe(true);
        if (rung.toy.note) expect(resolves(catalogue, `ladder.notes.${rung.toy.note}`), `${name}: ${rung.toy.note}`).toBe(true);
      }
    }
  });
});

describe("the front page's words", () => {
  it("has every entry point, protocol line, seed and next step in every locale", () => {
    const keys = [
      ...["annotate", "evaluation", "proteins", "docs", "api", "code"].flatMap((k) => [`start.${k}.title`, `start.${k}.body`]),
      ...["windows", "instance211", "instance227", "instrument", "toy"].map((k) => `protocol.${k}`),
      ...["product", "docs", "thesis", "ontology", "abstraction"].map((k) => `seeds.${k}`),
      ...["toy", "build", "corpus", "release"].map((k) => `next.${k}`),
    ];
    for (const [name, catalogue] of CATALOGUES) {
      for (const key of keys) expect(resolves(catalogue, `landing.${key}`), `${name}: landing.${key}`).toBe(true);
    }
  });

  it("never calls the held-out test window read, spent or used up", () => {
    // 227->230 is read once, at the end, by the author's word: the page may say
    // that it will be, never that it has been.
    const english = JSON.stringify((en as { landing: unknown; history: unknown }).landing) + JSON.stringify((en as { history: unknown }).history);
    expect(english).not.toMatch(/\b(spent|used up)\b/i);
    expect(english).not.toMatch(/227->230[^.]*\b(was|has been|is) read\b/i);
  });
});

describe("the navigation list", () => {
  it("names and describes every page in the catalogue", () => {
    for (const surface of SURFACES) {
      expect(resolves(en, `nav.${surface.labelKey}`), surface.labelKey).toBe(true);
      expect(resolves(en, `nav.hints.${surface.hintKey}`), surface.hintKey).toBe(true);
    }
  });

  it("offers an anonymous visitor the public pages only", () => {
    const anonymous = visibleSurfaces({ signedIn: false, role: "viewer" });
    expect(anonymous.every((s) => s.audience === "public")).toBe(true);
    expect(anonymous.map((s) => s.href)).toContain("/instrument/proteins");
    expect(anonymous.map((s) => s.href)).not.toContain("/instrument/jobs");
  });

  it("keeps the maintenance page for an operator", () => {
    const viewer = visibleSurfaces({ signedIn: true, role: "viewer" }).map((s) => s.href);
    const operator = visibleSurfaces({ signedIn: true, role: "operator" }).map((s) => s.href);
    expect(viewer).not.toContain("/maintenance");
    expect(operator).toContain("/maintenance");
    expect(viewer).toContain("/instrument/jobs");
  });

  it("no longer offers the agent farm anywhere", () => {
    expect(SURFACES.some((s) => s.href.includes("/farm"))).toBe(false);
  });

  it("tells a crawler about public pages only", () => {
    expect(publicSurfaces().every((s) => s.audience === "public" && !s.minRole)).toBe(true);
  });
});
