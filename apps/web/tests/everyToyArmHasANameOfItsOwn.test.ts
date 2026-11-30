// Every arm of the literature ladder's first toy reading has a name of its own.
//
// Found on 2026-11-30: the window panel named a method's arm by its method alone,
// so ten of the nineteen arms of stage S4 read "homology-bits-identity" in the
// reference picker, the focus chips, the charts' legends and the comparisons
// table: one method code under ten donor policies (three breadth levels, the toy
// recipe and five single channels), and two more read "homology-top-hit". A
// reader choosing a reference among them was choosing blind.
//
// The arms are the nineteen the development store holds for the toy window
// 211 -> 227 (tests/fixtures/ladderToyArms.ts), each with the key the ladder's
// driver gave it.

import { describe, expect, it } from "vitest";
import { armLabel, armShort } from "@/lib/windowPanel";
import { LADDER_TOY_ARMS } from "./fixtures/ladderToyArms";

describe("the nineteen arms of the toy's first reading", () => {
  const labels = LADDER_TOY_ARMS.map(armLabel);

  it("are nineteen names, in full and in short", () => {
    expect(LADDER_TOY_ARMS).toHaveLength(19);
    expect(new Set(labels).size).toBe(19);
    expect(new Set(LADDER_TOY_ARMS.map(armShort)).size).toBe(19);
  });

  it("name a method's arm by the method, who could donate and through which channels", () => {
    expect(labels).toEqual([
      "term-frequency-direct-reviewed-experimental",
      "term-frequency-propagated-reviewed-experimental",
      "own annotations",
      "own-annotations-recipe-channels",
      "homology-top-hit / donors-reviewed-experimental-211 / truth channel",
      "homology-top-hit / donors-level-1-experimental-211 / truth channel",
      "homology-bits / donors-level-1-experimental-211 / truth channel",
      "homology-bits-identity / donors-level-1-experimental-211 / truth channel",
      "homology-bits-identity-same-aspect / donors-level-1-experimental-211 / truth channel",
      "homology-bits-identity-top-100 / donors-level-1-experimental-211 / truth channel",
      "homology-bits-identity / donors-level-1-experimental-211 / recipe channels",
      "homology-bits-identity / donors-level-2-experimental-or-reviewed-211 / recipe channels",
      "homology-bits-identity / donors-level-3-plus-curated-inference-211 / recipe channels",
      "homology-bits-identity / recipe channels",
      "homology-bits-identity / truth channel",
      "homology-bits-identity / curated channel",
      "homology-bits-identity / phylogenetic channel",
      "homology-bits-identity / orthology_electronic channel",
      "homology-bits-identity / reviewed_field_electronic channel",
    ]);
  });
});
