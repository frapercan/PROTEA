// A window's name is made of its releases, its use in the ladder's protocol and its population.

import { describe, expect, it } from "vitest";
import { windowLabelParts, windowUse } from "@/lib/windowLabel";

describe("a window's use", () => {
  it("reads the three roles of ADR-D60 and the two legacy ones", () => {
    expect(windowUse("training")).toBe("fitting");
    expect(windowUse("validation")).toBe("selection");
    expect(windowUse("valid")).toBe("selection");
    expect(windowUse("held_out_test")).toBe("heldOutTest");
    expect(windowUse("test")).toBe("heldOutTest");
    expect(windowUse(null)).toBe("none");
    expect(windowUse("something else")).toBe("none");
  });
});

describe("a window's label parts", () => {
  it("tells a toy window, kept to a declared sample, from a full one", () => {
    const toy = windowLabelParts(
      { window_role: "validation", target_query_set_id: "a6e6b934", stats: { delta_proteins: 2116 } },
      { from: "211", to: 227 },
    );
    expect(toy).toEqual({ from: "211", to: "227", use: "selection", sampled: true, targets: 2116 });
    const full = windowLabelParts({ window_role: "training", stats: {} }, { from: undefined, to: null });
    expect(full).toEqual({ from: null, to: null, use: "fitting", sampled: false, targets: null });
  });
});
