/**
 * The seal is what says two numbers may be read side by side.
 *
 * The frame badge beside it says which harness wrote a number, which is a
 * different question: on the live record every current result carries NULL in
 * `frame` and a digest in `frame_digest`, so a strip that read the label alone
 * showed "frame ?" on results that are in fact fully attributable. The two
 * badges are separate for that reason, and an unsealed result says so rather
 * than looking like an unknown.
 */

import { createTranslator } from "next-intl";
import { describe, expect, it } from "vitest";
import en from "@/messages/en.json";
import { frameBadge, sealBadge, type Translate } from "@/lib/evalProvenance";

const DIGEST = "f-c353408429d4871b759c1072";
const t = createTranslator({ locale: "en", messages: en as Record<string, unknown>, namespace: "resultProvenance" }) as unknown as Translate;

describe("sealBadge", () => {
  it("shows a prefix long enough to tell the record's frames apart", () => {
    const badge = sealBadge(DIGEST, t);
    expect(badge.label).toBe("f-c353408429");
    // The full digest stays reachable, because a shortened one cannot be
    // checked against another result's.
    expect(badge.title).toContain(DIGEST);
  });

  it("says unsealed rather than unknown when there is no digest", () => {
    for (const absent of [null, undefined, "", "   "]) {
      const badge = sealBadge(absent, t);
      expect(badge.label).toBe("unsealed");
      // What it means for a reader, not the operation an operator would run.
      expect(badge.title).toContain("no comparison with it has been made");
      expect(badge.title).not.toContain("seal_evaluation_frames");
    }
  });

  it("is not the frame label, and does not read like it", () => {
    // The trap this separation exists to close: one key used to carry the
    // digest at one endpoint and the literal "lafa" at another.
    expect(sealBadge(DIGEST, t).label).not.toBe(frameBadge("parity", t)?.label);
    expect(sealBadge(DIGEST, t).label).not.toBe(frameBadge("lafa", t)?.label);
    expect(sealBadge("parity", t).label).toBe("parity");
    expect(sealBadge("lafa", t).label).toBe("lafa");
    expect(frameBadge(DIGEST, t)?.label).toBe(`frame ${DIGEST}`);
  });
});
