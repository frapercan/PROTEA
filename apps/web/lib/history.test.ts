import { describe, expect, it } from "vitest";
import { ANNOTATION_FIRST_LOG, ANNOTATION_FIRST_PLANS, LOCALES, inLocale } from "./history";

describe("the annotation-first front page, kept on the History page", () => {
  it("writes every entry in all five locales", () => {
    for (const entry of [...ANNOTATION_FIRST_LOG, ...ANNOTATION_FIRST_PLANS]) {
      for (const locale of LOCALES) {
        expect(entry.text[locale]?.trim(), `${locale}: ${entry.text.en}`).toBeTruthy();
      }
    }
  });

  it("dates every change as a calendar day, newest first", () => {
    const dates = ANNOTATION_FIRST_LOG.map((c) => c.date);
    for (const d of dates) expect(d).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    expect([...dates].sort().reverse()).toEqual(dates);
  });

  it("falls back to English for a locale the site does not carry", () => {
    expect(inLocale(ANNOTATION_FIRST_LOG[0].text, "fr")).toBe(ANNOTATION_FIRST_LOG[0].text.en);
    expect(inLocale(ANNOTATION_FIRST_LOG[0].text, "es")).toBe(ANNOTATION_FIRST_LOG[0].text.es);
  });
});
