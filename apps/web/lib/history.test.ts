import { describe, expect, it } from "vitest";
import { LOCALES, NOVEMBER_CHANGES, NOVEMBER_PLANS, inLocale } from "./history";

describe("the front page of 24 November, kept on the History page", () => {
  it("writes every entry in all five locales", () => {
    for (const entry of [...NOVEMBER_CHANGES, ...NOVEMBER_PLANS]) {
      for (const locale of LOCALES) {
        expect(entry.text[locale]?.trim(), `${locale}: ${entry.text.en}`).toBeTruthy();
      }
    }
  });

  it("dates every change as a calendar day, newest first", () => {
    const dates = NOVEMBER_CHANGES.map((c) => c.date);
    for (const d of dates) expect(d).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    expect([...dates].sort().reverse()).toEqual(dates);
  });

  it("falls back to English for a locale the site does not carry", () => {
    expect(inLocale(NOVEMBER_CHANGES[0].text, "fr")).toBe(NOVEMBER_CHANGES[0].text.en);
    expect(inLocale(NOVEMBER_CHANGES[0].text, "es")).toBe(NOVEMBER_CHANGES[0].text.es);
  });
});
