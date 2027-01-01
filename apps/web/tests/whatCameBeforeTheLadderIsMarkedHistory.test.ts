// What the public store and the front page kept from before the literature ladder's
// protocol is shown as History: the results computed on the 211->227 window from 24 to
// 27 November 2026, the twelve laboratory arms ingested as embedding configurations, and
// the front page's two lines about the toy from before the stage boards. They stay
// visible, each marked and linked to the History page, and nothing current rests on them.

import { createTranslator, type AbstractIntlMessages } from "next-intl";
import { describe, expect, it } from "vitest";
import de from "@/messages/de.json";
import en from "@/messages/en.json";
import es from "@/messages/es.json";
import pt from "@/messages/pt.json";
import zh from "@/messages/zh.json";
import {
  LABORATORY_ARMS_BEFORE_THE_LADDER,
  RESULTS_BEFORE_THE_LADDER,
  TOY_LINES_BEFORE_THE_BOARDS,
  isLaboratoryArmBeforeTheLadder,
  isResultBeforeTheLadder,
} from "@/lib/history";

const CATALOGUES: ReadonlyArray<[string, unknown]> = [
  ["en", en],
  ["es", es],
  ["de", de],
  ["pt", pt],
  ["zh", zh],
];

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

describe("the results kept from before the ladder", () => {
  const { windowId, firstDay, lastDay } = RESULTS_BEFORE_THE_LADDER;

  it("are the results on their window up to the last day, that day whole", () => {
    expect(windowId).toMatch(UUID);
    expect(firstDay <= lastDay).toBe(true);
    expect(isResultBeforeTheLadder(windowId, `${firstDay}T09:00:00Z`)).toBe(true);
    expect(isResultBeforeTheLadder(windowId, `${lastDay}T23:59:59.999Z`)).toBe(true);
  });

  it("leave out a result computed after the last day, on another window or with no date", () => {
    expect(isResultBeforeTheLadder(windowId, "2026-11-28T00:00:00Z")).toBe(false);
    expect(isResultBeforeTheLadder(windowId, "2026-12-08T12:00:00Z")).toBe(false);
    expect(isResultBeforeTheLadder("25beb57a-1400-4533-8b87-6c31cb8f071e", `${firstDay}T09:00:00Z`)).toBe(false);
    expect(isResultBeforeTheLadder(windowId, null)).toBe(false);
    expect(isResultBeforeTheLadder(windowId, undefined)).toBe(false);
  });
});

describe("the laboratory arms kept from before the ladder", () => {
  it("are twelve embedding configurations, each named by its identifier", () => {
    expect(LABORATORY_ARMS_BEFORE_THE_LADDER.size).toBe(12);
    for (const id of LABORATORY_ARMS_BEFORE_THE_LADDER) {
      expect(id).toMatch(UUID);
      expect(isLaboratoryArmBeforeTheLadder(id)).toBe(true);
    }
  });

  it("leave out any other configuration", () => {
    expect(isLaboratoryArmBeforeTheLadder("00000000-0000-0000-0000-000000000000")).toBe(false);
    expect(isLaboratoryArmBeforeTheLadder(null)).toBe(false);
    expect(isLaboratoryArmBeforeTheLadder(undefined)).toBe(false);
  });
});

describe("the front page's lines from before the boards", () => {
  it("are kept word for word in every locale, with the stage and revision they named", () => {
    expect(TOY_LINES_BEFORE_THE_BOARDS.revision).toMatch(/^b53aa64[0-9a-f]{33}$/);
    for (const [locale] of CATALOGUES) {
      const key = locale as keyof typeof TOY_LINES_BEFORE_THE_BOARDS.next;
      const next = TOY_LINES_BEFORE_THE_BOARDS.next[key];
      const latest = TOY_LINES_BEFORE_THE_BOARDS.latest[key];
      for (const part of ["S6", "S7", "S8", "#1324", "11a"]) expect(next, `${locale}: ${part}`).toContain(part);
      for (const part of ["S8", "b53aa64"]) expect(latest, `${locale}: ${part}`).toContain(part);
    }
  });
});

describe("the History page's words for what it keeps", () => {
  it.each(CATALOGUES)("format in %s", (locale, catalogue) => {
    const errors: string[] = [];
    const t = createTranslator({
      locale,
      messages: catalogue as AbstractIntlMessages,
      namespace: "history",
      onError: (error) => errors.push(error.message),
    }) as unknown as {
      (key: string, values?: Record<string, string | number>): string;
      markup(key: string, values: Record<string, string | number | ((chunks: string) => string)>): string;
    };
    const link = (chunks: string) => `[${chunks}]`;
    for (const count of [1, RESULTS_BEFORE_THE_LADDER.count]) {
      const notice = t.markup("windowNotice", { count, link });
      expect(notice, `${locale}: ${count}`).toMatch(/\[[^\]]+\]/);
      expect(notice.replace(/\D/g, ""), `${locale}: ${count}`).toContain(String(count));
    }
    const body = t("keptResultsBody", {
      results: RESULTS_BEFORE_THE_LADDER.count,
      window: RESULTS_BEFORE_THE_LADDER.windowLabel,
      first: RESULTS_BEFORE_THE_LADDER.firstDay,
      last: RESULTS_BEFORE_THE_LADDER.lastDay,
      arms: LABORATORY_ARMS_BEFORE_THE_LADDER.size,
    });
    for (const part of ["341", "211->227", "12"]) expect(body, `${locale}: ${part}`).toContain(part);
    const intro = t.markup("toyLinesIntro", { from: "2026-12-05", revision: "b53aa64", link });
    expect(intro, locale).toContain("[b53aa64]");
    for (const key of ["mark", "markTitle", "keptResultsTitle", "keptResultsMarked", "keptResultsArms", "toyLinesTitle", "toyLinesNext", "toyLinesLatest"]) {
      expect(t(key).trim().length, `${locale}: ${key}`).toBeGreaterThan(0);
    }
    expect(t("keptResultsWindow", { window: "211->227" })).toContain("211->227");
    expect(errors).toEqual([]);
  });
});
