// Critical user flow: the front page tells the thesis's story now (the author,
// 2026-11-30): the question, the literature ladder and its protocol, where each
// rung stands, what has been read and with what provenance, the five seeds, and
// the researcher's ways in. The story before the literature ladder is on the History page,
// and the old addresses of the pillar pages and of the showcase redirect there.
//
// We keep the mock-api fixture so the Playwright webServer (the mock API)
// still boots for the project. The mock answers [] to every path, so the live
// figures say they are being counted and the log of changes says the instance's
// revision could not be read, which is what the page must do when the API is
// cold: say so, never print a dash.
import { test, expect } from "./fixtures/mock-api";
import { LADDER_STATUS, toyStages } from "../../lib/ladderStatus";

test.describe("front page", () => {
  test("asks the thesis's question and offers the ways in", async ({ page }) => {
    await page.goto("/en/");
    await expect(
      page.getByRole("heading", { level: 1, name: /what does each kind of evidence add/i }),
    ).toBeVisible();
    await expect(page.getByRole("link", { name: /Annotate a sequence/i })).toHaveAttribute("href", /\/en\/annotate\/?$/);
    await expect(page.getByRole("link", { name: /The evaluation windows/i })).toHaveAttribute(
      "href",
      /\/en\/instrument\/evaluation\/?$/,
    );
  });

  test("names who built it", async ({ page }) => {
    await page.goto("/en/");
    await expect(page.getByRole("link", { name: /Pérez Canales/i })).toBeVisible();
    await expect(page.getByRole("link", { name: /^ORCID$/ })).toBeVisible();
  });

  test("tells the ladder, where each rung stands and what is read, and no sealed board", async ({ page }) => {
    await page.goto("/en/");
    for (const title of [/The literature ladder/i, /Where each rung stands/i, /What is read so far/i, /The five seeds/i, /What comes next/i]) {
      await expect(page.getByRole("heading", { level: 2, name: title })).toBeVisible();
    }
    // The status block: one row per rung, the first read on the toy, with the stages that
    // read it as the manifest names them, so a later stage does not stale this test.
    const table = page.getByRole("table", { name: /Where each rung of the literature ladder stands/i });
    const [first] = LADDER_STATUS.rungs;
    expect(first.concept).toBe("term_frequency");
    expect(first.toy.state).toBe("read");
    await expect(table.getByRole("row", { name: /GO term frequency/i })).toContainText(
      `read (${toyStages(first).join(", ")})`,
    );
    await expect(table.getByRole("row", { name: /supervised head/i })).toContainText(/not yet/);
    await expect(page.getByText(/we do not win, we explain/i)).toHaveCount(0);
  });

  test("never prints a dash for a figure it could not read", async ({ page }) => {
    await page.goto("/en/");
    const figures = page.getByRole("heading", { level: 2, name: /In figures/i }).locator("xpath=..");
    await expect(figures.getByText(/being counted|could not be read now/).first()).toBeVisible();
    await expect(figures.locator("dd", { hasText: /^-$/ })).toHaveCount(0);
  });

  test("says where the changes are when it cannot read the instance's revision", async ({ page }) => {
    await page.goto("/en/");
    await expect(page.getByRole("heading", { level: 2, name: /What is new/i })).toBeVisible();
    await expect(page.getByRole("link", { name: /repository's history/i }).first()).toHaveAttribute(
      "href",
      /github\.com\/frapercan\/PROTEA\/commits\//,
    );
  });

  test("opens the History page", async ({ page }) => {
    await page.goto("/en/");
    await page.getByRole("link", { name: /^History/ }).last().click();
    await page.waitForURL(/\/en\/history\/?$/);
    await expect(page.getByRole("heading", { level: 1, name: /before the literature ladder/i })).toBeVisible();
  });
});

test.describe("History page", () => {
  test("keeps the four chapters, marked as history, with their receipts", async ({ page }) => {
    await page.goto("/en/history/");
    await expect(page.getByRole("note")).toContainText(/a record, not a current claim/i);
    await expect(page.getByRole("heading", { level: 3, name: /taxonomy of evidence/i })).toBeVisible();

    // The receipt is still a footnote you pull: a marker button, collapsed by
    // default, that expands the artifact path in place.
    const marker = page.getByRole("button", { name: /Show the receipt/i }).first();
    await expect(marker).toHaveAttribute("aria-expanded", "false");
    await marker.click();
    await expect(marker).toHaveAttribute("aria-expanded", "true");
    await expect(page.getByText("storage/feature_necessity/gain_report.json")).toBeVisible();
  });

  test("keeps the sealed board, the showcase and the annotation-first front page", async ({ page }) => {
    await page.goto("/en/history/");
    for (const title of [/The sealed board/i, /The live showcase/i, /The annotation-first front page/i]) {
      await expect(page.getByRole("heading", { level: 2, name: title })).toBeVisible();
    }
    await expect(page.getByText(/superseded on 28 November 2026 by the literature ladder/i)).toBeVisible();
  });

  test("the annotation-first front page's earlier anchor still lands on it", async ({ page }) => {
    // The old anchor is an element inside the renamed section, so a link to it
    // lands where a link to the section does. Checked in the document rather
    // than through the browser's scroll, which no other anchor here relies on.
    await page.goto("/en/history/#november");
    const section = page.locator("section#annotation-first-front-page");
    await expect(section.locator("#november")).toHaveCount(1);
    await expect(section.getByRole("heading", { level: 2, name: /The annotation-first front page/i })).toBeVisible();
  });

  test("a chapter's old address opens it on the History page", async ({ page }) => {
    await page.goto("/en/pillar/3/");
    await expect(page).toHaveURL(/\/en\/history\/?#chapter-3$/);
    await expect(page.getByRole("heading", { level: 3, name: /map of regimes/i })).toBeVisible();
  });

  test("the showcase's old address lands on the History page", async ({ page }) => {
    await page.goto("/en/showcase/");
    await expect(page).toHaveURL(/\/en\/history\/?#showcase$/);
  });
});
