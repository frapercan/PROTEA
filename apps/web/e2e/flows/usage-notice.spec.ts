// The usage policy is a notice shown once, not a wall (2026-11-30). A
// first-time visitor who follows a deep link reads the page they came for,
// with one line at its foot; the full text opens on request and closes
// without accepting anything.
//
// The base test, not the mock-api fixture: the fixture pre-accepts the policy
// for every other flow, and these tests are about the visitor who has not.
// Server-side reads go to the Playwright webServer's mock API, which answers
// [] to every path.
import { test, expect } from "@playwright/test";

test.describe("usage notice", () => {
  test("a first-time visitor on a deep link reads the page, with the notice once at its foot", async ({ page }) => {
    await page.goto("/en/history/");
    await expect(page.getByRole("heading", { level: 1, name: /before the literature ladder/i })).toBeVisible();
    await expect(page.getByRole("dialog")).toHaveCount(0);

    const notice = page.getByRole("region", { name: /Usage notice/i });
    await expect(notice).toBeVisible();
    await notice.getByRole("button", { name: /Understood/i }).click();
    await expect(notice).toHaveCount(0);

    await page.reload();
    await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
    await expect(page.getByRole("region", { name: /Usage notice/i })).toHaveCount(0);
  });

  test("the terms open on request and close without accepting", async ({ page }) => {
    await page.goto("/en/?policy=1");
    const dialog = page.getByRole("dialog", { name: /research preview/i });
    await expect(dialog).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(dialog).toHaveCount(0);
    // Closed, not accepted: the notice is still there to be read or dismissed.
    await expect(page.getByRole("region", { name: /Usage notice/i })).toBeVisible();
  });
});
