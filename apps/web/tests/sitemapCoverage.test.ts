// What the crawler is told about, and what it was not.
//
// Found on 2026-10-28 while making the campaign's own result legible: the
// sitemap listed thirteen instrument pages and NOT ONE page of the book, so a
// crawler was told about the tools and not about the argument they support.
// Since 2026-11-30 the book is on the History page and the sitemap lists the
// public pages of lib/navigation.ts.
// /instrument/graph appeared twice, and /instrument/stratum -- the surface the
// stratified evaluation lives on, which is what the campaign exists to show --
// appeared neither here nor in the sidebar, so the only way to it was a
// hand-typed URL.
//
// The assertions are written over the whole list rather than over the routes
// that were missing, so a future surface added without an entry fails too.

import { describe, expect, it } from "vitest";
import sitemap from "@/app/sitemap";

const LOCALES = ["en", "es", "de", "pt", "zh"] as const;

/** The paths the sitemap covers, locale stripped, deduplicated. */
function paths(): string[] {
  const entries = sitemap();
  const stripped = entries.map((e) => {
    const url = String(e.url);
    for (const locale of LOCALES) {
      if (url === `/${locale}`) return "";
      if (url.startsWith(`/${locale}/`)) return url.slice(locale.length + 1);
    }
    return url;
  });
  return [...new Set(stripped)];
}

describe("sitemap coverage", () => {
  it("names every path once", () => {
    const entries = sitemap();
    const urls = entries.map((e) => String(e.url));
    expect(urls.length).toBe(new Set(urls).size);
  });

  it("covers every locale for every path", () => {
    const entries = sitemap();
    expect(entries.length).toBe(paths().length * LOCALES.length);
  });

  it("tells a crawler about the story and not only about the tools", () => {
    // The front page tells the thesis's story and the History page keeps the
    // earlier one. A sitemap that lists the instrument and omits them
    // describes a toolbox rather than a thesis.
    expect(paths()).toContain("");
    expect(paths()).toContain("/history");
  });

  it("no longer lists the pillar pages, which redirect to the History page", () => {
    expect(paths().filter((p) => p.startsWith("/pillar"))).toEqual([]);
  });

  it("lists only the pages an anonymous visitor is offered", () => {
    // The pipeline and operation pages are offered after sign-in; a crawler
    // sent there lands on a sign-in page or on a tool it cannot use.
    for (const signedInOnly of ["/instrument/jobs", "/instrument/stack", "/instrument/graph", "/instrument/reranker"]) {
      expect(paths(), signedInOnly).not.toContain(signedInOnly);
    }
  });

  it("covers the stratified evaluation, which is what a cell opens into", () => {
    expect(paths()).toContain("/instrument/stratum");
  });

  it("covers the stage boards, where what the ladder read on the toy is published", () => {
    expect(paths()).toContain("/ladder/stages");
  });

  it("covers the page that asks a visitor for a sequence", () => {
    expect(paths()).toContain("/annotate");
  });

  it("gives every entry a priority and a change frequency a crawler can read", () => {
    for (const entry of sitemap()) {
      expect(typeof entry.priority, String(entry.url)).toBe("number");
      expect(entry.priority as number).toBeGreaterThan(0);
      expect(entry.priority as number).toBeLessThanOrEqual(1);
      expect(entry.changeFrequency, String(entry.url)).toBeTruthy();
    }
  });
});
