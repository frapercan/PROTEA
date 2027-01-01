import type { MetadataRoute } from "next";
import { publicSurfaces } from "@/lib/navigation";

// Public routes that should appear in search engine indexes. The pages a
// visitor is offered only after signing in, and the operator, admin, auth and
// profile routes, are deliberately left out: they are either gated or carry
// user-specific state, and a crawler that indexes them sends readers to a
// sign-in page.
//
// The instrument's pages come from the list the rail and the hub read
// (lib/navigation.ts), so a page offered to the public is the page a crawler
// is told about. The pillar pages left this list when they moved to the
// History page (2026-11-30); their old addresses redirect there.
//
// One row per (locale, path) pair so search engines see hreflang
// alternates for the same canonical resource. `alternates.languages`
// covers the rendered <head>; this sitemap mirrors it for crawlers.

const LOCALES = ["en", "es", "de", "pt", "zh"] as const;

type Entry = {
  path: string;
  changeFrequency: MetadataRoute.Sitemap[number]["changeFrequency"];
  priority: number;
};

const PAGES: ReadonlyArray<Entry> = [
  { path: "", changeFrequency: "daily", priority: 1.0 },
  { path: "/annotate", changeFrequency: "weekly", priority: 0.8 },
  { path: "/instrument", changeFrequency: "weekly", priority: 0.7 },
  { path: "/ladder/stages", changeFrequency: "weekly", priority: 0.6 },
  { path: "/history", changeFrequency: "monthly", priority: 0.5 },
  { path: "/support", changeFrequency: "monthly", priority: 0.3 },
];

const PUBLIC_PATHS: ReadonlyArray<Entry> = [
  ...PAGES,
  ...publicSurfaces().map((s) => ({ path: s.href, changeFrequency: "daily" as const, priority: 0.7 })),
];

export default function sitemap(): MetadataRoute.Sitemap {
  const now = new Date();
  const out: MetadataRoute.Sitemap = [];
  for (const locale of LOCALES) {
    for (const entry of PUBLIC_PATHS) {
      const url = `/${locale}${entry.path}`;
      out.push({
        url,
        lastModified: now,
        changeFrequency: entry.changeFrequency,
        priority: entry.priority,
        alternates: {
          languages: Object.fromEntries(
            LOCALES.map((alt) => [alt, `/${alt}${entry.path}`]),
          ),
        },
      });
    }
  }
  return out;
}
