/**
 * The front page's live figures, computed from three API answers.
 *
 * One pure function, so the server (which reads the API when it renders the
 * page) and the browser (which fills in what the server could not read in
 * time) say the same thing about the same answers.
 *
 * WHY THE BROWSER FILLS IN. The answers are cached aggregates in the API's
 * process, and after a restart the first read of `GET /proteins/stats` counts
 * over the whole store: measured on the development store on 2026-11-30 it did
 * not answer within 60 s. The page used to wait 2.5 s for it and print a dash,
 * which read as "nothing there". It now renders without waiting, says the
 * figure is being counted, and the browser asks again until the API answers.
 */

export type FigureSources = {
  /** `GET /proteins/stats` */
  stats?: unknown;
  /** `GET /annotations/sets` */
  sets?: unknown;
  /** `GET /embeddings/configs` */
  configs?: unknown;
};

export type Figures = {
  proteins: number | null;
  withGo: number | null;
  /** The GOA releases held: how many, and the years of the first and the last (null when none). */
  releases: { count: number; first: string | null; last: string | null } | null;
  models: number | null;
  vectors: number | null;
};

export const NO_FIGURES: Figures = { proteins: null, withGo: null, releases: null, models: null, vectors: null };

/** The API paths each source is read from, under the API's base. */
export const FIGURE_PATHS: Record<keyof FigureSources, string> = {
  stats: "/proteins/stats",
  sets: "/annotations/sets",
  configs: "/embeddings/configs",
};

function count(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

/** What the figures say, given whatever sources were read; a source not read leaves its figures null. */
export function figuresFrom(sources: FigureSources): Figures {
  const stats = sources.stats && typeof sources.stats === "object" ? (sources.stats as Record<string, unknown>) : null;

  // The GO annotation releases the store holds, by the date each was published.
  let releases: Figures["releases"] = null;
  if (Array.isArray(sources.sets)) {
    const dates = (sources.sets as Array<Record<string, unknown>>)
      .filter((s) => s && s.source === "goa" && typeof s.source_published_at === "string" && s.source_published_at)
      .map((s) => String(s.source_published_at))
      .sort();
    releases =
      dates.length > 0
        ? { count: dates.length, first: dates[0].slice(0, 4), last: dates[dates.length - 1].slice(0, 4) }
        : { count: 0, first: null, last: null };
  }

  // A model counts once it has vectors; a learned method registered as a configuration has none.
  let models: number | null = null;
  let vectors: number | null = null;
  if (Array.isArray(sources.configs)) {
    const withVectors = (sources.configs as Array<Record<string, unknown>>).filter(
      (c) => c && (count(c.embedding_count) ?? 0) > 0,
    );
    models = withVectors.length;
    vectors = withVectors.reduce((sum, c) => sum + (count(c.embedding_count) ?? 0), 0);
  }

  return {
    proteins: count(stats?.total),
    withGo: count(stats?.with_go_annotations),
    releases,
    models,
    vectors,
  };
}

/** The figures of `next`, falling back to `previous` for any `next` lacks. */
export function mergeFigures(previous: Figures, next: Figures): Figures {
  return {
    proteins: next.proteins ?? previous.proteins,
    withGo: next.withGo ?? previous.withGo,
    releases: next.releases ?? previous.releases,
    models: next.models ?? previous.models,
    vectors: next.vectors ?? previous.vectors,
  };
}

/** The sources still to read: those whose figures are all missing. */
export function missingSources(figures: Figures): Array<keyof FigureSources> {
  const out: Array<keyof FigureSources> = [];
  if (figures.proteins === null && figures.withGo === null) out.push("stats");
  if (figures.releases === null) out.push("sets");
  if (figures.models === null && figures.vectors === null) out.push("configs");
  return out;
}
