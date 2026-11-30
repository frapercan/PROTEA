"use client";

import { useEffect, useState } from "react";
import { useLocale, useTranslations } from "next-intl";
import { publicBaseUrl } from "@/lib/api";
import {
  FIGURE_PATHS,
  figuresFrom,
  mergeFigures,
  missingSources,
  type FigureSources,
  type Figures,
} from "@/lib/frontFigures";

/** How often the browser asks again for a figure the API is still counting, and how many times. */
const RETRY_MS = 15_000;
const MAX_ROUNDS = 16;
/** Below the app proxy's own 30 s deadline, so a slow answer is abandoned by us and not cut by it. */
const READ_TIMEOUT_MS = 20_000;

/**
 * The front page's live figures. The server passes what it could read when it
 * rendered the page; a figure it could not read in time (the API's aggregates
 * are cold for a while after a restart) is shown as being counted, and the
 * browser asks for it again until the API answers, then fills it in. After the
 * last round it says the figure could not be read now, never a dash.
 *
 * `poll={false}` renders the same block without asking anything: the
 * placeholder shown while the server is still reading.
 */
export function LiveFigures({ initial, poll = true }: { initial: Figures; poll?: boolean }) {
  const t = useTranslations("landing");
  const locale = useLocale();
  const [figures, setFigures] = useState<Figures>(initial);
  const [gaveUp, setGaveUp] = useState(false);

  useEffect(() => {
    if (!poll || missingSources(initial).length === 0) return;
    let cancelled = false;
    let current = initial;
    let round = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const base = publicBaseUrl();

    const readMissing = async () => {
      round += 1;
      const answers = await Promise.all(
        missingSources(current).map(async (source): Promise<[keyof FigureSources, unknown]> => {
          try {
            const res = await fetch(`${base}${FIGURE_PATHS[source]}`, {
              signal: AbortSignal.timeout(READ_TIMEOUT_MS),
            });
            return [source, res.ok ? await res.json() : undefined];
          } catch {
            return [source, undefined];
          }
        }),
      );
      if (cancelled) return;
      current = mergeFigures(current, figuresFrom(Object.fromEntries(answers) as FigureSources));
      setFigures(current);
      if (missingSources(current).length === 0) return;
      if (round >= MAX_ROUNDS) {
        setGaveUp(true);
        return;
      }
      timer = setTimeout(readMissing, RETRY_MS);
    };

    timer = setTimeout(readMissing, 0);
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [initial, poll]);

  const number = new Intl.NumberFormat(locale);
  const shown = (v: number | null) => (v === null ? null : number.format(v));
  const releases = figures.releases
    ? figures.releases.count > 0 && figures.releases.first && figures.releases.last
      ? t("statCutsValue", {
          count: figures.releases.count,
          first: figures.releases.first,
          last: figures.releases.last,
        })
      : number.format(figures.releases.count)
    : null;

  const rows: Array<[string, string | null]> = [
    [t("statProteins"), shown(figures.proteins)],
    [t("statWithGo"), shown(figures.withGo)],
    [t("statCuts"), releases],
    [t("statModels"), shown(figures.models)],
    [t("statVectors"), shown(figures.vectors)],
  ];

  return (
    <dl className="mt-6 grid grid-cols-1 gap-x-10 gap-y-7 sm:grid-cols-2 lg:grid-cols-3" aria-live="polite">
      {rows.map(([label, value]) => (
        <div key={label} className="border-l-2 border-[var(--border-strong)] pl-4">
          <dt className="protea-eyebrow text-[11px] uppercase tracking-wide text-[var(--subtle)]">{label}</dt>
          <dd className="mt-1.5 min-h-[2rem] font-serif text-[1.6rem] leading-tight tabular-nums text-[var(--foreground)]">
            {value ?? (
              <span className="font-sans text-[13px] italic text-[var(--muted)]">
                {gaveUp ? t("statUnreadable") : t("statCounting")}
              </span>
            )}
          </dd>
        </div>
      ))}
    </dl>
  );
}
