import { getLocale, getTranslations } from "next-intl/server";
import { baseUrl } from "@/lib/api";
import { pullRequestUrl, revisionUrl, shortRevision } from "@/lib/ladderStatus";
import { historyUrl, readChanges, revisionFromHealth } from "@/lib/recentChanges";

/**
 * What is new on this instance: the pull requests merged up to the revision
 * its API runs, newest first, titled as they were merged (lib/recentChanges.ts).
 * Rendered inside a Suspense boundary, so the front page never waits for it.
 */

const LINK =
  "text-[var(--primary)] underline decoration-[var(--border-strong)] decoration-1 underline-offset-2 hover:decoration-[var(--primary)]";

async function readRevision(): Promise<string | null> {
  try {
    const res = await fetch(`${baseUrl()}/health`, {
      next: { revalidate: 60 },
      signal: AbortSignal.timeout(2_500),
    });
    return res.ok ? revisionFromHealth(await res.json()) : null;
  } catch {
    return null;
  }
}

export async function RecentChanges() {
  const [t, locale] = await Promise.all([getTranslations("landing"), getLocale()]);
  const revision = await readRevision();
  const changes = revision ? await readChanges(revision) : null;
  const day = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeZone: "UTC" });

  if (!revision || !changes || changes.length === 0) {
    return (
      <p className="mt-6 text-[14px] leading-relaxed text-[var(--muted)]">
        {t.rich("newsUnavailable", {
          history: (chunks) => (
            <a href={historyUrl(revision)} target="_blank" rel="noopener noreferrer" className={LINK}>
              {chunks}
            </a>
          ),
        })}
      </p>
    );
  }

  return (
    <>
      <p className="mt-3 text-[13px] leading-relaxed text-[var(--subtle)]">
        {t.rich("newsSource", {
          revision: shortRevision(revision),
          link: (chunks) => (
            <a href={revisionUrl(revision)} target="_blank" rel="noopener noreferrer" className={`${LINK} font-mono`}>
              {chunks}
            </a>
          ),
        })}
      </p>
      <ol className="mt-5 space-y-4">
        {changes.map((change) => (
          <li key={change.number} className="grid grid-cols-[6.5rem_minmax(0,1fr)] gap-4">
            <time dateTime={change.date} className="pt-0.5 text-[13px] tabular-nums text-[var(--subtle)]">
              {day.format(new Date(`${change.date}T00:00:00Z`))}
            </time>
            <p className="text-[15px] leading-relaxed text-[var(--foreground)]" lang="en">
              <span className="protea-eyebrow mr-2 text-[10.5px] uppercase tracking-wide text-[var(--subtle)]">
                {change.area ? `${change.kind} / ${change.area}` : change.kind}
              </span>
              {change.title}{" "}
              <a href={pullRequestUrl(change.number)} target="_blank" rel="noopener noreferrer" className={`${LINK} text-[13px]`}>
                #{change.number}
              </a>
            </p>
          </li>
        ))}
      </ol>
      <p className="mt-5 text-[13px]">
        <a href={historyUrl(revision)} target="_blank" rel="noopener noreferrer" className={LINK}>
          {t("newsAll")}
        </a>
      </p>
    </>
  );
}
