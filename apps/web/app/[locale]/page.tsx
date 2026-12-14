import { Suspense } from "react";
import Link from "next/link";
import { getLocale, getTranslations } from "next-intl/server";
import { AUTHOR, LINKS } from "@/lib/campaign";
import { baseUrl, publicBaseUrl } from "@/lib/api";
import { QuietLink } from "@/components/AwaitingData";
import { LadderStatus } from "@/components/front/LadderStatus";
import { LiveFigures } from "@/components/front/LiveFigures";
import { RecentChanges } from "@/components/front/RecentChanges";
import { FIGURE_PATHS, NO_FIGURES, figuresFrom } from "@/lib/frontFigures";
import {
  LADDER_PROTOCOL,
  LADDER_STATUS,
  SEMANTIC_MODEL,
  revisionUrl,
  rungsReadIn,
  shortRevision,
} from "@/lib/ladderStatus";

/**
 * The front page (the author, 2026-11-30): the thesis as it stands now. The
 * question, the instrument, the literature ladder and its protocol, where each
 * rung stands, what has been read so far and with what provenance, the five
 * seeds every change is judged against, and the researcher's ways in.
 *
 * The story before the literature ladder (the four chapters, the sealed board,
 * the showcase and the annotation-first front page) is on the History page.
 *
 * Nothing on this page waits for the API: the rung states come from
 * lib/ladderStatus.json, and the live figures and the log of changes stream in
 * behind their own Suspense boundaries, so a cold API after a restart slows
 * neither the story nor the way in.
 */

const LINK =
  "text-[var(--primary)] underline decoration-[var(--border-strong)] decoration-1 underline-offset-2 hover:decoration-[var(--primary)]";
const SECTION_TITLE = "protea-eyebrow text-[12px] uppercase tracking-wide text-[var(--primary)]";
const SECTION = "mt-14 border-t border-[var(--border)] pt-10";
const PROSE = "max-w-[46rem] font-serif text-[16.5px] leading-relaxed text-[var(--foreground)]";

/** One API answer, or nothing if it does not come in time. */
async function readLive(path: string): Promise<unknown> {
  try {
    const res = await fetch(`${baseUrl()}${path}`, {
      next: { revalidate: 300 },
      signal: AbortSignal.timeout(3_000),
    });
    return res.ok ? await res.json() : undefined;
  } catch {
    return undefined;
  }
}

/** The figures the server can read now; the browser fills in the rest (LiveFigures). */
async function FrontFigures() {
  const [stats, sets, configs] = await Promise.all([
    readLive(FIGURE_PATHS.stats),
    readLive(FIGURE_PATHS.sets),
    readLive(FIGURE_PATHS.configs),
  ]);
  return <LiveFigures initial={figuresFrom({ stats, sets, configs })} />;
}

function NewsPlaceholder() {
  return (
    <div className="mt-6 space-y-3" aria-hidden>
      {[0, 1, 2].map((i) => (
        <div key={i} className="h-4 w-full max-w-[34rem] animate-pulse rounded bg-[var(--border)]" />
      ))}
    </div>
  );
}

const ENTRY_POINTS = ["annotate", "evaluation", "proteins", "docs", "api", "code"] as const;
const PROTOCOL = ["windows", "instance211", "instance227", "instrument", "toy"] as const;
const SEEDS = ["product", "docs", "thesis", "ontology", "abstraction"] as const;
// What comes next, in the order the plan takes it: a deploy's builds, then their toy stages.
const NEXT = ["build", "toy", "corpus", "release"] as const;

export default async function FrontPage() {
  const [t, tn, tModel, locale] = await Promise.all([
    getTranslations("landing"),
    getTranslations("nav"),
    getTranslations("model"),
    getLocale(),
  ]);
  const toy = LADDER_STATUS.toyReading;
  // The last stage read, named with the rungs the table says it read, as the model names them.
  const latestRungs = toy.latest
    ? new Intl.ListFormat(locale, { type: "conjunction" }).format(
        rungsReadIn(LADDER_STATUS.rungs, toy.latest.stage).map((rung) =>
          t("read.latestRung", { position: rung.position, name: tModel(rung.concept) }),
        ),
      )
    : "";

  const entryHref: Record<(typeof ENTRY_POINTS)[number], { href: string; external?: boolean }> = {
    annotate: { href: `/${locale}/annotate` },
    evaluation: { href: `/${locale}/instrument/evaluation` },
    proteins: { href: `/${locale}/instrument/proteins` },
    docs: { href: "/sphinx/", external: true },
    api: { href: `${publicBaseUrl()}/docs`, external: true },
    code: { href: LINKS.repo, external: true },
  };

  const revisionLink = (sha: string) => {
    function RevisionLink(chunks: React.ReactNode) {
      return (
        <a href={revisionUrl(sha)} target="_blank" rel="noopener noreferrer" className={`${LINK} font-mono text-[0.92em]`}>
          {chunks}
        </a>
      );
    }
    return RevisionLink;
  };

  return (
    <div className="mx-auto max-w-6xl px-1 pb-16">
      <header className="max-w-[46rem] pt-2 sm:pt-6">
        <p className={SECTION_TITLE}>{t("eyebrow", { expansion: tn("subtitleShort") })}</p>
        <h1 className="mt-6 font-serif text-[1.7rem] font-normal leading-[1.42] tracking-tight text-[var(--foreground)] sm:text-[2.05rem] sm:leading-[1.4]">
          {t("title")}
        </h1>
        <p className="mt-6 font-serif text-[17px] leading-relaxed text-[var(--foreground)]">{t("lede")}</p>
        <p className="mt-5 text-[14px] leading-relaxed text-[var(--muted)]">
          {t.rich("byline", {
            name: () => (
              <a href={LINKS.github} target="_blank" rel="noopener noreferrer" className={LINK}>
                {AUTHOR.name}
              </a>
            ),
          })}
          {AUTHOR.orcid ? (
            <>
              {" "}
              <a href={`https://orcid.org/${AUTHOR.orcid}`} target="_blank" rel="noopener noreferrer" className={LINK}>
                ORCID
              </a>
            </>
          ) : null}
        </p>
      </header>

      {/* The researcher's ways in, before the story's detail. */}
      <section aria-labelledby="front-start" className="mt-12 border-t border-[var(--border)] pt-10">
        <h2 id="front-start" className={SECTION_TITLE}>
          {t("startTitle")}
        </h2>
        <ul className="mt-6 grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3">
          {ENTRY_POINTS.map((key) => {
            const { href, external } = entryHref[key];
            const body = (
              <>
                <span className="block text-[15px] font-semibold text-[var(--foreground)] group-hover:text-[var(--primary)]">
                  {t(`start.${key}.title`)}
                  <span aria-hidden className="ml-1.5 text-[var(--subtle)]">
                    {external ? "↗" : "→"}
                  </span>
                </span>
                <span className="mt-1 block text-[13.5px] leading-relaxed text-[var(--muted)]">{t(`start.${key}.body`)}</span>
              </>
            );
            const card =
              "group block h-full rounded-xl border border-[var(--border)] bg-[var(--surface)] p-4 transition-colors hover:border-[var(--primary)]";
            return (
              <li key={key}>
                {external ? (
                  <a href={href} target="_blank" rel="noopener noreferrer" className={card}>
                    {body}
                  </a>
                ) : (
                  <Link href={href} className={card}>
                    {body}
                  </Link>
                )}
              </li>
            );
          })}
        </ul>
        <p className="mt-5 flex flex-wrap gap-x-7 gap-y-2">
          <QuietLink href={`/${locale}/instrument`}>{t("moreInstrument")}</QuietLink>
          <QuietLink href={SEMANTIC_MODEL} external>
            {t("moreModel")}
          </QuietLink>
          <QuietLink href={`/${locale}/history`}>{t("moreHistory")}</QuietLink>
        </p>
      </section>

      {/* The ladder and its protocol. */}
      <section aria-labelledby="front-ladder" className={SECTION}>
        <h2 id="front-ladder" className={SECTION_TITLE}>
          {t("ladderTitle")}
        </h2>
        <p className={`mt-6 ${PROSE}`}>{t("ladderIntro")}</p>
        <h3 className="mt-8 text-[14px] font-semibold text-[var(--foreground)]">{t("protocolTitle")}</h3>
        <ul className="mt-4 max-w-[46rem] space-y-3">
          {PROTOCOL.map((key) => (
            <li key={key} className="border-l-2 border-[var(--border-strong)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
              {t(`protocol.${key}`, { targets: toy.targetsPerWindow })}
            </li>
          ))}
        </ul>
        <p className="mt-5">
          <QuietLink href={LADDER_PROTOCOL} external>
            {t("protocolLink")}
          </QuietLink>
        </p>
      </section>

      {/* Where each rung stands: built, read on the toy, read on the corpus. */}
      <section aria-labelledby="front-status" className={SECTION}>
        <h2 id="front-status" className={SECTION_TITLE}>
          {t("statusTitle")}
        </h2>
        <div className="mt-6">
          <LadderStatus />
        </div>
      </section>

      {/* What has been read, with where each statement comes from. */}
      <section aria-labelledby="front-read" className={SECTION}>
        <h2 id="front-read" className={SECTION_TITLE}>
          {t("readTitle")}
        </h2>
        <ul className="mt-6 max-w-[46rem] space-y-4">
          <li className="border-l-2 border-[var(--success)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
            {t.rich("read.stage", {
              stage: toy.stage,
              first: toy.firstRung,
              last: toy.lastRung,
              arms: toy.arms,
              windows: toy.windows,
              readings: toy.readings,
              revision: shortRevision(toy.revision),
              link: revisionLink(toy.revision),
            })}
          </li>
          <li className="border-l-2 border-[var(--success)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
            {t("read.oracles", {
              difference: toy.largestOracleDifference,
              fewest: toy.notRuleDeviationPairs.fewest,
              most: toy.notRuleDeviationPairs.most,
              pairsFewest: toy.pairsPerWindow.fewest,
              pairsMost: toy.pairsPerWindow.most,
            })}
          </li>
          <li className="border-l-2 border-[var(--success)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
            {t.rich("read.reproduced", {
              readings: toy.readings,
              from: shortRevision(toy.reproducedFrom),
              to: shortRevision(toy.revision),
              fromLink: revisionLink(toy.reproducedFrom),
              toLink: revisionLink(toy.revision),
            })}
          </li>
          <li className="border-l-2 border-[var(--success)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
            {t("read.comparison")}
          </li>
          {toy.latest ? (
            <li className="border-l-2 border-[var(--success)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
              {t.rich("read.latest", {
                stage: toy.latest.stage,
                rungs: latestRungs,
                revision: shortRevision(toy.latest.revision),
                link: revisionLink(toy.latest.revision),
              })}
            </li>
          ) : null}
          {/* Only a stage declared running; the file cannot know what runs now. */}
          {toy.running ? (
            <li className="border-l-2 border-[var(--warning)] pl-4 text-[15px] leading-relaxed text-[var(--foreground)]">
              {t("read.running", {
                stage: toy.running.stage,
                first: toy.running.firstRung,
                last: toy.running.lastRung,
              })}
            </li>
          ) : null}
        </ul>
        <p className="mt-5 max-w-[46rem] text-[13px] leading-relaxed text-[var(--subtle)]">{t("readNote")}</p>
      </section>

      <div className={`${SECTION} grid grid-cols-1 gap-12 lg:grid-cols-2`}>
        {/* The five seeds, the author's of 2026-11-28. */}
        <section aria-labelledby="front-seeds">
          <h2 id="front-seeds" className={SECTION_TITLE}>
            {t("seedsTitle")}
          </h2>
          <p className="mt-3 text-[14px] text-[var(--muted)]">{t("seedsIntro")}</p>
          <ol className="mt-5 list-decimal space-y-3 pl-5 font-serif text-[15.5px] leading-relaxed text-[var(--foreground)] marker:text-[var(--subtle)]">
            {SEEDS.map((key) => (
              <li key={key} className="pl-1">
                {t.rich(`seeds.${key}`, {
                  version: LADDER_STATUS.semanticModelVersion,
                  model: (chunks) => (
                    <a href={SEMANTIC_MODEL} target="_blank" rel="noopener noreferrer" className={LINK}>
                      {chunks}
                    </a>
                  ),
                })}
              </li>
            ))}
          </ol>
        </section>

        <section aria-labelledby="front-next">
          <h2 id="front-next" className={SECTION_TITLE}>
            {t("nextTitle")}
          </h2>
          <ul className="mt-6 space-y-4">
            {NEXT.map((key) => (
              <li
                key={key}
                className="border-l-2 border-[var(--border-strong)] pl-4 font-serif text-[15.5px] leading-relaxed text-[var(--foreground)]"
              >
                {t(`next.${key}`)}
              </li>
            ))}
          </ul>
        </section>
      </div>

      <section aria-labelledby="front-figures" className={SECTION}>
        <h2 id="front-figures" className={SECTION_TITLE}>
          {t("statsTitle")}
        </h2>
        <Suspense fallback={<LiveFigures initial={NO_FIGURES} poll={false} />}>
          <FrontFigures />
        </Suspense>
        <p className="mt-5 text-[13px] text-[var(--subtle)]">{t("statsNote")}</p>
      </section>

      <section aria-labelledby="front-news" className={SECTION}>
        <h2 id="front-news" className={SECTION_TITLE}>
          {t("newsTitle")}
        </h2>
        <Suspense fallback={<NewsPlaceholder />}>
          <RecentChanges />
        </Suspense>
      </section>

      <nav aria-label={t("linksLabel")} className="mt-14 flex flex-wrap gap-x-7 gap-y-3 border-t border-[var(--border)] pt-8">
        <QuietLink href={`/${locale}/history`}>{t("history")}</QuietLink>
        <QuietLink href={`/${locale}?policy=1`}>{t("termsAndPrivacy")}</QuietLink>
      </nav>
    </div>
  );
}
