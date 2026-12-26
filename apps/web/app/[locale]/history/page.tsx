import type { Metadata } from "next";
import Link from "next/link";
import { getLocale, getTranslations } from "next-intl/server";
import { EvidenceTable } from "@/components/book/EvidenceTable";
import { NineCellGrid } from "@/components/book/NineCellGrid";
import { ReceiptFootnote } from "@/components/book/ReceiptFootnote";
import { FRAME, METRIC, PILLARS, THESIS_SENTENCE } from "@/lib/book";
import { EXTERNAL_RESULT, LINKS } from "@/lib/campaign";
import {
  ANNOTATION_FIRST_LOG,
  ANNOTATION_FIRST_PLANS,
  LABORATORY_ARMS_BEFORE_THE_LADDER,
  RESULTS_BEFORE_THE_LADDER,
  TOY_LINES_BEFORE_THE_BOARDS,
  inLocale,
} from "@/lib/history";
import { revisionUrl, shortRevision } from "@/lib/ladderStatus";

/**
 * The History page (the author, 2026-11-30): the story the site told before the
 * literature ladder, kept as it was published and marked as history.
 *
 *   - the argument in four chapters (lib/book.ts), on the front page from July
 *     to October 2026, which `/pillar/1` to `/pillar/4` used to carry and now
 *     redirect to;
 *   - the sealed nine-cell board and the one external result the site stated;
 *   - the live showcase the annotate page carried, whose old address
 *     redirects here too;
 *   - the annotation-first front page, published on 24 November 2026: its log
 *     and its plans (lib/history.ts);
 *   - the results and the laboratory arms the public store keeps from before the
 *     ladder's protocol, which the pages that list them mark History and link
 *     here;
 *   - the two lines about the toy the front page carried before the stage boards,
 *     word for word.
 *
 * Every heading and anchor names its section by what it holds, never by a date
 * (the author, 2026-11-30); the dates stay in the sections' text.
 *
 * The chapters are in English, as they were written (the book's language
 * policy, lib/book.ts); the page around them speaks the reader's language.
 */

export async function generateMetadata(): Promise<Metadata> {
  const t = await getTranslations("history");
  return { title: t("metaTitle"), description: t("metaDescription") };
}

const LINK =
  "text-[var(--primary)] underline decoration-[var(--border-strong)] decoration-1 underline-offset-2 hover:decoration-[var(--primary)]";
const SECTION_TITLE = "protea-eyebrow text-[12px] uppercase tracking-wide text-[var(--primary)]";
const SECTION = "mt-16 border-t border-[var(--border)] pt-10 scroll-mt-24";
const PROSE = "max-w-[44rem] font-serif text-[16.5px] leading-relaxed text-[var(--foreground)]";

export default async function HistoryPage() {
  const [t, tb, locale] = await Promise.all([getTranslations("history"), getTranslations("book"), getLocale()]);
  const day = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeZone: "UTC" });

  const contents: Array<[string, string]> = [
    ["chapters", t("chaptersTitle")],
    ["board", t("boardTitle")],
    ["showcase", t("showcaseTitle")],
    ["annotation-first-front-page", t("annotationFirstTitle")],
    ["results-before-the-ladder", t("keptResultsTitle")],
    ["toy-lines-before-the-boards", t("toyLinesTitle")],
  ];

  return (
    <article className="mx-auto max-w-4xl px-1 pb-16">
      <header className="max-w-[44rem] pt-2 sm:pt-6">
        <p className={SECTION_TITLE}>{t("eyebrow")}</p>
        <h1 className="mt-5 font-serif text-[1.8rem] font-normal leading-tight tracking-tight text-[var(--foreground)] sm:text-[2.2rem]">
          {t("title")}
        </h1>
        <p className="mt-6 font-serif text-[17px] leading-relaxed text-[var(--foreground)]">{t("lede")}</p>
        <p
          role="note"
          className="mt-6 rounded-r-md border-l-2 border-[var(--warning)] bg-[var(--surface)] px-4 py-3 text-[14px] leading-relaxed text-[var(--foreground)]"
        >
          {t.rich("notice", {
            front: (chunks) => (
              <Link href={`/${locale}`} className={LINK}>
                {chunks}
              </Link>
            ),
          })}
        </p>
        <nav aria-label={t("contentsLabel")} className="mt-8">
          <ol className="flex flex-wrap gap-x-6 gap-y-2 text-[14px]">
            {contents.map(([id, label]) => (
              <li key={id}>
                <a href={`#${id}`} className={LINK}>
                  {label}
                </a>
              </li>
            ))}
          </ol>
        </nav>
      </header>

      {/* 1. The argument in four chapters. */}
      <section id="chapters" aria-labelledby="history-chapters" className={SECTION}>
        <h2 id="history-chapters" className={SECTION_TITLE}>
          {t("chaptersTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("chaptersIntro")}</p>
        {locale !== "en" && tb("argumentInEnglish") && (
          <p className="mt-4 max-w-[44rem] text-[13px] italic text-[var(--muted)]">{tb("argumentInEnglish")}</p>
        )}
        <blockquote lang="en" className="mt-6 max-w-[44rem] border-l-2 border-[var(--primary)] pl-4 font-serif text-[16px] italic leading-relaxed text-[var(--muted)]">
          {THESIS_SENTENCE}
        </blockquote>

        {PILLARS.map((pillar) => (
          <section
            key={pillar.n}
            id={`chapter-${pillar.n}`}
            lang="en"
            aria-labelledby={`chapter-${pillar.n}-title`}
            className="mt-12 scroll-mt-24 border-t border-dashed border-[var(--border)] pt-8"
          >
            <p className="protea-eyebrow text-[11px] uppercase tracking-wide text-[var(--subtle)]">{pillar.eyebrow}</p>
            <h3
              id={`chapter-${pillar.n}-title`}
              className="mt-2 font-serif text-[1.45rem] font-normal leading-tight tracking-tight text-[var(--foreground)]"
            >
              {pillar.title}
            </h3>
            <h4 className="protea-eyebrow mt-6 text-[11px] uppercase tracking-wide text-[var(--muted)]">{tb("claim")}</h4>
            <p className="mt-2 max-w-[44rem] font-serif text-[16.5px] leading-[1.72] text-[var(--foreground)]">
              {pillar.claim}{" "}
              <ReceiptFootnote
                marker="R"
                receipt={pillar.receipt}
                receiptSecondary={pillar.receiptSecondary}
                operation={pillar.operation}
              />
            </p>
            <p className="mt-2 text-[12.5px] text-[var(--subtle)]">{tb("pullHint")}</p>
            <h4 className="protea-eyebrow mt-8 text-[11px] uppercase tracking-wide text-[var(--muted)]">{tb("evidence")}</h4>
            <div className="mt-3 max-w-[44rem]">
              <EvidenceTable data={pillar.evidence} />
            </div>
            {pillar.evidenceLabel && (
              <p className="mt-3 max-w-[44rem] border-l-2 border-[var(--danger)] pl-3 text-[13px] leading-relaxed text-[var(--danger)]">
                {pillar.evidenceLabel}
              </p>
            )}
            <h4 className="protea-eyebrow mt-8 text-[11px] uppercase tracking-wide text-[var(--danger)]">{tb("caveats")}</h4>
            <p className="mt-2 text-[13px] italic text-[var(--muted)]">{tb("caveatsIntro")}</p>
            <ul className="mt-3 max-w-[44rem] space-y-2.5">
              {pillar.caveats.map((caveat, i) => (
                <li key={i} className="grid grid-cols-[1rem_1fr] gap-x-3">
                  <span aria-hidden className="select-none font-mono text-[var(--danger)]">
                    -
                  </span>
                  <span className="text-[14.5px] leading-relaxed text-[var(--foreground)]">{caveat}</span>
                </li>
              ))}
            </ul>
          </section>
        ))}
      </section>

      {/* 2. The sealed board and the one external result the site stated. */}
      <section id="board" aria-labelledby="history-board" className={SECTION}>
        <h2 id="history-board" className={SECTION_TITLE}>
          {t("boardTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("boardIntro")}</p>
        <div className="mt-8 max-w-[34rem]">
          <NineCellGrid
            frameCaption={`${tb("boardHeading")} (${METRIC}, ${FRAME})`}
            italicLine={tb("nineCellItalic")}
            carriedLabel={tb("cellCarried")}
            frontierLabel={tb("cellFrontier")}
            explainer={tb("boardExplainer")}
            scrollHint={tb("boardScrollHint")}
          />
        </div>
        <p className={`mt-8 ${PROSE}`}>
          {t.rich("externalResult", {
            rank: EXTERNAL_RESULT.rank,
            teams: EXTERNAL_RESULT.teams,
            competition: EXTERNAL_RESULT.competition,
            competitionLink: (chunks) => (
              <a href={LINKS.competition} target="_blank" rel="noopener noreferrer" className={LINK}>
                {chunks}
              </a>
            ),
          })}
        </p>
      </section>

      {/* 3. The live showcase the annotate page carried. */}
      <section id="showcase" aria-labelledby="history-showcase" className={SECTION}>
        <h2 id="history-showcase" className={SECTION_TITLE}>
          {t("showcaseTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("showcaseBody")}</p>
        <p className="mt-4">
          <Link href={`/${locale}/instrument/evaluation`} className={`${LINK} text-[14px]`}>
            {t("showcaseNow")}
          </Link>
        </p>
      </section>

      {/* 4. The annotation-first front page, its log and its plans. */}
      <section
        id="annotation-first-front-page"
        aria-labelledby="history-annotation-first-front-page"
        className={SECTION}
      >
        {/* The section's earlier anchor, kept so that links to it still land here. */}
        <span id="november" aria-hidden="true" className="block scroll-mt-24" />
        <h2 id="history-annotation-first-front-page" className={SECTION_TITLE}>
          {t("annotationFirstTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("annotationFirstIntro")}</p>
        <div className="mt-8 grid grid-cols-1 gap-12 lg:grid-cols-2">
          <div>
            <h3 className="text-[14px] font-semibold text-[var(--foreground)]">{t("annotationFirstNews")}</h3>
            <ol className="mt-4 space-y-4">
              {ANNOTATION_FIRST_LOG.map((entry) => (
                <li key={entry.text.en} className="grid grid-cols-[6.5rem_minmax(0,1fr)] gap-4">
                  <time dateTime={entry.date} className="pt-0.5 text-[13px] tabular-nums text-[var(--subtle)]">
                    {day.format(new Date(`${entry.date}T00:00:00Z`))}
                  </time>
                  <p className="font-serif text-[15px] leading-relaxed text-[var(--foreground)]">
                    {inLocale(entry.text, locale)}
                  </p>
                </li>
              ))}
            </ol>
          </div>
          <div>
            <h3 className="text-[14px] font-semibold text-[var(--foreground)]">{t("annotationFirstPlans")}</h3>
            <ul className="mt-4 space-y-4">
              {ANNOTATION_FIRST_PLANS.map((plan) => (
                <li
                  key={plan.text.en}
                  className="border-l-2 border-[var(--border-strong)] pl-4 font-serif text-[15px] leading-relaxed text-[var(--muted)]"
                >
                  {inLocale(plan.text, locale)}
                </li>
              ))}
            </ul>
            <p className="mt-4 text-[13px] italic text-[var(--muted)]">{t("annotationFirstPlansSuperseded")}</p>
          </div>
        </div>
      </section>

      {/* 5. The results and the laboratory arms kept from before the ladder's protocol. */}
      <section id="results-before-the-ladder" aria-labelledby="history-results-before-the-ladder" className={SECTION}>
        <h2 id="history-results-before-the-ladder" className={SECTION_TITLE}>
          {t("keptResultsTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>
          {t("keptResultsBody", {
            results: RESULTS_BEFORE_THE_LADDER.count,
            window: RESULTS_BEFORE_THE_LADDER.windowLabel,
            first: day.format(new Date(`${RESULTS_BEFORE_THE_LADDER.firstDay}T00:00:00Z`)),
            last: day.format(new Date(`${RESULTS_BEFORE_THE_LADDER.lastDay}T00:00:00Z`)),
            arms: LABORATORY_ARMS_BEFORE_THE_LADDER.size,
          })}
        </p>
        <p className={`mt-4 ${PROSE}`}>{t("keptResultsMarked")}</p>
        <p className="mt-4 flex flex-wrap gap-x-6 gap-y-2 text-[14px]">
          <Link href={`/${locale}/instrument/evaluation/${RESULTS_BEFORE_THE_LADDER.windowId}`} className={LINK}>
            {t("keptResultsWindow", { window: RESULTS_BEFORE_THE_LADDER.windowLabel })}
          </Link>
          <Link href={`/${locale}/instrument/embeddings`} className={LINK}>
            {t("keptResultsArms")}
          </Link>
        </p>
      </section>

      {/* 6. The two lines about the toy the front page carried before the stage boards. */}
      <section id="toy-lines-before-the-boards" aria-labelledby="history-toy-lines-before-the-boards" className={SECTION}>
        <h2 id="history-toy-lines-before-the-boards" className={SECTION_TITLE}>
          {t("toyLinesTitle")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>
          {t.rich("toyLinesIntro", {
            from: day.format(new Date(`${TOY_LINES_BEFORE_THE_BOARDS.from}T00:00:00Z`)),
            revision: shortRevision(TOY_LINES_BEFORE_THE_BOARDS.revision),
            link: (chunks) => (
              <a
                href={revisionUrl(TOY_LINES_BEFORE_THE_BOARDS.revision)}
                target="_blank"
                rel="noopener noreferrer"
                className={`${LINK} font-mono text-[0.92em]`}
              >
                {chunks}
              </a>
            ),
          })}
        </p>
        <dl className="mt-6 max-w-[44rem] space-y-5">
          <div>
            <dt className="text-[14px] font-semibold text-[var(--foreground)]">{t("toyLinesNext")}</dt>
            <dd className="mt-2 border-l-2 border-[var(--border-strong)] pl-4 font-serif text-[15px] leading-relaxed text-[var(--muted)]">
              {inLocale(TOY_LINES_BEFORE_THE_BOARDS.next, locale)}
            </dd>
          </div>
          <div>
            <dt className="text-[14px] font-semibold text-[var(--foreground)]">{t("toyLinesLatest")}</dt>
            <dd className="mt-2 border-l-2 border-[var(--border-strong)] pl-4 font-serif text-[15px] leading-relaxed text-[var(--muted)]">
              {inLocale(TOY_LINES_BEFORE_THE_BOARDS.latest, locale)}
            </dd>
          </div>
        </dl>
      </section>

      <nav aria-label={t("backLabel")} className="mt-16 border-t border-[var(--border)] pt-8">
        <Link href={`/${locale}`} className={`${LINK} text-[14px]`}>
          {t("back")}
        </Link>
      </nav>
    </article>
  );
}
