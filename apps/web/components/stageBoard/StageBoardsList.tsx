import Link from "next/link";
import type { StageBoard } from "@/lib/stageBoard";
import { CAPTION, LINK, PROSE, SECTION_TITLE, type Translate } from "./shared";

/** The boards published so far, the newest first, each with what it holds. */
export function StageBoardsList({ boards, t, locale }: { boards: StageBoard[]; t: Translate; locale: string }) {
  const day = new Intl.DateTimeFormat(locale, { dateStyle: "long", timeZone: "Europe/Madrid" });
  return (
    <article className="mx-auto max-w-4xl px-1 pb-16">
      <header className="max-w-[46rem] pt-2 sm:pt-6">
        <p className={SECTION_TITLE}>{t("eyebrow")}</p>
        <h1 className="mt-5 font-serif text-[1.8rem] font-normal leading-tight tracking-tight text-[var(--foreground)] sm:text-[2.1rem]">
          {t("indexTitle")}
        </h1>
        <p className={`mt-6 ${PROSE}`}>{t("indexLede")}</p>
      </header>
      {boards.length === 0 ? (
        <p className={`mt-10 ${CAPTION}`}>{t("indexEmpty")}</p>
      ) : (
        <ul className="mt-10 space-y-5">
          {boards.map((board) => (
            <li key={board.stage} className="border-l-2 border-[var(--success)] pl-4">
              <Link href={`/${locale}/ladder/stages/${board.stage}`} className={`${LINK} text-[16px]`}>
                {t("title", { stage: board.stage, window: board.window.label })}
              </Link>
              <p className={`mt-1 ${CAPTION}`}>
                {t("indexEntry", {
                  readings: board.readings.length,
                  comparisons: board.comparisons.length,
                  refusals: board.refusals.length,
                  date: day.format(new Date(board.generatedAt)),
                })}
              </p>
            </li>
          ))}
        </ul>
      )}
      <nav aria-label={t("backLabel")} className="mt-16 border-t border-[var(--border)] pt-8">
        <Link href={`/${locale}#front-read`} className={`${LINK} text-[14px]`}>
          {t("backToFront")}
        </Link>
      </nav>
    </article>
  );
}
