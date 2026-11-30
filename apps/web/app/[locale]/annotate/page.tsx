import type { Metadata } from "next";
import { getLocale, getTranslations } from "next-intl/server";
import { AnnotateForm } from "@/components/AnnotateForm";
import { WhatTheToolRuns } from "@/components/WhatTheToolRuns";
import { QuietLink } from "@/components/AwaitingData";

/**
 * The annotation tool: paste sequences, watch the pipeline run, read the
 * predictions when they are ready. The front page is the thesis's story; this
 * is the tool it points to first.
 *
 * The live showcase this page used to carry (the best stored result, a maximum
 * over every evaluation whatever its window) is retired, and recorded on the
 * History page. In its place the page says what the tool runs (its model, its
 * depth, its donors and their release) and that no score is shown for it until
 * one of its runs is read under the literature ladder's protocol.
 */

export async function generateMetadata(): Promise<Metadata> {
  const t = await getTranslations("home");
  return { title: t("annotatePageTitle") };
}

export default async function AnnotatePage() {
  const [t, locale] = await Promise.all([getTranslations("home"), getLocale()]);

  return (
    <div className="mx-auto max-w-4xl px-1 pb-16">
      <header className="max-w-[44rem] pt-2 sm:pt-6">
        <p className="protea-eyebrow text-[12px] uppercase tracking-wide text-[var(--primary)]">PROTEA</p>
        <h1 className="mt-5 font-serif text-[1.8rem] font-normal leading-tight tracking-tight text-[var(--foreground)] sm:text-[2.2rem]">
          {t("annotatePageTitle")}
        </h1>
        <p className="mt-5 font-serif text-[17px] leading-relaxed text-[var(--foreground)]">{t("annotatePageLede")}</p>
      </header>

      <WhatTheToolRuns />

      <section id="annotate-form" className="mt-10 scroll-mt-24">
        <AnnotateForm />
      </section>

      <nav aria-label={t("annotatePageLinks")} className="mt-12 flex flex-wrap gap-x-7 gap-y-3 border-t border-[var(--border)] pt-8">
        <QuietLink href={`/${locale}/instrument/evaluation`}>{t("annotatePageEvaluation")}</QuietLink>
        <QuietLink href={`/${locale}`}>{t("annotatePageFront")}</QuietLink>
      </nav>
    </div>
  );
}
