import type { Metadata } from "next";
import { getTranslations } from "next-intl/server";
import { StageBoardsList } from "@/components/stageBoard/StageBoardsList";
import type { Translate } from "@/components/stageBoard/shared";
import { publishedBoards } from "@/lib/publishedBoards";

/**
 * The stage boards of the literature ladder's toy, the newest first (the author,
 * 2026-12-08: a board per stage, from verified records only).
 */

export async function generateMetadata({ params }: { params: Promise<{ locale: string }> }): Promise<Metadata> {
  const { locale } = await params;
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  return { title: t("indexMetaTitle"), description: t("indexMetaDescription") };
}

export default async function StageBoardsPage({ params }: { params: Promise<{ locale: string }> }) {
  const { locale } = await params;
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  return <StageBoardsList boards={publishedBoards()} t={t as unknown as Translate} locale={locale} />;
}
