import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { getTranslations } from "next-intl/server";
import { StageReadingView } from "@/components/stageBoard/StageReadingView";
import type { Translate } from "@/components/stageBoard/shared";
import { publishedBoard } from "@/lib/publishedBoards";

/** One reading of a stage's board: its nine cells, means, strata margins and identifiers. */

type Params = { params: Promise<{ locale: string; stage: string; reading: string }> };

function find(stage: string, slug: string) {
  const board = publishedBoard(stage);
  const reading = board?.readings.find((r) => r.slug === slug);
  return board && reading ? { board, reading } : null;
}

export async function generateMetadata({ params }: Params): Promise<Metadata> {
  const { locale, stage, reading: slug } = await params;
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  const found = find(stage, slug);
  if (!found) return { title: t("indexMetaTitle") };
  return {
    title: t("reading.metaTitle", { reading: found.reading.name, stage: found.board.stage }),
    description: t("reading.metaDescription", { reading: found.reading.name, stage: found.board.stage, window: found.board.window.label }),
  };
}

export default async function StageReadingPage({ params }: Params) {
  const { locale, stage, reading: slug } = await params;
  const found = find(stage, slug);
  if (!found) notFound();
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  const tModel = await getTranslations({ locale, namespace: "model" });
  return (
    <StageReadingView
      board={found.board}
      reading={found.reading}
      t={t as unknown as Translate}
      tModel={tModel as unknown as Translate}
      locale={locale}
    />
  );
}
