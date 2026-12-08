import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { getTranslations } from "next-intl/server";
import { StageBoardView } from "@/components/stageBoard/StageBoardView";
import type { Translate } from "@/components/stageBoard/shared";
import { publishedBoard } from "@/lib/publishedBoards";

/**
 * One stage's board (lib/stageBoard.ts): generated from the stage's verified records by
 * the ladder driver, rendered here as it is. A toy reading decides nothing.
 */

type Params = { params: Promise<{ locale: string; stage: string }> };

export async function generateMetadata({ params }: Params): Promise<Metadata> {
  const { locale, stage } = await params;
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  const board = publishedBoard(stage);
  if (!board) return { title: t("indexMetaTitle") };
  return {
    title: t("metaTitle", { stage: board.stage }),
    description: t("metaDescription", { stage: board.stage, window: board.window.label }),
  };
}

export default async function StageBoardPage({ params }: Params) {
  const { locale, stage } = await params;
  const board = publishedBoard(stage);
  if (!board) notFound();
  const t = await getTranslations({ locale, namespace: "stageBoard" });
  const tModel = await getTranslations({ locale, namespace: "model" });
  return (
    <StageBoardView
      board={board}
      t={t as unknown as Translate}
      tModel={tModel as unknown as Translate}
      locale={locale}
    />
  );
}
