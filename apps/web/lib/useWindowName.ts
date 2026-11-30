"use client";

// A window's name in the reader's language: "211 -> 227, selection, toy sample of
// 2,116 targets". The parts are lib/windowLabel's; the words are the catalogue's.

import { useTranslations } from "next-intl";
import type { WindowLabelParts } from "@/lib/windowLabel";

export function useWindowName(): (parts: WindowLabelParts) => string {
  const t = useTranslations("evaluation.window");
  return (p) => {
    const ends = p.from && p.to ? `${p.from} -> ${p.to}` : t("unknownEnds");
    const population =
      p.targets == null
        ? t("unknownTargets")
        : p.sampled
          ? t("toySample", { count: p.targets })
          : t("targets", { count: p.targets });
    return t("label", { ends, role: t(`roles.${p.use}`), population });
  };
}
