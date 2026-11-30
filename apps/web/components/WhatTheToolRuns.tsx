"use client";

// What the annotate tool runs, said before a sequence is submitted.
//
// The page told a visitor that the tool transfers GO terms from a sequence's
// nearest annotated neighbours, and not with which model, how many neighbours,
// whose annotations or from which release; nor did it say that no reading of
// the tool exists under the literature ladder's protocol, so no score is shown
// for it. The choices are read from GET /annotate/configuration, which makes
// them by the functions POST /annotate makes them with, and runs nothing. When
// it cannot be read the block is left out rather than filled with guesses.

import { useEffect, useState } from "react";
import { useTranslations } from "next-intl";
import { getAnnotateConfiguration, type AnnotateConfiguration } from "@/lib/api";
import { modelName } from "@/lib/windowPanel";

/** Whether an answer is the configuration, and not some other body at the same address. */
function isConfiguration(found: unknown): found is AnnotateConfiguration {
  return (
    typeof found === "object" &&
    found !== null &&
    !Array.isArray(found) &&
    typeof (found as AnnotateConfiguration).depth === "number" &&
    typeof (found as AnnotateConfiguration).default_model_name === "string"
  );
}

export function WhatTheToolRuns() {
  const t = useTranslations("home");
  const [config, setConfig] = useState<AnnotateConfiguration | null>(null);

  useEffect(() => {
    let cancelled = false;
    getAnnotateConfiguration()
      .then((found) => {
        if (!cancelled && isConfiguration(found)) setConfig(found);
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, []);

  if (!config) return null;
  const configured = config.embedding_config;
  const model = configured
    ? configured.display_name || modelName(configured.model_name)
    : modelName(config.default_model_name);
  const donors = config.donors;
  return (
    <section
      aria-labelledby="annotate-tool-runs-title"
      className="mt-8 max-w-[44rem] rounded-lg border border-[var(--border)] px-5 py-4"
      data-testid="annotate-tool-runs"
    >
      <h2 id="annotate-tool-runs-title" className="text-[13px] font-semibold uppercase tracking-wide text-[var(--muted)]">
        {t("annotateToolTitle")}
      </h2>
      <ul className="mt-2 list-disc space-y-1 pl-5 text-[14px] leading-relaxed text-[var(--foreground)]">
        <li>{t("annotateToolModel", { model })}</li>
        <li>
          {t("annotateToolNeighbours", {
            depth: config.depth,
            itself: config.self_excluded ? "excluded" : "kept",
            cut: config.distance_threshold == null ? "none" : String(config.distance_threshold),
          })}
        </li>
        <li>
          {donors
            ? donors.published_at
              ? t("annotateToolDonors", {
                  source: donors.source.toUpperCase(),
                  release: donors.release ?? "?",
                  date: donors.published_at,
                })
              : t("annotateToolDonorsUndated", { source: donors.source.toUpperCase(), release: donors.release ?? "?" })
            : t("annotateToolNoDonors")}
        </li>
      </ul>
      <p className="mt-3 text-[13px] leading-relaxed text-[var(--muted)]">{t("annotateToolReceipt")}</p>
      <p className="mt-1 text-[13px] leading-relaxed text-[var(--muted)]">{t("annotateToolNoScore")}</p>
    </section>
  );
}
