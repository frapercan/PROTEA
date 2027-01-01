import type { ReactNode } from "react";
import { revisionUrl, shortRevision } from "@/lib/ladderStatus";

/**
 * What the stage board's views share: the translator they are given, the page's
 * classes, and the small pieces every section uses. The views are plain functions of
 * the board and the translators, so the pages (server components) and the tests render
 * them alike; nothing here runs in the browser.
 */

export type Translate = {
  (key: string, values?: Record<string, string | number | Date>): string;
  rich(key: string, values?: Record<string, string | number | Date | ((chunks: ReactNode) => ReactNode)>): ReactNode;
};

export const LINK =
  "text-[var(--primary)] underline decoration-[var(--border-strong)] decoration-1 underline-offset-2 hover:decoration-[var(--primary)]";
export const SECTION_TITLE = "protea-eyebrow text-[12px] uppercase tracking-wide text-[var(--primary)]";
export const SECTION = "mt-14 border-t border-[var(--border)] pt-10 scroll-mt-24";
export const PROSE = "max-w-[46rem] text-[15px] leading-relaxed text-[var(--foreground)]";
export const CAPTION = "max-w-[46rem] text-[13px] leading-relaxed text-[var(--muted)]";
export const TABLE = "w-full border-collapse text-left text-[13px] tabular-nums";
export const HEAD_ROW = "border-b border-[var(--border-strong)] text-[12px] text-[var(--muted)]";
export const ROW = "border-b border-[var(--border)] align-top";
export const CELL = "py-2 pr-3";
export const NUMBER = "py-2 pr-3 text-right font-mono text-[12.5px]";

/** A code revision as people quote it, linked to the commit. */
export function Revision({ sha }: { sha: string }) {
  return (
    <a href={revisionUrl(sha)} target="_blank" rel="noopener noreferrer" className={`${LINK} font-mono text-[0.92em]`} title={sha}>
      {shortRevision(sha)}
    </a>
  );
}

/** A digest or an identifier, shortened, whole on hover and for a screen reader's copy. */
export function Digest({ value, length = 12 }: { value: string | null | undefined; length?: number }) {
  if (!value) return <span className="text-[var(--subtle)]">-</span>;
  return (
    <code className="font-mono text-[12px] text-[var(--muted)]" title={value}>
      {value.slice(0, length)}
    </code>
  );
}

/** The sentence every board carries, as a note that cannot be missed. */
export function DecidesNothing({ phrase, children }: { phrase: string; children: ReactNode }) {
  return (
    <p
      role="note"
      className="mt-6 max-w-[46rem] rounded-r-md border-l-2 border-[var(--warning)] bg-[var(--surface)] px-4 py-3 text-[14px] leading-relaxed text-[var(--foreground)]"
    >
      <strong className="font-semibold">{phrase}.</strong> {children}
    </p>
  );
}

/** A part of the stage by its name: the stage itself, its follow-up, or the follow-up's first attempt. */
export function partName(t: Translate, stage: string, part: string): string {
  if (part === stage) return t("parts.stage", { stage });
  if (part === "follow-up") return t("parts.followUp");
  if (part === "follow-up, first attempt") return t("parts.firstAttempt");
  return part;
}
