import Link from "next/link";
import { useLocale, useTranslations } from "next-intl";

/**
 * The mark a result or a laboratory arm kept from before the literature ladder's
 * protocol carries wherever it is listed (lib/history.ts, the author's word of
 * 2026-12-08: label it History, keep it visible). It links to the History page's
 * section that says what these are.
 */
export function HistoryMark() {
  const t = useTranslations("history");
  const locale = useLocale();
  return (
    <Link
      href={`/${locale}/history#results-before-the-ladder`}
      title={t("markTitle")}
      className="inline-flex items-center whitespace-nowrap rounded-full border border-amber-300 bg-amber-50 px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-amber-800 hover:bg-amber-100"
    >
      {t("mark")}
    </Link>
  );
}
