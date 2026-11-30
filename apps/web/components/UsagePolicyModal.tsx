"use client";

import { useCallback, useEffect, useId, useState, useSyncExternalStore } from "react";
import { useSearchParams } from "next/navigation";
import { useTranslations } from "next-intl";
import { useFocusTrap } from "@/lib/useFocusTrap";
import { POLICY_ACCEPTED_EVENT, acceptPolicy, policyAccepted } from "@/lib/usagePolicy";

const SECTION_KEYS = [
  "identification",
  "asIs",
  "dataHandling",
  "privacyLog",
  "license",
  "responsibleUse",
  "bugReport",
] as const;

type SectionKey = (typeof SECTION_KEYS)[number];

const LICENSE_URL = "https://github.com/frapercan/PROTEA/blob/develop/LICENSE";
const ISSUES_URL = "https://github.com/frapercan/PROTEA/issues";

function subscribe(onChange: () => void): () => void {
  window.addEventListener(POLICY_ACCEPTED_EVENT, onChange);
  window.addEventListener("storage", onChange);
  return () => {
    window.removeEventListener(POLICY_ACCEPTED_EVENT, onChange);
    window.removeEventListener("storage", onChange);
  };
}

/**
 * The usage policy: a notice shown once, and the full text on request.
 *
 * It was a forced, full-screen gate on every page a first-time visitor opened,
 * deep links included, so a reader following a link to a window's panel met a
 * legal wall before the panel (found on 2026-11-30, and on 2026-10-07 before
 * it). The policy exists to be read before someone submits a sequence, and the
 * annotation form now takes the acceptance there, next to its submit button.
 * Everywhere else a first-time visitor gets one line at the foot of the page,
 * which never covers the content and goes away for good once dismissed.
 *
 * The full text opens on `?policy=1` (the "Terms and privacy" links) or from the
 * notice, and closes with its close button or Escape. `?demo=1` takes the
 * acceptance silently, for a live presentation.
 */
export function UsagePolicyModal() {
  const t = useTranslations("components.usagePolicyModal");
  const titleId = useId();
  const searchParams = useSearchParams();
  const requested = searchParams?.get("policy") === "1";
  const isDemo = searchParams?.get("demo") === "1";

  // Accepted on the server's render, so the first paint never carries the
  // notice; the browser's answer replaces it after hydration.
  const accepted = useSyncExternalStore(subscribe, policyAccepted, () => true);

  // The text opened from the notice, and a requested text the reader closed.
  const [openedFromNotice, setOpenedFromNotice] = useState(false);
  const [closedRequest, setClosedRequest] = useState<string | null>(null);
  const requestKey = requested ? (searchParams?.toString() ?? "policy=1") : null;
  const dialogOpen = openedFromNotice || (requestKey !== null && closedRequest !== requestKey);

  useEffect(() => {
    if (isDemo && !policyAccepted()) acceptPolicy();
  }, [isDemo]);

  const close = useCallback(() => {
    setOpenedFromNotice(false);
    setClosedRequest(requestKey);
  }, [requestKey]);

  const accept = useCallback(() => {
    acceptPolicy();
    close();
  }, [close]);

  const dialogRef = useFocusTrap<HTMLDivElement>(dialogOpen, close);

  const renderBody = (key: SectionKey) => {
    const link = (href: string) => {
      function PolicyLink(chunks: React.ReactNode) {
        return (
          <a href={href} target="_blank" rel="noopener noreferrer" className="text-blue-700 underline hover:text-blue-900">
            {chunks}
          </a>
        );
      }
      return PolicyLink;
    };
    if (key === "license") return t.rich(`${key}.body`, { license: link(LICENSE_URL), issues: link(ISSUES_URL) });
    if (key === "bugReport" || key === "responsibleUse") return t.rich(`${key}.body`, { issues: link(ISSUES_URL) });
    return t(`${key}.body`);
  };

  return (
    <>
      {!accepted && !dialogOpen && (
        <div
          role="region"
          aria-label={t("notice.label")}
          className="fixed inset-x-3 bottom-3 z-40 mx-auto max-w-3xl rounded-xl border border-stone-200 bg-white/95 px-4 py-3 shadow-lg backdrop-blur sm:inset-x-6"
        >
          <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <p className="text-[13.5px] leading-relaxed text-stone-700">{t("notice.body")}</p>
            <div className="flex shrink-0 items-center gap-2">
              <button
                type="button"
                onClick={() => setOpenedFromNotice(true)}
                className="rounded-lg px-3 py-2 text-[13px] font-medium text-blue-800 underline decoration-stone-300 underline-offset-2 hover:decoration-blue-800"
              >
                {t("notice.read")}
              </button>
              <button
                type="button"
                onClick={acceptPolicy}
                className="rounded-lg bg-blue-800 px-4 py-2 text-[13px] font-semibold text-white hover:bg-blue-900"
              >
                {t("notice.dismiss")}
              </button>
            </div>
          </div>
        </div>
      )}

      {dialogOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 backdrop-blur-sm" onClick={close}>
          <div
            ref={dialogRef}
            role="dialog"
            aria-modal="true"
            aria-labelledby={titleId}
            onClick={(e) => e.stopPropagation()}
            className="relative mx-4 flex max-h-[85dvh] w-full max-w-lg flex-col rounded-xl bg-white shadow-2xl"
          >
            <div className="flex flex-shrink-0 items-start justify-between gap-4 border-b px-6 py-4">
              <div>
                <h2 id={titleId} className="text-lg font-semibold text-slate-900">
                  {t("title")}
                </h2>
                <p className="mt-0.5 text-sm text-slate-500">{t("subtitle")}</p>
              </div>
              <button
                type="button"
                onClick={close}
                aria-label={t("close")}
                className="-mr-2 flex h-9 w-9 items-center justify-center rounded-lg text-slate-500 hover:bg-slate-100 hover:text-slate-900"
              >
                <svg className="h-4 w-4" fill="none" stroke="currentColor" strokeWidth="2" viewBox="0 0 24 24" aria-hidden>
                  <path strokeLinecap="round" strokeLinejoin="round" d="M6 6l12 12M18 6L6 18" />
                </svg>
              </button>
            </div>

            <div className="space-y-4 overflow-y-auto px-6 py-5">
              {SECTION_KEYS.map((key) => (
                <section key={key}>
                  <h3 className="text-sm font-semibold text-slate-900">{t(`${key}.heading`)}</h3>
                  <p className="mt-1 text-sm text-slate-700">{renderBody(key)}</p>
                </section>
              ))}
            </div>

            <div className="flex flex-shrink-0 items-center justify-between gap-3 border-t bg-white px-6 pb-4 pt-3">
              <span className="text-xs text-slate-500">{t("lastUpdated")}</span>
              <button
                type="button"
                onClick={accept}
                className="rounded-lg bg-blue-700 px-5 py-2 text-sm font-medium text-white transition-colors hover:bg-blue-800"
              >
                {t("accept")}
              </button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
