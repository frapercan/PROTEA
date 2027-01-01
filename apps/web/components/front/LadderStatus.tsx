import { getLocale, getTranslations } from "next-intl/server";
import {
  LADDER_STATUS,
  SEMANTIC_MODEL,
  isBuilt,
  ladderCounts,
  pullRequestUrl,
  toyStages,
  type StageState,
} from "@/lib/ladderStatus";

/**
 * Where each rung of the literature ladder stands: built (its method runs
 * inside the platform on develop), read on the toy windows, read on the full
 * corpus. Driven by `lib/ladderStatus.json` alone; a server component, no
 * client code.
 */

const STATE_STYLE: Record<StageState, string> = {
  read: "border-[var(--success)] text-[var(--success)]",
  running: "border-[var(--warning)] text-[var(--warning)]",
  not_started: "border-[var(--border-strong)] text-[var(--subtle)]",
};

const LINK =
  "text-[var(--primary)] underline decoration-[var(--border-strong)] decoration-1 underline-offset-2 hover:decoration-[var(--primary)]";

function Chip({ state, children }: { state: StageState; children: React.ReactNode }) {
  return (
    <span
      className={`inline-flex items-center whitespace-nowrap rounded-full border px-2 py-0.5 text-[11.5px] leading-tight ${STATE_STYLE[state]}`}
    >
      {children}
    </span>
  );
}

export async function LadderStatus() {
  const [t, tModel, locale] = await Promise.all([
    getTranslations("ladder"),
    getTranslations("model"),
    getLocale(),
  ]);
  const { rungs, asOf, semanticModelVersion } = LADDER_STATUS;
  const counts = ladderCounts(rungs);
  const day = new Intl.DateTimeFormat(locale, { dateStyle: "long", timeZone: "UTC" }).format(
    new Date(`${asOf}T00:00:00Z`),
  );

  // A rung read outside the driver's stages names none; its note says how it was read.
  const stateLabel = (state: StageState, stage?: string) =>
    state === "read"
      ? stage
        ? t("states.read", { stage })
        : t("states.readWithoutStage")
      : state === "running"
        ? t("states.running", { stage: stage ?? "" })
        : t("states.notStarted");

  return (
    <div>
      <p className="max-w-[46rem] text-[14px] leading-relaxed text-[var(--muted)]">
        {t("summary", {
          total: counts.total,
          built: counts.built,
          toy: counts.readOnToy,
          running: counts.runningOnToy,
          corpus: counts.readOnCorpus,
        })}
      </p>
      <div className="mt-5 overflow-x-auto">
        <table className="w-full min-w-[40rem] border-collapse text-left text-[14px]">
          <caption className="sr-only">{t("tableCaption")}</caption>
          <thead>
            <tr className="border-b border-[var(--border-strong)] text-[12px] text-[var(--muted)]">
              <th scope="col" className="w-14 py-2 pr-3 font-semibold">
                {t("columns.position")}
              </th>
              <th scope="col" className="py-2 pr-3 font-semibold">
                {t("columns.method")}
              </th>
              <th scope="col" className="py-2 pr-3 font-semibold">
                {t("columns.built")}
              </th>
              <th scope="col" className="py-2 pr-3 font-semibold">
                {t("columns.toy")}
              </th>
              <th scope="col" className="py-2 font-semibold">
                {t("columns.corpus")}
              </th>
            </tr>
          </thead>
          <tbody>
            {rungs.map((rung) => (
              <tr key={rung.concept} className="border-b border-[var(--border)] align-top">
                <th scope="row" className="py-2.5 pr-3 font-mono text-[13px] font-normal text-[var(--muted)]">
                  {rung.position}
                </th>
                <td className="py-2.5 pr-3">
                  <span className="text-[var(--foreground)]">{tModel(rung.concept)}</span>
                  {rung.family && (
                    <span className="mt-0.5 block text-[12px] text-[var(--subtle)]">
                      {t(`families.${rung.family}`)}
                    </span>
                  )}
                </td>
                <td className="py-2.5 pr-3">
                  {isBuilt(rung) ? (
                    <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
                      <Chip state="read">{t("states.built")}</Chip>
                      <span className="text-[12px]">
                        {rung.builtBy.map((n, i) => (
                          <span key={n}>
                            {i > 0 && ", "}
                            <a href={pullRequestUrl(n)} target="_blank" rel="noopener noreferrer" className={LINK}>
                              #{n}
                            </a>
                          </span>
                        ))}
                      </span>
                    </span>
                  ) : (
                    <Chip state="not_started">{t("states.notBuilt")}</Chip>
                  )}
                </td>
                <td className="py-2.5 pr-3">
                  <Chip state={rung.toy.state}>{stateLabel(rung.toy.state, toyStages(rung).join(", "))}</Chip>
                  {rung.toy.note && (
                    <span className="mt-1 block text-[12px] text-[var(--subtle)]">{t(`notes.${rung.toy.note}`)}</span>
                  )}
                </td>
                <td className="py-2.5">
                  <Chip state={rung.corpus.state}>{stateLabel(rung.corpus.state)}</Chip>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="mt-3 max-w-[46rem] text-[12.5px] leading-relaxed text-[var(--subtle)]">
        {t.rich("caption", {
          date: day,
          version: semanticModelVersion,
          model: (chunks) => (
            <a href={SEMANTIC_MODEL} target="_blank" rel="noopener noreferrer" className={LINK}>
              {chunks}
            </a>
          ),
        })}
      </p>
    </div>
  );
}
