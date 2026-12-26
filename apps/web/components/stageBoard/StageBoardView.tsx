import Link from "next/link";
import {
  ASPECTS,
  CELLS,
  SETTINGS,
  figure,
  readingsByRung,
  signed,
  uniprotUrl,
  verdictCounts,
  type StageBoard,
  type StageComparison,
  type StagePick,
  type StageRefusal,
  type StageReading,
} from "@/lib/stageBoard";
import {
  CAPTION,
  CELL,
  DecidesNothing,
  Digest,
  HEAD_ROW,
  LINK,
  NUMBER,
  PROSE,
  ROW,
  Revision,
  SECTION,
  SECTION_TITLE,
  TABLE,
  partName,
  type Translate,
} from "./shared";

/**
 * A stage's board, rendered from its JSON (lib/stageBoard.ts): how the stage ran, every
 * reading with its means and n, the paired comparisons with their verdicts, the refusals
 * as refusals, the picks with their fitting images, the failure review's summary with
 * its sha256, and the records it was generated from.
 */

const SECTIONS = ["provenance", "readings", "comparisons", "refusals", "picks", "review", "sources", "metrics"] as const;

/** A reading's kind, by its message key. */
export const KIND_KEY: Record<string, string> = {
  reading: "reading",
  "sub-source": "subSource",
  maximum: "maximum",
  guarantee: "guarantee",
};

const VERDICT_STYLE: Record<string, string> = {
  for: "border-[var(--success)] text-[var(--success)]",
  against: "border-[var(--danger,#b91c1c)] text-[var(--danger,#b91c1c)]",
  underpowered: "border-[var(--border-strong)] text-[var(--muted)]",
  below_effect: "border-[var(--border-strong)] text-[var(--muted)]",
};

function Verdict({ t, verdict }: { t: Translate; verdict: string }) {
  return (
    <span
      className={`inline-flex whitespace-nowrap rounded-full border px-2 py-0.5 text-[11.5px] leading-tight ${VERDICT_STYLE[verdict] ?? "border-[var(--border-strong)] text-[var(--muted)]"}`}
    >
      {t(`verdicts.${verdict}`)}
    </span>
  );
}

function readingHref(locale: string, board: StageBoard, reading: StageReading): string {
  return `/${locale}/ladder/stages/${board.stage}/readings/${reading.slug}`;
}

export function StageBoardView({
  board,
  t,
  tModel,
  locale,
}: {
  board: StageBoard;
  t: Translate;
  tModel: Translate;
  locale: string;
}) {
  const day = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeStyle: "short", timeZone: "Europe/Madrid" });
  const when = (iso: string) => day.format(new Date(iso));
  const number = new Intl.NumberFormat(locale);
  const { window } = board;

  return (
    <article className="mx-auto max-w-6xl px-1 pb-16">
      <header className="max-w-[46rem] pt-2 sm:pt-6">
        <p className={SECTION_TITLE}>{t("eyebrow")}</p>
        <h1 className="mt-5 font-serif text-[1.8rem] font-normal leading-tight tracking-tight text-[var(--foreground)] sm:text-[2.1rem]">
          {t("title", { stage: board.stage, window: window.label })}
        </h1>
        <DecidesNothing phrase={board.decidesNothing}>
          {t("decidesNothing", { n: window.n, window: window.label })}
        </DecidesNothing>
        <p className={`mt-5 ${CAPTION}`}>{t("generated", { date: when(board.generatedAt) })}</p>
        <nav aria-label={t("contentsLabel")} className="mt-6">
          <ol className="flex flex-wrap gap-x-6 gap-y-2 text-[14px]">
            {SECTIONS.map((id) => (
              <li key={id}>
                <a href={`#${id}`} className={LINK}>
                  {t(`sections.${id}`)}
                </a>
              </li>
            ))}
          </ol>
        </nav>
      </header>

      {/* How the stage ran: its parts, their deploys and revisions, its jobs and its exit check. */}
      <section id="provenance" aria-labelledby="board-provenance" className={SECTION}>
        <h2 id="board-provenance" className={SECTION_TITLE}>
          {t("sections.provenance")}
        </h2>
        <div className="mt-6 overflow-x-auto">
          <table className={`${TABLE} min-w-[44rem]`}>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("parts.columns.part")}</th>
                <th scope="col" className={CELL}>{t("parts.columns.deploy")}</th>
                <th scope="col" className={CELL}>{t("parts.columns.revision")}</th>
                <th scope="col" className={CELL}>{t("parts.columns.ran")}</th>
                <th scope="col" className={CELL}>{t("parts.columns.jobs")}</th>
              </tr>
            </thead>
            <tbody>
              {board.parts.map((part) => (
                <tr key={part.part} className={ROW}>
                  <th scope="row" className={`${CELL} font-normal text-[var(--foreground)]`}>
                    {partName(t, board.stage, part.part)}
                  </th>
                  <td className={`${CELL} font-mono text-[12.5px]`}>{part.deploy}</td>
                  <td className={CELL}>
                    <Revision sha={part.revision} />
                  </td>
                  <td className={`${CELL} text-[var(--muted)]`}>
                    {t("parts.ran", { start: when(part.startedAt), end: when(part.endedAt) })}
                  </td>
                  <td className={CELL}>
                    <span className="block">
                      {Object.entries(part.byStatus)
                        .map(([status, count]) => t("parts.byStatus", { status, count }))
                        .join(", ")}
                    </span>
                    {part.planned ? (
                      <span className="mt-0.5 block text-[12px] text-[var(--subtle)]">
                        {t("parts.planned", { jobs: part.planned.jobs, basis: part.planned.basis })}
                      </span>
                    ) : null}
                    {part.firstAttemptSetAside ? (
                      <span className="mt-0.5 block text-[12px] text-[var(--subtle)]">
                        {t("parts.setAside", { jobs: part.firstAttemptSetAside.jobs, job: part.firstAttemptSetAside.stoppedOnJob })}
                      </span>
                    ) : null}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <details className="mt-5 max-w-[46rem]">
          <summary className="cursor-pointer text-[14px] text-[var(--foreground)]">
            {t(board.exitCheck.passed ? "parts.exitPassed" : "parts.exitNotPassed", {
              passed: board.exitCheck.items.filter((i) => i.ok).length,
              total: board.exitCheck.items.length,
            })}
          </summary>
          <ul className="mt-3 space-y-1 text-[13px] text-[var(--muted)]">
            {board.exitCheck.items.map((item) => (
              <li key={`${item.part}-${item.name}`}>
                <span aria-hidden className={item.ok ? "text-[var(--success)]" : "text-[var(--warning)]"}>
                  {item.ok ? "✓" : "✗"}
                </span>{" "}
                {item.name} <span className="text-[var(--subtle)]">({item.part})</span>
              </li>
            ))}
          </ul>
        </details>
      </section>

      {/* Every reading, by rung: its weighted Fmax means with n, the flat mean labelled flat. */}
      <section id="readings" aria-labelledby="board-readings" className={SECTION}>
        <h2 id="board-readings" className={SECTION_TITLE}>
          {t("sections.readings")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("readings.intro", { readings: board.readings.length })}</p>
        <div className="mt-6 overflow-x-auto">
          <table className={`${TABLE} min-w-[52rem]`}>
            <caption className={`mb-3 text-left ${CAPTION}`}>{t("readings.caption")}</caption>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("readings.columns.reading")}</th>
                <th scope="col" className={CELL}>{t("readings.columns.readIn")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("readings.columns.all", { n: window.n })}</th>
                {SETTINGS.map((s) => (
                  <th key={s} scope="col" className={`${CELL} text-right`}>
                    {t("readings.columns.setting", { setting: s, n: window.nBySetting[s] })}
                  </th>
                ))}
                <th scope="col" className={`${CELL} text-right`}>{t("readings.columns.flat")}</th>
              </tr>
            </thead>
            {readingsByRung(board).map(({ rung, readings }) => (
              <tbody key={rung.concept}>
                <tr className="border-b border-[var(--border)] bg-[var(--surface)]">
                  <th scope="rowgroup" colSpan={7} className="py-2 pr-3 text-[12.5px] font-semibold text-[var(--foreground)]">
                    {t("readings.rung", { position: rung.position, name: tModel(rung.concept) })}
                  </th>
                </tr>
                {readings.map((reading) => {
                  const means = reading.means.fmax_w;
                  return (
                    <tr key={reading.key} className={ROW}>
                      <th scope="row" className={`${CELL} font-normal`}>
                        <Link href={readingHref(locale, board, reading)} className={`${LINK} font-mono text-[12.5px]`}>
                          {reading.name}
                        </Link>
                        <span className="mt-0.5 block text-[12px] text-[var(--subtle)]">
                          {t(`readings.kinds.${KIND_KEY[reading.kind] ?? "reading"}`)}
                          {reading.label ? ` · ${reading.label}` : ""}
                        </span>
                      </th>
                      <td className={`${CELL} text-[var(--muted)]`}>{partName(t, board.stage, reading.readIn)}</td>
                      <td className={`${NUMBER} font-semibold`}>{figure(means.all.mean)}</td>
                      {SETTINGS.map((s) => (
                        <td key={s} className={NUMBER}>
                          {figure(means[s].mean)}
                        </td>
                      ))}
                      <td className={`${NUMBER} text-[var(--muted)]`}>{figure(means.flatMean)}</td>
                    </tr>
                  );
                })}
              </tbody>
            ))}
          </table>
        </div>
      </section>

      {/* The paired comparisons, each with its payload's digest and its verdict under the adoption rule. */}
      <section id="comparisons" aria-labelledby="board-comparisons" className={SECTION}>
        <h2 id="board-comparisons" className={SECTION_TITLE}>
          {t("sections.comparisons")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>
          {t("comparisons.intro", { read: board.comparisons.length, ...verdictTotals(board) })}
        </p>
        <p className={`mt-3 ${CAPTION}`}>{t("comparisons.caption")}</p>
        <ul className="mt-6 space-y-3">
          {board.comparisons.map((comparison) => (
            <ComparisonItem key={comparison.key} t={t} board={board} comparison={comparison} />
          ))}
        </ul>
      </section>

      {/* Refusals stay refusals: what refused, and what came of it. */}
      <section id="refusals" aria-labelledby="board-refusals" className={SECTION}>
        <h2 id="board-refusals" className={SECTION_TITLE}>
          {t("sections.refusals")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("refusals.intro", { refusals: board.refusals.length })}</p>
        <ul className="mt-6 space-y-4">
          {board.refusals.map((refusal) => (
            <RefusalItem key={`${refusal.part}-${refusal.label}`} t={t} board={board} refusal={refusal} />
          ))}
        </ul>
      </section>

      {/* The picks: the candidates' fitting images, the rule, the confirmation. */}
      <section id="picks" aria-labelledby="board-picks" className={SECTION}>
        <h2 id="board-picks" className={SECTION_TITLE}>
          {t("sections.picks")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("picks.intro")}</p>
        <div className="mt-6 space-y-10">
          {board.picks.map((pick) => (
            <PickItem key={pick.choice} t={t} board={board} pick={pick} number={number} />
          ))}
        </div>
      </section>

      {/* The failure reviews, in summary, each named by its sha256. */}
      <section id="review" aria-labelledby="board-review" className={SECTION}>
        <h2 id="board-review" className={SECTION_TITLE}>
          {t("sections.review")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("review.intro")}</p>
        {board.failureReviews.map((review) => (
          <div key={review.record} className="mt-8">
            <h3 className="text-[15px] font-semibold text-[var(--foreground)]">{review.title}</h3>
            <p className={`mt-1 ${CAPTION}`}>
              {t("review.digest")} <Digest value={review.sha256} length={64} />
            </p>
            <h4 className="mt-5 text-[13px] font-semibold uppercase tracking-wide text-[var(--muted)]">{t("review.findings")}</h4>
            <ol className="mt-3 max-w-[46rem] space-y-4">
              {review.findings.map((finding) => (
                <li key={finding.order} className="border-l-2 border-[var(--border-strong)] pl-4 text-[14px] leading-relaxed">
                  <p>
                    <strong className="font-semibold">{finding.title}.</strong> {finding.lead}
                  </p>
                  {finding.points.length > 0 ? (
                    <ul className="mt-2 list-disc space-y-1 pl-5 text-[13.5px] text-[var(--muted)]">
                      {finding.points.map((point) => (
                        <li key={point}>{point}</li>
                      ))}
                    </ul>
                  ) : null}
                </li>
              ))}
            </ol>
            <h4 className="mt-6 text-[13px] font-semibold uppercase tracking-wide text-[var(--muted)]">{t("review.worked")}</h4>
            <div className="mt-3 overflow-x-auto">
              <table className={`${TABLE} min-w-[44rem]`}>
                <thead>
                  <tr className={HEAD_ROW}>
                    <th scope="col" className={CELL}>{t("review.columns.protein")}</th>
                    <th scope="col" className={CELL}>{t("review.columns.cell")}</th>
                    <th scope="col" className={CELL}>{t("review.columns.criterion")}</th>
                    <th scope="col" className={CELL}>{t("review.columns.cause")}</th>
                  </tr>
                </thead>
                <tbody>
                  {review.workedProteins.map((protein) => (
                    <tr key={protein.order} className={ROW}>
                      <th scope="row" className={`${CELL} font-normal`}>
                        <a href={uniprotUrl(protein.accession)} target="_blank" rel="noopener noreferrer" className={`${LINK} font-mono`}>
                          {protein.accession}
                        </a>
                      </th>
                      <td className={`${CELL} font-mono text-[12.5px]`}>{protein.cell}</td>
                      <td className={`${CELL} text-[var(--muted)]`}>
                        {protein.criterion ?? "-"}
                        {protein.matches !== null ? (
                          <span className="block text-[12px] text-[var(--subtle)]">{t("review.matches", { matches: protein.matches })}</span>
                        ) : null}
                      </td>
                      <td className={CELL}>{protein.cause ?? "-"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <h4 className="mt-6 text-[13px] font-semibold uppercase tracking-wide text-[var(--muted)]">{t("review.levers")}</h4>
            <ol className="mt-3 max-w-[46rem] space-y-2 text-[14px] leading-relaxed">
              {review.levers.map((lever) => (
                <li key={lever.rank} className="flex gap-3">
                  <span className="w-6 shrink-0 text-right font-mono text-[12.5px] text-[var(--subtle)]">{lever.rank}.</span>
                  <span>{lever.title}</span>
                </li>
              ))}
            </ol>
          </div>
        ))}
      </section>

      {/* The records the board was generated from, each by its sha256, and the windows it names. */}
      <section id="sources" aria-labelledby="board-sources" className={SECTION}>
        <h2 id="board-sources" className={SECTION_TITLE}>
          {t("sections.sources")}
        </h2>
        <p className={`mt-5 ${PROSE}`}>{t("sources.intro")}</p>
        <div className="mt-6 overflow-x-auto">
          <table className={`${TABLE} min-w-[40rem]`}>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("sources.columns.record")}</th>
                <th scope="col" className={CELL}>{t("sources.columns.role")}</th>
                <th scope="col" className={CELL}>{t("sources.columns.sha256")}</th>
              </tr>
            </thead>
            <tbody>
              {board.sources.map((source) => (
                <tr key={source.record} className={ROW}>
                  <th scope="row" className={`${CELL} font-mono text-[12.5px] font-normal`}>{source.record}</th>
                  <td className={`${CELL} text-[var(--muted)]`}>{source.role}</td>
                  <td className={CELL}>
                    <Digest value={source.sha256} length={64} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p className={`mt-5 ${CAPTION}`}>
          {t("sources.windows", {
            window: window.label,
            windowId: window.id,
            fitting: board.fittingWindows.map((w) => w.label).join(", "),
          })}
        </p>
      </section>

      {/* What each metric is, as the generator states it. */}
      <section id="metrics" aria-labelledby="board-metrics" className={SECTION}>
        <h2 id="board-metrics" className={SECTION_TITLE}>
          {t("sections.metrics")}
        </h2>
        <p className={`mt-5 ${CAPTION}`}>{t("metricsIntro")}</p>
        <dl className="mt-5 max-w-[46rem] space-y-3 text-[14px] leading-relaxed">
          {Object.entries(board.metrics).map(([name, definition]) => (
            <div key={name}>
              <dt className="font-mono text-[13px] font-semibold text-[var(--foreground)]">{name}</dt>
              <dd className="text-[var(--muted)]">{definition}</dd>
            </div>
          ))}
        </dl>
      </section>

      <nav aria-label={t("backLabel")} className="mt-16 border-t border-[var(--border)] pt-8">
        <Link href={`/${locale}/ladder/stages`} className={`${LINK} text-[14px]`}>
          {t("allBoards")}
        </Link>
      </nav>
    </article>
  );
}

function verdictTotals(board: StageBoard): { for: number; against: number; underpowered: number; belowEffect: number } {
  const counts = verdictCounts(board);
  return {
    for: counts.for ?? 0,
    against: counts.against ?? 0,
    underpowered: counts.underpowered ?? 0,
    belowEffect: counts.below_effect ?? 0,
  };
}

function ComparisonItem({ t, board, comparison }: { t: Translate; board: StageBoard; comparison: StageComparison }) {
  const name = comparison.label ?? comparison.key;
  return (
    <li className="rounded-lg border border-[var(--border)] bg-[var(--surface)] px-4 py-3">
      <details>
        <summary className="cursor-pointer">
          <span className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
            <Verdict t={t} verdict={comparison.verdict} />
            <span className="font-mono text-[13px] text-[var(--foreground)]">{comparison.key}</span>
            {comparison.label && comparison.label !== comparison.key ? (
              <span className="font-mono text-[12px] text-[var(--subtle)]">{name}</span>
            ) : null}
            {comparison.stratum ? (
              <span className="text-[12px] text-[var(--muted)]">{t("comparisons.stratum", { stratum: comparison.stratum })}</span>
            ) : null}
          </span>
          <span className="mt-1 block text-[12px] text-[var(--muted)]">
            {t("comparisons.line", {
              role: comparison.role ?? "-",
              rung: comparison.rung ?? "-",
              axis: comparison.axis.join(", ") || "-",
              part: partName(t, board.stage, comparison.readIn),
              resamples: comparison.nResamples ?? 0,
            })}
          </span>
        </summary>
        <div className="mt-4 overflow-x-auto">
          <table className={`${TABLE} min-w-[40rem]`}>
            <caption className={`mb-2 text-left ${CAPTION}`}>{t("comparisons.cellsCaption", { metric: comparison.metric })}</caption>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("comparisons.columns.cell")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("comparisons.columns.delta")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("comparisons.columns.interval")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("comparisons.columns.pairs")}</th>
                <th scope="col" className={CELL}>{t("comparisons.columns.status")}</th>
              </tr>
            </thead>
            <tbody>
              {CELLS.map((cell) => {
                const panel = comparison.cells[cell];
                return (
                  <tr key={cell} className={ROW}>
                    <th scope="row" className={`${CELL} font-mono text-[12.5px] font-normal`}>{cell}</th>
                    <td className={NUMBER}>{signed(panel?.delta, 4)}</td>
                    <td className={NUMBER}>
                      {panel ? `[${signed(panel.ci_low, 4)}, ${signed(panel.ci_high, 4)}]` : "-"}
                    </td>
                    <td className={NUMBER}>{panel?.n_paired ?? "-"}</td>
                    <td className={`${CELL} font-mono text-[12px] text-[var(--muted)]`}>{panel?.status ?? "-"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <dl className="mt-4 grid grid-cols-1 gap-x-6 gap-y-1 text-[12.5px] text-[var(--muted)] sm:grid-cols-[auto_1fr]">
          <dt>{t("comparisons.payload")}</dt>
          <dd>
            <Digest value={comparison.payloadSha256} length={64} />
          </dd>
          {comparison.declaredPayloadSha256 ? (
            <>
              <dt>{t("comparisons.declaredPayload")}</dt>
              <dd>
                <Digest value={comparison.declaredPayloadSha256} length={64} />
                {comparison.declaredPayloadDiffersIn.length > 0 ? (
                  <span className="block">{t("comparisons.differsIn", { fields: comparison.declaredPayloadDiffersIn.join(", ") })}</span>
                ) : null}
              </dd>
            </>
          ) : null}
          <dt>{t("comparisons.revision")}</dt>
          <dd>
            <Revision sha={comparison.revision} /> <span className="font-mono">{comparison.deploy}</span>
          </dd>
          <dt>{t("comparisons.ids")}</dt>
          <dd className="space-x-3">
            <span>
              {t("ids.job")} <Digest value={comparison.ids.job} length={36} />
            </span>
            <span>
              {t("ids.evaluationResult")} <Digest value={comparison.ids.evaluationResult} length={36} />
            </span>
            <span>
              {t("ids.baseline")} <Digest value={comparison.ids.baselineEvaluationResult} length={36} />
            </span>
          </dd>
          {comparison.readAgainAfterRefusal ? (
            <>
              <dt>{t("comparisons.afterRefusal")}</dt>
              <dd>
                <Digest value={comparison.readAgainAfterRefusal} length={36} />
              </dd>
            </>
          ) : null}
          {comparison.secondary ? (
            <>
              <dt>{t("comparisons.secondary")}</dt>
              <dd>
                {Object.entries(comparison.secondary.cellStatuses)
                  .filter(([, count]) => count > 0)
                  .map(([status, count]) => `${status} ${count}`)
                  .join(", ")}
              </dd>
            </>
          ) : null}
        </dl>
      </details>
    </li>
  );
}

function RefusalItem({ t, board, refusal }: { t: Translate; board: StageBoard; refusal: StageRefusal }) {
  const then = refusal.then;
  let outcome: string;
  if ("standsAsRead" in then) {
    outcome = t("refusals.standsAsRead", { job: then.job, resamples: then.nResamples ?? 0 });
  } else if (then.setAsideJobs !== undefined) {
    outcome = t("refusals.setAside", { jobs: then.setAsideJobs, part: partName(t, board.stage, then.readAgainIn) });
  } else {
    outcome = t("refusals.readAgain", { part: partName(t, board.stage, then.readAgainIn), job: then.job });
  }
  return (
    <li className="max-w-[52rem] border-l-2 border-[var(--warning)] pl-4">
      <p className="flex flex-wrap items-baseline gap-x-3 text-[13.5px]">
        <span className="rounded-full border border-[var(--warning)] px-2 py-0.5 text-[11.5px] text-[var(--warning)]">
          {t(`refusals.kinds.${refusal.kind === "first attempt" ? "firstAttempt" : refusal.kind}`)}
        </span>
        <span className="font-mono text-[12.5px] text-[var(--foreground)]">{refusal.label}</span>
        <span className="text-[12px] text-[var(--muted)]">
          {partName(t, board.stage, refusal.part)}, <Revision sha={refusal.revision} />, {t("ids.job")}{" "}
          <Digest value={refusal.job} length={36} />
        </span>
      </p>
      <p className="mt-2 font-mono text-[12px] leading-relaxed text-[var(--muted)]">{refusal.refusedWith}</p>
      {refusal.fieldsNotDeclared.length > 0 ? (
        <p className="mt-1 text-[12.5px] text-[var(--muted)]">
          {t("refusals.fields", { fields: refusal.fieldsNotDeclared.join(", ") })}
        </p>
      ) : null}
      <p className="mt-1 text-[13px] text-[var(--foreground)]">{outcome}</p>
    </li>
  );
}

function PickItem({
  t,
  board,
  pick,
  number,
}: {
  t: Translate;
  board: StageBoard;
  pick: StagePick;
  number: Intl.NumberFormat;
}) {
  const confirmation = pick.confirmation;
  return (
    <div>
      <h3 className="font-mono text-[14px] font-semibold text-[var(--foreground)]">{pick.choice}</h3>
      <p className={`mt-2 ${PROSE}`}>
        {t("picks.picked", {
          picked: pick.picked,
          reference: pick.reference,
          part: partName(t, board.stage, pick.pickedIn),
        })}
      </p>
      <p className={`mt-1 ${CAPTION}`}>{t("picks.rule", { rule: pick.rule })}</p>
      <p className="mt-1 flex flex-wrap items-center gap-2 text-[13px] text-[var(--muted)]">
        {"verdict" in confirmation ? (
          <>
            {t("picks.confirmation", { comparison: confirmation.comparison, resamples: confirmation.nResamples ?? 0 })}
            <Verdict t={t} verdict={confirmation.verdict} />
          </>
        ) : (
          t("picks.notConfirmed", { why: confirmation.notNeeded })
        )}
      </p>
      <div className="mt-4 overflow-x-auto">
        <table className={`${TABLE} min-w-[52rem]`}>
          <caption className={`mb-2 text-left ${CAPTION}`}>{t("picks.caption", { n: board.window.n })}</caption>
          <thead>
            <tr className={HEAD_ROW}>
              <th scope="col" className={CELL}>{t("picks.columns.candidate")}</th>
              <th scope="col" className={`${CELL} text-right`}>{t("picks.columns.cellsGaining")}</th>
              <th scope="col" className={`${CELL} text-right`}>{t("picks.columns.smallestGain")}</th>
              <th scope="col" className={`${CELL} text-right`}>{t("picks.columns.fittingFlat")}</th>
              <th scope="col" className={`${CELL} text-right`}>{t("picks.columns.toyAll", { n: board.window.n })}</th>
              {SETTINGS.map((s) => (
                <th key={s} scope="col" className={`${CELL} text-right`}>
                  {t("readings.columns.setting", { setting: s, n: board.window.nBySetting[s] })}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {pick.candidates.map((candidate) => {
              const toy = candidate.fmax_w.toy.means;
              const picked = candidate.label === pick.picked;
              return (
                <tr key={candidate.label} className={`${ROW} ${picked ? "bg-[var(--surface)]" : ""}`}>
                  <th scope="row" className={`${CELL} font-normal`}>
                    <span className="font-mono text-[12.5px]">{candidate.label}</span>
                    <span className="mt-0.5 block text-[12px] text-[var(--subtle)]">
                      {picked ? t("picks.isPicked") : candidate.out ? t("picks.isOut") : candidate.label === pick.reference ? t("picks.isReference") : ""}
                    </span>
                  </th>
                  <td className={NUMBER}>{candidate.cellsGaining === null ? "-" : number.format(candidate.cellsGaining)}</td>
                  <td className={NUMBER}>{signed(candidate.f_micro_w.smallestGain, 4)}</td>
                  <td className={NUMBER}>{figure(candidate.f_micro_w.fittingImage.flatMean, 4)}</td>
                  <td className={`${NUMBER} font-semibold`}>{figure(toy?.all.mean)}</td>
                  {SETTINGS.map((s) => (
                    <td key={s} className={NUMBER}>
                      {figure(toy?.[s].mean)}
                    </td>
                  ))}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/** The nine cells of one metric as a small grid: settings by row, aspects by column. */
export function NineCells({
  t,
  values,
  n,
  places = 3,
}: {
  t: Translate;
  values: Partial<Record<string, number | null>>;
  n?: Partial<Record<string, number>>;
  places?: number;
}) {
  return (
    <table className={`${TABLE} w-auto`}>
      <thead>
        <tr className={HEAD_ROW}>
          <th scope="col" className={CELL}>
            <span className="sr-only">{t("cells.setting")}</span>
          </th>
          {ASPECTS.map((a) => (
            <th key={a} scope="col" className={`${CELL} text-right`}>
              {a}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {SETTINGS.map((s) => (
          <tr key={s} className={ROW}>
            <th scope="row" className={`${CELL} font-mono text-[12.5px] font-normal`}>{s}</th>
            {ASPECTS.map((a) => {
              const cell = `${s}:${a}`;
              return (
                <td key={a} className={NUMBER}>
                  {figure(values[cell] ?? null, places)}
                  {n?.[cell] !== undefined ? (
                    <span className="block text-[10.5px] text-[var(--subtle)]">{t("cells.n", { n: n[cell] ?? 0 })}</span>
                  ) : null}
                </td>
              );
            })}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
