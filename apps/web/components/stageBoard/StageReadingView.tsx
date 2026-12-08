import Link from "next/link";
import {
  CELLS,
  CELL_METRICS,
  MARGIN_AXES,
  SETTINGS,
  figure,
  type Cell,
  type GraphOnlyFigures,
  type StageBoard,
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
  ROW,
  Revision,
  SECTION,
  SECTION_TITLE,
  TABLE,
  partName,
  type Translate,
} from "./shared";
import { KIND_KEY, NineCells } from "./StageBoardView";

/**
 * One reading of a stage board: its nine cells with every figure the board carries and
 * n, its means, its fitting-window figures where a pick read them, its strata margins
 * with n and the small-band flag, the graph-only gains split in partial knowledge, and
 * the development store's identifiers it was read from.
 */
export function StageReadingView({
  board,
  reading,
  t,
  tModel,
  locale,
}: {
  board: StageBoard;
  reading: StageReading;
  t: Translate;
  tModel: Translate;
  locale: string;
}) {
  const { window } = board;
  const small = reading.margins.smallBelow;

  return (
    <article className="mx-auto max-w-6xl px-1 pb-16">
      <header className="max-w-[46rem] pt-2 sm:pt-6">
        <p className={SECTION_TITLE}>
          <Link href={`/${locale}/ladder/stages/${board.stage}`} className="hover:underline">
            {t("reading.eyebrow", { stage: board.stage, window: window.label })}
          </Link>
        </p>
        <h1 className="mt-5 break-words font-mono text-[1.35rem] font-normal leading-snug text-[var(--foreground)] sm:text-[1.6rem]">
          {reading.name}
        </h1>
        <p className="mt-3 text-[14px] text-[var(--muted)]">
          {t("readings.rung", { position: reading.rung.position, name: tModel(reading.rung.concept) })}
          {" · "}
          {t(`readings.kinds.${KIND_KEY[reading.kind] ?? "reading"}`)}
          {reading.label ? ` · ${reading.label}` : ""}
        </p>
        <DecidesNothing phrase={board.decidesNothing}>
          {t("decidesNothing", { n: window.n, window: window.label })}
        </DecidesNothing>
      </header>

      <section aria-labelledby="reading-cells" className={SECTION}>
        <h2 id="reading-cells" className={SECTION_TITLE}>
          {t("reading.cellsTitle")}
        </h2>
        <div className="mt-6 overflow-x-auto">
          <table className={`${TABLE} min-w-[48rem]`}>
            <caption className={`mb-3 text-left ${CAPTION}`}>{t("reading.cellsCaption")}</caption>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("cells.cell")}</th>
                <th scope="col" className={`${CELL} text-right`}>n</th>
                <th scope="col" className={`${CELL} text-right`}>n_w</th>
                <th scope="col" className={`${CELL} text-right`}>fmax_w</th>
                <th scope="col" className={`${CELL} text-right`}>{t("reading.oracleThreshold")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("reading.declaredThreshold")}</th>
                <th scope="col" className={`${CELL} text-right`}>f_w</th>
                <th scope="col" className={`${CELL} text-right`}>f_micro_w</th>
                <th scope="col" className={`${CELL} text-right`}>cov_w</th>
              </tr>
            </thead>
            <tbody>
              {CELLS.map((cell) => {
                const c = reading.cells[cell];
                return (
                  <tr key={cell} className={ROW}>
                    <th scope="row" className={`${CELL} font-mono text-[12.5px] font-normal`}>{cell}</th>
                    <td className={NUMBER}>{c.n}</td>
                    <td className={NUMBER}>{c.n_w}</td>
                    <td className={`${NUMBER} font-semibold`}>{figure(c.fmax_w, 4)}</td>
                    <td className={NUMBER}>
                      {figure(c.fmax_w_tau, 2)}
                      {c.fmax_w_at_grid_edge ? (
                        <span className="block text-[10.5px] text-[var(--warning)]">{t(`reading.edge.${c.fmax_w_at_grid_edge}`)}</span>
                      ) : null}
                    </td>
                    <td className={NUMBER}>
                      {figure(c.tau, 2)}
                      {c.tau_at_grid_edge ? (
                        <span className="block text-[10.5px] text-[var(--warning)]">{t("reading.declaredAtEdge")}</span>
                      ) : null}
                    </td>
                    <td className={NUMBER}>{figure(c.f_w, 4)}</td>
                    <td className={NUMBER}>{figure(c.f_micro_w, 4)}</td>
                    <td className={NUMBER}>{figure(c.cov_w, 3)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      <section aria-labelledby="reading-means" className={SECTION}>
        <h2 id="reading-means" className={SECTION_TITLE}>
          {t("reading.meansTitle")}
        </h2>
        <div className="mt-6 overflow-x-auto">
          <table className={`${TABLE} min-w-[40rem]`}>
            <caption className={`mb-3 text-left ${CAPTION}`}>{t("reading.meansCaption")}</caption>
            <thead>
              <tr className={HEAD_ROW}>
                <th scope="col" className={CELL}>{t("reading.metric")}</th>
                <th scope="col" className={`${CELL} text-right`}>{t("readings.columns.all", { n: window.n })}</th>
                {SETTINGS.map((s) => (
                  <th key={s} scope="col" className={`${CELL} text-right`}>
                    {t("readings.columns.setting", { setting: s, n: window.nBySetting[s] })}
                  </th>
                ))}
                <th scope="col" className={`${CELL} text-right`}>{t("readings.columns.flat")}</th>
              </tr>
            </thead>
            <tbody>
              {CELL_METRICS.map((metric) => {
                const means = reading.means[metric];
                return (
                  <tr key={metric} className={ROW}>
                    <th scope="row" className={`${CELL} font-mono text-[12.5px] font-normal`}>{metric}</th>
                    <td className={`${NUMBER} font-semibold`}>{figure(means.all.mean, 4)}</td>
                    {SETTINGS.map((s) => (
                      <td key={s} className={NUMBER}>
                        {figure(means[s].mean, 4)}
                      </td>
                    ))}
                    <td className={`${NUMBER} text-[var(--muted)]`}>{figure(means.flatMean, 4)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {reading.fitting ? (
        <section aria-labelledby="reading-fitting" className={SECTION}>
          <h2 id="reading-fitting" className={SECTION_TITLE}>
            {t("reading.fittingTitle")}
          </h2>
          <p className={`mt-5 ${CAPTION}`}>
            {t("reading.fittingCaption", {
              of: reading.fitting.of,
              windows: board.fittingWindows.map((w) => w.label).join(", "),
              flat: figure(reading.fitting.fmax_w.flatMean, 4),
            })}
          </p>
          <div className="mt-4 overflow-x-auto">
            <NineCells t={t} values={reading.fitting.fmax_w.cells} places={4} />
          </div>
        </section>
      ) : null}

      <section aria-labelledby="reading-margins" className={SECTION}>
        <h2 id="reading-margins" className={SECTION_TITLE}>
          {t("reading.marginsTitle")}
        </h2>
        <p className={`mt-5 ${CAPTION}`}>{t("reading.marginsCaption", { small })}</p>
        <div className="mt-6 grid grid-cols-1 gap-10 xl:grid-cols-3">
          {MARGIN_AXES.map((axis) => (
            <div key={axis} className="overflow-x-auto">
              <table className={TABLE}>
                <caption className="mb-2 text-left text-[13px] font-semibold text-[var(--foreground)]">
                  {t(`reading.axes.${axis}`)}
                </caption>
                <thead>
                  <tr className={HEAD_ROW}>
                    <th scope="col" className={CELL}>{t("cells.cell")}</th>
                    <th scope="col" className={CELL}>{t("reading.band")}</th>
                    <th scope="col" className={`${CELL} text-right`}>n</th>
                    <th scope="col" className={`${CELL} text-right`}>f_w</th>
                    <th scope="col" className={`${CELL} text-right`}>f_micro_w</th>
                  </tr>
                </thead>
                <tbody>
                  {reading.margins[axis].map(([cell, band, count, fw, fmicro]) => (
                    <tr key={`${cell}-${band}`} className={`${ROW} ${count < small ? "text-[var(--subtle)]" : ""}`}>
                      <th scope="row" className={`${CELL} font-mono text-[12px] font-normal`}>{cell}</th>
                      <td className={`${CELL} font-mono text-[12px]`}>
                        {band}
                        {count < small ? <span className="ml-1 text-[10.5px] text-[var(--warning)]">{t("reading.small")}</span> : null}
                      </td>
                      <td className={NUMBER}>{count}</td>
                      <td className={NUMBER}>{figure(fw, 4)}</td>
                      <td className={NUMBER}>{figure(fmicro, 4)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ))}
        </div>
      </section>

      {reading.graphOnlyGains && Object.keys(reading.graphOnlyGains).length > 0 ? (
        <section aria-labelledby="reading-graph-only" className={SECTION}>
          <h2 id="reading-graph-only" className={SECTION_TITLE}>
            {t("reading.graphOnlyTitle")}
          </h2>
          <p className={`mt-5 ${CAPTION}`}>{t("reading.graphOnlyCaption")}</p>
          <div className="mt-6 overflow-x-auto">
            <table className={`${TABLE} min-w-[46rem]`}>
              <thead>
                <tr className={HEAD_ROW}>
                  <th scope="col" className={CELL}>{t("cells.cell")}</th>
                  <th scope="col" className={CELL}>{t("reading.targets")}</th>
                  <th scope="col" className={`${CELL} text-right`}>n</th>
                  <th scope="col" className={`${CELL} text-right`}>n_w</th>
                  <th scope="col" className={`${CELL} text-right`}>f_w</th>
                  <th scope="col" className={`${CELL} text-right`}>f_micro_w</th>
                  <th scope="col" className={`${CELL} text-right`}>cov_w</th>
                  <th scope="col" className={`${CELL} text-right`}>fmax_w</th>
                </tr>
              </thead>
              <tbody>
                {(Object.entries(reading.graphOnlyGains) as Array<[Cell, NonNullable<StageReading["graphOnlyGains"]>[Cell]]>).flatMap(
                  ([cell, split]) =>
                    split
                      ? (
                          [
                            ["with", split.with],
                            ["without", split.without],
                            ["graphOnlyGains", split.graphOnlyGains],
                          ] as Array<[string, GraphOnlyFigures]>
                        ).map(([part, f]) => (
                          <tr key={`${cell}-${part}`} className={ROW}>
                            <th scope="row" className={`${CELL} font-mono text-[12px] font-normal`}>
                              {cell}
                              {part === "with" && !split.reproducesTheStoredReading ? (
                                <span className="block text-[10.5px] text-[var(--warning)]">{t("reading.notReproduced")}</span>
                              ) : null}
                            </th>
                            <td className={CELL}>{t(`reading.split.${part}`)}</td>
                            <td className={NUMBER}>{f.n}</td>
                            <td className={NUMBER}>{f.n_w}</td>
                            <td className={NUMBER}>{figure(f.f_w, 4)}</td>
                            <td className={NUMBER}>{figure(f.f_micro_w, 4)}</td>
                            <td className={NUMBER}>{figure(f.cov_w, 3)}</td>
                            <td className={NUMBER}>{figure(f.fmax_w, 4)}</td>
                          </tr>
                        ))
                      : [],
                )}
              </tbody>
            </table>
          </div>
        </section>
      ) : null}

      <section aria-labelledby="reading-provenance" className={SECTION}>
        <h2 id="reading-provenance" className={SECTION_TITLE}>
          {t("reading.provenanceTitle")}
        </h2>
        <dl className="mt-6 grid max-w-[52rem] grid-cols-1 gap-x-6 gap-y-2 text-[13.5px] sm:grid-cols-[auto_1fr]">
          <dt className="text-[var(--muted)]">{t("reading.readIn")}</dt>
          <dd>
            {partName(t, board.stage, reading.readIn)}, <Revision sha={reading.revision} />
          </dd>
          <dt className="text-[var(--muted)]">{t("ids.evaluationResult")}</dt>
          <dd>
            <Digest value={reading.ids.evaluationResult} length={36} />
          </dd>
          <dt className="text-[var(--muted)]">{t("ids.operatingPoint")}</dt>
          <dd>
            <Digest value={reading.ids.operatingPoint} length={36} />
          </dd>
          <dt className="text-[var(--muted)]">{t("ids.declaredThreshold")}</dt>
          <dd>
            <Digest value={reading.ids.declaredThreshold} length={36} />
          </dd>
          <dt className="text-[var(--muted)]">{t("ids.job")}</dt>
          <dd>
            <Digest value={reading.ids.job} length={36} />
          </dd>
          {reading.configuration ? (
            <>
              <dt className="text-[var(--muted)]">{t("reading.configuration")}</dt>
              <dd>
                <Digest value={reading.configuration} length={36} />
              </dd>
            </>
          ) : null}
          {reading.inputStage ? (
            <>
              <dt className="text-[var(--muted)]">{t("reading.inputStage")}</dt>
              <dd>{reading.inputStage}</dd>
            </>
          ) : null}
          <dt className="text-[var(--muted)]">{t("reading.strata")}</dt>
          <dd>
            <Digest value={reading.strataSha256} length={64} />
          </dd>
          {reading.declaration ? (
            <>
              <dt className="text-[var(--muted)]">{t("reading.declaration")}</dt>
              <dd>
                <code className="break-all font-mono text-[12px] text-[var(--muted)]">{JSON.stringify(reading.declaration)}</code>
              </dd>
            </>
          ) : null}
        </dl>
        <p className={`mt-5 ${CAPTION}`}>{t("reading.idsNote")}</p>
      </section>

      <nav aria-label={t("backLabel")} className="mt-16 border-t border-[var(--border)] pt-8">
        <Link href={`/${locale}/ladder/stages/${board.stage}#readings`} className={`${LINK} text-[14px]`}>
          {t("reading.back", { stage: board.stage })}
        </Link>
      </nav>
    </article>
  );
}
