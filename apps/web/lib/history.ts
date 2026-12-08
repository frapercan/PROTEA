/**
 * The annotation-first front page, kept as it was published on 24 November 2026.
 *
 * From 24 to 30 November the front page carried a hand-written log of what had
 * changed and a list of what came next, in all five locales of the site. The
 * author set the plans aside on 28 November, when the literature ladder became
 * the plan, and on 30 November the front page turned to the ladder's story. The
 * entries stay here, word for word, for the History page; they are a record and
 * are not updated. What is new now is read from the repository
 * (lib/recentChanges.ts).
 */

export const LOCALES = ["es", "en", "de", "pt", "zh"] as const;
export type Locale = (typeof LOCALES)[number];
export type Localized = Record<Locale, string>;

export type Change = { date: string; text: Localized };
export type Plan = { text: Localized };

/** What the annotation-first front page said had changed, newest first. */
export const ANNOTATION_FIRST_LOG: Change[] = [
  {
    date: "2026-11-24",
    text: {
      es: "El instrumento sirve un universo nuevo, reconstruido desde cero: 2.758.480 proteínas, 113.487.299 anotaciones GO en seis versiones de 2016 a 2025, los metadatos de UniProt y 20.191.896 vectores de ocho modelos de lenguaje de proteínas.",
      en: "The instrument now serves a new universe, rebuilt from scratch: 2,758,480 proteins, 113,487,299 GO annotations in six releases from 2016 to 2025, UniProt metadata, and 20,191,896 vectors from eight protein language models.",
      de: "Das Instrument bedient ein neues, von Grund auf neu aufgebautes Universum: 2.758.480 Proteine, 113.487.299 GO-Annotationen in sechs Versionen von 2016 bis 2025, UniProt-Metadaten und 20.191.896 Vektoren aus acht Protein-Sprachmodellen.",
      pt: "O instrumento serve um universo novo, reconstruído do zero: 2.758.480 proteínas, 113.487.299 anotações GO em seis versões de 2016 a 2025, os metadados do UniProt e 20.191.896 vetores de oito modelos de linguagem de proteínas.",
      zh: "本工具现使用一个从零重建的新数据集：2,758,480 个蛋白质、2016 至 2025 年六个版本中的 113,487,299 条 GO 注释、UniProt 元数据，以及来自八个蛋白质语言模型的 20,191,896 个向量。",
    },
  },
  {
    date: "2026-11-24",
    text: {
      es: "Cada pieza se comparó con desarrollo antes de aceptarla, los ficheros por su huella digital y las tablas por sus recuentos, y la evaluación del método de referencia coincide con la de desarrollo métrica a métrica.",
      en: "Every piece was checked against development before it was accepted, files by their digest and tables by their counts, and the reference method's evaluation matches development metric by metric.",
      de: "Jedes Teil wurde vor der Übernahme mit der Entwicklungsumgebung abgeglichen, Dateien über ihren Hashwert und Tabellen über ihre Zählungen, und die Auswertung der Referenzmethode stimmt Metrik für Metrik mit der Entwicklungsumgebung überein.",
      pt: "Cada peça foi comparada com o desenvolvimento antes de ser aceite, os ficheiros pela sua impressão digital e as tabelas pelas suas contagens, e a avaliação do método de referência coincide com a do desenvolvimento métrica a métrica.",
      zh: "每个部分在被接受前都与开发环境核对过：文件核对其摘要，数据表核对其计数；参考方法的评估结果与开发环境逐项指标一致。",
    },
  },
  {
    date: "2026-11-24",
    text: {
      es: "Anotar una secuencia vuelve a funcionar: cada predicción lee el grafo GO del conjunto del que toma sus términos.",
      en: "Annotating a sequence works again: each prediction reads the GO graph of the set its terms come from.",
      de: "Das Annotieren einer Sequenz funktioniert wieder: Jede Vorhersage liest den GO-Graphen des Datensatzes, aus dem ihre Begriffe stammen.",
      pt: "Anotar uma sequência volta a funcionar: cada previsão lê o grafo GO do conjunto de onde vêm os seus termos.",
      zh: "序列注释功能已恢复：每个预测都读取其术语来源数据集对应的 GO 图。",
    },
  },
  {
    date: "2026-11-24",
    text: {
      es: "Portada nueva: primero la herramienta, después las cifras en vivo, lo que ha cambiado y lo que viene.",
      en: "A new front page: the tool first, then live figures, what has changed and what comes next.",
      de: "Neue Startseite: zuerst das Werkzeug, dann aktuelle Zahlen, was sich geändert hat und was als Nächstes kommt.",
      pt: "Página inicial nova: primeiro a ferramenta, depois os números ao vivo, o que mudou e o que vem a seguir.",
      zh: "全新首页：先是工具，然后是实时数据、最新变化和后续计划。",
    },
  },
];

/** What it said came next: superseded on 28 November 2026 by the literature ladder. */
export const ANNOTATION_FIRST_PLANS: Plan[] = [
  {
    text: {
      es: "Etapa 1, lo que cada proteína ya sabe: sus anotaciones existentes como línea base pura, y esas mismas anotaciones ordenadas por un modelo aprendido.",
      en: "Stage 1, what each protein already knows: its existing annotations as a pure baseline, and the same annotations ranked by a learned model.",
      de: "Stufe 1, was jedes Protein bereits weiß: seine vorhandenen Annotationen als reine Basislinie und dieselben Annotationen, geordnet von einem gelernten Modell.",
      pt: "Etapa 1, o que cada proteína já sabe: as suas anotações existentes como linha de base pura e essas mesmas anotações ordenadas por um modelo aprendido.",
      zh: "第一阶段：每个蛋白质已有的知识。以其现有注释作为纯基线，并用学习模型对这些注释排序。",
    },
  },
  {
    text: {
      es: "Etapa 2, los ocho modelos de lenguaje de proteínas evaluados en crudo, desglosados por lo que se sabe de cada proteína, por identidad de secuencia y por longitud.",
      en: "Stage 2, the eight protein language models evaluated raw, broken down by how much is known about each protein, by sequence identity and by length.",
      de: "Stufe 2, die acht Protein-Sprachmodelle in der Rohauswertung, aufgeschlüsselt nach dem Vorwissen über jedes Protein, nach Sequenzidentität und nach Länge.",
      pt: "Etapa 2, os oito modelos de linguagem de proteínas avaliados em bruto, desagregados pelo que se sabe de cada proteína, pela identidade de sequência e pelo comprimento.",
      zh: "第二阶段：对八个蛋白质语言模型进行原始评估，并按每个蛋白质的已知程度、序列一致性和长度分层报告。",
    },
  },
  {
    text: {
      es: "Después, una publicación cada noche con el mejor método para cada tipo de proteína.",
      en: "Later, a nightly publication of the best method for each kind of protein.",
      de: "Danach eine nächtliche Veröffentlichung mit der besten Methode für jede Art von Protein.",
      pt: "Depois, uma publicação todas as noites com o melhor método para cada tipo de proteína.",
      zh: "之后：每晚发布针对每类蛋白质的最佳方法的结果。",
    },
  },
];

/** The text in the reader's locale, or the English one for a locale the site does not carry. */
export function inLocale(text: Localized, locale: string): string {
  return (LOCALES as readonly string[]).includes(locale) ? text[locale as Locale] : text.en;
}

/**
 * What the public store keeps from before the literature ladder's protocol (the
 * author, 2026-12-08: label it History, keep it visible). The pages that list these
 * results and arms mark them History and point here; they are a record, not readings
 * of the ladder.
 *
 * - The results on the public window 211->227 computed from 24 to 27 November 2026,
 *   while the platform was being rebuilt: 341 of them.
 * - The twelve laboratory arms on the Ankh base nearest-neighbour candidates, ingested
 *   as embedding configurations on 26 November 2026.
 *
 * Results computed on that window later (the clean execution's) are not marked.
 */
export const RESULTS_BEFORE_THE_LADDER = {
  windowId: "f44d099e-910c-424b-bd96-68df0ddad4f0",
  windowLabel: "211->227",
  firstDay: "2026-11-24",
  lastDay: "2026-11-27",
  count: 341,
} as const;

export const LABORATORY_ARMS_BEFORE_THE_LADDER: ReadonlySet<string> = new Set([
  "1b1fcaf8-d844-5ec0-a9b1-8e32bc95dd80",
  "dec0a2c5-3d12-583d-8852-e8d025a6e412",
  "ccd61222-3e8b-5da5-bd60-a510d7baf2b5",
  "6e92ee88-ec71-56a7-83db-1b72cea9f287",
  "aeb6e043-03d0-50d4-9d9f-9014edef0f23",
  "372079a9-9c10-5da4-b60c-60b07d3cf645",
  "f4b3a576-515c-5f74-a9a5-b4bddd583320",
  "228653f5-aa8b-57d7-8242-87c0ae50fd15",
  "0de5c60d-aa90-5a49-a695-197d9d69fbd0",
  "6de77dbe-183c-5499-b5e5-a6dec0d3aa64",
  "0a65079b-f769-5d0f-81bb-de04204022e1",
  "cecdb988-01ca-5a3b-9c14-42926187d4ef",
]);

/** Whether a result on a window was computed before the ladder's protocol and is kept as History. */
export function isResultBeforeTheLadder(windowId: string, createdAt: string | null | undefined): boolean {
  if (windowId !== RESULTS_BEFORE_THE_LADDER.windowId || !createdAt) return false;
  // Compared as UTC calendar days: the last day counts whole.
  return createdAt.slice(0, 10) <= RESULTS_BEFORE_THE_LADDER.lastDay;
}

/** Whether an embedding configuration is one of the laboratory arms kept as History. */
export function isLaboratoryArmBeforeTheLadder(configId: string | null | undefined): boolean {
  return configId !== null && configId !== undefined && LABORATORY_ARMS_BEFORE_THE_LADDER.has(configId);
}

/**
 * The two lines about the toy that the front page carried from 5 December 2026 until the
 * first stage board, word for word as they rendered in each locale, kept as History when
 * the boards replaced them. The stage they call S8 was rung 10's two supervised heads,
 * each read separately at the revision below; in the plan that followed, S8 is the stage
 * that reads rungs 7 and 8 in version 2.
 */
export const TOY_LINES_BEFORE_THE_BOARDS: { from: string; revision: string; next: Localized; latest: Localized } = {
  from: "2026-12-05",
  revision: "b53aa64f6c12b730c086660c39e763fb429868ff",
  next: {
    es: "Terminar la muestra: la etapa S6 lee los peldaños de calibración 7 y 8, construidos por #1324, el 7 a través de la imagen desde #1400, y la etapa S7 lee el peldaño 9, construido por #1383 a #1385. Las dos cabezas del peldaño 10 ya se leyeron por separado en S8; después S8 las lee en la versión 2 de la pila. El peldaño 11a todavía no está construido.",
    en: "Finish the toy: stage S6 reads the calibration rungs 7 and 8, built by #1324, rung 7 through the image since #1400, and stage S7 reads rung 9, built by #1383 to #1385. Rung 10's two heads were read separately in S8; S8 then reads them in stack version 2. Rung 11a is not built yet.",
    de: "Die Stichprobe abschließen: Stufe S6 liest die Kalibrierungssprossen 7 und 8, gebaut von #1324, Sprosse 7 seit #1400 über das Image, und Stufe S7 liest Sprosse 9, gebaut von #1383 bis #1385. Die zwei Köpfe der Sprosse 10 wurden in S8 einzeln gelesen; danach liest S8 sie in Stack-Version 2. Sprosse 11a ist noch nicht gebaut.",
    pt: "Terminar a amostra: a etapa S6 lê os degraus de calibração 7 e 8, construídos pelo #1324, o 7 através da imagem desde o #1400, e a etapa S7 lê o degrau 9, construído pelos #1383 a #1385. As duas cabeças do degrau 10 já foram lidas separadamente em S8; depois a S8 lê-as na versão 2 da pilha. O degrau 11a ainda não está construído.",
    zh: "完成样本：S6 阶段读取校准级 7 和 8（由 #1324 构建，第 7 级自 #1400 起通过镜像运行），S7 阶段读取第 9 级（由 #1383 至 #1385 构建）。第 10 级的两个监督头已在 S8 中分别读取；随后 S8 在堆栈版本 2 中读取它们。第 11a 级尚未构建。",
  },
  latest: {
    es: "Etapas posteriores leyeron más peldaños sobre la muestra, cada uno marcado con su etapa en la tabla de arriba; la última, S8, leyó el peldaño 10 (cabeza supervisada) en la revisión b53aa64.",
    en: "Later stages read more rungs on the toy, each marked with its stage in the table above; the last of them, S8, read rung 10 (supervised head) at revision b53aa64.",
    de: "Spätere Stufen haben weitere Sprossen auf der Stichprobe gelesen, jede in der Tabelle oben mit ihrer Stufe gekennzeichnet; die letzte davon, S8, hat Sprosse 10 (überwachter Kopf) bei Revision b53aa64 gelesen.",
    pt: "Etapas posteriores leram mais degraus na amostra, cada um marcado com a sua etapa na tabela acima; a última, S8, leu o degrau 10 (cabeça supervisionada) na revisão b53aa64.",
    zh: "后续阶段在样本上读取了更多级，每一级都在上表中标出其阶段；其中最后一个阶段 S8 读取了第 10 级（监督头），代码版本 b53aa64。",
  },
};
