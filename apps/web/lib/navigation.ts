/**
 * The instrument's pages, written once.
 *
 * The rail, the hub at `/instrument`, the command palette and the sitemap each
 * kept their own list, and they drifted: the hub and the palette offered every
 * operator page to an anonymous visitor (the jobs queue, the stack, the agent
 * farm, whose sidecar no longer runs), while the rail had hidden them since
 * 2026-11-24. Each of them now reads this list and asks `visibleSurfaces` what a
 * given caller may be offered.
 *
 * Audience: a first-time visitor gets the data, the evaluation windows and their
 * panels (the author, 2026-11-24); the pipeline, the lab and the operation pages
 * are offered once the caller signs in. A page offered only after sign-in is not
 * hidden from the address bar: the edge gate in `middleware.ts` stays the
 * authority for the pages that require a role.
 */

import { hasRole, type Role } from "@/lib/auth";
import { surfaceHasRows } from "@/lib/campaign";

export type SurfaceGroup = "data" | "results" | "pipeline" | "operations";

export type Surface = {
  /** The path under the locale, e.g. `/instrument/proteins`. */
  href: string;
  /** The page's name: a key of the `nav` namespace. */
  labelKey: string;
  /** One line on what the page holds: a key of `nav.hints`. */
  hintKey: string;
  group: SurfaceGroup;
  /** `public`: offered to everyone; `signedIn`: offered once the caller signs in. */
  audience: "public" | "signedIn";
  /** Hidden while the page has no rows to show (`SURFACE_HAS_ROWS`). */
  needsData?: boolean;
  /** The least role that may open the page; mirrors `PROTECTED` in `middleware.ts`. */
  minRole?: Role;
};

/** The order the groups are shown in, the way a reader meets them. */
export const SURFACE_GROUPS: readonly SurfaceGroup[] = ["data", "results", "pipeline", "operations"];

/** The `nav` key that names each group, and the one that says what it holds. */
export const SURFACE_GROUP_KEYS: Record<SurfaceGroup, { title: string; hint: string }> = {
  data: { title: "data", hint: "dataHint" },
  results: { title: "results", hint: "resultsHint" },
  pipeline: { title: "pipelineGroup", hint: "pipelineHint" },
  operations: { title: "system", hint: "operationsHint" },
};

export const SURFACES: readonly Surface[] = [
  { href: "/instrument/proteins", labelKey: "proteins", hintKey: "proteins", group: "data", audience: "public" },
  { href: "/instrument/annotations", labelKey: "annotations", hintKey: "annotations", group: "data", audience: "public", needsData: true },
  { href: "/instrument/query-sets", labelKey: "querySets", hintKey: "querySets", group: "data", audience: "signedIn", needsData: true },
  { href: "/instrument/evaluation", labelKey: "evaluation", hintKey: "evaluation", group: "results", audience: "public", needsData: true },
  { href: "/instrument/stratum", labelKey: "stratum", hintKey: "stratum", group: "results", audience: "public", needsData: true },
  { href: "/instrument/explorations", labelKey: "explorations", hintKey: "explorations", group: "results", audience: "signedIn" },
  { href: "/instrument/graph", labelKey: "graph", hintKey: "graph", group: "results", audience: "signedIn", needsData: true },
  { href: "/instrument/embeddings", labelKey: "embeddings", hintKey: "embeddings", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/instrument/weights", labelKey: "modelWeights", hintKey: "modelWeights", group: "pipeline", audience: "signedIn" },
  { href: "/instrument/functional-annotation", labelKey: "functionalAnnotation", hintKey: "functionalAnnotation", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/instrument/scoring", labelKey: "scoring", hintKey: "scoring", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/instrument/reranker", labelKey: "reranker", hintKey: "reranker", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/instrument/datasets", labelKey: "datasets", hintKey: "datasets", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/feature-registry", labelKey: "featureRegistry", hintKey: "featureRegistry", group: "pipeline", audience: "signedIn", needsData: true },
  { href: "/instrument/jobs", labelKey: "jobs", hintKey: "jobs", group: "operations", audience: "signedIn" },
  { href: "/maintenance", labelKey: "maintenance", hintKey: "maintenance", group: "operations", audience: "signedIn", minRole: "operator" },
  { href: "/instrument/stack", labelKey: "stack", hintKey: "stack", group: "operations", audience: "signedIn" },
];

/** Who is asking: whether a session cookie is present, and the role it carries. */
export type Caller = { signedIn: boolean; role: Role };

/** The surfaces a caller may be offered, in the list's order. */
export function visibleSurfaces(caller: Caller): Surface[] {
  return SURFACES.filter(
    (s) =>
      (s.audience === "public" || caller.signedIn) &&
      (s.minRole === undefined || hasRole(caller.role, s.minRole)) &&
      (!s.needsData || surfaceHasRows(s.href)),
  );
}

/** The surfaces a crawler is told about: public ones only, whatever their rows. */
export function publicSurfaces(): Surface[] {
  return SURFACES.filter((s) => s.audience === "public" && s.minRole === undefined);
}
