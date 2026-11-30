import Link from "next/link";
import { cookies } from "next/headers";
import { getLocale, getTranslations } from "next-intl/server";
import {
  Archive,
  ArrowUpDown,
  Atom,
  Boxes,
  Dna,
  FlaskConical,
  FolderOpen,
  Gauge,
  Inbox,
  LayoutGrid,
  ListTree,
  Rows3,
  Sliders,
  Tag,
  Tags,
  Workflow,
  Wrench,
  type LucideIcon,
} from "lucide-react";
import { SESSION_COOKIE_NAME, roleFromToken } from "@/lib/auth";
import { SURFACE_GROUPS, SURFACE_GROUP_KEYS, visibleSurfaces } from "@/lib/navigation";

/**
 * The instrument hub: the pages behind the front page, grouped the way the
 * rail groups them.
 *
 * It reads the same list as the rail, the command palette and the sitemap
 * (lib/navigation.ts), so it offers an anonymous visitor the data, the
 * evaluation windows and their panels, and offers the pipeline and the
 * operation pages only once the caller signs in. The session cookie is read on
 * the server, so a signed-in caller gets the whole list in the first paint
 * instead of watching it grow after hydration. It fabricates no data: it only
 * links to the pages that exist.
 */

const ICONS: Record<string, LucideIcon> = {
  "/instrument/proteins": Dna,
  "/instrument/annotations": Tag,
  "/instrument/query-sets": FolderOpen,
  "/instrument/evaluation": Gauge,
  "/instrument/stratum": Rows3,
  "/instrument/explorations": FlaskConical,
  "/instrument/graph": Workflow,
  "/instrument/embeddings": Atom,
  "/instrument/weights": Archive,
  "/instrument/functional-annotation": Tags,
  "/instrument/scoring": Sliders,
  "/instrument/reranker": ArrowUpDown,
  "/instrument/datasets": Archive,
  "/feature-registry": ListTree,
  "/instrument/jobs": Inbox,
  "/maintenance": Wrench,
  "/instrument/stack": Boxes,
};

export default async function InstrumentHubPage() {
  const [tNav, tHub, locale, jar] = await Promise.all([
    getTranslations("nav"),
    getTranslations("instrument"),
    getLocale(),
    cookies(),
  ]);
  const token = jar.get(SESSION_COOKIE_NAME)?.value ?? null;
  const surfaces = visibleSurfaces({ signedIn: Boolean(token), role: roleFromToken(token) });
  const groups = SURFACE_GROUPS.map((group) => ({
    group,
    tools: surfaces.filter((s) => s.group === group),
  })).filter((g) => g.tools.length > 0);

  return (
    <div className="mx-auto w-full max-w-screen-xl px-4 sm:px-6 lg:px-8 py-8 lg:py-10 space-y-10">
      <header className="max-w-3xl space-y-3">
        <p className="protea-eyebrow text-xs uppercase tracking-wider text-blue-700">{tHub("eyebrow")}</p>
        <h1 className="text-3xl sm:text-4xl font-bold tracking-tight text-slate-900">{tHub("title")}</h1>
        <p className="text-base sm:text-lg leading-relaxed text-slate-600">
          {token ? tHub("subtitleSignedIn") : tHub("subtitle")}
        </p>
      </header>

      <div className="space-y-10">
        {groups.map(({ group, tools }) => (
          <section key={group} className="space-y-4">
            <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
              <h2 className="text-lg font-semibold tracking-tight text-slate-900">
                {tNav(SURFACE_GROUP_KEYS[group].title)}
              </h2>
              <span className="text-sm text-slate-500">{tNav(SURFACE_GROUP_KEYS[group].hint)}</span>
            </div>
            <ul className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3">
              {tools.map((tool) => {
                const Icon = ICONS[tool.href] ?? LayoutGrid;
                return (
                  <li key={tool.href}>
                    <Link
                      href={`/${locale}${tool.href}`}
                      className="group flex h-full items-start gap-3 rounded-2xl border border-slate-200 bg-white p-4 shadow-sm transition-colors hover:border-blue-300 hover:bg-blue-50/40"
                    >
                      <span className="flex h-10 w-10 shrink-0 items-center justify-center rounded-xl bg-slate-100 text-slate-600 transition-colors group-hover:bg-blue-100 group-hover:text-blue-700">
                        <Icon className="h-5 w-5" aria-hidden strokeWidth={1.9} />
                      </span>
                      <span className="min-w-0 flex-1">
                        <span className="block text-sm font-semibold text-slate-900 group-hover:text-blue-800">
                          {tNav(tool.labelKey)}
                        </span>
                        <span className="mt-0.5 block text-xs leading-relaxed text-slate-500">
                          {tNav(`hints.${tool.hintKey}`)}
                        </span>
                      </span>
                    </Link>
                  </li>
                );
              })}
            </ul>
          </section>
        ))}
      </div>

      {!token && (
        <p className="max-w-3xl text-sm leading-relaxed text-slate-600">
          {tHub.rich("signInForMore", {
            signIn: (chunks) => (
              <Link href={`/${locale}/login`} className="text-blue-700 underline underline-offset-2 hover:text-blue-900">
                {chunks}
              </Link>
            ),
          })}
        </p>
      )}
    </div>
  );
}
