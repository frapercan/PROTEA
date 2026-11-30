/**
 * What is new on this instance, read from one source a deploy moves: the
 * revision the API runs.
 *
 * The front page used to carry a hand-written log in five locales
 * (`lib/news.ts`), and a log written by hand cannot keep pace with an instance
 * that follows develop after every merge. Every change lands on develop as one
 * squash-merged pull request whose title is written for the public, so the log
 * is that list: the API reports the revision it runs (`GET /health`,
 * `code_revision`), and the repository's history up to that revision gives the
 * merged pull requests, newest first. A deploy moves the revision, and the log
 * moves with it; nothing is edited by hand.
 *
 * The titles are the repository's, in English. When the revision or the
 * history cannot be read, the page says so and links the history instead of
 * showing an empty or a stale list.
 */

export type Change = {
  /** The day it was merged, `YYYY-MM-DD`, in UTC. */
  date: string;
  /** The pull request's number. */
  number: number;
  /** The change's kind as its title names it: feat, fix, docs, perf, refactor. */
  kind: string;
  /** The area it touches, when the title names one (`calibration`, `web`). */
  area: string | null;
  /** The title without its kind, area and number, as a sentence. */
  title: string;
};

/** Kinds that change nothing a reader of the site would notice. */
const QUIET_KINDS = new Set(["chore", "ci", "build", "test", "style"]);

/** `kind(area)!: title (#123)`, the shape every squash-merged title on develop has. */
const SUBJECT = /^([a-z]+)(?:\(([^)]+)\))?!?:\s*(.+?)\s*\(#(\d+)\)\s*$/;

/** The parts of one squash-merge subject, or null when it is not one. */
export function changeFromSubject(subject: string, isoDate: string): Change | null {
  const match = SUBJECT.exec(subject.trim());
  if (!match) return null;
  const [, kind, area, rest, number] = match;
  if (QUIET_KINDS.has(kind)) return null;
  const title = rest.charAt(0).toUpperCase() + rest.slice(1);
  return { date: isoDate.slice(0, 10), number: Number(number), kind, area: area ?? null, title };
}

type CommitListing = Array<{
  sha?: unknown;
  commit?: { message?: unknown; committer?: { date?: unknown } | null } | null;
}>;

/**
 * The changes of a commit listing (the shape of GitHub's
 * `GET /repos/{owner}/{repo}/commits`), newest first, at most `limit`.
 *
 * Only squash-merged pull requests are kept: a merge commit or a direct push
 * has no title written for the public. A malformed entry is skipped, never
 * thrown on, since the listing comes from outside.
 */
export function changesFromCommits(listing: unknown, limit = 8): Change[] {
  if (!Array.isArray(listing)) return [];
  const out: Change[] = [];
  for (const entry of listing as CommitListing) {
    const message = entry?.commit?.message;
    const date = entry?.commit?.committer?.date;
    if (typeof message !== "string" || typeof date !== "string") continue;
    const change = changeFromSubject(message.split("\n", 1)[0], date);
    if (change) out.push(change);
    if (out.length >= limit) break;
  }
  return out;
}

/** The revision an API reports on `GET /health`, or null when it reports none. */
export function revisionFromHealth(health: unknown): string | null {
  if (health === null || typeof health !== "object") return null;
  const value = (health as { code_revision?: unknown }).code_revision;
  return typeof value === "string" && /^[0-9a-f]{7,40}$/.test(value) ? value : null;
}

const COMMITS_API = "https://api.github.com/repos/frapercan/PROTEA/commits";

/** The repository's history up to a revision, as a reader opens it. */
export function historyUrl(revision: string | null): string {
  return revision
    ? `https://github.com/frapercan/PROTEA/commits/${revision}`
    : "https://github.com/frapercan/PROTEA/commits/develop";
}

/**
 * The changes up to `revision`, read from the repository, or null when the
 * history cannot be read. Server-side only: cached for an hour per revision, so
 * the repository is asked at most once an hour for each revision an instance
 * runs, whatever the traffic.
 */
export async function readChanges(revision: string, limit = 8): Promise<Change[] | null> {
  try {
    const res = await fetch(`${COMMITS_API}?sha=${encodeURIComponent(revision)}&per_page=40`, {
      headers: { Accept: "application/vnd.github+json" },
      next: { revalidate: 3_600 },
      signal: AbortSignal.timeout(4_000),
    });
    if (!res.ok) return null;
    return changesFromCommits(await res.json(), limit);
  } catch {
    return null;
  }
}
