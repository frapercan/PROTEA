import { describe, expect, it } from "vitest";
import { changeFromSubject, changesFromCommits, historyUrl, revisionFromHealth } from "./recentChanges";

describe("what is new, read from the merged pull requests", () => {
  it("reads a squash-merge subject into its kind, area, title and number", () => {
    expect(
      changeFromSubject(
        "feat(calibration): rungs 7 and 8, the coverage guarantee and the pick on the fitting windows (#1324)",
        "2026-11-29T12:13:54Z",
      ),
    ).toEqual({
      date: "2026-11-29",
      number: 1324,
      kind: "feat",
      area: "calibration",
      title: "Rungs 7 and 8, the coverage guarantee and the pick on the fitting windows",
    });
  });

  it("reads a subject with no area", () => {
    expect(changeFromSubject("docs: 227->230 is the held-out test window (#1299)", "2026-11-23T13:42:09Z")).toMatchObject({
      kind: "docs",
      area: null,
      title: "227->230 is the held-out test window",
    });
  });

  it("skips what a reader of the site would not notice, and what is not a merged pull request", () => {
    expect(changeFromSubject("ci(coverage): upload the Postgres suite's coverage (#1328)", "2026-11-29T00:00:00Z")).toBeNull();
    expect(changeFromSubject("chore(deps): bump next (#1)", "2026-11-29T00:00:00Z")).toBeNull();
    expect(changeFromSubject("Merge pull request #1295 from frapercan/integration/three-families", "2026-11-23T00:00:00Z")).toBeNull();
    expect(changeFromSubject("fix(web): a direct push with no number", "2026-11-23T00:00:00Z")).toBeNull();
  });

  it("keeps the listing's order, newest first, up to the limit, and survives malformed entries", () => {
    const listing = [
      { commit: { message: "fix(count-map): the script starts on its own (#1332)\n\nbody", committer: { date: "2026-11-30T00:10:00Z" } } },
      { commit: { message: "ci(coverage): skipped (#1328)", committer: { date: "2026-11-29T20:00:00Z" } } },
      { commit: null },
      "not an entry",
      { commit: { message: "docs(adr): D63, D64 and D65 (#1223)", committer: { date: "2026-11-29T19:00:00Z" } } },
      { commit: { message: "feat(window): a sample of its targets (#1315)", committer: { date: "2026-11-28T10:00:00Z" } } },
    ];
    expect(changesFromCommits(listing, 2).map((c) => c.number)).toEqual([1332, 1223]);
    expect(changesFromCommits({ message: "rate limited" })).toEqual([]);
  });

  it("reads the revision an API reports, and nothing that is not one", () => {
    expect(revisionFromHealth({ status: "ok", code_revision: "7c2286782268970bc07aceb6e705780be0d049dd" })).toBe(
      "7c2286782268970bc07aceb6e705780be0d049dd",
    );
    expect(revisionFromHealth({ status: "ok" })).toBeNull();
    expect(revisionFromHealth([])).toBeNull();
    expect(revisionFromHealth({ code_revision: "main; rm -rf /" })).toBeNull();
  });

  it("links the history of the revision, or develop's when there is none", () => {
    expect(historyUrl("7c22867")).toBe("https://github.com/frapercan/PROTEA/commits/7c22867");
    expect(historyUrl(null)).toBe("https://github.com/frapercan/PROTEA/commits/develop");
  });
});
