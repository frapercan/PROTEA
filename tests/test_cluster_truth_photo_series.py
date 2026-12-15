"""The truth-photo series on a cluster: the job that builds a release list's photos and the
login node's fetcher that streams their sources through a rolling window (knowledge-state
data model, design step 4; decisions 5, 7 and 24).

Both scripts run unchanged and offline, as ``tests/test_cluster_job_exits.py`` runs the
other jobs: the cluster's Python is a stand-in that records each photo pass and writes what
the pass would (a photo manifest with the status the test gives), and runs the real
interpreter for everything else, so the release list, the preflight, the snapshot manifests
and the summary are the real ones; ``mmlsquota``, ``pigz``, ``sstat`` and, for the fetcher,
``fetch_source.sh`` are stand-ins too. What is checked:

- a list with a release after the instance's mark, or a stream whose projected peak passes
  the quota share, is refused before any pass or any fetch;
- a release is built once its verified download is present, and a loaded photo runs only
  the secondary-accession pass;
- a refused photo, a refused fetch, a failed download and a failing pass are isolated: the
  job goes on with the rest, names each at the end and exits 3 or 1, and claims success only
  when all are complete;
- a photo built earlier keeps its own revision, and the job's is the snapshot manifest's;
- the runbook's recipes work: a complete photo moved aside is fetched and built again, and a
  release refused at the fetch is fetched again once its folder and marker are moved away;
- the fetcher never holds more raw GAFs than its window, deletes a GAF only once the
  release's snapshot manifest names its sha256 with a complete or refused photo, keeps a
  failed photo's GAF, deletes an archive once no release left pairs with it, records a
  failed download as failed (not refused) and deletes what it left, refuses a release whose
  GO folder has no go-basic.obo without fetching, and stops when nothing moves.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CLUSTER = ROOT / "deploy" / "cluster"
LISTS = CLUSTER / "release_lists" / "instance_211"
#: Two lattice releases of the older GAF series and one loaded photo, as the lattice lists them.
RELEASES = (136, 142, 160)

#: The cluster's Python, stood in for. ``-m protea.core.cut_photo.build|measure PASS`` records
#: "<release> <pass>" in FAKE_CALLS and writes what the pass leaves; FAKE_EXITS gives a pass
#: of a release its exit ("142:rows=1"), FAKE_REFUSED the releases whose photo is refused.
#: Anything else runs the real interpreter on the repository.
FAKE_PYTHON = r"""#!/usr/bin/env python3
import hashlib, json, os, sys
from pathlib import Path

argv = sys.argv[1:]
if argv[:1] != ["-m"] or argv[1].split(".")[-1] not in ("build", "measure"):
    os.environ["PYTHONPATH"] = os.environ["REAL_PYTHONPATH"]
    os.execv(os.environ["REAL_PYTHON"], [os.environ["REAL_PYTHON"], *argv])
name, rest = argv[2], argv[3:]
opts = {rest[i]: rest[i + 1] for i in range(len(rest) - 1) if rest[i].startswith("--")}
out = Path(opts["--out"])
release = opts.get("--cut-release") or out.name
with open(os.environ["FAKE_CALLS"], "a") as calls:
    calls.write(f"{release} {name}\n")
if not sys.stdin.isatty():
    sys.stdin.buffer.read()
sha = lambda p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
out.mkdir(parents=True, exist_ok=True)
if name in ("members", "sequences"):
    (out / f"fake-{name}.json").write_text(json.dumps(opts))
if name == "rows":
    # As the real rows pass: the file always, with a row only when a key is unknown.
    unknown = release in os.environ.get("FAKE_REFUSED", "").split()
    (out / "unknown_evidence.tsv").write_text("code\treference\n" + ("IEA\tGO_REF:\n" * unknown))
if name == "secondaries":
    record = {"merge_identity": "accession_chains_only", "outputs": {},
              "archive_sha256": sha(opts["--archive"])}
    (out / "secondaries.json").write_text(json.dumps(record))
code = 0
for given in os.environ.get("FAKE_EXITS", "").split():
    if given.split("=")[0] == f"{release}:{name}":
        code = int(given.split("=")[1])
if name == "manifest" and code == 0:
    members = json.loads((out / "fake-members.json").read_text())
    sequences = json.loads((out / "fake-sequences.json").read_text())
    refused = release in os.environ.get("FAKE_REFUSED", "").split()
    photo = {"kind": "truth_only", "status": "refused" if refused else "complete",
             "revision": opts["--revision"],
             "refusals": {"unknown_evidence_rows": int(refused)},
             "sources": {"goa": {"url": members["--source-url"],
                                 "sha256": members["--source-sha256"]},
                         "uniprot": {"release": sequences["--release"],
                                     "archive_sha256": sha(sequences["--archive"])}}}
    (out / "photo.json").write_text(json.dumps(photo))
    code = 3 if refused else 0
sys.exit(code)
"""
FAKE_PIGZ = r"""#!/bin/bash
args=()
while [ "$#" -gt 0 ]; do case $1 in -p) shift 2 ;; *) args+=("$1"); shift ;; esac; done
exec gzip "${args[@]}"
"""
#: mmlsquota's table, as the cluster printed it, with fscratch's used blocks from FAKE_USED.
FAKE_MMLSQUOTA = r"""#!/bin/bash
cat <<EOF
                         Block Limits                                               |     File Limits
 Fileset    type             KB      quota      limit   in_doubt    grace |    files   quota    limit in_doubt    grace
home       USR         6398944  100003840  200003584          0     none |    41866   60000   200000        0     none
fscratch   USR       ${FAKE_USED:-189469512} 1000005632 1500004352          0     none |    65369  100000   500000        0     none
EOF
"""
#: fetch_source.sh, stood in for: the file at FAKE_REMOTE/<url without its scheme> is the
#: download; a GO release in FAKE_REFUSE_GO is refused as the real script refuses one, and a
#: URL holding FAKE_FAIL_FETCH fails as a size mismatch does, leaving its file behind.
FAKE_FETCH_SOURCE = r"""#!/bin/bash
URL=$1; FILE=$2; NOT_AFTER=${7:-}
echo "$URL" >> "$FAKE_FETCHES"
log() { echo "$(date -Is) $*"; }
for refused in ${FAKE_REFUSE_GO:-}; do
  case $URL in *"/$refused/ontology/"*) log "REFUSED and removed: $FILE is after $NOT_AFTER"; exit 2 ;; esac
done
mkdir -p "$(dirname "$FILE")"
[ -s "$FILE" ] || cp "$FAKE_REMOTE/${URL#https://}" "$FILE"
if [ -n "${FAKE_FAIL_FETCH:-}" ] && [[ "$URL" == *"$FAKE_FAIL_FETCH"* ]]; then
  echo partial > "$FILE.part3"; log "SIZE MISMATCH $FILE"; exit 1
fi
case $URL in *.obo) log "data-version $(sed -n 's/^data-version: //p' "$FILE") $FILE" ;; esac
log "sha256 $(sha256sum "$FILE" | cut -d' ' -f1) $FILE"
log "SOURCE_FETCHED $FILE"
"""
ABSENT = "#!/bin/sh\nexit 1\n"


def _executable(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    path.chmod(0o755)
    return path


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _rows(
    releases: tuple[int, ...] = RELEASES, changes: dict[int, dict[str, str]] | None = None
) -> list[list[str]]:
    lines = (LISTS / "lookback_lattice.tsv").read_text().splitlines()
    rows = [line.split("\t") for line in lines if not line.startswith("#")]
    for row in rows[1:]:
        for name, value in (changes or {}).get(int(row[0]), {}).items():
            row[rows[0].index(name)] = value
    return [rows[0]] + [row for row in rows[1:] if int(row[0]) in releases]


class Cluster:
    """A shipped CODE_DIR with a test list, the stand-ins, and the folders the scripts use."""

    def __init__(
        self,
        tmp_path: Path,
        releases: tuple[int, ...] = RELEASES,
        changes: dict[int, dict[str, str]] | None = None,
    ) -> None:
        self.tmp = tmp_path
        self.code, self.src, self.out = tmp_path / "code", tmp_path / "src", tmp_path / "photos"
        self.meas = tmp_path / "measured"
        self.calls, self.fetches = tmp_path / "calls", tmp_path / "fetches"
        self.rows = _rows(releases, changes)
        listed = self.code / "deploy" / "cluster" / "release_lists" / "test" / "list.tsv"
        listed.parent.mkdir(parents=True)
        listed.write_text("# a test list\n" + "\n".join("\t".join(r) for r in self.rows) + "\n")
        helper = self.code / "deploy" / "cluster" / "manifest_status.sh"
        helper.write_bytes((CLUSTER / "manifest_status.sh").read_bytes())
        _executable(self.code / "deploy" / "cluster" / "fetch_source.sh", FAKE_FETCH_SOURCE)
        self.python = _executable(tmp_path / "cluster-python", FAKE_PYTHON)
        for name, body in {"pigz": FAKE_PIGZ, "mmlsquota": FAKE_MMLSQUOTA}.items():
            _executable(tmp_path / "bin" / name, body)
        _executable(tmp_path / "bin" / "sstat", ABSENT)
        self.env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("SLURM_") and k not in ("BASH_ENV", "ENV")
        }
        self.env |= {
            "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}",
            "TMPDIR": str(tmp_path),
            "REAL_PYTHON": sys.executable,
            "REAL_PYTHONPATH": str(ROOT),
            "FAKE_CALLS": str(self.calls),
            "FAKE_FETCHES": str(self.fetches),
            "FAKE_REMOTE": str(tmp_path / "remote"),
            "SERIES_POLL_SECONDS": "0.1",
        }

    def row(self, release: int) -> dict[str, str]:
        row = next(r for r in self.rows if r[0] == str(release))
        return dict(zip(self.rows[0], row, strict=True))

    def remote(self) -> None:
        """The public sources of every listed release, where the fetch stand-in finds them."""
        for release in RELEASES:
            row = self.row(release)
            base = self.tmp / "remote"
            gaf = base / row["gaf_url"].removeprefix("https://")
            gaf.parent.mkdir(parents=True, exist_ok=True)
            gaf.write_bytes(gzip.compress(f"gaf {release}\n".encode(), mtime=0))
            archive = base / row["uniprot_archive_url"].removeprefix("https://")
            archive.parent.mkdir(parents=True, exist_ok=True)
            archive.write_bytes(f"archive {row['uniprot_release']}\n".encode())
            obo = base / "release.geneontology.org" / row["go_release"] / "ontology"
            obo /= "go-basic.obo"
            obo.parent.mkdir(parents=True, exist_ok=True)
            obo.write_text(
                f"format-version: 1.2\ndata-version: releases/{row['go_data_version']}\n"
            )

    def fetched(self, release: int, *, gaf_sha: str = "", go_version: str = "") -> None:
        """What the fetcher leaves for a release: its files and its verified marker."""
        row = self.row(release)
        files = [("go_basic_obo", self.src / "go" / row["go_release"] / "go-basic.obo")]
        files.append(("uniprot_archive", self.src / "uniprot" / f"{row['uniprot_release']}.tar"))
        if row["role"] != "loaded_photo":
            files.append(("gaf", self.src / "goa" / row["gaf_url"].rsplit("/", 1)[-1]))
        version = go_version or row["go_data_version"]
        lines = []
        for kind, path in files:
            path.parent.mkdir(parents=True, exist_ok=True)
            if kind == "go_basic_obo":
                path.write_text(f"format-version: 1.2\ndata-version: releases/{version}\n")
            elif kind == "gaf":
                path.write_bytes(gzip.compress(f"gaf {release}\n".encode(), mtime=0))
            elif not path.exists():
                path.write_bytes(f"archive {row['uniprot_release']}\n".encode())
            sha = gaf_sha if kind == "gaf" and gaf_sha else _sha(path)
            lines.append(f"{kind}\t{path}\t{sha}\t{path.stat().st_size}\t")
        marker = self.src / "fetched" / f"{release}.verified"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text("\n".join(lines) + "\n")

    def job(self, mark: str = "211", **env: str) -> Run:
        args = [str(self.python), str(self.code), "test/list.tsv", mark, str(self.src)]
        args += [str(self.meas), str(self.out), "rev", "3"]
        done = subprocess.run(
            ["bash", str(CLUSTER / "cut_photo_truth_series.sh"), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
            env=self.env | env,
        )
        return Run(done.returncode, done.stdout.splitlines(), done.stderr, self.calls)

    def fetcher(self, mark: str = "211", window: str = "1", **env: str) -> subprocess.Popen[str]:
        args = [str(self.python), str(self.code), "test/list.tsv", mark, str(self.src)]
        args += [str(self.out), window]
        return subprocess.Popen(
            ["bash", str(CLUSTER / "fetch_release_series.sh"), *args],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=self.env | env,
        )

    def gafs(self) -> list[str]:
        folder = self.src / "goa"
        return sorted(p.name for p in folder.iterdir()) if folder.is_dir() else []

    def snapshot(self, release: int, status: str) -> None:
        """What the job leaves once a release is processed, as the fetcher reads it."""
        marker = (self.src / "fetched" / f"{release}.verified").read_text()
        gaf = [line.split("\t")[2] for line in marker.splitlines() if line.startswith("gaf\t")]
        record = {"status": status, "goa": {"sha256": gaf[0] if gaf else ""}}
        folder = self.out / str(release)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "snapshot.json").write_text(json.dumps(record))


class Run:
    def __init__(self, code: int, lines: list[str], stderr: str, calls: Path) -> None:
        self.code, self.lines, self.stderr = code, lines, stderr
        self.passes: dict[str, list[str]] = {}
        if calls.exists():
            for line in calls.read_text().splitlines():
                release, name = line.split()
                self.passes.setdefault(release, []).append(name)

    def has(self, text: str) -> bool:
        return any(text in line for line in self.lines)

    def __repr__(self) -> str:
        return "\n".join(self.lines) + "\n--- stderr\n" + self.stderr


def _status(cluster: Cluster, release: int) -> str:
    return str(json.loads((cluster.out / str(release) / "snapshot.json").read_text())["status"])


PHOTO_PASSES = ["superset", "members", "rows", "sequences", "secondaries", "manifest"]


class TestTheJob:
    def test_every_release_complete_ends_with_the_success_line(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        run = cluster.job()
        assert run.code == 0, run
        assert run.lines[-1].endswith(f" TRUTH_PHOTO_SERIES_BUILT {cluster.out}"), run
        assert run.passes == {"136": PHOTO_PASSES, "142": PHOTO_PASSES, "160": ["secondaries"]}
        assert {r: _status(cluster, r) for r in RELEASES} == dict.fromkeys(RELEASES, "complete")
        assert run.has("SERIES 3 releases: complete 3, refused 0, failed 0")
        assert run.has("QUOTA fscratch used") and run.has("WINDOW 6 of at most 6")
        assert run.has("release 136: manifest exit 0 (complete); sha256 ")

    def test_a_refused_photo_is_named_at_the_end_and_the_rest_are_built(
        self, tmp_path: Path
    ) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        run = cluster.job(FAKE_REFUSED="136")
        assert run.code == 3, run
        assert not run.has("TRUTH_PHOTO_SERIES_BUILT")
        assert run.has("release 136: manifest exit 3 (refused)")
        refused = f"unknown evidence in {cluster.out / '136' / 'unknown_evidence.tsv'}"
        assert any(line.split(" ", 1)[1].startswith("REFUSED 136: ") for line in run.lines), run
        assert run.has(refused), run
        assert (_status(cluster, 136), _status(cluster, 142)) == ("refused", "complete")

    def test_a_failing_pass_fails_its_release_alone(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        run = cluster.job(FAKE_EXITS="142:rows=1")
        assert run.code == 1, run
        assert run.passes["142"] == ["superset", "members", "rows"]
        assert run.has("FAILED 142: the rows pass exited 1")
        assert (_status(cluster, 136), _status(cluster, 160)) == ("complete", "complete")

    def test_a_gaf_that_is_not_the_fetched_one_is_never_read(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release, gaf_sha="0" * 64 if release == 136 else "")
        run = cluster.job()
        assert run.code == 1, run
        assert "136" not in run.passes and run.has("FAILED 136: the gaf-sha256 pass exited 2")

    def test_a_release_after_the_instances_mark_refuses_the_job(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        run = cluster.job(mark="150")
        assert run.code == 2, run
        assert run.has("REFUSED: release 160: after the instance's mark 150")
        assert run.passes == {} and not cluster.out.exists()

    def test_a_peak_past_the_quota_share_refuses_the_job(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        run = cluster.job(FAKE_USED="999000000")
        assert run.code == 2, run
        assert run.has("PROJECTED_PEAK window 1:") and run.has("REFUSED: not even one release")
        assert run.passes == {}

    def test_a_refused_fetch_is_recorded_and_the_series_goes_on(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in (136, 160):
            cluster.fetched(release)
        (cluster.src / "fetched" / "142.refused").write_text("the GO file of 2015-04-01: gone\n")
        run = cluster.job()
        assert run.code == 3, run
        assert run.has("REFUSED 142: the fetch refused it: the GO file of 2015-04-01: gone")
        assert "142" not in run.passes and _status(cluster, 160) == "complete"

    def test_a_go_file_after_the_goa_date_refuses_its_release(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release, go_version="2014-10-29" if release == 136 else "")
        run = cluster.job()
        assert run.code == 3, run
        assert run.has("REFUSED 136: the GO file is the data-version 2014-10-29, after 2014-10-28")
        # Its rows pass wrote unknown_evidence.tsv with only its header: not named.
        assert not run.has("unknown evidence"), run

    def test_a_failed_download_fails_its_release_alone(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in (136, 160):
            cluster.fetched(release)
        failed = "the GAF of 142 (exit 1): SIZE MISMATCH"
        (cluster.src / "fetched" / "142.failed").write_text(failed + "\n")
        run = cluster.job()
        assert run.code == 1, run
        assert run.has(f"FAILED 142: the fetch failed: {failed}")
        assert "142" not in run.passes and _status(cluster, 136) == "complete"

    def test_a_marker_whose_gaf_is_gone_waits_for_the_stream(self, tmp_path: Path) -> None:
        """A photo moved aside to be rebuilt: its GAF went with the stream's deletion."""
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        gaf = cluster.src / "goa" / cluster.row(136)["gaf_url"].rsplit("/", 1)[-1]
        gaf.unlink()
        (cluster.src / "fetched" / "stream.stopped").write_text("nothing moved\n")
        run = cluster.job()
        assert run.code == 4, run
        assert run.has(f"release 136: its .verified marker names {gaf}, which is not on disk;")
        assert not run.has("gaf-sha256") and "136" not in run.passes
        assert run.has("NOT_PROCESSED 136 142 160")

    def test_a_stopped_stream_ends_the_job_with_4(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in (136, 142):
            cluster.fetched(release)
        (cluster.src / "fetched" / "stream.stopped").write_text("nothing moved\n")
        run = cluster.job()
        assert run.code == 4, run
        assert run.has("the fetch stream stopped before release 160: nothing moved")
        assert run.has("NOT_PROCESSED 160")

    def test_a_release_already_processed_is_not_built_again(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        assert cluster.job().code == 0
        cluster.calls.unlink()
        run = cluster.job()
        assert run.code == 0 and run.passes == {}, run
        assert run.has("release 136 (lattice): already processed, not built again")

    def test_a_pilot_photo_gets_its_secondary_accessions_and_its_manifest_again(
        self, tmp_path: Path
    ) -> None:
        """A photo cut_photo_truth.sh built into the same folders: no pass reads its GAF again."""
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        assert cluster.job().code == 0
        for name in ("snapshot.json", "secondaries.json"):
            (cluster.out / "136" / name).unlink()
        cluster.calls.unlink()
        run = cluster.job()
        assert run.code == 0, run
        assert run.passes == {"136": ["secondaries", "manifest"]}
        assert run.has(
            "release 136 (lattice): a photo built earlier, status complete, revision rev;"
        )
        assert _status(cluster, 136) == "complete"

    def test_a_photo_built_earlier_keeps_its_own_revision(self, tmp_path: Path) -> None:
        """Its passes ran at the pilot's revision; the job's ran the secondary accessions."""
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        assert cluster.job().code == 0
        photo_path = cluster.out / "136" / "photo.json"
        photo = json.loads(photo_path.read_text()) | {"revision": "pilot"}
        photo_path.write_text(json.dumps(photo))
        for name in ("snapshot.json", "secondaries.json"):
            (cluster.out / "136" / name).unlink()
        run = cluster.job()
        assert run.code == 0, run
        assert run.has("a photo built earlier, status complete, revision pilot;")
        assert json.loads(photo_path.read_text())["revision"] == "pilot"
        snapshot = json.loads((cluster.out / "136" / "snapshot.json").read_text())
        assert (snapshot["revision"], snapshot["photo"]["revision"]) == ("rev", "pilot")

    def test_a_folder_without_a_photo_manifest_is_left_and_named(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        for release in RELEASES:
            cluster.fetched(release)
        (cluster.out / "142").mkdir(parents=True)
        (cluster.out / "142" / "members.parquet").write_bytes(b"")
        run = cluster.job()
        assert run.code == 1, run
        assert "142" not in run.passes and run.has("holds files but no photo manifest")
        assert run.has("FAILED 142: files but no snapshot manifest")


def _wait_for(check: Callable[[], bool], process: subprocess.Popen[str], what: str) -> None:
    deadline = time.monotonic() + 60
    while not check():
        if process.poll() is not None or time.monotonic() > deadline:
            out = process.stdout.read() if process.stdout else ""
            process.kill()
            pytest.fail(f"waiting for {what}; the fetcher said:\n{out}")
        time.sleep(0.05)


def _finish(process: subprocess.Popen[str]) -> tuple[int, str]:
    out, _ = process.communicate(timeout=60)
    return process.returncode, out


class TestTheFetcher:
    def test_the_window_holds_and_a_gaf_goes_only_once_its_photo_is_verified(
        self, tmp_path: Path
    ) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        process = cluster.fetcher()
        verified = cluster.src / "fetched"
        _wait_for(lambda: (verified / "136.verified").exists(), process, "release 136")
        time.sleep(0.5)
        # The window is one raw GAF: 142's waits while 136's photo is not verified.
        assert cluster.gafs() == ["gene_association.goa_uniprot.136.gz"]
        cluster.snapshot(136, "complete")
        _wait_for(lambda: (verified / "142.verified").exists(), process, "release 142")
        assert cluster.gafs() == ["gene_association.goa_uniprot.142.gz"]
        _wait_for(lambda: (verified / "160.verified").exists(), process, "release 160")
        cluster.snapshot(142, "refused")
        cluster.snapshot(160, "complete")
        code, out = _finish(process)
        assert code == 0, out
        assert cluster.gafs() == []
        gaf_136 = (cluster.tmp / "remote" / cluster.row(136)["gaf_url"][8:]).read_bytes()
        sha = hashlib.sha256(gaf_136).hexdigest()
        assert f"DELETED {cluster.src}/goa/gene_association.goa_uniprot.136.gz sha256 {sha}" in out
        assert "photo 142 is refused" in out
        # Every archive goes once no listed release needs it; the GO files stay.
        assert not list((cluster.src / "uniprot").iterdir())
        assert len(list((cluster.src / "go").rglob("go-basic.obo"))) == 3
        assert "STREAM_DONE fetched 3, refused at the fetch 0, failed at the fetch 0," in out
        # The loaded photo's GAF is never fetched: it was built earlier.
        assert not any("goa_uniprot_all.gaf.160" in u for u in cluster.fetches.read_text().split())

    def test_a_failed_photo_keeps_its_gaf_and_the_stream_stops_when_idle(
        self, tmp_path: Path
    ) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        process = cluster.fetcher(SERIES_IDLE_SECONDS="2")
        _wait_for(lambda: (cluster.src / "fetched" / "136.verified").exists(), process, "136")
        cluster.snapshot(136, "failed")
        code, out = _finish(process)
        assert code == 4, out
        assert "KEPT " in out and "photo 136 is failed" in out and "STREAM_STOPPED" in out
        assert cluster.gafs() == ["gene_association.goa_uniprot.136.gz"]
        assert (cluster.src / "fetched" / "stream.stopped").exists()
        assert not (cluster.src / "fetched" / "142.verified").exists()

    def test_a_refused_go_file_refuses_its_release_and_the_stream_goes_on(
        self, tmp_path: Path
    ) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        go_136 = cluster.row(136)["go_release"]
        process = cluster.fetcher(FAKE_REFUSE_GO=go_136)
        _wait_for(lambda: (cluster.src / "fetched" / "142.verified").exists(), process, "142")
        refused = (cluster.src / "fetched" / "136.refused").read_text()
        assert refused.startswith(f"the GO file of {go_136}: ")
        assert "goa_uniprot.136" not in cluster.fetches.read_text()
        process.kill()
        process.communicate(timeout=60)

    @pytest.mark.parametrize(
        ("mark", "env", "said"),
        [
            ("150", {}, "REFUSED: release 160: after the instance's mark 150"),
            ("228", {}, "REFUSED: the mark 228 is after the mark 227"),
            ("211", {"FAKE_USED": "999000000"}, "REFUSED: not even one release in flight"),
        ],
    )
    def test_a_stream_it_cannot_run_is_refused_before_any_fetch(
        self, tmp_path: Path, mark: str, env: dict[str, str], said: str
    ) -> None:
        cluster = Cluster(tmp_path)
        code, out = _finish(cluster.fetcher(mark=mark, **env))
        assert code == 2 and said in out, out
        assert not cluster.fetches.exists()

    def test_a_failed_download_is_failed_not_refused_and_its_file_goes(
        self, tmp_path: Path
    ) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        process = cluster.fetcher(window="3", FAKE_FAIL_FETCH="goa_uniprot.142.gz")
        _wait_for(lambda: (cluster.src / "fetched" / "160.verified").exists(), process, "160")
        process.kill()
        out, _ = process.communicate(timeout=60)
        failed = (cluster.src / "fetched" / "142.failed").read_text()
        assert failed.startswith("the GAF of 142 (exit 1): ") and "SIZE MISMATCH" in failed
        assert not (cluster.src / "fetched" / "142.refused").exists()
        gaf = cluster.src / "goa" / "gene_association.goa_uniprot.142.gz"
        assert f"DELETED {gaf}: left by a failed download of release 142" in out
        assert f"DELETED {gaf}.part3: left by a failed download of release 142" in out
        assert cluster.gafs() == ["gene_association.goa_uniprot.136.gz"]

    def test_a_go_folder_without_go_basic_is_refused_without_a_fetch(self, tmp_path: Path) -> None:
        """GO published no go-basic.obo before 2013-04-01; the list says so for such rows."""
        cluster = Cluster(
            tmp_path, changes={142: {"go_basic_obo_bytes": "0", "go_data_version": "none"}}
        )
        cluster.remote()
        process = cluster.fetcher(window="3")
        _wait_for(lambda: (cluster.src / "fetched" / "160.verified").exists(), process, "160")
        process.kill()
        process.communicate(timeout=60)
        refused = (cluster.src / "fetched" / "142.refused").read_text()
        assert refused.startswith(
            f"the GO release {cluster.row(142)['go_release']} has no go-basic"
        )
        assert "goa_uniprot.142" not in cluster.fetches.read_text()

    def test_a_window_above_six_is_refused(self, tmp_path: Path) -> None:
        code, out = _finish(Cluster(tmp_path).fetcher(window="7"))
        assert code == 2 and "WINDOW_MAX is 1 to 6, not 7" in out


class TestTheRecipes:
    """The runbook's recipes, as an operator would run them, with both scripts."""

    def _both(self, cluster: Cluster) -> tuple[Run, int, str]:
        process = cluster.fetcher(window="3")
        run = cluster.job()
        code, out = _finish(process)
        return run, code, out

    def test_a_complete_photo_moved_aside_is_fetched_and_built_again(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        for release in RELEASES:
            cluster.fetched(release)
        assert cluster.job().code == 0
        # The stream had deleted the GAF of the complete photo; the marker stays.
        gaf = cluster.src / "goa" / cluster.row(136)["gaf_url"].rsplit("/", 1)[-1]
        gaf.unlink()
        cluster.calls.unlink()
        # The recipe: move the folder aside, restart the stream, submit the job.
        (cluster.out / "136").rename(tmp_path / "set-aside-136")
        run, code, out = self._both(cluster)
        assert run.code == 0 and code == 0, (run, out)
        assert run.passes == {"136": PHOTO_PASSES}
        assert f"STALE {cluster.src}/fetched/136.verified: it names {gaf}" in out
        assert f"DELETED {cluster.src}/fetched/136.verified" in out
        assert cluster.row(136)["gaf_url"] in cluster.fetches.read_text().split()
        assert _status(cluster, 136) == "complete" and cluster.gafs() == []

    def test_a_release_refused_at_the_fetch_is_fetched_again(self, tmp_path: Path) -> None:
        cluster = Cluster(tmp_path)
        cluster.remote()
        for release in (136, 160):
            cluster.fetched(release)
        (cluster.src / "fetched" / "142.refused").write_text("the GO file of 2015-04-01: gone\n")
        assert cluster.job().code == 3 and _status(cluster, 142) == "refused"
        cluster.calls.unlink()
        # The recipe: move the folder aside, delete the marker, restart the stream, submit.
        (cluster.out / "142").rename(tmp_path / "set-aside-142")
        (cluster.src / "fetched" / "142.refused").unlink()
        run, code, out = self._both(cluster)
        assert run.code == 0 and code == 0, (run, out)
        assert run.passes == {"142": PHOTO_PASSES}
        assert _status(cluster, 142) == "complete"
        assert "STREAM_DONE fetched 1, refused at the fetch 0, failed at the fetch 0," in out
