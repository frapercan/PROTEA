"""The cluster jobs' exits and success lines: a job claims success only when every pass did.

Each job script under ``deploy/cluster/`` runs its passes as ``PYTHON -m <tool> <pass>``.
Here PYTHON is a stand-in that records each pass, writes the manifests a manifest pass
writes with the status the test gives, and exits with the code the test gives the pass.
The scripts run unchanged, offline, so what is checked is what a cluster runs:

- the success line is printed, last, only when every pass exited 0;
- otherwise the job exits with the first failing pass's code (3 for a refused manifest),
  never 0;
- the line that reports the manifest pass names the manifest's status in words
  (``manifest exit 3 (refused)``), not a legend of exit codes that reads like counts.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import os
import re
import subprocess
import sys
import tarfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CLUSTER = ROOT / "deploy" / "cluster"

#: The cluster's Python, stood in for. ``-c`` runs the real interpreter (a script reads a
#: manifest's status with it); ``-m TOOL PASS ...`` records PASS, drains its input, writes
#: each manifest named in FAKE_MANIFESTS with FAKE_STATUS when PASS is the manifest pass and
#: FAKE_STATUS is set, and exits with the code FAKE_EXITS gives PASS ("manifest=3"), else 0.
FAKE_PYTHON = r"""#!/bin/bash
if [ "$1" = "-c" ]; then exec "$REAL_PYTHON" "$@"; fi
pass=$3
echo "$pass" >> "$FAKE_CALLS"
cat > /dev/null
if [ "$pass" = manifest ] && [ -n "$FAKE_STATUS" ]; then
  for manifest in $FAKE_MANIFESTS; do
    mkdir -p "$(dirname "$manifest")"
    printf '{"status": "%s"}\n' "$FAKE_STATUS" > "$manifest"
  done
fi
code=0
for given in $FAKE_EXITS; do [ "${given%%=*}" = "$pass" ] && code=${given#*=}; done
exit "$code"
"""

#: pigz, stood in for by gzip (the thread count dropped), so no test needs pigz installed.
FAKE_PIGZ = r"""#!/bin/bash
args=()
while [ "$#" -gt 0 ]; do case $1 in -p) shift 2 ;; *) args+=("$1"); shift ;; esac; done
exec gzip "${args[@]}"
"""

#: The line a reader of a log takes as "the manifest pass exited 0".
MANIFEST_EXIT_ZERO = re.compile(r"\bmanifest exit 0\b")


def _file(path: Path, content: bytes = b"x") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def _executable(path: Path, content: str) -> Path:
    _file(path, content.encode())
    path.chmod(0o755)
    return path


def _goa(tmp_path: Path) -> str:
    """A GOA file of cut 211 and a Swiss-Prot archive; the GOA sha256, which the job checks."""
    goa = _file(tmp_path / "src" / "goa_uniprot_all.gaf.211.gz", gzip.compress(b"!gaf\n"))
    _file(tmp_path / "src" / "uniprot_sprot-only2022_03.tar.gz")
    return hashlib.sha256(goa.read_bytes()).hexdigest()


def _knowledgebase(archive: Path) -> None:
    """A knowledgebase archive holding its TrEMBL flat file, in two parts as fetched."""
    trembl = gzip.compress(b"ID   A0A000_ENTRY\n//\n")
    blob = io.BytesIO()
    with tarfile.open(fileobj=blob, mode="w:gz") as tar:
        member = tarfile.TarInfo("knowledgebase/uniprot_trembl.dat.gz")
        member.size = len(trembl)
        tar.addfile(member, io.BytesIO(trembl))
    data = blob.getvalue()
    _file(archive.parent / f"{archive.name}.part0", data[: len(data) // 2])
    _file(archive.parent / f"{archive.name}.part1", data[len(data) // 2 :])


def _photo_truth(tmp_path: Path) -> list[str]:
    """CODE_DIR CUT CUT_DATE UNIPROT_RELEASE UNIPROT_PUBLISHED SRC_DIR MEASURED_DIR OUT
    REVISION GOA_URL GOA_SHA256 UNIPROT_URL."""
    at_cut = [str(tmp_path / "code"), "211", "2022-09-07", "2022_03", "2022-05-25"]
    folders = [str(tmp_path / "src"), str(tmp_path / "measured"), str(tmp_path / "out")]
    goa = ["https://example.org/goa", _goa(tmp_path), "https://example.org/sprot"]
    return [*at_cut, *folders, "rev", *goa]


def _photo_build(tmp_path: Path) -> list[str]:
    """The truth-only job's arguments, then KB_ARCHIVE KB_MD5 KB_URL."""
    for name in ("superset.tsv", "superset.json", "neighbours.parquet", "neighbours.json"):
        _file(tmp_path / "measured" / name)
    archive = tmp_path / "src" / "knowledgebase2022_03.tar.gz"
    _knowledgebase(archive)
    return [*_photo_truth(tmp_path), str(archive), "0" * 32, "https://example.org/kb"]


def _mmseqs(tmp_path: Path) -> list[str]:
    """The MMseqs2 binary and its sha256 (never run: every pass is stood in for)."""
    return [str(_executable(tmp_path / "mmseqs", "#!/bin/sh\nexit 0\n")), "0" * 64]


def _photo(tmp_path: Path, cut: int = 211) -> str:
    return str(_file(tmp_path / f"photo-{cut}" / "photo.json", b"{}").parent)


def _homology(tmp_path: Path, sample: str | None = None) -> list[str]:
    """CODE_DIR PHOTO_DIR OUT REVISION MMSEQS MMSEQS_SHA256 [SAMPLE]."""
    head = [str(tmp_path / "code"), _photo(tmp_path), str(tmp_path / "out"), "rev"]
    return [*head, *_mmseqs(tmp_path), *([sample] if sample else [])]


def _families(tmp_path: Path, mode: str | None = None) -> list[str]:
    """CODE_DIR PHOTO_DIR BANK_DIR LEXICON_NAME OUT REVISION MMSEQS MMSEQS_SHA256 [MODE]."""
    _file(tmp_path / "bank" / "lexicon" / "lexico-93k" / "lexicon-bank.json", b"{}")
    head = [str(tmp_path / "code"), _photo(tmp_path), str(tmp_path / "bank"), "lexico-93k"]
    head += [str(tmp_path / "out"), "rev"]
    return [*head, *_mmseqs(tmp_path), *([mode] if mode else [])]


def _self_scores(tmp_path: Path, sample: str = "full") -> list[str]:
    """CODE_DIR OUT REVISION MMSEQS MMSEQS_SHA256 SAMPLE PHOTO_DIR..., two photos."""
    head = [str(tmp_path / "code"), str(tmp_path / "out"), "rev"]
    photos = [_photo(tmp_path, 160), _photo(tmp_path, 177)]
    return [*head, *_mmseqs(tmp_path), sample, *photos]


@dataclass(frozen=True)
class Job:
    """A job script, the arguments it runs with and what it writes into its OUT folder."""

    script: str
    #: The positional arguments after PYTHON, given the test's folder.
    arguments: Callable[[Path], list[str]]
    #: The manifests its manifest pass writes, relative to OUT.
    manifests: tuple[str, ...]
    #: The success line, followed by OUT.
    success: str
    #: A pass before the manifest pass, made to fail.
    earlier_pass: str


JOBS = [
    Job("cut_photo_build.sh", _photo_build, ("photo.json",), "CUT_PHOTO_BUILT", "rows"),
    Job("cut_photo_truth.sh", _photo_truth, ("photo.json",), "CUT_PHOTO_BUILT", "rows"),
    Job("homology_build.sh", _homology, ("homology.json",), "HOMOLOGY_BUILT", "search"),
    Job(
        "segment_families.sh",
        _families,
        ("segment-families.json",),
        "SEGMENT_FAMILIES_DONE",
        "search",
    ),
    Job(
        "homology_self_scores.sh",
        _self_scores,
        ("160/self-scores.json", "177/self-scores.json"),
        "HOMOLOGY_SELF_SCORES_BUILT",
        "align",
    ),
]


@dataclass(frozen=True)
class Run:
    code: int
    lines: list[str]
    passes: list[str]
    stderr: str

    def has(self, pattern: str) -> bool:
        """Whether a log line matches ``pattern`` (a regular expression)."""
        return any(re.search(pattern, line) for line in self.lines)

    def __str__(self) -> str:
        return "\n".join(self.lines) + "\n--- stderr\n" + self.stderr


def _run(
    tmp_path: Path,
    script: str,
    arguments: list[str],
    *,
    exits: str = "",
    status: str = "",
    manifests: list[Path] | None = None,
) -> Run:
    """Run a job script with the stand-ins; its exit, log lines and the passes it ran."""
    python = _executable(tmp_path / "cluster-python", FAKE_PYTHON)
    _executable(tmp_path / "bin" / "pigz", FAKE_PIGZ)
    calls = tmp_path / "calls"
    env = {key: value for key, value in os.environ.items() if not key.startswith("SLURM_")}
    env |= {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}",
        "TMPDIR": str(tmp_path),
        "REAL_PYTHON": sys.executable,
        "FAKE_CALLS": str(calls),
        "FAKE_EXITS": exits,
        "FAKE_STATUS": status,
        "FAKE_MANIFESTS": " ".join(str(path) for path in manifests or []),
    }
    done = subprocess.run(
        ["bash", str(CLUSTER / script), str(python), *arguments],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
    )
    passes = calls.read_text().split() if calls.exists() else []
    return Run(done.returncode, done.stdout.splitlines(), passes, done.stderr)


def _job_run(tmp_path: Path, job: Job, *, exits: str = "", status: str = "") -> Run:
    manifests = [tmp_path / "out" / name for name in job.manifests]
    arguments = job.arguments(tmp_path)
    return _run(tmp_path, job.script, arguments, exits=exits, status=status, manifests=manifests)


@pytest.mark.parametrize("script", sorted(path.name for path in CLUSTER.glob("*.sh")))
def test_every_cluster_script_parses(script: str) -> None:
    done = subprocess.run(
        ["bash", "-n", str(CLUSTER / script)], capture_output=True, text=True, timeout=30
    )
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_complete_manifest_ends_with_the_success_line(job: Job, tmp_path: Path) -> None:
    run = _job_run(tmp_path, job, status="complete")
    assert run.code == 0, run
    assert run.lines[-1].endswith(f" {job.success} {tmp_path / 'out'}"), run
    assert run.has(r" manifest exit 0 \(complete\)(; sha256 [0-9a-f]{64})?$"), run
    assert any(MANIFEST_EXIT_ZERO.search(line) for line in run.lines)
    assert run.passes[-1] == "manifest"


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_refused_manifest_exits_3_without_the_success_line(job: Job, tmp_path: Path) -> None:
    run = _job_run(tmp_path, job, exits="manifest=3", status="refused")
    assert run.code == 3, run
    assert not run.has(job.success), run
    assert run.has(r" manifest exit 3 \(refused\)"), run
    assert not any(MANIFEST_EXIT_ZERO.search(line) for line in run.lines)


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_failing_pass_stops_the_job_with_its_own_code(job: Job, tmp_path: Path) -> None:
    run = _job_run(tmp_path, job, exits=f"{job.earlier_pass}=2", status="complete")
    assert run.code == 2, run
    assert job.earlier_pass in run.passes and "manifest" not in run.passes
    assert not run.has(job.success), run


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_manifest_pass_that_crashes_reads_no_status(job: Job, tmp_path: Path) -> None:
    # A pass that crashes writes no manifest, so no status is read; its exit is the job's.
    run = _job_run(tmp_path, job, exits="manifest=1")
    assert run.code == 1, run
    assert run.has(r" manifest exit 1 \((failed|no manifest written)\)"), run
    assert not run.has(job.success), run


def test_a_sampled_homology_table_is_named_a_measurement(tmp_path: Path) -> None:
    run = _run(
        tmp_path,
        "homology_build.sh",
        _homology(tmp_path, sample="1000"),
        status="measurement",
        manifests=[tmp_path / "out" / "homology.json"],
    )
    assert run.code == 0, run
    assert run.has(r" manifest exit 0 \(measurement\); sha256 [0-9a-f]{64}$"), run
    assert run.lines[-1].endswith(f" HOMOLOGY_BUILT {tmp_path / 'out'}"), run


def test_the_self_scores_log_names_each_manifest_with_its_sha256(tmp_path: Path) -> None:
    manifests = [tmp_path / "out" / str(cut) / "self-scores.json" for cut in (160, 177)]
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path, sample="2000"),
        status="measurement",
        manifests=manifests,
    )
    assert run.code == 0, run
    assert run.has(r"check pass in \d+ s, exit 0 \(every bit score equal\)$"), run
    for manifest in manifests:
        words = next(line.split() for line in run.lines if str(manifest) in line.split())
        assert words[words.index("status") + 1] == "measurement"
        assert words[words.index("sha256") + 1] == hashlib.sha256(manifest.read_bytes()).hexdigest()
    assert run.has(r" manifest exit 0 \(measurement\)$"), run
    assert run.lines[-1].endswith(f" HOMOLOGY_SELF_SCORES_BUILT {tmp_path / 'out'}"), run


def test_a_sampled_check_that_differs_exits_4_after_the_manifests(tmp_path: Path) -> None:
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path, sample="2000"),
        exits="check=4",
        status="measurement",
        manifests=[tmp_path / "out" / str(cut) / "self-scores.json" for cut in (160, 177)],
    )
    # The check pass came first, so its code is the job's; the manifests are still written.
    assert run.code == 4, run
    assert run.passes[-2:] == ["check", "manifest"]
    assert run.has(r"check pass in \d+ s, exit 4 \(some bit scores differ\)$"), run
    assert not run.has("HOMOLOGY_SELF_SCORES_BUILT"), run


def test_one_pass_of_the_segment_families_ends_with_the_success_line(tmp_path: Path) -> None:
    run = _run(tmp_path, "segment_families.sh", _families(tmp_path, mode="search"))
    assert run.code == 0, run
    assert run.passes == ["search"]
    assert not run.has("manifest exit"), run
    assert run.lines[-1].endswith(f" SEGMENT_FAMILIES_DONE {tmp_path / 'out'}"), run


def test_an_unknown_mode_of_the_segment_families_runs_no_pass(tmp_path: Path) -> None:
    run = _run(tmp_path, "segment_families.sh", _families(tmp_path, mode="serach"))
    assert run.code == 2, run
    assert run.passes == []
    assert run.has("REFUSED: unknown mode serach$"), run
    assert not run.has("SEGMENT_FAMILIES_DONE"), run


@pytest.mark.parametrize(
    ("mode", "exits", "status", "code", "said"),
    [
        (["manifest"], "", "complete", 0, "complete"),
        (["manifest"], "manifest=3", "refused", 3, "refused"),
        (["manifest"], "manifest=1", "", 1, "failed"),
        (["embed", "0", "9", "65536"], "embed=4", "", 4, "stopped for time"),
        (["compare", "2000", "65536"], "", "", 0, "done"),
        (["shuffle"], "", "", 2, "refused"),
    ],
)
def test_the_embedding_bank_names_each_outcome_and_exits_with_it(
    mode: list[str], exits: str, status: str, code: int, said: str, tmp_path: Path
) -> None:
    bank = tmp_path / "bank"
    _file(bank / "prepare.json", b"{}")
    _file(bank / "recipes.json", b"{}")
    arguments = [str(tmp_path / "code"), str(bank), str(tmp_path / "hf"), "rev", "c0ffee", *mode]
    manifests = [bank / "bank-c0ffee.json"]
    run = _run(
        tmp_path, "embedding_bank.sh", arguments, exits=exits, status=status, manifests=manifests
    )
    assert run.code == code, run
    assert run.has(rf" {mode[0]} exit {code} in \d+ s \({said}\)$"), run
    assert run.lines[-1].endswith(f" BANK_{mode[0].upper()}_EXIT {code}"), run
