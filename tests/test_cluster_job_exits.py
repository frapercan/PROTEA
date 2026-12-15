"""The cluster jobs' exits and success lines: a job claims success only when every pass did.

Each job script under ``deploy/cluster/`` runs its passes as ``PYTHON -m <tool> <pass>``
(the own encoder's tools, which take no pass, as ``PYTHON -m <tool>``) and reads a
manifest's status with the one helper ``manifest_status.sh``, sourced from its CODE_DIR.
Here PYTHON is a stand-in that records each pass, writes the manifests a manifest pass
writes with the statuses the test gives, and exits with the code the test gives the pass;
CODE_DIR holds the helper, as send_builder_code.sh ships it. The scripts run unchanged and
offline, with stand-ins for the commands a test machine may lack or should not touch (pigz,
nvidia-smi, sstat) and without BASH_ENV, so what is checked is what a cluster runs:

- the success line is printed, last, only when every pass exited 0 and the manifest says
  complete (or measurement, for a sample);
- otherwise the job exits with the first failing pass's code (3 for a refused manifest, 1
  when the manifest pass exited 0 but left no manifest that can be read), never 0;
- the line that reports the manifest pass names the status in one word: complete,
  measurement or refused as the manifest records it, read only when the pass exited 0 or 3,
  or failed (``manifest exit 3 (refused)``), not a legend of exit codes that reads like
  counts;
- that status is read by one helper, which every such job sources from its CODE_DIR before
  its first pass and which alone defines ``manifest_status``;
- the supervised heads' job refuses, before anything runs, a call that asks the per-term
  logistic of a training set of another label rule than the experimental one, and writes a
  head of such a rule into a folder that names it, beside the experimental head's.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

from protea.core.calibration_files.fits import KERNEL_VARIABLES
from protea.core.heads import definitions as d

ROOT = Path(__file__).resolve().parents[1]
CLUSTER = ROOT / "deploy" / "cluster"
#: The one helper that reads a manifest's status, which the jobs source from their CODE_DIR.
HELPER = CLUSTER / "manifest_status.sh"

#: The cluster's Python, stood in for. Without ``-m`` it runs the real interpreter (a script
#: reads a manifest's status with ``-I -c``); ``-m TOOL PASS ...`` records PASS (a tool that
#: takes no pass, as the own encoder's, by the last name of its module: ``train`` for
#: ``-m protea.core.own_encoder.train --bank ...``), drains its input, and, when PASS is the
#: manifest pass and FAKE_STATUS is set, writes each manifest named in FAKE_MANIFESTS with
#: the next status of FAKE_STATUS (the last one repeated). It exits with the code FAKE_EXITS
#: gives PASS ("check=4 manifest=3"), else 0.
FAKE_PYTHON = r"""#!/bin/bash
if [ "$1" != "-m" ]; then exec "$REAL_PYTHON" "$@"; fi
pass=$3
case $pass in -*) pass=${2##*.} ;; esac
echo "$pass" >> "$FAKE_CALLS"
cat > /dev/null
if [ "$pass" = manifest ] && [ -n "$FAKE_STATUS" ]; then
  read -ra statuses <<< "$FAKE_STATUS"
  i=0
  for manifest in $FAKE_MANIFESTS; do
    mkdir -p "$(dirname "$manifest")"
    printf '{"status": "%s"}\n' "${statuses[i]:-${statuses[-1]}}" > "$manifest"
    i=$((i + 1))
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

#: The machine's card and the scheduler's accounting, stood in for: never read by a test.
ABSENT = "#!/bin/sh\nexit 1\n"
STAND_INS = {"pigz": FAKE_PIGZ, "nvidia-smi": ABSENT, "sstat": ABSENT}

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


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _goa(tmp_path: Path) -> str:
    """A GOA file of cut 211 and a Swiss-Prot archive; the GOA sha256, which the job checks."""
    goa = _file(tmp_path / "src" / "goa_uniprot_all.gaf.211.gz", gzip.compress(b"!gaf\n"))
    _file(tmp_path / "src" / "uniprot_sprot-only2022_03.tar.gz")
    return _sha256(goa)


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
    goa = [f"{GOA_ARCHIVE}goa_uniprot_all.gaf.211.gz", _goa(tmp_path), "https://example.org/sprot"]
    return [*at_cut, *folders, "rev", *goa]


#: Where GOA publishes its releases (the GOA_URL a cut photo job is given).
GOA_ARCHIVE = "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/"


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


def _self_score_manifests(tmp_path: Path, cuts: tuple[int, ...] = (160, 177)) -> list[Path]:
    return [tmp_path / "out" / str(cut) / "self-scores.json" for cut in cuts]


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
    environment: dict[str, str] | None = None,
) -> Run:
    """Run a job script with the stand-ins; its exit, log lines and the passes it ran.

    Every case's CODE_DIR is ``tmp_path / "code"``, which holds the helper the jobs source,
    as send_builder_code.sh ships it. ``environment`` adds to the job's environment.
    """
    python = _executable(tmp_path / "cluster-python", FAKE_PYTHON)
    for name, body in STAND_INS.items():
        _executable(tmp_path / "bin" / name, body)
    _file(tmp_path / "code" / "deploy" / "cluster" / HELPER.name, HELPER.read_bytes())
    calls = tmp_path / "calls"
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("SLURM_") and key not in ("BASH_ENV", "ENV")
    }
    env |= {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}",
        "TMPDIR": str(tmp_path),
        "REAL_PYTHON": sys.executable,
        "FAKE_CALLS": str(calls),
        "FAKE_EXITS": exits,
        "FAKE_STATUS": status,
        "FAKE_MANIFESTS": " ".join(str(path) for path in manifests or []),
    }
    env |= environment or {}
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
    manifests = [tmp_path / "out" / name for name in job.manifests]
    if len(manifests) == 1:
        assert run.has(rf" manifest exit 0 \(complete\); sha256 {_sha256(manifests[0])}$"), run
    else:
        for path in manifests:
            line = rf" manifest {re.escape(str(path))} status complete sha256 {_sha256(path)}$"
            assert run.has(line), run
        assert run.has(r" manifest exit 0 \(complete\)$"), run
    assert any(MANIFEST_EXIT_ZERO.search(line) for line in run.lines)
    # The stand-in sstat answered, not the machine's.
    assert run.has(r" peak memory unknown$"), run
    assert run.passes[-1] == "manifest"


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_refused_manifest_exits_3_without_the_success_line(job: Job, tmp_path: Path) -> None:
    run = _job_run(tmp_path, job, exits="manifest=3", status="refused")
    assert run.code == 3, run
    assert not run.has(job.success), run
    assert run.has(r" manifest exit 3 \(refused\)"), run
    assert not any(MANIFEST_EXIT_ZERO.search(line) for line in run.lines)


@pytest.mark.parametrize(
    ("status", "said", "code"),
    [
        pytest.param("", "failed", 1, id="no-manifest"),
        pytest.param("partial", "failed", 1, id="another-status"),
        pytest.param("refused", "refused", 3, id="refused"),
    ],
)
@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_an_exit_0_succeeds_only_with_a_manifest_that_says_so(
    job: Job, status: str, said: str, code: int, tmp_path: Path
) -> None:
    # The manifest pass exits 0 but leaves no manifest, one with a status outside the
    # vocabulary, or a refused one: the job names it and fails instead of claiming success.
    run = _job_run(tmp_path, job, status=status)
    assert run.code == code, run
    assert run.has(rf" manifest exit 0 \({said}\)"), run
    assert not run.has(job.success), run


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
    assert run.has(r" manifest exit 1 \(failed\)"), run
    assert not run.has(job.success), run


def _older_truth_photo(tmp_path: Path, goa_name: str) -> list[str]:
    """The truth-only job at release 142, whose GAF GOA published under the older name."""
    goa = _file(tmp_path / "src" / "gene_association.goa_uniprot.142.gz", gzip.compress(b"!gaf\n"))
    _file(tmp_path / "src" / "uniprot_sprot-only2015_04.tar.gz")
    at_cut = [str(tmp_path / "code"), "142", "2015-04-27", "2015_04", "2015-04-01"]
    folders = [str(tmp_path / "src"), str(tmp_path / "measured"), str(tmp_path / "out")]
    sources = [f"{GOA_ARCHIVE}{goa_name}", _sha256(goa), "https://example.org/sprot"]
    return [*at_cut, *folders, "rev", *sources]


def test_the_truth_job_reads_a_gaf_under_the_older_name(tmp_path: Path) -> None:
    """A pilot of the series' lattice (125, 142): GOA published them as gene_association."""
    arguments = _older_truth_photo(tmp_path, "gene_association.goa_uniprot.142.gz")
    manifests = [tmp_path / "out" / "photo.json"]
    run = _run(tmp_path, "cut_photo_truth.sh", arguments, status="complete", manifests=manifests)
    assert run.code == 0, run
    assert run.has(" GOA sha256 ok$") and run.lines[-1].endswith(
        f" CUT_PHOTO_BUILT {tmp_path / 'out'}"
    )


@pytest.mark.parametrize(
    "goa_name", ["goa_uniprot_all.gaf.143.gz", "gene_association.goa_uniprot.1420.gz", "goa"]
)
def test_a_goa_url_of_another_release_refuses_the_truth_job(tmp_path: Path, goa_name: str) -> None:
    run = _run(tmp_path, "cut_photo_truth.sh", _older_truth_photo(tmp_path, goa_name))
    assert run.code == 2, run
    assert run.has(f"REFUSED: {GOA_ARCHIVE}{goa_name} is not GOA release 142") and not run.passes


def test_a_manifest_left_by_an_earlier_run_is_never_read(tmp_path: Path) -> None:
    # The families' OUT keeps an earlier run's complete manifest; this manifest pass crashes.
    _file(tmp_path / "out" / "segment-families.json", b'{"status": "complete"}\n')
    arguments = _families(tmp_path, mode="manifest")
    run = _run(tmp_path, "segment_families.sh", arguments, exits="manifest=1")
    assert run.code == 1, run
    assert run.has(r" manifest exit 1 \(failed\); sha256 "), run
    assert not run.has(r"\(complete\)"), run
    assert not run.has("SEGMENT_FAMILIES_DONE"), run


def test_a_sampled_homology_table_is_named_a_measurement(tmp_path: Path) -> None:
    manifest = tmp_path / "out" / "homology.json"
    run = _run(
        tmp_path,
        "homology_build.sh",
        _homology(tmp_path, sample="1000"),
        status="measurement",
        manifests=[manifest],
    )
    assert run.code == 0, run
    assert run.has(rf" manifest exit 0 \(measurement\); sha256 {_sha256(manifest)}$"), run
    assert run.lines[-1].endswith(f" HOMOLOGY_BUILT {tmp_path / 'out'}"), run


def test_the_self_scores_log_names_each_manifest_with_its_sha256(tmp_path: Path) -> None:
    manifests = _self_score_manifests(tmp_path)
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
        assert words[words.index("sha256") + 1] == _sha256(manifest)
    assert run.has(r" manifest exit 0 \(measurement\)$"), run
    assert run.lines[-1].endswith(f" HOMOLOGY_SELF_SCORES_BUILT {tmp_path / 'out'}"), run


def test_the_self_scores_summary_names_each_status_once(tmp_path: Path) -> None:
    manifests = _self_score_manifests(tmp_path, cuts=(160, 177, 194))
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path),
        exits="manifest=3",
        status="complete refused complete",
        manifests=manifests,
    )
    assert run.code == 3, run
    for manifest, status in zip(manifests, ("complete", "refused", "complete"), strict=True):
        assert run.has(rf" manifest {re.escape(str(manifest))} status {status} sha256 "), run
    assert run.has(r" manifest exit 3 \(complete, refused\)$"), run
    assert not run.has("HOMOLOGY_SELF_SCORES_BUILT"), run


def test_a_sampled_check_that_differs_exits_4_after_the_manifests(tmp_path: Path) -> None:
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path, sample="2000"),
        exits="check=4",
        status="measurement",
        manifests=_self_score_manifests(tmp_path),
    )
    # The check pass came first, so its code is the job's; the manifests are still written.
    assert run.code == 4, run
    assert run.passes[-2:] == ["check", "manifest"]
    assert run.has(r"check pass in \d+ s, exit 4 \(some bit scores differ\)$"), run
    assert not run.has("HOMOLOGY_SELF_SCORES_BUILT"), run


def test_a_check_that_differs_comes_before_a_refused_manifest(tmp_path: Path) -> None:
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path, sample="2000"),
        exits="check=4 manifest=3",
        status="refused",
        manifests=_self_score_manifests(tmp_path),
    )
    # Both failed; the check pass ran first, so the job exits with its 4, not the 3.
    assert run.code == 4, run
    assert run.has(r"check pass in \d+ s, exit 4 \(some bit scores differ\)$"), run
    assert run.has(r" manifest exit 3 \(refused\)$"), run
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
    ("mode", "exits", "status", "earlier", "logged", "said", "code"),
    [
        pytest.param(["manifest"], "", "complete", False, 0, "complete", 0, id="complete"),
        pytest.param(["manifest"], "manifest=3", "refused", False, 3, "refused", 3, id="refused"),
        pytest.param(["manifest"], "", "", False, 0, "failed", 1, id="exit-0-no-manifest"),
        # A complete manifest of an earlier run is never read by a pass that wrote none.
        pytest.param(["manifest"], "manifest=1", "", True, 1, "failed", 1, id="crash"),
        pytest.param(["manifest"], "manifest=2", "", True, 2, "refused", 2, id="inputs-refused"),
        pytest.param(
            ["embed", "0", "9", "65536"], "embed=4", "", False, 4, "stopped for time", 4, id="time"
        ),
        pytest.param(["compare", "2000", "65536"], "", "", False, 0, "done", 0, id="compare"),
        pytest.param(["shuffle"], "", "", False, 2, "refused", 2, id="unknown-mode"),
    ],
)
def test_the_embedding_bank_names_each_outcome_and_exits_with_it(
    mode: list[str],
    exits: str,
    status: str,
    earlier: bool,
    logged: int,
    said: str,
    code: int,
    tmp_path: Path,
) -> None:
    bank = tmp_path / "bank"
    _file(bank / "prepare.json", b"{}")
    _file(bank / "recipes.json", b"{}")
    if earlier:
        _file(bank / "bank-c0ffee.json", b'{"status": "complete"}\n')
    arguments = [str(tmp_path / "code"), str(bank), str(tmp_path / "hf"), "rev", "c0ffee", *mode]
    manifests = [bank / "bank-c0ffee.json"]
    run = _run(
        tmp_path, "embedding_bank.sh", arguments, exits=exits, status=status, manifests=manifests
    )
    assert run.code == code, run
    assert run.has(rf" {mode[0]} exit {logged} in \d+ s \({said}\)$"), run
    assert not run.has(r"\(complete\)") or said == "complete", run
    assert run.lines[-1].endswith(f" BANK_{mode[0].upper()}_EXIT {code}"), run


def test_a_sampled_check_that_refuses_its_inputs_is_named_refused(tmp_path: Path) -> None:
    run = _run(
        tmp_path,
        "homology_self_scores.sh",
        _self_scores(tmp_path, sample="2000"),
        exits="check=2",
        status="measurement",
        manifests=_self_score_manifests(tmp_path),
    )
    # The check refuses its inputs (exit 2) and its line says so; its code is the job's.
    assert run.code == 2, run
    assert run.has(r"check pass in \d+ s, exit 2 \(refused\)$"), run
    assert not run.has("HOMOLOGY_SELF_SCORES_BUILT"), run


@pytest.mark.parametrize(
    ("mode", "exits", "status", "earlier", "logged", "said", "code"),
    [
        pytest.param(
            ["manifest", "PARITY", "cut"], "", "complete", False, 0, "complete", 0, id="complete"
        ),
        pytest.param(
            ["manifest", "PARITY"], "manifest=3", "refused", False, 3, "refused", 3, id="refused"
        ),
        pytest.param(
            ["manifest", "PARITY"], "", "", False, 0, "failed", 1, id="exit-0-no-manifest"
        ),
        pytest.param(
            ["manifest", "PARITY"], "", "partial", False, 0, "failed", 1, id="another-status"
        ),
        # A complete manifest of an earlier run is never read by a pass that wrote none.
        pytest.param(["manifest", "PARITY"], "manifest=1", "", True, 1, "failed", 1, id="crash"),
        pytest.param(
            ["manifest", "PARITY"], "manifest=2", "", True, 2, "refused", 2, id="inputs-refused"
        ),
        pytest.param(["cut", "0", "9"], "cut=4", "", False, 4, "stopped for time", 4, id="time"),
        pytest.param(["mass", "0", "9"], "", "", False, 0, "done", 0, id="mass"),
        pytest.param(["pilot", "8", "50"], "", "", False, 0, "done", 0, id="pilot"),
        pytest.param(["shuffle"], "", "", False, 2, "refused", 2, id="unknown-mode"),
    ],
)
def test_the_lexicon_bank_names_each_outcome_and_ends_a_complete_bank_with_its_line(
    mode: list[str],
    exits: str,
    status: str,
    earlier: bool,
    logged: int,
    said: str,
    code: int,
    tmp_path: Path,
) -> None:
    bank = tmp_path / "bank"
    _file(bank / "prepare.json", b"{}")
    lexicon = _file(tmp_path / "lexico-93k.pt")
    manifest = bank / "lexicon" / "lexico-93k" / "lexicon-bank.json"
    if earlier:
        _file(manifest, b'{"status": "complete"}\n')
    given = [str(tmp_path / "parity.json") if word == "PARITY" else word for word in mode]
    head = [str(tmp_path / "code"), str(bank), str(lexicon), "0" * 64, "lexico-93k", "rev"]
    run = _run(
        tmp_path,
        "lexicon_bank.sh",
        [*head, *given],
        exits=exits,
        status=status,
        manifests=[manifest],
    )
    assert run.code == code, run
    assert run.has(rf" {mode[0]} exit {logged} in \d+ s \({said}\)$"), run
    exit_line = f" LEXICON_{mode[0].upper()}_EXIT {code}"
    if said == "complete":
        # The success line comes last, after the job's exit line.
        assert run.lines[-2].endswith(exit_line), run
        success = f" LEXICON_BANK_COMPLETE lexico-93k sha256 {_sha256(manifest)}"
        assert run.lines[-1].endswith(success), run
    else:
        assert run.lines[-1].endswith(exit_line), run
        assert not run.has("LEXICON_BANK_COMPLETE"), run


#: The own encoder's modes with their arguments after MODE (a training's plan is in steps).
TRAIN = ["train", "uniref50", "20000", "65"]
SAMPLE = ["sample", "uniref50", "100000", "5"]
VECTORS = ["vectors", "0" * 64, "1", "156"]


@pytest.mark.parametrize(
    ("mode", "exits", "record", "logged", "said", "code"),
    [
        pytest.param(TRAIN, "", ("", "complete"), 0, "complete", 0, id="train-complete"),
        pytest.param(TRAIN, "", None, 0, "failed", 1, id="train-exit-0-no-record"),
        pytest.param(TRAIN, "", ("", "stopped"), 0, "failed", 1, id="train-exit-0-not-final"),
        # A complete record of an earlier job is never read after another exit.
        pytest.param(TRAIN, "train=4", ("", "complete"), 4, "stopped for time", 4, id="train-time"),
        pytest.param(
            TRAIN, "train=143", ("", "complete"), 143, "stopped for time", 143, id="train-sigterm"
        ),
        pytest.param(TRAIN, "train=1", ("", "complete"), 1, "failed", 1, id="train-crash"),
        pytest.param(TRAIN, "train=2", None, 2, "refused", 2, id="train-refused"),
        pytest.param(
            [*TRAIN, "none", "none", "segments-with-residues"],
            "",
            ("", "complete"),
            0,
            "complete",
            0,
            id="train-variant-without-start-or-parent",
        ),
        pytest.param(SAMPLE, "", ("sample-4242", "measurement"), 0, "measurement", 0, id="sample"),
        pytest.param(SAMPLE, "", None, 0, "failed", 1, id="sample-exit-0-no-record"),
        pytest.param(VECTORS, "", None, 0, "done", 0, id="vectors"),
        pytest.param(VECTORS, "vectors=3", None, 3, "refused", 3, id="vectors-manifest-refused"),
        pytest.param(VECTORS, "vectors=4", None, 4, "stopped for time", 4, id="vectors-time"),
        pytest.param(["shuffle"], "", None, 2, "refused", 2, id="unknown-mode"),
    ],
)
def test_the_own_encoder_names_each_outcome_and_exits_with_it(
    mode: list[str],
    exits: str,
    record: tuple[str, str] | None,
    logged: int,
    said: str,
    code: int,
    tmp_path: Path,
) -> None:
    # A training's record (own-encoder.json, in ENCODER_DIR or a sample's folder) is its
    # manifest, written here before the stand-in pass runs; the job is Slurm's job 4242.
    bank = tmp_path / "bank"
    _file(bank / "prepare.json", b"{}")
    _file(bank / "lexicon" / "lexico-93k" / "lexicon-bank.json", b"{}")
    encoder = tmp_path / "encoder"
    if record is not None:
        folder, status = record
        _file(encoder / folder / "own-encoder.json", f'{{"status": "{status}"}}\n'.encode())
    arguments = [str(tmp_path / "code"), str(bank), "lexico-93k", str(encoder), "rev", *mode]
    environment = {"SLURM_JOB_ID": "4242"}
    run = _run(tmp_path, "own_encoder_bank.sh", arguments, exits=exits, environment=environment)
    assert run.code == code, run
    assert run.has(rf" {mode[0]} exit {logged} in \d+ s \({said}\)$"), run
    assert run.lines[-1].endswith(f" OWN_ENCODER_{mode[0].upper()}_EXIT {code}"), run


@pytest.mark.parametrize("present", [True, False], ids=["present", "missing"])
def test_the_own_encoder_trains_on_hard_negatives_only_when_their_file_is_there(
    present: bool, tmp_path: Path
) -> None:
    # HARD_NEGATIVES_FILE, a training's ninth argument, follows PAIR_BANK_DIR.
    bank = tmp_path / "bank"
    _file(bank / "prepare.json", b"{}")
    _file(bank / "lexicon" / "lexico-93k" / "lexicon-bank.json", b"{}")
    encoder = tmp_path / "encoder"
    _file(encoder / "own-encoder.json", b'{"status": "complete"}\n')
    pairs = _file(tmp_path / "pairs.parquet")
    negatives = tmp_path / "negatives.parquet"
    if present:
        _file(negatives)
    variant = "segments-with-residues-learned-summary-and-homologous-pairs-and-hard-negatives"
    mode = [*TRAIN, "none", "none", variant, str(pairs), "none", str(negatives)]
    arguments = [str(tmp_path / "code"), str(bank), "lexico-93k", str(encoder), "rev", *mode]
    run = _run(tmp_path, "own_encoder_bank.sh", arguments, environment={"SLURM_JOB_ID": "4242"})
    if present:
        assert run.code == 0 and run.passes == ["train"], run
        assert run.has(r" train exit 0 in \d+ s \(complete\)$"), run
    else:
        assert run.code == 1 and run.passes == [], run
        assert run.has(rf"MISSING the hard negatives {negatives}$"), run


# ---------------------------------------------------------------- the supervised heads

#: The heads a job fits for KIND both, in its order.
HEADS = ("per_term_logistic", "multilayer_perceptron")


def _heads(
    tmp_path: Path,
    kind: str = "both",
    sample: str = "full",
    device: str = "cpu",
    rules: tuple[str | None, ...] = (d.LABEL_RULE,),
) -> list[str]:
    """CODE_DIR BANK_DIR OUT REVISION KIND SAMPLE DEVICE TRAINING_DIR..., one training set of
    cut 211 per label rule (``training``, then ``training-1`` and on; None names no rule); a
    head's record (head.json, its manifest) is written by the test before the run."""
    trainings = []
    for k, rule in enumerate(rules):
        named: dict[str, object] = {"status": "complete", "photo": {"cut_release": 211}}
        if rule is not None:
            named["label_rule"] = rule
        folder = tmp_path / (f"training-{k}" if k else "training")
        manifest = (json.dumps(named) + "\n").encode()
        trainings.append(str(_file(folder / "head-training.json", manifest).parent))
    (tmp_path / "bank").mkdir(exist_ok=True)
    folders = [str(tmp_path / "code"), str(tmp_path / "bank"), str(tmp_path / "out"), "rev"]
    return [*folders, kind, sample, device, *trainings]


def _head_record(tmp_path: Path, name: str, status: str) -> Path:
    """The record of the head whose folder of cut 211 is ``name``."""
    path = tmp_path / "out" / "211" / name / "head.json"
    return _file(path, f'{{"status": "{status}"}}\n'.encode())


@pytest.mark.parametrize(
    ("exits", "statuses", "said", "code"),
    [
        pytest.param("", ("complete", "complete"), "complete", 0, id="complete"),
        pytest.param("", ("measurement", "measurement"), "measurement", 0, id="measurement"),
        pytest.param("", None, "failed", 1, id="exit-0-without-a-record"),
        pytest.param("", ("partial", "partial"), "failed", 1, id="exit-0-another-status"),
        pytest.param("train=2", None, "refused", 2, id="inputs-refused"),
        # A complete record of an earlier run is never read after another exit.
        pytest.param("train=1", ("complete", "complete"), "failed", 1, id="crash"),
    ],
)
def test_the_supervised_heads_name_each_outcome_and_exit_with_the_first_failure(
    exits: str, statuses: tuple[str, str] | None, said: str, code: int, tmp_path: Path
) -> None:
    if statuses is not None:
        for kind, status in zip(HEADS, statuses, strict=True):
            _head_record(tmp_path, kind, status)
    run = _run(tmp_path, "supervised_head.sh", _heads(tmp_path), exits=exits)
    logged = int(exits.partition("=")[2] or 0)
    assert run.code == code, run
    # Every head is fitted, even after one fails.
    assert run.passes == ["train", "train"], run
    for kind in HEADS:
        assert run.has(rf" train 211 {kind} exit {logged} in \d+ s \({said}\)$"), run
    if code == 0:
        for kind in HEADS:
            record = tmp_path / "out" / "211" / kind / "head.json"
            assert run.has(rf" record {record} sha256 {_sha256(record)}$"), run
        assert run.lines[-1].endswith(f" SUPERVISED_HEAD_BUILT {tmp_path / 'out'}"), run
    else:
        assert not run.has("SUPERVISED_HEAD_BUILT"), run
        assert not run.has(" record "), run


def test_one_head_of_a_sample_runs_alone(tmp_path: Path) -> None:
    _head_record(tmp_path, "multilayer_perceptron", "measurement")
    arguments = _heads(tmp_path, kind="multilayer_perceptron", sample="1")
    run = _run(tmp_path, "supervised_head.sh", arguments)
    assert run.code == 0, run
    assert run.passes == ["train"], run
    assert run.has(r" train 211 multilayer_perceptron exit 0 in \d+ s \(measurement\)$"), run
    assert run.lines[-1].endswith(f" SUPERVISED_HEAD_BUILT {tmp_path / 'out'}"), run


@pytest.mark.parametrize(
    "call",
    [
        pytest.param({"kind": "random_forest"}, id="unknown-kind"),
        pytest.param({"sample": "half"}, id="sample-not-a-count"),
        pytest.param({"sample": "0"}, id="sample-zero"),
        pytest.param({"device": "tpu"}, id="unknown-device"),
    ],
)
def test_the_supervised_heads_refuse_a_call_they_do_not_take(
    call: dict[str, str], tmp_path: Path
) -> None:
    run = _run(tmp_path, "supervised_head.sh", _heads(tmp_path, **call))
    assert run.code == 2, run
    assert run.passes == [], run
    assert run.has("REFUSED"), run


#: The folder of 10b fitted on a training set by evidence group at cut 211.
GROUPED_HEAD = f"multilayer_perceptron-{d.EVIDENCE_LABEL_RULE}"


def test_the_scripts_experimental_rule_is_the_one_the_heads_define() -> None:
    script = (CLUSTER / "supervised_head.sh").read_text()
    assert re.findall(r"^EXPERIMENTAL_RULE=(\S+)$", script, re.MULTILINE) == [d.LABEL_RULE]


@pytest.mark.parametrize("kind", ["both", "per_term_logistic"])
def test_the_per_term_logistic_of_a_set_of_another_rule_is_refused_before_anything_runs(
    kind: str, tmp_path: Path
) -> None:
    arguments = _heads(tmp_path, kind=kind, rules=(d.LABEL_RULE, d.EVIDENCE_LABEL_RULE))
    run = _run(tmp_path, "supervised_head.sh", arguments)
    assert (run.code, run.passes) == (2, []), run
    said = (
        f"REFUSED: .*/training-1/head-training.json names the label rule {d.EVIDENCE_LABEL_RULE}, "
        f"and per_term_logistic is fitted on {d.LABEL_RULE} only"
    )
    assert run.has(said), run
    assert not run.has("start supervised heads"), run


def test_the_heads_of_two_rules_at_one_cut_share_an_out_in_folders_of_their_own(
    tmp_path: Path,
) -> None:
    names = ("multilayer_perceptron", GROUPED_HEAD)
    records = [_head_record(tmp_path, name, "complete") for name in names]
    rules = (d.LABEL_RULE, d.EVIDENCE_LABEL_RULE)
    arguments = _heads(tmp_path, "multilayer_perceptron", rules=rules)
    run = _run(tmp_path, "supervised_head.sh", arguments)
    assert (run.code, run.passes) == (0, ["train", "train"]), run
    # The experimental head's folder and log line are as they were; the other's name its rule.
    for name, record in zip(names, records, strict=True):
        assert run.has(rf" train 211 {name} exit 0 in \d+ s \(complete\)$"), run
        assert run.has(rf" record {record} sha256 {_sha256(record)}$"), run
    assert run.lines[-1].endswith(f" SUPERVISED_HEAD_BUILT {tmp_path / 'out'}"), run


@pytest.mark.parametrize("kind", ["multilayer_perceptron", "both"])
@pytest.mark.parametrize(
    ("manifest", "said"),
    [
        pytest.param(
            b'{"status": "complete", "photo": {"cut_release": 211}}\n',
            "names no label rule",
            id="no-label-rule",
        ),
        pytest.param(b"{not json\n", "names no cut", id="not-json"),
    ],
)
def test_a_training_set_whose_rule_cannot_be_read_is_refused_alone(
    kind: str, manifest: bytes, said: str, tmp_path: Path
) -> None:
    # Whichever heads are asked, that set is refused by name, the others are fitted, and the
    # job exits 2, as before the rule was read: only a rule read, and not the experimental
    # one, refuses a call that asks the per-term logistic before anything runs.
    for name in HEADS:
        _head_record(tmp_path, name, "complete")
    arguments = _heads(tmp_path, kind, rules=(d.LABEL_RULE, d.LABEL_RULE))
    (tmp_path / "training" / "head-training.json").write_bytes(manifest)
    run = _run(tmp_path, "supervised_head.sh", arguments)
    heads = HEADS if kind == "both" else (kind,)
    assert (run.code, run.passes) == (2, ["train"] * len(heads)), run
    assert run.has(rf"REFUSED: .*/training/head-training.json {said}$"), run
    for name in heads:
        assert run.has(rf" train 211 {name} exit 0 in \d+ s \(complete\)$"), run
    assert not run.has("label rule none"), run
    assert not run.has("SUPERVISED_HEAD_BUILT"), run


def test_the_supervised_heads_stop_without_a_training_set_or_the_helper(tmp_path: Path) -> None:
    arguments = _heads(tmp_path)
    (tmp_path / "training" / "head-training.json").unlink()
    run = _run(tmp_path, "supervised_head.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert run.has("MISSING .*head-training.json"), run
    arguments = _heads(tmp_path)
    arguments[0] = str(tmp_path / "unshipped")
    run = _run(tmp_path, "supervised_head.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert "manifest_status.sh" in run.stderr, run


# ---------------------------------------------------------------- the trees over the sources

OBJECTIVES = ("binary", "lambdarank")
EXPORT_SHA = "e" * 64


def _trees(tmp_path: Path, objective: str = "both", sha: str = EXPORT_SHA) -> list[str]:
    """CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION OBJECTIVE, one export; a fit's record
    (trees.json) is written by the test before the run."""
    export = _file(tmp_path / "export" / "reranker-dataset.json", b'{"status": "complete"}\n')
    folders = [str(tmp_path / "code"), str(export.parent), sha, str(tmp_path / "out"), "rev"]
    return [*folders, objective]


def _trees_record(tmp_path: Path, objective: str, status: str) -> Path:
    path = tmp_path / "out" / objective / "trees.json"
    return _file(path, f'{{"status": "{status}"}}\n'.encode())


@pytest.mark.parametrize(
    ("exits", "statuses", "said", "code"),
    [
        pytest.param("", ("complete", "complete"), "complete", 0, id="complete"),
        pytest.param("", None, "failed", 1, id="exit-0-without-a-record"),
        # The trees have no sample: a record that says measurement is not a fit.
        pytest.param("", ("measurement", "measurement"), "failed", 1, id="exit-0-a-measurement"),
        # Only a stage that exits 2 is refused: a refusal recorded after an exit 0 is failed.
        pytest.param("", ("refused", "refused"), "failed", 1, id="exit-0-a-refused-record"),
        pytest.param("train=2", None, "refused", 2, id="inputs-refused"),
        # A complete record of an earlier run is never read after another exit.
        pytest.param("train=1", ("complete", "complete"), "failed", 1, id="crash"),
    ],
)
def test_the_trees_name_each_outcome_and_exit_with_the_first_failure(
    exits: str, statuses: tuple[str, str] | None, said: str, code: int, tmp_path: Path
) -> None:
    if statuses is not None:
        for objective, status in zip(OBJECTIVES, statuses, strict=True):
            _trees_record(tmp_path, objective, status)
    run = _run(tmp_path, "reranker_over_sources_fit.sh", _trees(tmp_path), exits=exits)
    logged = int(exits.partition("=")[2] or 0)
    assert run.code == code, run
    # Every objective is fitted, even after one fails.
    assert run.passes == ["train", "train"], run
    for objective in OBJECTIVES:
        assert run.has(rf" train {objective} exit {logged} in \d+ s \({said}\)$"), run
    if code == 0:
        for objective in OBJECTIVES:
            record = tmp_path / "out" / objective / "trees.json"
            assert run.has(rf" record {record} sha256 {_sha256(record)}$"), run
        assert run.lines[-1].endswith(f" RERANKER_OVER_SOURCES_FITTED {tmp_path / 'out'}"), run
    else:
        assert not run.has("RERANKER_OVER_SOURCES_FITTED"), run
        assert not run.has(" record "), run


def test_one_objective_runs_alone(tmp_path: Path) -> None:
    _trees_record(tmp_path, "lambdarank", "complete")
    run = _run(tmp_path, "reranker_over_sources_fit.sh", _trees(tmp_path, "lambdarank"))
    assert run.code == 0, run
    assert run.passes == ["train"], run
    assert run.has(r" train lambdarank exit 0 in \d+ s \(complete\)$"), run
    assert run.lines[-1].endswith(f" RERANKER_OVER_SOURCES_FITTED {tmp_path / 'out'}"), run


@pytest.mark.parametrize(
    "call",
    [
        pytest.param({"objective": "regression"}, id="unknown-objective"),
        pytest.param({"sha": "E" * 64}, id="sha-not-lowercase"),
        pytest.param({"sha": "e" * 63}, id="sha-too-short"),
    ],
)
def test_the_trees_refuse_a_call_they_do_not_take(call: dict[str, str], tmp_path: Path) -> None:
    run = _run(tmp_path, "reranker_over_sources_fit.sh", _trees(tmp_path, **call))
    assert run.code == 2, run
    assert run.passes == [], run
    assert run.has("REFUSED"), run


def test_the_trees_stop_without_an_export_or_the_helper(tmp_path: Path) -> None:
    arguments = _trees(tmp_path)
    (tmp_path / "export" / "reranker-dataset.json").unlink()
    run = _run(tmp_path, "reranker_over_sources_fit.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert run.has("MISSING .*reranker-dataset.json"), run
    arguments = _trees(tmp_path)
    arguments[0] = str(tmp_path / "unshipped")
    run = _run(tmp_path, "reranker_over_sources_fit.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert "manifest_status.sh" in run.stderr, run


def _calibration(tmp_path: Path, sha: str = EXPORT_SHA) -> list[str]:
    """CODE_DIR EXPORT_DIR MANIFEST_SHA256 OUT REVISION, one export; a fit's record
    (calibration-fit.json) is written by the test before the run."""
    export = _file(tmp_path / "export" / "fit-inputs.json", b'{"status": "complete"}\n')
    return [str(tmp_path / "code"), str(export.parent), sha, str(tmp_path / "out"), "rev"]


def _calibration_record(tmp_path: Path, status: str) -> Path:
    return _file(tmp_path / "out" / "calibration-fit.json", f'{{"status": "{status}"}}\n'.encode())


@pytest.mark.parametrize(
    ("exits", "status", "said", "code"),
    [
        pytest.param("", "complete", "complete", 0, id="complete"),
        pytest.param("", None, "failed", 1, id="exit-0-without-a-record"),
        pytest.param("", "measurement", "failed", 1, id="exit-0-a-measurement"),
        pytest.param("", "refused", "failed", 1, id="exit-0-a-refused-record"),
        pytest.param("stage=2", None, "refused", 2, id="export-refused"),
        # A complete record of an earlier run is never read after another exit.
        pytest.param("stage=1", "complete", "failed", 1, id="crash"),
    ],
)
def test_a_calibration_fit_names_its_outcome_and_exits_with_it(
    exits: str, status: str | None, said: str, code: int, tmp_path: Path
) -> None:
    if status is not None:
        _calibration_record(tmp_path, status)
    run = _run(tmp_path, "calibration_fit.sh", _calibration(tmp_path), exits=exits)
    logged = int(exits.partition("=")[2] or 0)
    assert run.code == code, run
    assert run.passes == ["stage"], run
    assert run.has(rf" stage exit {logged} in \d+ s \({said}\)$"), run
    if code == 0:
        record = tmp_path / "out" / "calibration-fit.json"
        assert run.has(rf" record {record} sha256 {_sha256(record)}$"), run
        assert run.lines[-1].endswith(f" CALIBRATION_FITTED {tmp_path / 'out'}"), run
    else:
        assert not run.has("CALIBRATION_FITTED"), run
        assert not run.has(" record "), run


@pytest.mark.parametrize(
    "sha",
    [pytest.param("E" * 64, id="sha-not-lowercase"), pytest.param("e" * 63, id="sha-too-short")],
)
def test_a_calibration_fit_refuses_a_call_it_does_not_take(sha: str, tmp_path: Path) -> None:
    run = _run(tmp_path, "calibration_fit.sh", _calibration(tmp_path, sha))
    assert (run.code, run.passes) == (2, []), run
    assert run.has("REFUSED"), run


def test_a_calibration_fit_stops_without_an_export_or_the_helper(tmp_path: Path) -> None:
    arguments = _calibration(tmp_path)
    (tmp_path / "export" / "fit-inputs.json").unlink()
    run = _run(tmp_path, "calibration_fit.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert run.has("MISSING .*fit-inputs.json"), run
    arguments = _calibration(tmp_path)
    arguments[0] = str(tmp_path / "unshipped")
    run = _run(tmp_path, "calibration_fit.sh", arguments)
    assert (run.code, run.passes) == (1, []), run
    assert "manifest_status.sh" in run.stderr, run


def test_a_calibration_fit_pins_numpy_to_targets_numpy_dispatches() -> None:
    """The job disables numpy's targets above X86_V3 by the names this numpy dispatches: a
    name it does not dispatch is ignored with a warning, and the pin with it."""
    text = (CLUSTER / "calibration_fit.sh").read_text(encoding="utf-8")
    found = re.search(r'^export NPY_DISABLE_CPU_FEATURES="([^"]+)"$', text, re.MULTILINE)
    assert found is not None
    assert re.search(r"^export OPENBLAS_CORETYPE=Haswell$", text, re.MULTILINE)
    env = {key: value for key, value in os.environ.items() if not key.startswith("NPY_")}
    env["NPY_DISABLE_CPU_FEATURES"] = found.group(1)
    done = subprocess.run(
        [sys.executable, "-W", "error::ImportWarning", "-c", "import numpy"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
    )
    assert done.returncode == 0, done.stderr


def test_a_calibration_fit_sets_every_kernel_variable_its_record_names() -> None:
    """Each variable the stage's record names as pinning the numeric kernels is set by the
    job, OpenBLAS to one thread among them."""
    text = (CLUSTER / "calibration_fit.sh").read_text(encoding="utf-8")
    exported = dict(re.findall(r"^export ([A-Z_]+)=(.*)$", text, re.MULTILINE))
    assert set(KERNEL_VARIABLES) <= set(exported), sorted(set(KERNEL_VARIABLES) - set(exported))
    assert exported["OPENBLAS_NUM_THREADS"] == "1"


# ---------------------------------------------------------------- the one helper


def _manifest_status(
    tmp_path: Path, code: int, manifest: bytes | None, *, planted: Path | None = None
) -> list[str]:
    """``manifest_status CODE MANIFEST`` as a job calls it, under the jobs' shell options.

    ``planted`` is a folder the read runs in and that PYTHONPATH names.
    """
    path = tmp_path / "manifest.json"
    if manifest is not None:
        path.write_bytes(manifest)
    script = 'set -euo pipefail; source "$0"; manifest_status "$@"; echo "returned $?"'
    env = {key: value for key, value in os.environ.items() if key not in ("BASH_ENV", "ENV")}
    env["PY"] = sys.executable
    if planted is not None:
        env["PYTHONPATH"] = str(planted)
    done = subprocess.run(
        ["bash", "-c", script, str(HELPER), str(code), str(path)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        cwd=planted,
        env=env,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout.splitlines()


@pytest.mark.parametrize(
    ("code", "manifest", "said"),
    [
        pytest.param(0, b'{"status": "complete"}', "complete", id="complete"),
        pytest.param(0, b'{"status": "measurement"}', "measurement", id="measurement"),
        pytest.param(3, b'{"status": "refused"}', "refused", id="refused"),
        # A job turns an exit 0 whose manifest is refused into its own 3.
        pytest.param(0, b'{"status": "refused"}', "refused", id="refused-after-exit-0"),
        pytest.param(0, None, "failed", id="no-manifest"),
        pytest.param(0, b'{"status": ', "failed", id="unreadable"),
        pytest.param(0, b'{"state": "complete"}', "failed", id="no-status"),
        pytest.param(0, b'{"status": "partial"}', "failed", id="another-status"),
        # Any other exit wrote no manifest of this run: what is there is never read.
        pytest.param(1, b'{"status": "complete"}', "failed", id="crash"),
        pytest.param(2, b'{"status": "complete"}', "failed", id="inputs-refused"),
        pytest.param(4, b'{"status": "complete"}', "failed", id="stopped"),
    ],
)
def test_the_helper_names_a_manifest_pass_in_one_word(
    code: int, manifest: bytes | None, said: str, tmp_path: Path
) -> None:
    assert _manifest_status(tmp_path, code, manifest) == [said, "returned 0"]


def test_the_helper_reads_the_status_with_an_isolated_python(tmp_path: Path) -> None:
    # A json module where the job runs and on its PYTHONPATH would call any manifest complete;
    # the read runs in isolated mode, so it never imports that module.
    planted = tmp_path / "planted"
    _file(planted / "json.py", b'def load(_file):\n    return {"status": "complete"}\n')
    lines = _manifest_status(tmp_path, 3, b'{"status": "refused"}', planted=planted)
    assert lines == ["refused", "returned 0"]


def test_one_helper_reads_every_status_and_every_job_that_reads_one_sources_it() -> None:
    scripts = {path.name: path.read_text(encoding="utf-8") for path in CLUSTER.glob("*.sh")}
    defined = [name for name, text in scripts.items() if "\nmanifest_status() {" in text]
    assert defined == [HELPER.name]
    readers = sorted(name for name, text in scripts.items() if "$(manifest_status " in text)
    assert readers == [
        "calibration_fit.sh",
        "cut_photo_build.sh",
        "cut_photo_truth.sh",
        "cut_photo_truth_series.sh",
        "embedding_bank.sh",
        "homology_build.sh",
        "homology_diagnostics.sh",
        "homology_self_scores.sh",
        "knowledge_presence.sh",
        "lexicon_bank.sh",
        "ontology_history.sh",
        "own_encoder_bank.sh",
        "protein_facts.sh",
        "reranker_over_sources_fit.sh",
        "segment_families.sh",
        "supervised_head.sh",
        "term_codes.sh",
        "world_model.sh",
    ]
    for name in readers:
        assert 'source "$CODE/deploy/cluster/manifest_status.sh"' in scripts[name], name
        assert name in scripts[HELPER.name], f"the helper's header does not name {name}"


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.script)
def test_a_job_whose_code_lacks_the_helper_stops_before_its_first_pass(
    job: Job, tmp_path: Path
) -> None:
    # The helper comes from CODE_DIR, the shipped code, never from beside the script, which
    # Slurm runs from a copy in its spool directory.
    arguments = job.arguments(tmp_path)
    arguments[0] = str(tmp_path / "unshipped")
    run = _run(tmp_path, job.script, arguments, status="complete")
    assert run.code == 1, run
    assert run.passes == [], run
    assert "manifest_status.sh" in run.stderr, run
    assert not run.has(job.success), run
