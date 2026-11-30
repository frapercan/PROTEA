"""The homology diagnostics' file stage (P2): what it reads, writes, counts and refuses.

Small photos are written on disk the way the photo builder writes one, and MMseqs2 is
replaced by a script that answers ``version`` and ``easy-search`` with rows as the real
binary writes them: a query against each pool sequence it shares residues with, position
by position, scored so that a hit of four shared residues passes ``-e 10`` and not the
default 1e-3, and a prefilter that keeps the first ``--max-seqs`` pool sequences in the
pool's order. Every pass runs here offline, called directly and through
``deploy/cluster/homology_diagnostics.sh``, which runs unchanged with the real Python
module; only its report pass is stood in for, when a case asks, to check how the job
reads the report it gets.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core import window_placement
from protea.core.cut_photo.members import BREADTH_LEVELS
from protea.core.homology import build, diagnostics
from protea.core.homology.build import HomologyRefused

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "cluster" / "homology_diagnostics.sh"
SUCCESS = "HOMOLOGY_DIAGNOSTICS_BUILT"
CUTS = (160, 177, 194, 211)

_FAKE_MMSEQS = r'''
"""A stand-in for MMseqs2's version and easy-search: rows as the real one writes them."""
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as calls:
    calls.write(json.dumps(args) + "\n")

def fasta(path):
    out, name = {}, None
    for line in Path(path).read_text().splitlines():
        if line.startswith(">"):
            name = line[1:]
        else:
            out[name] = line
    return out

def option(name, default):
    return args[args.index(name) + 1] if name in args else default

if args[0] == "version":
    print("18.8cc5c")
elif args[0] == "easy-search":
    if os.environ.get("FAKE_SEARCH_EXIT"):
        sys.exit(int(os.environ["FAKE_SEARCH_EXIT"]))
    if os.environ.get("FAKE_SEARCH_WRITES_NOTHING"):
        sys.exit(0)
    queries, pool = fasta(args[1]), fasta(args[2])
    columns = option("--format-output", "").split(",")
    cut = float(option("-e", "0.001"))
    cap = int(option("--max-seqs", os.environ.get("FAKE_DEFAULT_MAX_SEQS", "300")))
    rows = []
    for query, q in queries.items():
        for target, t in list(pool.items())[:cap]:
            n = min(len(q), len(t))
            same = sum(a == b for a, b in zip(q, t))
            evalue = 100.0 / 10**same
            if not same or evalue > cut:
                continue
            values = {
                "query": query, "target": target, "fident": f"{same / n:.3f}",
                "alnlen": str(n), "qcov": f"{n / len(q):.3f}", "tcov": f"{n / len(t):.3f}",
                "evalue": f"{evalue:.3E}", "bits": str(2 * same), "nident": str(same),
            }
            rows.append("\t".join(values[c] for c in columns) + "\n")
    Path(args[3]).write_text("".join(reversed(rows)))
else:
    sys.exit(f"unexpected call {args}")
'''

#: (accession, sequence, superset, truth, curated, neighbour). A superset member's sequence
#: is Swiss-Prot's, any other's TrEMBL's; None is a member the paired release does not hold.
MEMBERS = (
    ("P10001", "MKTAYIAKQR", True, True, False, False),
    ("P10002", "MKTAYIAKQR", True, True, True, False),
    ("P10003", "MKTAYIAKQW", True, True, False, False),
    ("P20001", "GGGGGGGGGG", True, False, False, False),
    ("P20002", "MKTAYIAKAA", True, False, False, False),
    ("P20003", "MKAAAAAAAA", True, False, True, False),
    ("Q30001", "MKTAYLLLLL", False, True, False, False),
    ("Q30002", "WWWWWWWWWW", False, False, True, False),
    ("Q39999", None, False, True, False, False),
    ("N40001", "MKTAYIAKQRS", False, False, False, True),
)
#: The window's targets, by accession: P10001 is itself a level-1 member, P20001 hits nothing,
#: P20003 hits only under blast-like-breadth, and N40001's closest pool sequence is P10001's.
TARGETS = ("P10001", "P20001", "P20002", "P20003", "N40001")


def _md5(sequence: str) -> str:
    return hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


SEQUENCE_OF = {accession: sequence for accession, sequence, *_ in MEMBERS}
TARGET_MD5S = sorted({_md5(SEQUENCE_OF[accession]) for accession in TARGETS})
#: Level 1 by hand: the members entered by truth with a sequence, each sequence once.
POOL = sorted({_md5(SEQUENCE_OF[a]) for a in ("P10001", "P10002", "P10003", "Q30001")})


def _photo(root: Path, cut: int) -> Path:
    photo = root / f"photo-{cut}"
    photo.mkdir(parents=True)
    columns = list(zip(*MEMBERS, strict=True))
    accessions, sequences, superset = columns[0], columns[1], columns[2]
    pq.write_table(
        pa.table(
            {
                "accession": list(accessions),
                "superset": list(superset),
                "truth": list(columns[3]),
                "curated": list(columns[4]),
                "neighbour": list(columns[5]),
                "cluster": ["UniRef50_A"] * len(MEMBERS),
                # The superset's md5 is the canonical table's; any other member's is None.
                "md5": [_md5(s) if r else None for s, r in zip(sequences, superset, strict=True)],
            }
        ),
        photo / "members.parquet",
    )
    for name, reviewed in (("sequences", True), ("unreviewed_sequences", False)):
        rows = [(a, s) for a, s, r, *_ in MEMBERS if s is not None and r == reviewed]
        pq.write_table(
            pa.table(
                {
                    "accession": [a for a, _ in rows],
                    "md5": [_md5(s) for _, s in rows],
                    "sequence": [s for _, s in rows],
                }
            ),
            photo / f"{name}.parquet",
        )
    manifest = {
        "cut_release": cut,
        "kind": "full",
        "status": "complete",
        "revision": "photo-revision",
        "outputs": {name: _sha256(photo / name) for name in build.PHOTO_INPUTS},
    }
    (photo / "photo.json").write_text(json.dumps(manifest))
    return photo


def _targets(folder: Path, cuts: tuple[int, ...], md5s: list[str] | None = None) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for cut in cuts:
        (folder / f"{cut}.md5").write_text("".join(f"{m}\n" for m in md5s or TARGET_MD5S))
    return folder


@pytest.fixture()
def mmseqs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "bin" / "mmseqs"
    path.parent.mkdir()
    path.write_text(f"#!{sys.executable}\n{_FAKE_MMSEQS}")
    path.chmod(0o755)
    monkeypatch.setenv("FAKE_CALLS", str(tmp_path / "calls"))
    return path


@pytest.fixture()
def photos(tmp_path: Path) -> list[Path]:
    return [_photo(tmp_path / "photos", cut) for cut in CUTS[:2]]


def _calls(tmp_path: Path) -> list[list[str]]:
    lines = (tmp_path / "calls").read_text().splitlines()
    return [json.loads(line) for line in lines]


# The prepare pass -------------------------------------------------------------------------


def test_the_pool_is_the_level_one_members_sequences_as_the_platform_chooses_them(
    tmp_path: Path, photos: list[Path]
) -> None:
    md5s, members, without = diagnostics.pool_md5s(photos[0])
    rule = BREADTH_LEVELS["experimental"]
    chosen = [
        m[0]
        for m in MEMBERS
        if rule.admits(dict(superset=m[2], truth=m[3], curated=m[4], neighbour=m[5]))
    ]
    # The rule chooses five members; Q39999 has no sequence, P10002 shares P10001's, and
    # Q30001's comes from the TrEMBL table, as the photo loader pairs a non-superset member.
    assert members == len(chosen) == 5
    assert without == ["Q39999"]
    assert md5s == POOL
    record = diagnostics.prepare_pass(
        photos, _targets(tmp_path / "targets", CUTS[:2]), tmp_path / "out"
    )
    pool = record["cuts"][0]["pool"]
    assert pool["breadth_level"] == "experimental"
    assert pool["sequences"] == 3 and pool["members"] == 5
    assert pool["members_without_sequence"] == 1
    assert pool["members_without_sequence_examples"] == ["Q39999"]
    expected = hashlib.sha256("".join(f"{m}\n" for m in POOL).encode()).hexdigest()
    assert pool["md5_list_sha256"] == expected == diagnostics.md5_list_sha256(reversed(POOL))
    fasta = (tmp_path / "out" / "160" / diagnostics.POOL_FASTA).read_text()
    assert fasta == "".join(f">{m}\n{SEQUENCE_OF[a]}\n" for m, a in _by_md5(POOL))
    assert pool["fasta_sha256"] == _sha256(tmp_path / "out" / "160" / diagnostics.POOL_FASTA)


def _by_md5(md5s: list[str]) -> list[tuple[str, str]]:
    accession_of = {_md5(s): a for a, s, *_ in MEMBERS if s is not None}
    return [(m, accession_of[m]) for m in md5s]


def test_the_targets_are_the_listed_md5s_with_the_photos_sequences(
    tmp_path: Path, photos: list[Path]
) -> None:
    targets = _targets(tmp_path / "targets", CUTS[:2])
    record = diagnostics.prepare_pass(photos, targets, tmp_path / "out")
    for cut, one in zip(CUTS[:2], record["cuts"], strict=True):
        assert one["photo"]["cut_release"] == cut
        assert one["targets"] == len(TARGET_MD5S) == 5
        assert one["targets_md5_list_sha256"] == _sha256(targets / f"{cut}.md5")
        fasta = tmp_path / "out" / str(cut) / diagnostics.TARGETS_FASTA
        assert fasta.read_text() == "".join(
            f">{m}\n{SEQUENCE_OF[a]}\n" for m, a in _by_md5(TARGET_MD5S)
        )
        assert one["targets_fasta_sha256"] == _sha256(fasta)


def test_an_md5_the_photo_lacks_is_refused_before_anything_is_written(
    tmp_path: Path, photos: list[Path]
) -> None:
    targets = _targets(tmp_path / "targets", CUTS[:1])
    _targets(targets, CUTS[1:2], [*TARGET_MD5S, "0" * 32])
    out = tmp_path / "out"
    with pytest.raises(HomologyRefused, match="no sequence for 1 target md5s, first 0{32}"):
        diagnostics.prepare_pass(photos, targets, out)
    # The first cut's inputs were accepted, and still nothing was written.
    assert not out.exists()
    code = diagnostics.main(
        [
            "prepare",
            "--photo",
            str(photos[0]),
            "--photo",
            str(photos[1]),
            "--targets",
            str(targets),
            "--out",
            str(out),
        ]
    )
    assert code == 2 and not out.exists()


@pytest.mark.parametrize(
    ("content", "said"),
    [
        pytest.param(b"", "lists no target", id="empty"),
        pytest.param(f"{TARGET_MD5S[0].upper()}\n".encode(), "not an md5", id="upper-case"),
        pytest.param(f"{TARGET_MD5S[0][:31]}\n".encode(), "not an md5", id="short"),
        pytest.param(f"{TARGET_MD5S[0]}\n\n".encode(), "not an md5", id="blank-line"),
        pytest.param(f"{TARGET_MD5S[0]}\n{TARGET_MD5S[0]}\n".encode(), "twice", id="twice"),
        pytest.param(b"\xc3\xa9\n", "not an ASCII list", id="not-ascii"),
    ],
)
def test_a_target_list_that_is_not_one_md5_per_line_is_refused(
    tmp_path: Path, content: bytes, said: str
) -> None:
    path = tmp_path / "160.md5"
    path.write_bytes(content)
    with pytest.raises(HomologyRefused, match=said):
        diagnostics.target_md5s(path)


def test_a_missing_target_list_is_a_missing_input(tmp_path: Path, photos: list[Path]) -> None:
    targets = _targets(tmp_path / "targets", CUTS[:1])
    argv = ["prepare", "--photo", str(photos[0]), "--photo", str(photos[1])]
    assert diagnostics.main([*argv, "--targets", str(targets), "--out", str(tmp_path / "out")]) == 1
    missing = tmp_path / "nowhere"
    assert diagnostics.main([*argv, "--targets", str(missing), "--out", str(tmp_path / "out")]) == 1


def test_a_list_no_photo_reads_and_two_photos_of_a_cut_are_refused(
    tmp_path: Path, photos: list[Path]
) -> None:
    targets = _targets(tmp_path / "targets", (*CUTS[:2], 999))
    with pytest.raises(HomologyRefused, match=r"\['999.md5'\], which no photo given reads"):
        diagnostics.prepare_pass(photos, targets, tmp_path / "out")
    twice = _photo(tmp_path / "again", CUTS[0])
    with pytest.raises(HomologyRefused, match="two photos of one cut"):
        diagnostics.prepare_pass([photos[0], twice], targets, tmp_path / "out")


def test_an_out_that_holds_a_run_is_refused(tmp_path: Path, photos: list[Path]) -> None:
    out = tmp_path / "out"
    (out / "160").mkdir(parents=True)
    targets = _targets(tmp_path / "targets", CUTS[:2])
    with pytest.raises(HomologyRefused, match="already holds a run"):
        diagnostics.prepare_pass(photos, targets, out)
    assert [p.name for p in out.iterdir()] == ["160"]


# The search pass ---------------------------------------------------------------------------


def _searched(tmp_path: Path, photos: list[Path], mmseqs: Path) -> Path:
    out = tmp_path / "out"
    diagnostics.prepare_pass(photos, _targets(tmp_path / "targets", CUTS[:2]), out)
    run = {"threads": 2, "split_memory_limit": "1000M", "tmp": tmp_path / "tmp"}
    diagnostics.search_pass(out, mmseqs, _sha256(mmseqs), run)
    return out


def test_the_mmseqs2_defaults_search_is_the_homology_tables_search(tmp_path: Path) -> None:
    run = {"threads": 16, "split_memory_limit": "22937M"}
    folder, tmp = tmp_path / "160", tmp_path / "tmp"
    table = build.mmseqs_command(Path("mmseqs"), folder, tmp, 16, "22937M")
    defaults = diagnostics.search_command(Path("mmseqs"), folder, "mmseqs2-defaults", tmp, run)
    breadth = diagnostics.search_command(Path("mmseqs"), folder, "blast-like-breadth", tmp, run)
    # The same call, options and resources; only the files and the added nident column differ.
    assert defaults[:2] == table[:2] == ["mmseqs", "easy-search"]
    assert defaults[6:] == [*table[6:9], f"{table[9]},nident", *table[10:]]
    # Each setting writes into its own folder; blast-like-breadth adds its two options, nothing
    # else.
    assert [Path(command[4]).parent.name for command in (defaults, breadth)] == [
        "mmseqs2-defaults",
        "blast-like-breadth",
    ]
    assert breadth[:4] == defaults[:4] and breadth[5:10] == defaults[5:10]
    assert breadth[10:] == ["-e", "10", "--max-seqs", "500", *defaults[10:]]


def test_each_search_writes_its_hits_in_the_homology_tables_spelling(
    tmp_path: Path, photos: list[Path], mmseqs: Path
) -> None:
    out = _searched(tmp_path, photos, mmseqs)
    search = json.loads((out / "search.json").read_text())
    assert search["mmseqs"] == {"version": "18.8cc5c", "binary_sha256": _sha256(mmseqs)}
    searches = [call for call in _calls(tmp_path) if call[0] == "easy-search"]
    assert len(searches) == 4  # two cuts, two settings
    # Each search had its own fresh temporary folder.
    assert len({call[4] for call in searches}) == 4
    for cut in ("160", "177"):
        for setting in diagnostics.SETTINGS:
            path = out / cut / setting / "hits.parquet"
            schema = pq.read_schema(path)
            assert tuple(schema.names) == diagnostics.HIT_COLUMNS
            assert [str(t) for t in schema.types] == [
                "large_string",
                "large_string",
                "float",
                "int32",
                "int32",
                "double",
                "float",
            ]
            assert not (out / cut / setting / "hits.m8").exists()
            rows = pq.read_table(path).to_pylist()
            # The target that is itself in the pool never hits its own sequence.
            assert all(r["query_md5"] != r["target_md5"] for r in rows)
            assert search["searches"][cut][setting]["self_hits_dropped"] == 1
            assert search["searches"][cut][setting]["hits"] == len(rows)
            _assert_first_row_is_the_top_hit(rows)


def _placement_rank(row: dict[str, Any]) -> tuple[Any, ...]:
    """A row's rank as window placement ranks a hit of the homology table."""
    hit = window_placement.Hit(
        target_md5=row["target_md5"],
        fident=float(row["fident"]),
        alnlen=int(row["alnlen"]),
        qcov=1.0,
        tcov=1.0,
        evalue=float(row["evalue"]),
        bits=float(row["bits"]),
    )
    return hit.rank()


def _assert_first_row_is_the_top_hit(rows: list[dict[str, Any]]) -> None:
    """Each query's first row is its best hit by window placement's rank."""
    first: dict[str, dict[str, Any]] = {}
    for row in rows:
        first.setdefault(row["query_md5"], row)
    for query, top in first.items():
        assert top == min((r for r in rows if r["query_md5"] == query), key=_placement_rank)


def test_the_top_hit_is_the_best_hit_by_window_placements_rank() -> None:
    float32 = pa.array([0.3, 0.875], pa.float32()).to_pylist()
    hits = [(120.0, float32[1], 1e-30, "b" * 32), (120.0, float32[0], 1e-30, "a" * 32)]
    for bits, fident, evalue, md5 in hits:
        row = {"target_md5": md5, "fident": fident, "alnlen": 40, "evalue": evalue, "bits": bits}
        assert diagnostics._rank(bits, fident, evalue, md5) == _placement_rank(row)
    # float32 reads 0.300 as 0.30000001: both read it at the precision MMseqs2 printed.
    for fident in float32:
        assert diagnostics._identity_percent(fident) == window_placement.identity_percent(fident)
    assert diagnostics._identity_percent(float32[0]) == 30.0


def test_a_binary_that_is_not_the_pinned_one_is_refused(
    tmp_path: Path, photos: list[Path], mmseqs: Path
) -> None:
    out = tmp_path / "out"
    diagnostics.prepare_pass(photos, _targets(tmp_path / "targets", CUTS[:2]), out)
    argv = ["search", "--out", str(out), "--mmseqs", str(mmseqs), "--mmseqs-sha256", "0" * 64]
    assert diagnostics.main([*argv, "--threads", "2", "--tmp", str(tmp_path / "tmp")]) == 2
    assert not (tmp_path / "calls").exists()  # MMseqs2 never ran


@pytest.mark.parametrize("failure", ["FAKE_SEARCH_EXIT", "FAKE_SEARCH_WRITES_NOTHING"])
def test_a_search_that_failed_exits_3(
    tmp_path: Path, photos: list[Path], mmseqs: Path, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = tmp_path / "out"
    diagnostics.prepare_pass(photos, _targets(tmp_path / "targets", CUTS[:2]), out)
    monkeypatch.setenv(failure, "1")
    argv = [
        "search",
        "--out",
        str(out),
        "--mmseqs",
        str(mmseqs),
        "--mmseqs-sha256",
        _sha256(mmseqs),
    ]
    assert diagnostics.main([*argv, "--threads", "2", "--tmp", str(tmp_path / "tmp")]) == 3
    assert not (out / "search.json").exists()


# The report pass ---------------------------------------------------------------------------


def test_the_report_holds_what_the_specification_asks_for(
    tmp_path: Path, photos: list[Path], mmseqs: Path
) -> None:
    out = _searched(tmp_path, photos, mmseqs)
    assert diagnostics.main(["report", "--out", str(out), "--revision", "code-revision"]) == 0
    report = json.loads((out / "diagnostics.json").read_text())
    assert set(report) == {
        "status",
        "revision",
        "mmseqs",
        "settings",
        "cuts",
        "outputs",
        "refusals",
    }
    assert report["status"] == "complete" and report["revision"] == "code-revision"
    assert report["mmseqs"] == {"version": "18.8cc5c", "binary_sha256": _sha256(mmseqs)}
    assert report["settings"] == {
        "mmseqs2-defaults": [],
        "blast-like-breadth": ["-e", "10", "--max-seqs", "500"],
    }
    assert report["refusals"] == {"missing_outputs": [], "search_ran": True}
    names = {f"{c}/{s}/hits.parquet" for c in ("160", "177") for s in diagnostics.SETTINGS}
    assert report["outputs"] == {name: _sha256(out / name) for name in names}
    assert set(report["cuts"]) == {"160", "177"}
    cut = report["cuts"]["160"]
    assert set(cut) == {
        "photo",
        "targets",
        "targets_md5_list_sha256",
        "targets_fasta_sha256",
        "pool",
        "searches",
        "targets_with_hits_in_both_settings",
        "targets_whose_top_hit_differs",
    }
    assert set(cut["pool"]) == {
        "breadth_level",
        "members",
        "members_without_sequence",
        "members_without_sequence_examples",
        "sequences",
        "md5_list_sha256",
        "fasta_sha256",
    }
    defaults, breadth = cut["searches"]["mmseqs2-defaults"], cut["searches"]["blast-like-breadth"]
    assert set(defaults) == {
        "command",
        "seconds",
        "hits",
        "self_hits_dropped",
        "targets_with_hits",
        "hits_per_target",
        "top_hit_identity",
    }
    assert defaults["command"][:2] == ["mmseqs", "easy-search"]
    # Of five targets, three hit the pool at 1e-3 (2, 3 and 3 hits) and a fourth at 10.
    assert (defaults["targets_with_hits"], defaults["hits"]) == (3, 8)
    assert (breadth["targets_with_hits"], breadth["hits"]) == (4, 11)
    assert defaults["hits_per_target"] == {
        "min": 0,
        "p10": 0,
        "p25": 0,
        "p50": 2,
        "p75": 3,
        "p90": 3,
        "max": 3,
    }
    assert defaults["top_hit_identity"] == {
        "min": 80.0,
        "p10": 80.0,
        "p25": 80.0,
        "p50": 90.0,
        "p75": 100.0,
        "p90": 100.0,
        "max": 100.0,
    }
    assert cut["targets_with_hits_in_both_settings"] == 3
    assert cut["targets_whose_top_hit_differs"] == 0


def test_a_crowded_prefilter_shows_as_a_top_hit_that_differs(
    tmp_path: Path, photos: list[Path], mmseqs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # With one prefilter candidate at mmseqs2-defaults, N40001 sees P10003's sequence, while
    # blast-like-breadth also sees P10001's, its own but for one residue.
    monkeypatch.setenv("FAKE_DEFAULT_MAX_SEQS", "1")
    out = _searched(tmp_path, photos, mmseqs)
    cut = diagnostics.report_pass(out, "code-revision")["cuts"]["160"]
    assert cut["targets_with_hits_in_both_settings"] == 3
    assert cut["targets_whose_top_hit_differs"] == 1
    assert cut["searches"]["mmseqs2-defaults"]["self_hits_dropped"] == 0


def test_a_report_without_its_searches_is_refused(tmp_path: Path, photos: list[Path]) -> None:
    out = tmp_path / "out"
    diagnostics.prepare_pass(photos, _targets(tmp_path / "targets", CUTS[:2]), out)
    assert diagnostics.main(["report", "--out", str(out), "--revision", "r"]) == 3
    report = json.loads((out / "diagnostics.json").read_text())
    assert report["status"] == "refused"
    assert report["refusals"]["search_ran"] is False
    assert len(report["refusals"]["missing_outputs"]) == 4
    assert report["cuts"]["160"]["targets_whose_top_hit_differs"] is None


def test_a_quantile_is_the_order_statistic_of_rank_ceil_p_n() -> None:
    # 0.1 x 30 is 3.0000000000000004 in floating point; the rank is 3.
    assert diagnostics._quantiles(range(1, 31)) == {
        "min": 1,
        "p10": 3,
        "p25": 8,
        "p50": 15,
        "p75": 23,
        "p90": 27,
        "max": 30,
    }
    assert diagnostics._quantiles([7]) == dict.fromkeys(
        ("min", "p10", "p25", "p50", "p75", "p90", "max"), 7
    )
    assert set(diagnostics._quantiles([]).values()) == {None}


# The job ------------------------------------------------------------------------------------

#: The cluster's Python: the real interpreter, but for the report pass when FAKE_REPORT_EXIT is
#: set; then it writes a report with FAKE_REPORT_STATUS (none when empty) and exits with it.
STAND_IN_PYTHON = r"""#!/bin/bash
if [ "${1:-}" = "-m" ] && [ "${3:-}" = report ] && [ -n "${FAKE_REPORT_EXIT:-}" ]; then
  if [ -n "${FAKE_REPORT_STATUS:-}" ]; then
    printf '{"status": "%s"}\n' "$FAKE_REPORT_STATUS" > "$5/diagnostics.json"
  fi
  exit "$FAKE_REPORT_EXIT"
fi
exec "$REAL_PYTHON" "$@"
"""


@dataclass(frozen=True)
class Job:
    code: int
    lines: list[str]
    stderr: str

    def has(self, pattern: str) -> bool:
        return any(re.search(pattern, line) for line in self.lines)

    def says(self, pattern: str) -> bool:
        """Whether the log, standard error included (Slurm writes both to it), matches."""
        return any(re.search(pattern, line) for line in [*self.lines, *self.stderr.splitlines()])

    @property
    def claims_success(self) -> bool:
        return self.says(SUCCESS)

    def __str__(self) -> str:
        return "\n".join(self.lines) + "\n--- stderr\n" + self.stderr


@pytest.fixture()
def cluster(tmp_path: Path, mmseqs: Path) -> Path:
    """The four photos and their target lists, where the driver leaves them on the cluster."""
    for cut in CUTS:
        _photo(tmp_path / "photos", cut)
    _targets(tmp_path / "targets", CUTS)
    return tmp_path


def _job(tmp_path: Path, mmseqs: Path, *, sha256: str | None = None, **env: str) -> Job:
    """The job script, unchanged, on the four cuts, with the stand-in Python and MMseqs2."""
    python = tmp_path / "cluster-python"
    python.write_text(STAND_IN_PYTHON)
    python.chmod(0o755)
    sstat = tmp_path / "bin" / "sstat"
    sstat.write_text("#!/bin/sh\nexit 1\n")
    sstat.chmod(0o755)
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("SLURM_", "FAKE_")) and key not in ("BASH_ENV", "ENV")
    }
    environment |= {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}",
        "TMPDIR": str(tmp_path),
        "REAL_PYTHON": sys.executable,
        "FAKE_CALLS": str(tmp_path / "calls"),
        **env,
    }
    head = [str(python), str(ROOT), str(tmp_path / "out"), "code-revision", str(mmseqs)]
    tail = [sha256 or _sha256(mmseqs), str(tmp_path / "targets")]
    photos = [str(tmp_path / "photos" / f"photo-{cut}") for cut in CUTS]
    done = subprocess.run(
        ["bash", str(SCRIPT), *head, *tail, *photos],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
        env=environment,
    )
    return Job(done.returncode, done.stdout.splitlines(), done.stderr)


def test_a_complete_run_ends_with_the_success_line(cluster: Path, mmseqs: Path) -> None:
    job = _job(cluster, mmseqs)
    out = cluster / "out"
    assert job.code == 0, job
    assert job.lines[-1].endswith(f" {SUCCESS} {out}"), job
    assert sum(SUCCESS in line for line in job.lines) == 1, job
    report = out / "diagnostics.json"
    assert job.has(rf" report exit 0 \(complete\); sha256 {_sha256(report)}$"), job
    for cut in CUTS:
        listed = cluster / "targets" / f"{cut}.md5"
        assert job.has(rf" targets {re.escape(str(listed))} sha256 {_sha256(listed)}$"), job
    assert job.has(r" peak memory unknown$"), job
    assert len(json.loads(report.read_text())["outputs"]) == 8  # eight searches
    searches = [call for call in _calls(cluster) if call[0] == "easy-search"]
    assert len(searches) == 8
    assert all(call[call.index("--threads") + 1] == "8" for call in searches)


def _break(cluster: Path, case: str) -> dict[str, Any]:
    """Break one input of the cluster as a case says; what the job is then run with."""
    if case == "no-photo-manifest":
        (cluster / "photos" / "photo-177" / "photo.json").unlink()
    elif case == "no-targets-folder":
        for path in (cluster / "targets").iterdir():
            path.unlink()
        (cluster / "targets").rmdir()
    elif case == "no-target-list":
        (cluster / "targets" / "194.md5").unlink()
    elif case == "md5-the-photo-lacks":
        _targets(cluster / "targets", (211,), [*TARGET_MD5S, "f" * 32])
    elif case == "another-binary":
        return {"sha256": "0" * 64}
    elif case == "out-holds-a-run":
        (cluster / "out").mkdir()
        (cluster / "out" / "prepare.json").write_text("{}")
    elif case == "search-fails":
        return {"FAKE_SEARCH_EXIT": "1"}
    return {}


@pytest.mark.parametrize(
    ("case", "code", "said"),
    [
        pytest.param("no-photo-manifest", 1, r"MISSING .*photo-177/photo\.json$", id="photo"),
        pytest.param("no-targets-folder", 1, r"MISSING .*/targets$", id="targets-folder"),
        pytest.param("no-target-list", 1, r"^MISSING .*/targets/194\.md5$", id="target-list"),
        pytest.param(
            "md5-the-photo-lacks", 2, r"^REFUSED: the photo of cut 211 has no sequence", id="md5"
        ),
        pytest.param("another-binary", 2, r"^REFUSED: .*mmseqs hashes to ", id="binary"),
        pytest.param("out-holds-a-run", 2, r" REFUSED: .*/out already holds a run$", id="out"),
        pytest.param("search-fails", 3, r"^the search failed: .* exited 1 ", id="search"),
    ],
)
def test_each_refusal_exits_with_its_code_and_no_success_line(
    cluster: Path, mmseqs: Path, case: str, code: int, said: str
) -> None:
    job = _job(cluster, mmseqs, **_break(cluster, case))
    assert job.code == code, job
    assert job.says(said), job
    assert not job.claims_success, job
    if case == "out-holds-a-run":
        # Refused before any pass: what the earlier run left is all there is.
        assert [path.name for path in (cluster / "out").iterdir()] == ["prepare.json"]
        assert not (cluster / "calls").exists()


@pytest.mark.parametrize(
    ("exit_code", "status", "said", "code"),
    [
        pytest.param("0", "", "failed", 1, id="exit-0-no-report"),
        pytest.param("0", "partial", "failed", 1, id="exit-0-another-status"),
        pytest.param("0", "measurement", "measurement", 1, id="exit-0-a-measurement"),
        pytest.param("0", "refused", "refused", 3, id="exit-0-refused"),
        pytest.param("3", "refused", "refused", 3, id="refused"),
        # A complete report the pass wrote before it crashed is never read.
        pytest.param("1", "complete", "failed", 1, id="crash"),
    ],
)
def test_the_job_succeeds_only_on_a_complete_report_after_an_exit_0(
    cluster: Path, mmseqs: Path, exit_code: str, status: str, said: str, code: int
) -> None:
    job = _job(cluster, mmseqs, FAKE_REPORT_EXIT=exit_code, FAKE_REPORT_STATUS=status)
    assert job.code == code, job
    assert job.has(rf" report exit {exit_code} \({said}\); sha256 "), job
    assert not job.claims_success, job
