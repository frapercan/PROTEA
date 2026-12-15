"""Invariant 41: no side set chosen after its snapshot.

The any-row file of snapshot s (ontology and annotation history, section 4.3; the
critique's blocker 1) reports on the accessions of s's paired Swiss-Prot release and the
members of s and of every earlier snapshot of its declared release list, never on an
accession first admitted later; it is chosen only once every earlier snapshot has ended,
one file per declared list, and a raw GAF stays until every declared list that holds its
release has verified it (decision B1 (a)).
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.cut_photo.companion import (
    GafRead,
    PresenceSet,
    companion_pass,
    presence_pass,
    presence_set,
    verify,
)
from protea.core.cut_photo.companion_records import (
    deletable,
    needs_gaf,
    presence_list_of,
    required_lists,
)
from tests.helpers.companion_photos import gaf_lines, write_ended, write_photo

ROOT = Path(__file__).resolve().parents[1]
LISTS = ROOT / "deploy" / "cluster" / "release_lists" / "instance_211"


def _list(folder: Path, name: str, releases: tuple[int, ...]) -> Path:
    lines = (LISTS / "lookback_lattice.tsv").read_text().splitlines()
    data = [line for line in lines if not line.startswith("#")]
    rows = [line for line in data[1:] if int(line.split("\t")[0]) in releases]
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text("\n".join([data[0], *rows]) + "\n")
    return path


def _members(folder: Path, accessions: list[str]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"accession": accessions}), folder / "members.parquet")


def _photos(tmp_path: Path) -> tuple[Path, Path, str]:
    root = tmp_path / "photos"
    lattice = _list(tmp_path / "lists", "lookback_lattice.tsv", (125, 136, 142))
    _members(root / "125", ["Q00125"])
    write_ended(root / "125")
    _members(root / "136", ["Q00136"])
    write_ended(root / "136", "refused")
    sha = write_photo(root / "142", gaf_lines())
    write_ended(root / "142")
    return root, lattice, sha


def test_the_set_holds_earlier_members_and_the_paired_swissprot_only(tmp_path: Path) -> None:
    root, lattice, _ = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    assert chosen.name == "lattice"
    assert chosen.accessions == {
        "Q00125",
        "Q00136",
        "P11111",
        "P22222",
        "P33333",
        "P44444",
    }
    # A0A001 holds rows at 142 but is admitted by no snapshot at or before it: no row.
    assert "A0A001" not in chosen.accessions


def test_an_accession_first_admitted_later_has_no_row_before_it(tmp_path: Path) -> None:
    root, lattice, sha = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    table = {
        r["accession"]: r for r in pq.read_table(out / "gaf_presence.lattice.parquet").to_pylist()
    }
    assert "A0A001" not in table
    assert table["P11111"]["any_row"] and not table["P44444"]["any_row"]
    assert table["P44444"]["paired_swissprot"] and not table["Q00125"]["paired_swissprot"]
    assert not table["Q00125"]["any_row"]


def test_the_set_waits_for_an_earlier_snapshot_that_has_not_ended(tmp_path: Path) -> None:
    root, lattice, _ = _photos(tmp_path)
    (root / "136" / "snapshot.json").unlink()
    assert presence_set(lattice, 211, 142, root, {}) == [136]


def test_a_failed_earlier_snapshot_adds_no_member(tmp_path: Path) -> None:
    root, lattice, _ = _photos(tmp_path)
    write_ended(root / "125", "failed")
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    assert "Q00125" not in chosen.accessions
    assert chosen.sources["members_sha256"]["125"] == "skipped: failed"


def test_a_loaded_photo_is_read_from_its_own_folder(tmp_path: Path) -> None:
    root, lattice, _ = _photos(tmp_path)
    elsewhere = tmp_path / "loaded" / "125"
    _members(elsewhere, ["Q99125"])
    chosen = presence_set(lattice, 211, 142, root, {125: elsewhere})
    assert isinstance(chosen, PresenceSet)
    assert "Q99125" in chosen.accessions and "Q00125" not in chosen.accessions


def test_each_declared_list_writes_its_own_file(tmp_path: Path) -> None:
    lists = tmp_path / "lists"
    assert presence_list_of(lists / "lookback_lattice.tsv")[0] == "lattice"
    for name in ("release_series.tsv", "release_series_back_extension.tsv"):
        assert presence_list_of(lists / name) == (
            "series",
            lists / "release_series_with_back_extension.tsv",
        )
    assert presence_list_of(lists / "list.tsv") == ("list", lists / "list.tsv")
    assert required_lists(LISTS / "lookback_lattice.tsv", 142) == ["lattice", "series"]
    assert required_lists(LISTS / "release_series.tsv", 143) == ["series"]


def test_a_gaf_goes_only_once_every_list_that_holds_it_has_verified_it(tmp_path: Path) -> None:
    root, lattice, sha = _photos(tmp_path)
    _list(tmp_path / "lists", "release_series_with_back_extension.tsv", (125, 136, 142))
    folder = root / "142"
    assert needs_gaf(folder, sha, lattice)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    companion_pass(
        iter(gaf_lines()),
        photo=folder,
        out=folder / "companion",
        read=GafRead(142, sha, "r"),
        chosen=chosen,
    )
    assert verify(folder / "companion", sha, "lattice", "r") == []
    assert not needs_gaf(folder, sha, lattice)
    assert "the series list" in deletable(folder, sha, lattice, 142)
    series = presence_set(lattice.with_name("release_series.tsv"), 211, 142, root, {})
    assert isinstance(series, PresenceSet) and series.name == "series"
    presence_pass(
        iter(gaf_lines()),
        out=folder / "companion",
        chosen=series,
        read=GafRead(142, sha, "r"),
    )
    assert verify(folder / "companion", sha, "series", "r") == []
    assert deletable(folder, sha, lattice, 142) == ""
    assert deletable(folder, "f" * 64, lattice, 142)


def _command(module: str, *args: str, stdin: bytes = b"") -> subprocess.CompletedProcess[str]:
    env = os.environ | {"PYTHONPATH": str(ROOT)}
    return subprocess.run(
        [sys.executable, "-m", f"protea.core.cut_photo.{module}", *args],
        input=stdin.decode(),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
    )


def test_a_second_list_reads_only_its_any_row_file_beside_the_companion(tmp_path: Path) -> None:
    """The series stream reaching a lattice photo: one scan of column 2, the companion kept."""
    root, lattice, sha = _photos(tmp_path)
    series = _list(tmp_path / "lists", "release_series_with_back_extension.tsv", (125, 136, 142))
    common = ["--mark", "211", "--release", "142", "--photos-root", str(root)]
    common += ["--gaf-sha256", sha, "--revision", "r"]
    companion = root / "142" / "companion"
    for listed in (lattice, series):
        assert _command("companion", "ready", "--list", str(listed), *common).returncode == 0
        built = _command(
            "companion",
            "build",
            "--list",
            str(listed),
            *common,
            stdin="".join(gaf_lines()).encode(),
        )
        assert built.returncode == 0, built.stdout + built.stderr
        if listed == lattice:
            first = (companion / "companion.json").read_bytes()
        checked = _command(
            "companion",
            "verify",
            "--list",
            str(listed),
            "--out",
            str(root / "142"),
            "--gaf-sha256",
            sha,
            "--revision",
            "r",
        )
        assert checked.stdout.strip() == "COMPANION_VERIFIED", checked.stdout + checked.stderr
    assert (companion / "companion.json").read_bytes() == first
    assert (companion / "gaf_presence.series.parquet").is_file()
    asked = ["--out", str(root / "142"), "--gaf-sha256", sha, "--list", str(lattice)]
    done = _command("companion_records", "deletable", *asked, "--release", "142")
    assert done.returncode == 0 and done.stdout.strip() == "deletable", done.stdout
