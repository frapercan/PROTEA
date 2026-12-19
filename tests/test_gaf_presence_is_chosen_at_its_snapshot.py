"""Invariant 41: no side set chosen after its snapshot.

The any-row file of snapshot s (ontology and annotation history, section 4.3; the
critique's blocker 1) reports on the accessions of s's paired Swiss-Prot release and the
members of s and of every earlier snapshot of its declared release list, never on an
accession first admitted later; it is chosen only once every earlier snapshot has ended,
one file per declared list, and a raw GAF stays until every declared list that holds its
release has verified it (decision B1 (a)).

A store of format 2 reads the any-row files of its own declared list only, holds no set bit
of an accession before it is chosen, and is refused when a file's set holds an accession that
is neither in the snapshot's paired Swiss-Prot nor a member at or before it.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from protea.core.cut_photo.companion import (
    CompanionRefused,
    GafRead,
    PresenceSet,
    companion_pass,
    presence_pass,
    presence_set,
    verify,
)
from protea.core.cut_photo.companion import main as companion_main
from protea.core.cut_photo.companion_records import (
    KEEP_EXIT,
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
    assert set(chosen.declared) == {
        "Q00125",
        "Q00136",
        "P11111",
        "P22222",
        "P33333",
        "P44444",
    }
    # A0A001 holds rows at 142 but is admitted by no snapshot at or before it: no row.
    assert "A0A001" not in chosen.declared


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
    assert "Q00125" not in chosen.declared
    assert chosen.sources["members_sha256"]["125"] == "skipped: failed"


def test_a_set_that_skipped_a_failed_snapshot_says_so_when_verified(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A rebuilt photo would change the set: the verified record and the log name the skip."""
    root, lattice, sha = _photos(tmp_path)
    write_ended(root / "125", "failed")
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    companion_pass(
        iter(gaf_lines()), photo=root / "142", out=out, read=GafRead(142, sha, "r"), chosen=chosen
    )
    assert verify(out, sha, "lattice", "r") == []
    assert json.loads((out / "verified.lattice.json").read_text())["set_skipped"] == [
        "125 (failed)"
    ]
    asked = ["verify", "--list", str(lattice), "--out", str(root / "142"), "--gaf-sha256", sha]
    assert companion_main(asked) == 0
    assert "COMPANION_VERIFIED; set incomplete: skipped 125 (failed)" in capsys.readouterr().out


def test_a_list_that_never_builds_an_earlier_snapshot_of_its_set_is_refused_at_once(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """release_series.tsv reads the set of the list with the back extension: a run of it alone
    would wait, holding a builder, for snapshots it never builds."""
    root, _, _ = _photos(tmp_path)
    lists = tmp_path / "lists"
    full = _list(lists, "release_series_with_back_extension.tsv", (125, 136, 142))
    series = _list(lists, "release_series.tsv", (136, 142))
    (root / "125" / "snapshot.json").unlink()
    with pytest.raises(CompanionRefused, match="releases 125 have no snapshot manifest"):
        presence_set(series, 211, 142, root, {})
    asked = ["ready", "--list", str(series), "--mark", "211", "--release", "142"]
    assert companion_main([*asked, "--photos-root", str(root)]) == 2
    assert "REFUSED: release_series_with_back_extension.tsv declares" in capsys.readouterr().out
    # The declaring list builds 125 itself: its companion waits for it.
    assert presence_set(full, 211, 142, root, {}) == [125]


def test_a_loaded_photo_is_read_from_its_own_folder(tmp_path: Path) -> None:
    root, lattice, _ = _photos(tmp_path)
    elsewhere = tmp_path / "loaded" / "125"
    _members(elsewhere, ["Q99125"])
    chosen = presence_set(lattice, 211, 142, root, {125: elsewhere})
    assert isinstance(chosen, PresenceSet)
    assert "Q99125" in chosen.declared and "Q00125" not in chosen.declared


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
    ready = _command("companion_records", "needs-gaf", *asked, "--release", "142")
    assert ready.returncode == 0 and ready.stdout.strip() == "companion verified", ready.stdout


def test_the_checks_exit_0_only_for_the_answer_that_lets_the_gaf_go(tmp_path: Path) -> None:
    """B1 (a) fails closed: keeping is exit 3, and a check that cannot run exits neither."""
    root, lattice, sha = _photos(tmp_path)
    asked = ["--out", str(root / "142"), "--gaf-sha256", sha, "--list", str(lattice)]
    for command, said in (("needs-gaf", "needs its GAF: "), ("deletable", "kept: ")):
        kept = _command("companion_records", command, *asked, "--release", "142")
        assert kept.returncode == KEEP_EXIT and kept.stdout.startswith(said), kept.stdout
        broken = _command("companion_records", command, *asked)
        assert broken.returncode not in (0, KEEP_EXIT) and not broken.stdout


def _store_list(tmp_path: Path, *, declared_by: int | None = None) -> Path:
    """The scenario's list; ``declared_by`` plants R66666 in the set of 160 as declared by
    that release, which is only admitted as a member at 183."""
    from tests.helpers.presence_companions import CompanionExtras, with_companions
    from tests.helpers.presence_photos import scenario_specs, write_snapshot_list

    specs = scenario_specs()
    planted = (
        {160: CompanionExtras(planted={"R66666": declared_by})} if declared_by is not None else {}
    )
    return with_companions(write_snapshot_list(tmp_path, 194, specs), specs, planted)


def test_a_store_holds_no_any_row_bit_before_an_accession_is_chosen(tmp_path: Path) -> None:
    """R66666 is first admitted, and first in the paired Swiss-Prot, at 183."""
    from protea.core.knowledge_presence import read, side_read
    from tests.helpers.presence_photos import build_from

    folder, manifest = build_from(tmp_path, _store_list(tmp_path))
    assert manifest["status"] == "complete"
    assert manifest["presence_list"] == "lattice"
    store = read.open_store(folder)
    held = {r: side_read.side_state(store, r, ["R66666"])["R66666"] for r in (160, 172, 183, 194)}
    assert "gaf_presence" not in held[160] and "gaf_presence" not in held[172]
    assert held[183]["gaf_presence"] == {"in_set": True, "any_row": True}


def test_a_store_refuses_a_set_chosen_after_its_snapshot(tmp_path: Path) -> None:
    """A set file of 160 that names a release after it is not the set file of 160."""
    from tests.helpers.presence_photos import build_from

    _, manifest = build_from(tmp_path, _store_list(tmp_path, declared_by=183))
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["gaf_presence_chosen_after_its_snapshot"] == {"160": 1}
    assert manifest["refusals"]["gaf_presence_without_its_member_row"] == {}


def test_a_store_refuses_a_set_its_own_members_cannot_account_for(tmp_path: Path) -> None:
    """160 declares the accession itself, so the store's own members must name it by 160."""
    from tests.helpers.presence_photos import build_from

    _, manifest = build_from(tmp_path, _store_list(tmp_path, declared_by=160))
    assert manifest["status"] == "refused"
    assert manifest["refusals"]["gaf_presence_without_its_member_row"] == {"160": 1}
    assert manifest["refusals"]["gaf_presence_chosen_after_its_snapshot"] == {}


def test_a_store_records_a_set_a_release_it_does_not_hold_declared(tmp_path: Path) -> None:
    """The back extension: a release the store does not hold declared the accession, which
    the store counts, release by release, and does not refuse."""
    from tests.helpers.presence_photos import build_from

    _, manifest = build_from(tmp_path, _store_list(tmp_path, declared_by=142))
    assert manifest["status"] == "complete"
    assert manifest["refusals"]["gaf_presence_chosen_after_its_snapshot"] == {}
    assert manifest["refusals"]["gaf_presence_without_its_member_row"] == {}
    counted = {
        s["release"]: s["sides"]["set_declared_by_a_release_not_held"]
        for s in manifest["snapshots"]
    }
    assert counted == {160: 1, 172: 0, 183: 0, 194: 0}


def test_a_store_reads_only_its_own_lists_files(tmp_path: Path) -> None:
    from protea.core.knowledge_presence.snapshots import StoreRefused
    from tests.helpers.presence_photos import build_from

    listed = _store_list(tmp_path)
    declared = json.loads(listed.read_text(encoding="utf-8"))
    declared["presence_list"] = "series"
    listed.write_text(json.dumps(declared), encoding="utf-8")
    with pytest.raises(StoreRefused, match="gaf_presence.series.json does not exist"):
        build_from(tmp_path, listed)


def test_a_store_refuses_an_any_row_file_written_before_the_release_was_recorded(
    tmp_path: Path,
) -> None:
    """A set file of the older shape names no release beside its accessions."""
    from protea.core.cut_photo.companion_records import file_sha256
    from protea.core.knowledge_presence.snapshots import StoreRefused
    from tests.helpers.presence_photos import build_from

    listed = _store_list(tmp_path)
    declared = json.loads(listed.read_text(encoding="utf-8"))
    folder = Path(declared["snapshots"][0]["companion"])
    older = folder / "gaf_presence.lattice.parquet"
    pq.write_table(pq.read_table(older).drop_columns(["declared_by"]), older)
    assert "declared_by" not in pq.read_schema(older).names
    # The record is rewritten with it, so the file hashes as its own record says and only
    # the missing release is left to refuse the store.
    record_path = folder / "gaf_presence.lattice.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["files"][older.name] = file_sha256(older)
    record_path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(StoreRefused, match="names no release beside its accessions"):
        build_from(tmp_path, listed)


def test_the_declaring_release_is_written_into_a_file_made_before_it(tmp_path: Path) -> None:
    """The migration writes exactly the file the companion would have written, and the
    record keeps the sha256 of the file it came from."""
    from protea.core.cut_photo.companion_records import file_sha256
    from protea.core.cut_photo.declaring_release import main

    root, lattice, sha = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    path = out / "gaf_presence.lattice.parquet"
    record_path = out / "gaf_presence.lattice.json"
    rebuilt = pq.read_table(path)
    fresh = json.loads(record_path.read_text(encoding="utf-8"))

    pq.write_table(rebuilt.drop_columns(["declared_by"]), path)
    older = file_sha256(path)
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["files"][path.name] = older
    record_path.write_text(json.dumps(record), encoding="utf-8")

    assert main([str(lattice), "211", str(root), "--check-against", "142"]) == 0
    migrated = pq.read_table(path)
    assert migrated.column_names == rebuilt.column_names
    assert migrated.to_pydict() == rebuilt.to_pydict()
    written = json.loads(record_path.read_text(encoding="utf-8"))
    assert written["migrated"]["from_sha256"] == older
    assert written["files"][path.name] == file_sha256(path)
    assert written["declared_by"] == {"125": 1, "136": 1, "142": 4}
    # The record a store hashes differs from the one the companion writes in one key only,
    # the one that says it was migrated: everything else, its shape included, is the same.
    assert {k: v for k, v in written.items() if k != "migrated"} == fresh
    assert (
        record_path.read_text(encoding="utf-8")
        == json.dumps(written, indent=2, sort_keys=True) + "\n"
    )


def test_the_migration_refuses_a_file_whose_accessions_are_not_the_walks(tmp_path: Path) -> None:
    """A file of another set is left alone: the pass writes into no file it cannot account
    for accession by accession."""
    from protea.core.cut_photo.declaring_release import main

    root, lattice, sha = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    path = out / "gaf_presence.lattice.parquet"
    table = pq.read_table(path).drop_columns(["declared_by"])
    pq.write_table(table.slice(0, table.num_rows - 1), path)

    assert main([str(lattice), "211", str(root)]) == 1
    assert "declared_by" not in pq.read_schema(path).names


def test_the_migration_finishes_a_run_that_stopped_between_the_two_writes(tmp_path: Path) -> None:
    """A file that carries the column whose record does not name it: the record is completed
    from the file, so running the pass again finishes what the run before it left."""
    from protea.core.cut_photo.companion_records import file_sha256
    from protea.core.cut_photo.declaring_release import main

    root, lattice, sha = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    path = out / "gaf_presence.lattice.parquet"
    record_path = out / "gaf_presence.lattice.json"
    # The parquet keeps its column; the record is the one a run that stopped after the
    # parquet and before the record would have left: no declared_by, no migrated, and the
    # sha256 of the file as it was before the column went in.
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record.pop("declared_by", None)
    record.pop("migrated", None)
    record["files"][path.name] = "the sha256 of the file before the column went in"
    record_path.write_text(json.dumps(record), encoding="utf-8")

    assert main([str(lattice), "211", str(root)]) == 0
    again = json.loads(record_path.read_text(encoding="utf-8"))
    assert again["declared_by"] == {"125": 1, "136": 1, "142": 4}
    assert again["files"][path.name] == file_sha256(path)
    assert "recovered" in again["migrated"]
    assert "from_sha256" not in again["migrated"]


def test_a_release_that_raises_is_reported_and_refuses_the_pass(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A photo the pass cannot read is recorded in the report and counted as a refusal,
    instead of taking the whole report with it: over 86 releases the report is the result."""
    from protea.core.cut_photo.declaring_release import main

    root, lattice, sha = _photos(tmp_path)
    chosen = presence_set(lattice, 211, 142, root, {})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    (root / "142" / "sequences.parquet").write_bytes(b"not a parquet file")

    assert main([str(lattice), "211", str(root)]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["refused"] == 1
    assert "refused" in report["files"]["142"]


def test_the_migration_finds_the_companion_of_a_photo_that_was_loaded(tmp_path: Path) -> None:
    """A loaded photo lives outside the photos root and its companion does not. The series of
    instance 211 has five such photos, and a pass that looked for their any-row files beside
    the photo found none, so it skipped the five releases the store most needs."""
    from protea.core.cut_photo.declaring_release import main

    root, lattice, sha = _photos(tmp_path)
    moved = tmp_path / "loaded" / "142"
    moved.mkdir(parents=True)
    for name in ("members.parquet", "sequences.parquet", "rows.parquet"):
        if (root / "142" / name).is_file():
            (root / "142" / name).rename(moved / name)
    folders = tmp_path / "photo_folders.tsv"
    folders.write_text(f"142\t{moved}\n", encoding="utf-8")

    chosen = presence_set(lattice, 211, 142, root, {142: moved})
    assert isinstance(chosen, PresenceSet)
    out = root / "142" / "companion"
    presence_pass(iter(gaf_lines()), out=out, chosen=chosen, read=GafRead(142, sha, "r"))
    path = out / "gaf_presence.lattice.parquet"
    rebuilt = pq.read_table(path)
    pq.write_table(rebuilt.drop_columns(["declared_by"]), path)

    assert main([str(lattice), "211", str(root), "--folders", str(folders)]) == 0
    assert pq.read_table(path).to_pydict() == rebuilt.to_pydict()
