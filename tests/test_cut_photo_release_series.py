"""The release lists, the quota preflight and the snapshot manifest of the truth-photo series.

The lists under ``deploy/cluster/release_lists/`` are declared data (knowledge-state data
model, section 5.1, decisions 2 and 25): each row is checked against itself, the lists
against each other, and the instance's photos against the pairings ADR-D59 records. The
preflight reads ``mmlsquota``'s table as the cluster prints it; the snapshot pass is what
the login node's fetcher reads before it deletes a raw GAF.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from protea.core.cut_photo.release_quota import (
    COMPANION_BYTES_PER_GAF_BYTE,
    GRACE_DAYS_NEEDED,
    OVER_SOFT_QUOTA,
    PHOTO_BYTES_PER_GAF_BYTE,
    WINDOW_LIMIT,
    QuotaReading,
    choose_window,
    grace_days,
    preflight_lines,
    projected_peak,
    read_quota,
)
from protea.core.cut_photo.release_series import (
    COLUMNS,
    GO_PLUS_FILES,
    LOADED_PHOTO,
    NO_GO_FILE,
    ListRefused,
    SnapshotRow,
    main,
    obo_data_version,
    read_release_list,
    snapshot_pass,
    summary_lines,
)

ROOT = Path(__file__).resolve().parents[1]
LISTS = ROOT / "deploy" / "cluster" / "release_lists" / "instance_211"
#: The release lists of the instance (beside them, the GO history files and the GPAD pilot).
RELEASE_LISTS = (
    "lookback_lattice",
    "release_series",
    "release_series_back_extension",
    "release_series_with_back_extension",
)
LATTICE = (125, 136, 142, 148, 154, 165, 172, 183, 192, 200)
PHOTOS = (160, 177, 194, 205, 211)
#: ADR-D59, "The five pairings" (204's paired UniProt, 2021_03, is the truth-only photo's).
PAIRINGS = {160: "2016_09", 177: "2018_03", 194: "2019_09", 205: "2021_03", 211: "2022_03"}
#: mmlsquota's table as the cluster printed it on 2026-12-11 (cluster preflight records).
#: An account held above its soft quota in files by an environment no run of ours owns,
#: as ``mmlsquota`` read it on 2026-12-16: 125,252 files of 100,000, hard limit 500,000,
#: with seven days of grace left, and bytes well inside their own quota.
QUOTA_OVER_FILES = """\
                         Block Limits                                               |     File Limits
 Fileset    type             KB      quota      limit   in_doubt    grace |    files   quota    limit in_doubt    grace
fscratch   USR       304758512 1000005632 1500004352     485184     none |   125252  100000   500000       74   7 days
"""  # noqa: E501

QUOTA_TABLE = """\
                         Block Limits                                               |     File Limits
 Fileset    type             KB      quota      limit   in_doubt    grace |    files   quota    limit in_doubt    grace
home       USR         6398944  100003840  200003584          0     none |    41866   60000   200000        0     none
fscratch   USR       189469512 1000005632 1500004352          0     none |    65369  100000   500000        0     none
"""  # noqa: E501


def _lists() -> dict[str, list[SnapshotRow]]:
    return {name: read_release_list(LISTS / f"{name}.tsv", 211) for name in RELEASE_LISTS}


class TestTheDeclaredLists:
    def test_the_lattice_is_the_ten_truth_only_snapshots_and_the_five_photos(self) -> None:
        rows = _lists()["lookback_lattice"]
        assert tuple(r.release for r in rows if r.role == "lattice") == LATTICE
        assert tuple(r.release for r in rows if r.role == LOADED_PHOTO) == PHOTOS

    def test_the_series_is_every_distinct_release_from_125_to_211(self) -> None:
        rows = _lists()["release_series"]
        expected = [r for r in range(125, 212) if r != 193 and not 206 <= r <= 210]
        assert [r.release for r in rows] == expected and len(rows) == 81
        roles = {role: sum(r.role == role for r in rows) for role in ("lattice", "series")}
        assert roles == {"lattice": 10, "series": 66}

    def test_the_back_extension_is_89_to_124_oldest_first(self) -> None:
        rows = _lists()["release_series_back_extension"]
        assert [r.release for r in rows] == list(range(89, 125))
        assert {r.role for r in rows} == {"back_extension"}

    def test_the_combined_list_is_the_back_extension_then_the_series_in_one_stream(self) -> None:
        """Decision 2 (e): 89..124 appended to the same stream, 89 built first."""
        lists = _lists()
        combined = lists["release_series_with_back_extension"]
        assert combined == lists["release_series_back_extension"] + lists["release_series"]
        assert len(combined) == 117 and combined[0].release == 89

    def test_the_truth_view_is_go_basic_where_the_folder_holds_it_and_go_obo_before(self) -> None:
        """go-basic.obo, the kind the platform loaded; GO published none before 2013-04-01,
        where the full go.obo is the truth view (decision B3 (a))."""
        rows = [r for rows in _lists().values() for r in rows]
        views = {r.release: r.truth_view_url.rsplit("/", 1)[-1] for r in rows}
        assert {views[r.release] for r in rows if r.has_go_file} == {"go-basic.obo"}
        assert {views[r.release] for r in rows if not r.has_go_file} == {"go.obo"}
        without = sorted({r.release for r in rows if not r.has_go_file})
        assert without == list(range(89, 118))
        assert all(r.go_data_version == NO_GO_FILE for r in rows if not r.has_go_file)
        assert all(r.go_release < date(2013, 4, 1) for r in rows if not r.has_go_file)
        assert all(r.go_release >= date(2013, 4, 1) for r in rows if r.has_go_file)

    def test_every_snapshot_declares_its_folders_history_sources(self) -> None:
        """go.obo everywhere; go-plus as obo up to 2018-02-01, as JSON from 2017-02-01."""
        rows = [r for rows in _lists().values() for r in rows]
        assert all(r.go_obo_bytes > 0 and r.go_plus_file in GO_PLUS_FILES for r in rows)
        for r in rows:
            if r.go_plus_file in ("obo", "obo_and_json"):
                assert r.go_release <= date(2018, 2, 1), r.release
            if r.go_plus_file in ("json", "obo_and_json"):
                assert r.go_release >= date(2017, 2, 1), r.release
        assert {r.go_plus_file for r in rows} == set(GO_PLUS_FILES)

    def test_the_photos_read_the_go_files_the_platform_loaded(self) -> None:
        """The loaded photos' ontologies (design 4.5), by the header the list records."""
        rows = {r.release: r for r in _lists()["lookback_lattice"]}
        pinned = {160: "2016-10-29", 177: "2018-04-02", 194: "2019-11-02", 205: "2021-10-26"}
        pinned[211] = "2022-07-01"
        assert {p: rows[p].go_data_version for p in PHOTOS} == pinned

    def test_a_release_in_two_lists_is_the_same_row(self) -> None:
        seen: dict[int, list[str]] = {}
        for rows in _lists().values():
            for row in rows:
                assert seen.setdefault(row.release, row.fields()) == row.fields()

    def test_a_uniprot_release_is_one_archive_everywhere(self) -> None:
        archives: dict[str, tuple[str, int, str]] = {}
        for rows in _lists().values():
            for r in rows:
                archive = (r.uniprot_archive_url, r.uniprot_archive_bytes, r.uniprot_archive_md5)
                assert archives.setdefault(r.uniprot_release, archive) == archive

    def test_the_photos_pair_as_the_photos_were_built(self) -> None:
        rows = {r.release: r for r in _lists()["lookback_lattice"]}
        assert {p: rows[p].uniprot_release for p in PHOTOS} == PAIRINGS

    def test_no_release_the_lists_know_is_a_later_pair_at_or_before_a_goa_date(self) -> None:
        """Decision 25 among the releases the lists name: the pair is the latest one."""
        rows = [r for rows in _lists().values() for r in rows]
        published = {r.uniprot_release: r.uniprot_published for r in rows}
        for row in rows:
            better = [
                u for u, day in published.items() if row.uniprot_published < day <= row.goa_date
            ]
            assert not better, f"release {row.release} pairs with {row.uniprot_release}"

    def test_release_188_pairs_with_the_folder_before_one_dated_after_it(self) -> None:
        """The pairing rule reads every declared history file: nine external2go files of
        2019-05-09 were generated on 2019-05-10, after 188's GOA date."""
        for name in ("release_series", "release_series_with_back_extension"):
            row = next(r for r in _lists()[name] if r.release == 188)
            assert row.goa_date == date(2019, 5, 9)
            assert row.go_release == date(2019, 4, 17) and row.go_data_version == "2019-04-17"

    def test_the_older_gaf_name_ends_at_155(self) -> None:
        for rows in _lists().values():
            for r in rows:
                older = r.gaf_name.startswith("gene_association.goa_uniprot.")
                assert older == (r.release <= 155), r.gaf_name


def _list(tmp_path: Path, rows: list[list[str]]) -> Path:
    path = tmp_path / "list.tsv"
    lines = ["# a test list", "\t".join(COLUMNS)] + ["\t".join(row) for row in rows]
    path.write_text("\n".join(lines) + "\n", encoding="ascii")
    return path


def _row(release: int = 200, change: dict[str, str] | None = None) -> list[str]:
    row = next(r for r in _lists()["release_series"] if r.release == release).fields()
    for name, value in (change or {}).items():
        row[COLUMNS.index(name)] = value
    return row


class TestARefusedList:
    @pytest.mark.parametrize(
        ("change", "said"),
        [
            ({"role": "photo"}, "the role 'photo' is not one of"),
            ({"pairing_gap_days": "1"}, "is not the dates' difference"),
            ({"uniprot_published": "2020-10-08", "pairing_gap_days": "-1"}, "published after"),
            ({"go_release": "2020-10-08"}, "is after the GOA date"),
            ({"go_data_version": "2020-10-08"}, "data-version 2020-10-08 is after the GOA date"),
            ({"go_data_version": NO_GO_FILE}, "is not a date"),
            ({"go_basic_obo_bytes": "0"}, "without go-basic.obo has the data-version none"),
            ({"go_basic_obo_bytes": "-1"}, "a size is negative"),
            ({"go_obo_bytes": "0"}, "a size is not positive"),
            ({"go_plus_file": "owl"}, "go_plus_file 'owl' is not one of"),
            ({"go_plus_file": "none"}, "go_plus_file none with"),
            ({"gaf_url": "https://example.org/goa_uniprot_all.gaf.200.gz"}, "is not GOA 200"),
            (
                {"gaf_url": "https://ftp.ebi.ac.uk/pub/databases/GO/goa/old/UNIPROT/x.201.gz"},
                "is not GOA 200",
            ),
            ({"uniprot_archive_md5": "x"}, "is not an md5"),
            ({"uniprot_release": "2025_04"}, "2025_04"),
        ],
    )
    def test_a_row_its_columns_contradict_is_refused(
        self, tmp_path: Path, change: dict[str, str], said: str
    ) -> None:
        with pytest.raises(ListRefused, match=said):
            read_release_list(_list(tmp_path, [_row(change=change)]), 211)

    def test_a_release_after_the_instances_mark_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ListRefused, match="release 200: after the instance's mark 194"):
            read_release_list(_list(tmp_path, [_row(200)]), 194)

    def test_a_mark_after_the_universes_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ListRefused, match="the instance's mark 228"):
            read_release_list(_list(tmp_path, [_row(200)]), 228)

    def test_a_refusal_names_the_line_as_numbered_in_the_file(self, tmp_path: Path) -> None:
        """The header's comment lines count: line 4 is the second row."""
        path = _list(tmp_path, [_row(199), _row(200)[:-1]])
        with pytest.raises(ListRefused, match="line 4 has 17 columns, not 18"):
            read_release_list(path, 211)

    def test_rows_out_of_order_are_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ListRefused, match="out of order"):
            read_release_list(_list(tmp_path, [_row(200), _row(199)]), 211)

    def test_the_command_line_names_the_refusal_and_exits_2(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        path = _list(tmp_path, [_row(200)])
        assert main(["rows", "--list", str(path), "--mark", "199"]) == 2
        assert "REFUSED: release 200: after the instance's mark 199" in capsys.readouterr().out


class TestTheQuotaPreflight:
    def test_the_table_reads_as_the_fileset_line(self) -> None:
        reading = read_quota(QUOTA_TABLE, "fscratch")
        assert reading == QuotaReading(
            "fscratch", 189469512, 1000005632, 65369, 100000, 1500004352, 500000, "none"
        )
        over = read_quota(QUOTA_OVER_FILES, "fscratch")
        assert (over.files, over.files_quota, over.files_limit, over.grace) == (
            125252,
            100000,
            500000,
            "7 days",
        )
        with pytest.raises(ValueError, match="names no scratch"):
            read_quota(QUOTA_TABLE, "scratch")

    def test_the_window_is_the_largest_that_fits_and_never_above_six(self) -> None:
        rows = _lists()["release_series"]
        window, projections = choose_window(rows, read_quota(QUOTA_TABLE, "fscratch"))
        assert window == WINDOW_LIMIT and len(projections) == WINDOW_LIMIT
        with pytest.raises(ValueError, match=f"the window is 1 to {WINDOW_LIMIT}"):
            choose_window(rows, read_quota(QUOTA_TABLE, "fscratch"), window_max=WINDOW_LIMIT + 1)

    def test_a_tight_quota_shrinks_the_window_then_refuses(self) -> None:
        rows = _lists()["release_series"]
        one = choose_window(rows, QuotaReading("fscratch", 0, 0, 0, 10**6))[1][0]
        # Room for one release in flight but not for two: the window is one.
        kilobytes = int((one.bytes + 1) / 1024 / 0.9) + 1
        assert choose_window(rows, QuotaReading("fscratch", 0, kilobytes, 0, 10**6))[0] == 1
        assert choose_window(rows, QuotaReading("fscratch", kilobytes, kilobytes, 0, 10**6))[0] == 0

    def test_the_grace_column_reads_as_whole_days(self) -> None:
        assert (grace_days("7 days"), grace_days("1 day"), grace_days(" 30  days ")) == (7, 1, 30)
        # Nothing counts down inside the soft quota, so the grace is never what refuses.
        assert grace_days("none") == GRACE_DAYS_NEEDED >= 1
        # Less than a day, and a column in any other shape, leave nothing to run in.
        assert (grace_days("23 hours"), grace_days("expired"), grace_days("")) == (0, 0, 0)

    def test_a_declared_exception_measures_the_peak_against_the_hard_limit(self) -> None:
        """The soft quota is crossed by an environment the run does not own, and the file
        system takes writes until the grace ends, so the hard limit is the real ceiling."""
        rows = _lists()["release_series"]
        over = read_quota(QUOTA_OVER_FILES, "fscratch")
        assert choose_window(rows, over)[0] == 0
        held = choose_window(rows, over, over_soft="another line holds 55,468 files")
        assert held[0] == WINDOW_LIMIT
        assert held[1][0].ceiling == "hard limit in files"
        assert held[1][0].allowed_files == int(500000 * 0.9)
        # The bytes keep the soft quota's share: the exception is about the files it names.
        assert held[1][0].allowed_bytes == int(over.kilobytes_quota * 1024 * 0.9)

    def test_a_limit_column_that_is_not_a_number_leaves_the_soft_quota_ruling(self) -> None:
        rows = _lists()["release_series"]
        table = QUOTA_OVER_FILES.replace("   500000  ", "   unknown  ")
        reading = read_quota(table, "fscratch")
        assert reading.files_limit == 0
        assert choose_window(rows, reading, over_soft="a reason")[1][0].ceiling == "soft quota"

    def test_a_declared_exception_holds_only_while_the_grace_outlasts_the_run(self) -> None:
        rows = _lists()["release_series"]
        over = read_quota(QUOTA_OVER_FILES, "fscratch")
        for grace in ("23 hours", "expired", "1 day"):
            short = QuotaReading(
                over.fileset,
                over.kilobytes,
                over.kilobytes_quota,
                over.files,
                over.files_quota,
                over.kilobytes_limit,
                over.files_limit,
                grace,
            )
            window, projections = choose_window(rows, short, over_soft="a reason")
            assert (grace, window, projections[0].ceiling) == (grace, 0, "soft quota")

    def test_the_preflight_lines_name_the_exception_and_its_reason(self) -> None:
        rows = _lists()["release_series"]
        over = read_quota(QUOTA_OVER_FILES, "fscratch")
        reason = "another line's environment holds 55,468 files"
        window, lines = preflight_lines(rows, over, WINDOW_LIMIT, reason)
        assert window == WINDOW_LIMIT
        assert f"QUOTA_EXCEPTION held ({reason})" in lines[1]
        assert "90% of the hard limit" in lines[1] and "'7 days'" in lines[1]
        assert "90% of the hard limit" in lines[2]
        assert "a hard limit of" in lines[0] and "500,000 files, grace '7 days'" in lines[0]
        refused, plain = preflight_lines(rows, over, WINDOW_LIMIT)
        assert refused == 0
        assert not any("QUOTA_EXCEPTION" in line for line in plain)
        assert "90% of the soft quota" in plain[1]

    def test_the_room_command_takes_the_exception_from_the_environment(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        table = tmp_path / "quota.txt"
        table.write_text(QUOTA_OVER_FILES, encoding="utf-8")
        line = [
            "room",
            "--quota",
            str(table),
            "--fileset",
            "fscratch",
            "--bytes",
            "2000000000",
            "--files",
            "30",
        ]
        monkeypatch.delenv(OVER_SOFT_QUOTA, raising=False)
        assert main(line) == 5
        assert "ROOM no" in capsys.readouterr().out
        monkeypatch.setenv(OVER_SOFT_QUOTA, "another line holds 55,468 files")
        assert main(line) == 0
        assert "ROOM yes" in capsys.readouterr().out

    def test_the_peak_holds_the_largest_gaf_once_more_for_its_join(self) -> None:
        """fetch_source.sh joins a GAF's parts beside the joined file."""
        rows = _lists()["release_series"]
        reading = QuotaReading("fscratch", 0, 10**12, 0, 10**6)
        largest = max(r.gaf_bytes for r in rows if r.builds_photo)
        one = [r for r in rows if r.release == 200]
        alone = projected_peak(one, 1, reading).bytes
        row = one[0]
        kept = int(row.gaf_bytes * PHOTO_BYTES_PER_GAF_BYTE)
        kept += int(row.gaf_bytes * COMPANION_BYTES_PER_GAF_BYTE)
        assert alone == 2 * row.gaf_bytes + row.uniprot_archive_bytes + row.go_history_bytes + kept
        assert row.go_history_bytes == (
            row.go_obo_bytes + row.go_basic_obo_bytes + row.go_plus_bytes + row.external2go_bytes
        )
        assert projected_peak(rows, 1, reading).bytes >= 2 * largest

    def test_the_preflight_logs_the_reading_and_refuses_when_nothing_fits(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        quota = tmp_path / "quota.txt"
        quota.write_text(QUOTA_TABLE.replace("189469512", "999000000"))
        argv = ["preflight", "--list", str(LISTS / "release_series.tsv"), "--mark", "211"]
        argv += ["--quota", str(quota), "--fileset", "fscratch", "--out-root", str(tmp_path)]
        assert main(argv) == 2
        out = capsys.readouterr().out
        assert out.startswith("QUOTA fscratch used ") and "PROJECTED_PEAK window 1:" in out
        assert f"WINDOW 0 of at most {WINDOW_LIMIT}, 81 releases to process" in out
        assert "REFUSED: not even one release in flight fits" in out


def _obo(path: Path, version: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    header = f"format-version: 1.2\n{version}date: 31:05:2013 09:51\n\n[Term]\nid: GO:1\n"
    path.write_text(header, encoding="ascii")
    return path


@pytest.mark.parametrize(
    ("version", "read"),
    [
        ("data-version: releases/2014-02-25\n", "2014-02-25"),
        ("data-version: 2013-10-31\n", "2013-10-31"),
        # GO wrote such a value in its release of 2013-06-01: compared as written.
        ("data-version: 2013-05-32\n", "2013-05-32"),
        ("", ""),
    ],
)
def test_a_go_file_is_dated_by_either_header_form(tmp_path: Path, version: str, read: str) -> None:
    assert obo_data_version(_obo(tmp_path / "go.obo", version)) == read


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class TestTheSnapshotManifest:
    """``snapshot.json`` from what a release's passes left: the fetcher deletes on it."""

    def _release(
        self, tmp_path: Path, release: int = 200, version: str = ""
    ) -> tuple[SnapshotRow, Path, Path]:
        row = next(
            r for r in _lists()["release_series_with_back_extension"] if r.release == release
        )
        if not version and row.has_go_file:
            version = f"data-version: releases/{row.go_data_version}\n"
        out = tmp_path / "photos" / str(release)
        out.mkdir(parents=True)
        src = tmp_path / "src"
        folder = src / "go" / row.go_release.isoformat()
        full = _obo(folder / "go.obo", version)
        lines = [f"go_obo\t{full}\t{_sha(full)}\t{row.go_obo_bytes}\t{version[14:].strip()}"]
        if row.has_go_file:
            obo = _obo(folder / "go-basic.obo", version)
            lines.append(
                f"go_basic_obo\t{obo}\t{_sha(obo)}\t{row.go_basic_obo_bytes}\t"
                f"{version[14:].strip()}"
            )
        archive = src / "uniprot" / "archive.tar.gz"
        archive.parent.mkdir(parents=True)
        archive.write_bytes(b"archive")
        lines.append(f"uniprot_archive\t{archive}\t{_sha(archive)}\t7\t")
        if row.builds_photo:
            gaf = src / "goa" / row.gaf_name
            gaf.parent.mkdir(parents=True)
            gaf.write_bytes(b"gaf")
            lines.append(f"gaf\t{gaf}\t{_sha(gaf)}\t3\t")
        marker = src / "fetched" / f"{release}.verified"
        marker.parent.mkdir(parents=True)
        marker.write_text("\n".join(lines) + "\n")
        secondaries: dict[str, Any] = {
            "merge_identity": "secondary_accessions",
            "archive_sha256": _sha(archive),
        }
        table = out / "secondaries.tsv"
        table.write_text("secondary\tprimary\n")
        secondaries["outputs"] = {"secondaries.tsv": _sha(table)}
        (out / "secondaries.json").write_text(json.dumps(secondaries))
        if row.builds_photo:
            self._photo(out, row, "complete", _sha(src / "goa" / row.gaf_name), _sha(archive))
        return row, out, marker

    def _photo(self, out: Path, row: SnapshotRow, status: str, gaf: str, archive: str) -> None:
        sources = {
            "goa": {"url": row.gaf_url, "sha256": gaf},
            "uniprot": {"release": row.uniprot_release, "archive_sha256": archive},
        }
        photo = {"kind": "truth_only", "status": status, "sources": sources, "refusals": {}}
        photo["revision"] = "photo-revision"
        (out / "photo.json").write_text(json.dumps(photo))

    def _pass(self, row: SnapshotRow, out: Path, marker: Path, **extra: str) -> dict[str, Any]:
        provenance = {"mark": 211, "list_name": "release_series.tsv", "revision": "abc", **extra}
        return snapshot_pass(row, out, marker, provenance=provenance)

    def test_a_complete_photo_gives_a_complete_snapshot(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path)
        record = self._pass(row, out, marker)
        assert record["status"] == "complete", record
        assert record["goa"]["sha256"] == _sha(tmp_path / "src" / "goa" / row.gaf_name)
        assert record["photo"]["manifest_sha256"] == _sha(out / "photo.json")
        assert record["go"]["data_version"] == row.go_data_version == "2020-09-10"
        assert record["go"]["obo_url"].endswith("/2020-09-10/ontology/go-basic.obo")
        assert record["go"]["truth_view"] == "go_basic_obo"
        assert set(record["go"]["history_files"]) == {"go_obo", "go_basic_obo"}
        assert (record["revision"], record["photo"]["revision"]) == ("abc", "photo-revision")
        assert record["uniprot"]["pairing_gap_days"] == row.pairing_gap_days
        assert json.loads((out / "snapshot.json").read_text()) == record

    def test_a_snapshot_before_go_basic_reads_go_obo_without_a_data_version(
        self, tmp_path: Path
    ) -> None:
        """Release 100 pairs with a folder before 2013-04-01: its go.obo, dated by its folder."""
        row, out, marker = self._release(tmp_path, release=100)
        assert not row.has_go_file
        record = self._pass(row, out, marker)
        assert record["status"] == "complete", record
        assert record["go"]["truth_view"] == "go_obo"
        assert record["go"]["obo_url"].endswith("/ontology/go.obo")
        assert record["go"]["data_version"] == ""

    def test_a_refused_photo_gives_a_refused_snapshot(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path)
        photo = json.loads((out / "photo.json").read_text())
        photo["status"] = "refused"
        (out / "photo.json").write_text(json.dumps(photo))
        record = self._pass(row, out, marker)
        assert record["status"] == "refused" and record["failures"] == []

    def test_a_go_file_dated_after_the_goa_date_is_refused_a_second_time(
        self, tmp_path: Path
    ) -> None:
        row, out, marker = self._release(tmp_path, version="data-version: 2020-10-08\n")
        record = self._pass(row, out, marker)
        assert record["status"] == "refused"
        assert "after 2020-10-07" in " ".join(record["refusals"])

    def test_a_go_file_that_is_not_the_listed_one_fails(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path, version="data-version: releases/2020-09-01\n")
        record = self._pass(row, out, marker)
        assert record["status"] == "failed"
        assert record["failures"] == [
            "the GO file is the data-version 2020-09-01, the list's is 2020-09-10"
        ]

    def test_a_failed_download_gives_a_failed_snapshot(self, tmp_path: Path) -> None:
        row = next(r for r in _lists()["release_series"] if r.release == 200)
        marker = tmp_path / "200.failed"
        marker.write_text("the GAF of 200 (exit 1): MD5 MISMATCH\n")
        record = self._pass(row, tmp_path / "photos" / "200", marker)
        assert record["status"] == "failed" and record["refusals"] == []
        assert record["failures"] == ["the fetch failed: the GAF of 200 (exit 1): MD5 MISMATCH"]

    def test_a_photo_of_another_gaf_fails(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path)
        self._photo(out, row, "complete", "0" * 64, "1" * 64)
        record = self._pass(row, out, marker)
        assert record["status"] == "failed"

    def test_a_failed_pass_fails_the_snapshot(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path)
        record = self._pass(row, out, marker, failed_pass="rows", failed_exit="1")
        assert record["status"] == "failed"
        assert record["failures"] == ["the rows pass exited 1"]

    def test_a_loaded_photo_needs_only_its_secondary_accessions(self, tmp_path: Path) -> None:
        row, out, marker = self._release(
            tmp_path, release=205, version="data-version: releases/2021-10-26\n"
        )
        assert row.role == LOADED_PHOTO
        record = self._pass(row, out, marker)
        assert record["status"] == "complete", record
        assert record["photo"] == {"built_here": False}
        assert record["merge_identity"]["source"] == "secondary_accessions"

    def test_a_refused_fetch_gives_a_refused_snapshot(self, tmp_path: Path) -> None:
        row = next(r for r in _lists()["release_series"] if r.release == 200)
        marker = tmp_path / "200.refused"
        marker.write_text("the GO file of 2020-09-10: REFUSED and removed\n")
        record = self._pass(row, tmp_path / "photos" / "200", marker)
        assert record["status"] == "refused"
        assert record["refusals"] == [
            "the fetch refused it: the GO file of 2020-09-10: REFUSED and removed"
        ]

    def test_the_summary_names_each_status_and_exits_with_the_worst(self, tmp_path: Path) -> None:
        rows = [r for r in _lists()["release_series"] if r.release in (199, 200, 201)]
        row, out, marker = self._release(tmp_path, release=200)
        self._pass(row, out, marker)
        (out.parent / "201").mkdir()
        (out.parent / "201" / "members.parquet").write_bytes(b"")
        code, lines = summary_lines(rows, out.parent)
        assert lines[0] == (
            "SERIES 3 releases: complete 1, refused 0, failed 0, partial 1, not processed 1"
        )
        assert "FAILED 201: files but no snapshot manifest" in lines
        assert "NOT_PROCESSED 199" in lines
        assert code == 1
        (out.parent / "201" / "members.parquet").unlink()
        assert summary_lines(rows, out.parent)[0] == 4
        assert summary_lines([row], out.parent)[0] == 0

    def test_a_refusal_not_about_evidence_names_no_evidence_file(self, tmp_path: Path) -> None:
        """The rows pass writes unknown_evidence.tsv always, with only its header when empty."""
        row, out, marker = self._release(tmp_path, version="data-version: 2020-10-08\n")
        (out / "unknown_evidence.tsv").write_text("code\treference\trows\n")
        self._pass(row, out, marker)
        code, lines = summary_lines([row], out.parent)
        assert code == 3
        assert (
            lines[1] == "REFUSED 200: the GO file is the data-version 2020-10-08, after 2020-10-07"
        )

    def test_a_refusal_for_unknown_evidence_names_its_file(self, tmp_path: Path) -> None:
        row, out, marker = self._release(tmp_path)
        photo = json.loads((out / "photo.json").read_text())
        photo |= {"status": "refused", "refusals": {"unknown_evidence_rows": 12}}
        (out / "photo.json").write_text(json.dumps(photo))
        self._pass(row, out, marker)
        lines = summary_lines([row], out.parent)[1]
        assert lines[1].endswith(f"; unknown evidence in {out / 'unknown_evidence.tsv'}"), lines

    def test_a_merge_fallback_is_named_at_the_end(self, tmp_path: Path) -> None:
        """Decision 5 (b): which archives hold no flat file."""
        row, out, marker = self._release(tmp_path)
        secondaries = json.loads((out / "secondaries.json").read_text())
        secondaries["merge_identity"] = "accession_chains_only"
        (out / "secondaries.json").write_text(json.dumps(secondaries))
        self._pass(row, out, marker)
        code, lines = summary_lines([row], out.parent)
        assert code == 0
        assert "FALLBACK 200: accession_chains_only, its archive holds no flat file" in lines


def test_the_goa_dates_of_the_lists_are_the_census_dates() -> None:
    """Spot checks against the knowledge-state data model's table of section 5.1."""
    rows = {r.release: r for rows in _lists().values() for r in rows}
    assert rows[125].goa_date == date(2013, 11, 12) and rows[200].goa_date == date(2020, 10, 7)
    assert rows[192].goa_date == date(2019, 10, 17) and rows[211].goa_date == date(2022, 9, 16)
