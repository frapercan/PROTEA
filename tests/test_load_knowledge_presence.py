"""``load_knowledge_presence`` without a database: what a store folder must be to be loaded.

The scenario's store at mark 194 (two loaded photos, 160 and 194, around two lattice points)
is verified with its counts; then each refusal of the module docstring on a folder that
differs from it in that one respect: another manifest, a content file that does not hash as
recorded, a refused store, another format, a record that disagrees with
``snapshots.parquet``, a mark after the platform's, a mark that is not a loaded photo, a
pairing after its snapshot, a UniProt release at the ceiling, a missing digest, and one case
per further branch (another store kind, ordinals out of order, sources out of order, a GO
release disagreement, a negative gap, gap columns that are not the days between the dates,
snapshots out of time order, a mark that is not the last snapshot, a kind outside the lists,
a missing GAF URL, another build id, other dictionaries). Then the descriptors, the content
digest, the artifact store's keys (an unfinished put is put again) and the constants the
loader and the ORM copy from the builder.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from protea.core.knowledge_presence import snapshots as presence_snapshots
from protea.core.knowledge_presence.manifest import FORMAT, MANIFEST
from protea.core.marks import MARK_RELEASE, UNIPROT_CEILING
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused, verify_store
from protea.infrastructure.orm.models.annotation import knowledge_presence as presence_models
from protea.infrastructure.storage import stored_sha256
from protea.infrastructure.storage.local import LocalFsArtifactStore
from tests.helpers.presence_photos import ROOT
from tests.helpers.presence_stores import rewritten_store, store_with_roles


@pytest.fixture()
def built(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    return store_with_roles(tmp_path)


def _refused(folder: Path, message: str) -> None:
    with pytest.raises(KnowledgePresenceRefused, match=message):
        verify_store(folder, folder.name, ROOT)


def test_a_complete_store_is_verified_with_its_counts(built: tuple[Path, dict[str, Any]]) -> None:
    folder, manifest = built
    verified = verify_store(folder, folder.name, ROOT)
    assert verified.mark == 194 and verified.key_rule == load.KEY_RULE_OF_FORMAT[1]
    assert [r["release"] for r in verified.snapshots] == [160, 172, 183, 194]
    assert [r["kind"] for r in verified.snapshots] == ["photo", "lattice", "lattice", "photo"]
    assert verified.presence_keys == pq.ParquetFile(folder / "keys.parquet").metadata.num_rows
    assert verified.member_runs == pq.ParquetFile(folder / "members.parquet").metadata.num_rows
    for row, record in zip(verified.snapshots, manifest["snapshots"], strict=True):
        assert (row["photo_rows"], row["presence_keys"]) == (record["rows"], record["keys"])


def test_a_store_is_the_manifest_the_payload_names(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    with pytest.raises(KnowledgePresenceRefused, match=f"is store {folder.name}, not 0"):
        verify_store(folder, "0" * 64, ROOT)


def test_a_content_file_that_does_not_hash_as_recorded_is_refused(
    built: tuple[Path, dict[str, Any]],
) -> None:
    folder, _ = built
    members = folder / "members.parquet"
    members.write_bytes(members.read_bytes() + b"\0")
    _refused(folder, "members.parquet does not hash as its manifest records")


def test_a_refused_store_is_not_loaded(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    _refused(rewritten_store(folder, manifest=lambda m: m.update(status="refused")), "is refused")


def test_a_store_of_another_format_is_refused(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    _refused(rewritten_store(folder, manifest=lambda m: m.update(format=3)), "of format 3")


def test_records_that_disagree_with_the_snapshots_are_refused(
    built: tuple[Path, dict[str, Any]],
) -> None:
    folder, _ = built

    def another_obo(manifest: dict[str, Any]) -> None:
        manifest["sources"][1]["obo_sha256"] = "b" * 64

    _refused(
        rewritten_store(folder, manifest=another_obo),
        re.escape("snapshot 172: snapshots.parquet and the manifest's sources disagree on"),
    )

    def one_record_less(manifest: dict[str, Any]) -> None:
        manifest["snapshots"].pop()

    _refused(rewritten_store(folder, manifest=one_record_less), "snapshot records do not name")


def test_nothing_after_the_platforms_mark_is_loaded(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    later = MARK_RELEASE + 3
    _refused(
        rewritten_store(folder, manifest=lambda m: m.update(mark=later)),
        f"mark {later} is after the platform's mark {MARK_RELEASE}",
    )
    _refused(
        rewritten_store(folder, manifest=lambda m: m.update(mark=183)),
        "snapshot 194 is after the store's mark 183",
    )


def test_the_mark_is_a_loaded_photo(tmp_path: Path) -> None:
    roles = {160: "photo", 172: "lattice", 183: "lattice", 194: "series"}
    folder, _ = store_with_roles(tmp_path, roles)
    _refused(folder, "the mark 194 is not a snapshot of kind photo")


def test_a_pairing_after_its_snapshot_is_refused(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built

    def gap(rows: list[dict[str, Any]]) -> None:
        rows[2]["go_gap_days"] = -1

    _refused(rewritten_store(folder, snapshots=gap), "snapshot 183 is paired with a GO or UniProt")


def test_a_uniprot_release_at_the_ceiling_is_refused(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built

    def ceiling(rows: list[dict[str, Any]]) -> None:
        rows[0]["uniprot_release"] = UNIPROT_CEILING

    def source(manifest: dict[str, Any]) -> None:
        manifest["sources"][0]["uniprot_release"] = UNIPROT_CEILING

    _refused(
        rewritten_store(folder, manifest=source, snapshots=ceiling),
        f"snapshot 160: UniProt {UNIPROT_CEILING} is at or after",
    )


def test_a_snapshot_without_its_digests_is_refused(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built

    def no_archive(rows: list[dict[str, Any]]) -> None:
        rows[1]["uniprot_archive_sha256"] = ""

    def source(manifest: dict[str, Any]) -> None:
        manifest["sources"][1]["uniprot_archive_sha256"] = ""

    _refused(
        rewritten_store(folder, manifest=source, snapshots=no_archive),
        re.escape("snapshot 172 carries no ['uniprot_archive_sha256']"),
    )


def _set(index: int, **fields: Any) -> Callable[[list[dict[str, Any]]], None]:
    def change(rows: list[dict[str, Any]]) -> None:
        rows[index].update(fields)

    return change


def _source(index: int, **fields: Any) -> Callable[[dict[str, Any]], None]:
    def change(manifest: dict[str, Any]) -> None:
        manifest["sources"][index].update(fields)

    return change


def _reversed_sources(manifest: dict[str, Any]) -> None:
    manifest["sources"].reverse()


def _later_go_release(rows: list[dict[str, Any]]) -> None:
    rows[1]["go_release"] = date(2030, 1, 1)


def _one_day_more(rows: list[dict[str, Any]]) -> None:
    rows[1]["go_gap_days"] += 1


def _swapped(rows: list[dict[str, Any]]) -> None:
    """172 and 183 swapped, the ordinals renumbered: 160, 183, 172, 194."""
    rows[1], rows[2] = rows[2], rows[1]
    for ordinal, row in enumerate(rows):
        row["ordinal"] = ordinal


def _swapped_lists(manifest: dict[str, Any]) -> None:
    for name in ("sources", "snapshots"):
        manifest[name][1], manifest[name][2] = manifest[name][2], manifest[name][1]


def _other_codes(manifest: dict[str, Any]) -> None:
    manifest["codes"] = list(reversed(manifest["codes"]))


CASES: list[tuple[str, dict[str, Any], str]] = [
    (
        "another store kind",
        {"manifest": lambda m: m.update(store="photo")},
        "the manifest is of 'photo', not a store",
    ),
    (
        "ordinals that do not run 0..n-1",
        {"snapshots": _set(1, ordinal=5)},
        "does not hold ordinals 0, 1, ... in order",
    ),
    (
        "sources out of snapshot order",
        {"manifest": _reversed_sources},
        "the manifest's sources do not name the releases",
    ),
    (
        "a GO release that disagrees with its source",
        {"snapshots": _set(1, go_release=date(2001, 1, 1))},
        re.escape("snapshot 172: snapshots.parquet and the manifest's sources disagree on"),
    ),
    (
        "a negative UniProt gap",
        {"snapshots": _set(0, uniprot_gap_days=-1)},
        "snapshot 160 is paired with a GO or UniProt release after its GOA date",
    ),
    (
        "a GO release after its snapshot with a gap that is not negative",
        {"snapshots": _later_go_release, "manifest": _source(1, go_release="2030-01-01")},
        "snapshot 172 is paired with a GO or UniProt release after its GOA date",
    ),
    (
        "gap columns that are not the days between the dates",
        {"snapshots": _one_day_more},
        "snapshot 172: its gap columns",
    ),
    (
        "snapshots out of time order",
        {"snapshots": _swapped, "manifest": _swapped_lists},
        re.escape("snapshot 172 (ordinal 2) does not come after snapshot 183"),
    ),
    (
        "a mark that is not the last snapshot",
        {"manifest": lambda m: m.update(mark=200)},
        "the last snapshot is 194, not the store's mark 200",
    ),
    (
        "a kind outside the list",
        {"snapshots": _set(1, kind="guess")},
        "snapshot 172 is a 'guess' of a",
    ),
    (
        "a member kind outside the list",
        {"snapshots": _set(1, member_kind="half")},
        "of a 'half' photo",
    ),
    (
        "a missing GAF URL",
        {"snapshots": _set(1, gaf_url=""), "manifest": _source(1, gaf_url="")},
        re.escape("snapshot 172 carries no ['gaf_url']"),
    ),
    (
        "another build id",
        {"manifest": lambda m: m.update(build_id="0" * 64)},
        "the manifest's build id 0+ is not the one its sources",
    ),
    (
        "other dictionaries",
        {"manifest": _other_codes},
        re.escape("the store's ['codes'] are not this revision's"),
    ),
]


@pytest.mark.parametrize(("change", "message"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_each_refusal_of_a_rewritten_store(
    built: tuple[Path, dict[str, Any]], change: dict[str, Any], message: str
) -> None:
    folder, _ = built
    _refused(rewritten_store(folder, **change), message)


def test_the_gaps_are_the_days_between_the_dates(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    for row in verify_store(folder, folder.name, ROOT).snapshots:
        goa_date = row["goa_date"]
        assert goa_date - timedelta(days=row["go_gap_days"]) == row["go_release"]
        assert goa_date - timedelta(days=row["uniprot_gap_days"]) == row["uniprot_published"]


def test_the_descriptors_are_derived_from_the_manifest(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    short, long = load.descriptors(verify_store(folder, folder.name, ROOT))
    assert short == f"knowledge-presence-194-4-snapshots-{folder.name[:12]}"
    assert "mark 194 (ADR-D74)" in long and "4 snapshots (2 photo, 2 lattice;" in long
    assert "releases 160 to 194" in long and "by job 7 at revision 000000000000" in long
    assert "Format 2" not in long


def test_the_content_digest_ignores_the_provenance(tmp_path: Path) -> None:
    first, one = store_with_roles(tmp_path / "a", job_id="1")
    second, two = store_with_roles(tmp_path / "b", job_id="2")
    assert first.name != second.name and one["files"] == two["files"]
    assert load.store_content_sha256(one["files"]) == load.store_content_sha256(two["files"])
    blob = load.record_sha256({"b": 1, "a": [2]})
    assert blob == hashlib.sha256(b'{\n  "a": [\n    2\n  ],\n  "b": 1\n}\n').hexdigest()


def test_the_store_is_put_once_under_its_keys(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    verified = verify_store(folder, folder.name, ROOT)
    store = LocalFsArtifactStore(tmp_path / "artifacts")
    planned = load.plan_puts(store, verified)
    assert [name for name, _ in planned.puts][-1] == MANIFEST and len(planned.puts) == 6
    assert planned.replaced == ()
    uri = load.put_store(store, verified, planned)
    assert uri == store.url(f"knowledge-presence/194/{folder.name}")
    assert load.plan_puts(store, verified) == load.PutPlan(puts=(), replaced=())
    assert (
        load.local_folder(uri)
        == tmp_path / "artifacts" / "knowledge-presence" / "194" / folder.name
    )
    # A store fetched into its own folder of the artifact store is verified in place.
    in_place = verify_store(load.local_folder(uri), folder.name, ROOT)
    assert load.plan_puts(store, in_place).puts == ()


def test_an_object_an_unfinished_put_left_is_put_again(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, manifest = built
    verified = verify_store(folder, folder.name, ROOT)
    store = LocalFsArtifactStore(tmp_path / "artifacts")
    key = load.store_keys(194, folder.name)["keys.parquet"]
    whole = (folder / "keys.parquet").read_bytes()
    store.put(key, whole[: len(whole) // 2])
    planned = load.plan_puts(store, verified)
    assert planned.replaced == (key,) and ("keys.parquet", key) in planned.puts
    load.put_store(store, verified, planned)
    assert stored_sha256(store, key) == manifest["files"]["keys.parquet"]
    assert load.plan_puts(store, verified) == load.PutPlan(puts=(), replaced=())


def test_the_copied_constants_are_the_builders() -> None:
    assert presence_models.SNAPSHOT_KINDS == presence_snapshots.ROLES
    assert presence_models.MEMBER_KINDS == presence_snapshots.MEMBER_KINDS
    assert presence_models.MAX_SNAPSHOTS == presence_snapshots.MAX_SNAPSHOTS
    assert set(load.KEY_RULE_OF_FORMAT.values()) <= set(presence_models.KEY_RULES)
    assert FORMAT in load.KEY_RULE_OF_FORMAT


def test_a_reader_opens_a_local_folder_only() -> None:
    with pytest.raises(KnowledgePresenceRefused, match="opens a local folder"):
        load.local_folder("s3://bucket/knowledge-presence/211/" + "a" * 64)


def test_the_payload_names_a_manifest_by_its_sha256() -> None:
    good = load.LoadKnowledgePresencePayload.model_validate(
        {"store_dir": "/srv/knowledge-presence/211/x", "manifest_sha256": "A" * 64}
    )
    assert good.manifest_sha256 == "a" * 64
    with pytest.raises(ValidationError, match="manifest_sha256"):
        load.LoadKnowledgePresencePayload.model_validate(
            {"store_dir": "/srv/x", "manifest_sha256": "a" * 63}
        )
    operation = load.LoadKnowledgePresenceOperation()
    summary = operation.summarize_payload({"manifest_sha256": "a" * 64, "store_dir": "/srv/x"})
    assert summary == "knowledge presence aaaaaaaaaaaa <- /srv/x"


BUCKET_URI = "s3://protea-dev"


class _RemoteStore:
    """A MinIO store seen through a local one: ``s3://protea-dev/<key>`` URIs, each read counted.

    ``fail_at`` raises on that read (a connection reset); ``damage`` names a file served with
    its last ten bytes cut; ``before_last`` runs before the last file is served.
    """

    def __init__(self, inner: LocalFsArtifactStore) -> None:
        self.inner = inner
        self.reads: list[str] = []
        self.fail_at: int | None = None
        self.damage: str | None = None
        self.before_last: Callable[[], None] | None = None

    def iter_chunks(self, address: str, chunk_size: int = 8 << 20) -> Iterator[bytes]:
        if not address.startswith(f"{BUCKET_URI}/"):
            raise ValueError(f"{address!r} names another bucket")
        key = address.removeprefix(f"{BUCKET_URI}/")
        self.reads.append(key)
        if self.fail_at is not None and len(self.reads) == self.fail_at:
            raise OSError(f"connection reset while reading {key}")
        if self.before_last is not None and key.endswith(MANIFEST):
            self.before_last()
        data = self.inner.get(key)
        if self.damage is not None and key.endswith(self.damage):
            data = data[:-10]
        yield data


def _remote_row(folder: Path, **changes: Any) -> SimpleNamespace:
    fields = {
        "store_uri": f"{BUCKET_URI}/knowledge-presence/194/{folder.name}",
        "mark_release": 194,
        "manifest_sha256": folder.name,
        "manifest": json.loads((folder / "manifest.json").read_text(encoding="utf-8")),
    }
    return SimpleNamespace(**{**fields, **changes})


def _put(folder: Path, artifacts: Path) -> LocalFsArtifactStore:
    verified = verify_store(folder, folder.name, ROOT)
    store = LocalFsArtifactStore(artifacts)
    load.put_store(store, verified, load.plan_puts(store, verified))
    return store


def _cache_entries(cache: Path) -> list[str]:
    return sorted(path.name for path in (cache / "194").iterdir())


def test_a_store_held_remotely_is_fetched_once_and_opened_verified(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    local = _put(folder, tmp_path / "artifacts")
    remote = _RemoteStore(local)
    cache = tmp_path / "cache"
    fetched = load.store_folder(_remote_row(folder), remote, cache)
    assert fetched == cache / "194" / folder.name
    names = list(load.store_keys(194, folder.name))
    assert sorted(path.name for path in fetched.iterdir()) == sorted(names)
    for name in names:
        assert (fetched / name).read_bytes() == (folder / name).read_bytes()
    assert remote.reads == list(load.store_keys(194, folder.name).values())
    # A second reader opens the same copy; nothing is fetched again.
    assert load.store_folder(_remote_row(folder), remote, cache) == fetched
    assert len(remote.reads) == 6
    assert _cache_entries(cache) == [folder.name]
    # A file:// store is opened where it is, with nothing fetched.
    in_place = _remote_row(folder, store_uri=local.url(f"knowledge-presence/194/{folder.name}"))
    assert load.store_folder(in_place, remote, cache) == (
        local.root / "knowledge-presence" / "194" / folder.name
    )
    assert len(remote.reads) == 6


def test_the_readers_open_a_remote_store_through_its_row(
    built: tuple[Path, dict[str, Any]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder, manifest = built
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    row = _remote_row(
        folder,
        short_name="knowledge-presence-194",
        store_sha256=load.store_content_sha256(manifest["files"]),
    )
    monkeypatch.setattr(load, "knowledge_presence_set", lambda _session, _set_id: row)
    monkeypatch.setattr(load, "artifact_store", lambda: remote)
    monkeypatch.setenv(load.STORE_CACHE_ENV, str(tmp_path / "cache"))
    session: Any = None  # the row comes from the patched lookup
    opened_row, store = load.opened_store(session, "c83bc57d-a274-4311-8ec8-c425b3a91a00", ROOT)
    assert opened_row is row and int(store.manifest["mark"]) == 194
    assert len(remote.reads) == 6
    assert _cache_entries(tmp_path / "cache") == [folder.name]


def test_a_fetch_cut_short_or_refused_lands_nothing(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    local = _put(folder, tmp_path / "artifacts")
    remote = _RemoteStore(local)
    cache = tmp_path / "cache"
    remote.fail_at = 3
    with pytest.raises(OSError, match="connection reset"):
        load.store_folder(_remote_row(folder), remote, cache)
    assert _cache_entries(cache) == []
    # Bytes that do not hash as the manifest records are refused before they take the name.
    remote.fail_at, remote.damage, remote.reads = None, "keys.parquet", []
    with pytest.raises(KnowledgePresenceRefused):
        load.store_folder(_remote_row(folder), remote, cache)
    assert _cache_entries(cache) == []
    # A missing object is an error, never an empty file (MinIO raises NoSuchKey on the first read).
    remote.damage = None
    local.delete(f"knowledge-presence/194/{folder.name}/members.parquet")
    with pytest.raises(FileNotFoundError):
        load.store_folder(_remote_row(folder), remote, cache)
    assert _cache_entries(cache) == []
    # The next reader fetches it whole.
    fetched = load.store_folder(
        _remote_row(folder), _RemoteStore(_put(folder, tmp_path / "b")), cache
    )
    assert int(load._opened(fetched, folder.name).manifest["mark"]) == 194


def test_a_reader_that_loses_the_race_opens_the_folder_another_landed(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    cache = tmp_path / "cache"
    other = cache / "194" / folder.name

    def another_reader_lands_it() -> None:
        shutil.copytree(folder, other)

    remote.before_last = another_reader_lands_it
    assert load.store_folder(_remote_row(folder), remote, cache) == other
    assert _cache_entries(cache) == [folder.name]
    assert int(load._opened(other, folder.name).manifest["mark"]) == 194


def test_a_damaged_local_copy_is_refused_never_fetched_over(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    cache = tmp_path / "cache"
    fetched = load.store_folder(_remote_row(folder), remote, cache)
    keys = fetched / "keys.parquet"
    keys.write_bytes(keys.read_bytes()[:-10])
    assert load.store_folder(_remote_row(folder), remote, cache) == fetched
    assert len(remote.reads) == 6
    with pytest.raises(KnowledgePresenceRefused):
        load._opened(fetched, folder.name)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"store_uri": "gs://bucket/knowledge-presence/194/x"}, "fetches an s3:// one"),
        ({"store_uri": "knowledge-presence/194/x"}, "fetches an s3:// one"),
        ({"manifest_sha256": "../" * 21 + "a"}, "not a sha256"),
        ({"manifest_sha256": "a" * 64}, "not at knowledge-presence/194/" + "a" * 64),
        ({"mark_release": 177}, "not at knowledge-presence/177/"),
    ],
)
def test_a_row_that_does_not_name_its_store_is_refused_before_a_fetch(
    built: tuple[Path, dict[str, Any]], tmp_path: Path, changes: dict[str, Any], message: str
) -> None:
    folder, _ = built
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    with pytest.raises(KnowledgePresenceRefused, match=re.escape(message)):
        load.store_folder(_remote_row(folder, **changes), remote, tmp_path / "cache")
    assert remote.reads == [] and not (tmp_path / "cache").exists()


def test_another_bucket_is_refused_by_the_store(
    built: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    folder, _ = built
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    row = _remote_row(folder, store_uri=f"s3://protea-prod/knowledge-presence/194/{folder.name}")
    with pytest.raises(ValueError, match="another bucket"):
        load.store_folder(row, remote, tmp_path / "cache")
    assert _cache_entries(tmp_path / "cache") == []


def test_a_killed_fetch_is_removed_once_stale(tmp_path: Path) -> None:
    parent = tmp_path / "194"
    stale, fresh = parent / ".fetching-a-1", parent / ".fetching-b-2"
    for path in (stale, fresh, parent / "kept"):
        (path / "inner").mkdir(parents=True)
    now = time.time()
    os.utime(stale, (now - load.STALE_FETCH_SECONDS - 60,) * 2)
    assert load.remove_stale_fetches(parent, now) == [stale]
    assert sorted(path.name for path in parent.iterdir()) == [".fetching-b-2", "kept"]


def test_the_cache_root_is_read_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(load.STORE_CACHE_ENV, raising=False)
    assert load.store_cache_root() == load.DEPLOYED_ROOT / "data" / "knowledge_presence_cache"
    monkeypatch.setenv(load.STORE_CACHE_ENV, str(tmp_path / "presence"))
    assert load.store_cache_root() == tmp_path / "presence"


def test_a_store_of_format_two_is_put_and_fetched_with_every_side_file(tmp_path: Path) -> None:
    """A store of format 2 keeps the key of format 1 (decision B7 (c)); the loader puts and
    fetches every file its format records, the side tables included (decision B8)."""
    from dataclasses import replace

    from protea.core.knowledge_presence.manifest import FORMAT_FILES
    from tests.helpers.presence_companions import scenario_extras, with_companions
    from tests.helpers.presence_photos import build_from, scenario_specs, write_snapshot_list
    from tests.helpers.presence_stores import ROLES

    specs = [replace(spec, role=ROLES[spec.release]) for spec in scenario_specs()]
    listed = with_companions(write_snapshot_list(tmp_path, 194, specs), specs, scenario_extras())
    folder, _ = build_from(tmp_path, listed, out=tmp_path / "stores-7", job_id="7")
    verified = verify_store(folder, folder.name, ROOT)
    assert verified.manifest["format"] == 2
    assert verified.key_rule == load.KEY_RULE_OF_FORMAT[1]
    assert "Format 2, unlinked" in load.descriptors(verified)[1]
    remote = _RemoteStore(_put(folder, tmp_path / "artifacts"))
    fetched = load.store_folder(_remote_row(folder), remote, tmp_path / "cache")
    names = sorted([*FORMAT_FILES[2], "manifest.json"])
    assert sorted(path.name for path in fetched.iterdir()) == names
    for name in names:
        assert (fetched / name).read_bytes() == (folder / name).read_bytes()


def test_a_delivery_is_refused_when_it_would_leave_a_disk_under_the_floor(
    built: tuple[Path, dict[str, Any]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Decision B8 (b): a disk check before each delivery. A put counts two copies on one
    disk (the artifact store's and the cache's of the first read), a fetch its own; either
    is refused before it writes a byte when it would leave less than the floor free."""
    from protea.core.operations import _knowledge_presence_local_copy as local_copy

    folder, manifest = built
    size = local_copy.store_bytes(manifest)
    assert size == sum(entry["bytes"] for entry in manifest["file_sizes"].values()) > 0
    monkeypatch.delenv(local_copy.DISK_FLOOR_ENV)
    floor = local_copy.disk_floor()
    assert floor == 100 * 2**30
    free = {"bytes": floor + 2 * size - 1}
    monkeypatch.setattr(
        local_copy.shutil, "disk_usage", lambda _path: SimpleNamespace(free=free["bytes"])
    )
    monkeypatch.setenv(load.STORE_CACHE_ENV, str(tmp_path / "cache"))
    verified = verify_store(folder, folder.name, ROOT)
    store = LocalFsArtifactStore(tmp_path / "artifacts")
    planned = load.plan_puts(store, verified)
    with pytest.raises(KnowledgePresenceRefused, match="2 copies .* under the floor"):
        load.put_store(store, verified, planned)
    assert load.plan_puts(store, verified) == planned
    free["bytes"] += 1
    load.put_store(store, verified, planned)
    remote = _RemoteStore(store)
    free["bytes"] = floor + size - 1
    with pytest.raises(KnowledgePresenceRefused, match="1 copies .* under the floor"):
        load.store_folder(_remote_row(folder), remote, tmp_path / "cache")
    assert remote.reads == [] and not (tmp_path / "cache").exists()
    free["bytes"] += 1
    fetched = load.store_folder(_remote_row(folder), remote, tmp_path / "cache")
    assert fetched == tmp_path / "cache" / "194" / folder.name
