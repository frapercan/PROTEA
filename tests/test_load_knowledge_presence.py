"""``load_knowledge_presence`` without a database: what a store folder must be to be loaded.

The scenario's store at mark 194 (two loaded photos, 160 and 194, around two lattice points)
is verified with its counts; then each refusal of the module docstring on a folder that
differs from it in that one respect: another manifest, a content file that does not hash as
recorded, a refused store, another format, a record that disagrees with
``snapshots.parquet``, a mark after the platform's, a mark that is not a loaded photo, a
pairing after its snapshot, a UniProt release at the ceiling, a missing digest. Then the
descriptors, the content digest and the artifact store's keys.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from protea.core.knowledge_presence.manifest import MANIFEST
from protea.core.marks import MARK_RELEASE, UNIPROT_CEILING
from protea.core.operations import load_knowledge_presence as load
from protea.core.operations.load_knowledge_presence import KnowledgePresenceRefused, verify_store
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
    _refused(rewritten_store(folder, manifest=lambda m: m.update(format=2)), "of format 2")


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


def test_the_descriptors_are_derived_from_the_manifest(built: tuple[Path, dict[str, Any]]) -> None:
    folder, _ = built
    short, long = load.descriptors(verify_store(folder, folder.name, ROOT))
    assert short == f"knowledge-presence-194-4-snapshots-{folder.name[:12]}"
    assert "mark 194 (ADR-D74)" in long and "4 snapshots (2 photo, 2 lattice;" in long
    assert "releases 160 to 194" in long and "by job 7 at revision 000000000000" in long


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
    assert [name for name, _ in planned][-1] == MANIFEST and len(planned) == 6
    uri = load.put_store(store, verified, planned)
    assert uri == store.url(f"knowledge-presence/194/{folder.name}")
    assert load.plan_puts(store, verified) == []
    assert (
        load.local_folder(uri)
        == tmp_path / "artifacts" / "knowledge-presence" / "194" / folder.name
    )
    # A store fetched into its own folder of the artifact store is verified in place.
    in_place = verify_store(load.local_folder(uri), folder.name, ROOT)
    assert load.plan_puts(store, in_place) == []
    store.put(load.store_keys(194, folder.name)["keys.parquet"], b"other bytes")
    with pytest.raises(KnowledgePresenceRefused, match="holds another object at"):
        load.plan_puts(store, verified)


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
