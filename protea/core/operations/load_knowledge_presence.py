"""Load a knowledge presence store the cluster built, as a declared set (ADR-D74).

The cluster stage (``deploy/cluster/knowledge_presence.sh``,
:mod:`protea.core.knowledge_presence.build`) writes a store under
``<out>/<mark>/<manifest sha256>/``. This operation refuses before writing anything unless:

- the folder is the store the payload names: its manifest hashes to the folder's name and
  to ``manifest_sha256``, every content file hashes as the manifest records, and the store
  is ``complete`` (:func:`protea.core.knowledge_presence.store.open_store`);
- the store is of a format this revision reads, and its records agree: every row of
  ``snapshots.parquet`` names the GAF, photo, obo file, UniProt archive and side files the
  manifest's sources name for its release, in ordinal order, with the counts the manifest
  records for it, and every digest a snapshot must carry is there;
- nothing is after the mark: the mark is at or before the platform's
  (:data:`protea.core.marks.MARK_RELEASE`), no snapshot is after the mark, no paired GO or
  UniProt release is after its snapshot, and no UniProt release is at or after the ceiling;
- the store is the deploy's (invariant 28): every builder file the manifest records is in
  the running revision and hashes as recorded
  (:func:`protea.core.knowledge_presence.manifest.builder_files_disagreements`); a store
  built by other code is rebuilt at the deploy revision, never loaded;
- the mark is a snapshot of kind ``photo``, and every snapshot of kind ``photo`` is the
  loaded photo of its release: the same photo manifest sha256 (ADR-D59);
- the artifact store holds nothing else at the store's keys.

Then it puts the manifest and the content files in the artifact store under
``knowledge-presence/<mark>/<manifest sha256>/`` (a file already there with the same bytes,
as when the store was fetched into the store's own folder, is kept) and writes one
``knowledge_presence_set`` row and one ``knowledge_presence_snapshot`` row per snapshot,
the intermediate snapshots included: they carry no annotation row and no ontology
(decision 8 of the knowledge-state data model). The same manifest again is a no-op.

Registers a knowledge presence store built on the cluster as a declared set, after
verifying its manifest, its files, its snapshots and its builder; label-free. A job on
``protea.jobs``. Events: ``load_knowledge_presence.already_loaded`` and
``load_knowledge_presence.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``store_dir``
     - The store's folder as fetched from the cluster, named by its manifest's sha256.
   * - ``manifest_sha256``
     - The sha256 of its ``manifest.json``.

.. rubric:: Result fields

``set_id``, ``short_name``, ``mark_release``, ``snapshots``, ``presence_keys``,
``member_runs``, ``store_uri``, ``manifest_uri`` and ``same_content_as`` (the short names of
the sets loaded before whose content files are byte-identical to this store's); or, for a
manifest loaded before, ``set_id``, ``short_name`` and ``skipped``.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.code_revision import code_revision
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.contracts.short_name import SHORT_NAME_MAX
from protea.core.knowledge_presence.manifest import (
    CONTENT_FILES,
    MANIFEST,
    StoreUnverified,
    builder_files_disagreements,
)
from protea.core.knowledge_presence.observation import TRUTH_ONLY
from protea.core.knowledge_presence.store import Store, open_store
from protea.core.marks import MARK_RELEASE
from protea.core.method_write import artifact_store
from protea.core.row_alignment import lookup_by
from protea.core.source_guards import (
    SourceGuardError,
    refuse_a_uniprot_release_at_or_after_the_ceiling,
)
from protea.core.utils import contract_payload, job_id_from_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.knowledge_presence import (
    MEMBER_KINDS,
    SNAPSHOT_KINDS,
    KnowledgePresenceSet,
    KnowledgePresenceSnapshot,
)
from protea.infrastructure.storage import ArtifactStore

#: Where a store lives in the artifact store: ``<PREFIX>/<mark>/<manifest sha256>/``.
PREFIX = "knowledge-presence"
#: The store formats this revision reads, each with the presence key it holds.
KEY_RULE_OF_FORMAT: dict[int, str] = {
    1: "accession_term_code_negation_assigner_electronic_kind",
}
#: The revision this loader runs: the folder whose builder files a store must match.
DEPLOYED_ROOT = Path(__file__).resolve().parents[3]
#: The digests every snapshot carries; the side files' are empty when not written.
REQUIRED_DIGESTS: tuple[str, ...] = (
    "gaf_sha256",
    "photo_manifest_sha256",
    "obo_sha256",
    "uniprot_archive_sha256",
)
#: The fields of a snapshot row that its source in the manifest names too.
SOURCE_FIELDS: tuple[str, ...] = (
    "gaf_url",
    *REQUIRED_DIGESTS,
    "uniprot_release",
    "secondaries_sha256",
    "protein_existence_sha256",
)
#: How many disagreeing builder files a refusal names.
NAMED_DISAGREEMENTS = 5


class KnowledgePresenceRefused(SourceGuardError):
    """A knowledge presence store the loader will not write, with the reason."""


class LoadKnowledgePresencePayload(ProteaPayload, frozen=True):
    """Where the store's folder is and what its manifest hashes to; the rest is read there."""

    store_dir: str
    manifest_sha256: str

    @field_validator("manifest_sha256", mode="before")
    @classmethod
    def digest_must_be_hex64(cls, v: Any) -> str:
        text = str(v).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("manifest_sha256 must be 64 hexadecimal characters")
        return text


def record_sha256(record: Any) -> str:
    """The sha256 of a record in canonical form: sorted keys, two-space indent, a newline."""
    blob = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def store_content_sha256(files: Mapping[str, str]) -> str:
    """The store's content digest: the sha256 of its content files' record.

    Two builds of the same inputs write byte-identical content files under manifests that
    differ by their job, so they share this digest and not their manifest's.
    """
    return record_sha256({str(name): str(sha) for name, sha in sorted(files.items())})


def _is_digest(value: Any) -> bool:
    text = str(value or "")
    return len(text) == 64 and all(c in "0123456789abcdef" for c in text)


@dataclass(frozen=True)
class VerifiedStore:
    """A store folder whose files, records, snapshots and builder were checked."""

    folder: Path
    manifest_sha256: str
    manifest: dict[str, Any]
    key_rule: str
    snapshots: tuple[dict[str, Any], ...]
    presence_keys: int
    member_runs: int

    @property
    def mark(self) -> int:
        return int(self.manifest["mark"])


def _opened(folder: Path, manifest_sha256: str) -> Store:
    try:
        return open_store(folder, manifest_sha256)
    except (StoreUnverified, OSError) as error:
        raise KnowledgePresenceRefused(str(error)) from error


def refuse_another_format(manifest: Mapping[str, Any]) -> str:
    """The key rule of the store's format; a store of another kind or format is refused."""
    if manifest.get("store") != PREFIX:
        raise KnowledgePresenceRefused(f"the manifest is of {manifest.get('store')!r}, not a store")
    form = manifest.get("format")
    rule = KEY_RULE_OF_FORMAT.get(form) if isinstance(form, int) else None
    if rule is None:
        raise KnowledgePresenceRefused(
            f"the store is of format {manifest.get('format')!r}; this revision reads "
            f"{sorted(KEY_RULE_OF_FORMAT)}"
        )
    return rule


def refuse_another_builder(manifest: Mapping[str, Any], deployed_root: Path) -> None:
    """Invariant 28: every recorded builder file is the running revision's, byte for byte."""
    disagreements = builder_files_disagreements(manifest, deployed_root)
    if disagreements:
        named = "; ".join(disagreements[:NAMED_DISAGREEMENTS])
        raise KnowledgePresenceRefused(
            f"the store was built by other code than this revision's (invariant 28): "
            f"{len(disagreements)} builder files disagree ({named}). Rebuild it at this "
            "revision."
        )


def _snapshot_rows(folder: Path, manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    """``snapshots.parquet`` with each snapshot's counts from the manifest, checked against it."""
    rows: list[dict[str, Any]] = pq.read_table(folder / "snapshots.parquet").to_pylist()
    releases = [int(row["release"]) for row in rows]
    if [int(row["ordinal"]) for row in rows] != list(range(len(rows))) or not rows:
        raise KnowledgePresenceRefused(
            "snapshots.parquet does not hold ordinals 0, 1, ... in order"
        )
    records = list(manifest.get("snapshots") or [])
    sources = list(manifest.get("sources") or [])
    for what, listed in (("snapshot records", records), ("sources", sources)):
        if [int(item["release"]) for item in listed] != releases:
            raise KnowledgePresenceRefused(
                f"the manifest's {what} do not name the releases of snapshots.parquet in order"
            )
    record_of = lookup_by(records, lambda item: int(item["release"]), context="snapshot records")
    source_of = lookup_by(sources, lambda item: int(item["release"]), context="sources")
    for row in rows:
        source = source_of[int(row["release"])]
        differing = [f for f in SOURCE_FIELDS if str(row[f] or "") != str(source.get(f) or "")]
        if str(row["go_release"]) != str(source.get("go_release")):
            differing.append("go_release")
        if differing:
            raise KnowledgePresenceRefused(
                f"snapshot {row['release']}: snapshots.parquet and the manifest's sources "
                f"disagree on {differing}"
            )
        record = record_of[int(row["release"])]
        row["photo_rows"], row["presence_keys"] = int(record["rows"]), int(record["keys"])
    return rows


def refuse_a_later_snapshot(rows: Sequence[Mapping[str, Any]], mark: int) -> None:
    """Nothing after the mark, nothing after the snapshot, every digest a snapshot needs."""
    if mark > MARK_RELEASE:
        raise KnowledgePresenceRefused(f"mark {mark} is after the platform's mark {MARK_RELEASE}")
    for row in rows:
        release = int(row["release"])
        if release > mark:
            raise KnowledgePresenceRefused(f"snapshot {release} is after the store's mark {mark}")
        if int(row["uniprot_gap_days"]) < 0 or int(row["go_gap_days"]) < 0:
            raise KnowledgePresenceRefused(
                f"snapshot {release} is paired with a GO or UniProt release after its GOA date"
            )
        try:
            refuse_a_uniprot_release_at_or_after_the_ceiling(str(row["uniprot_release"]))
        except SourceGuardError as error:
            raise KnowledgePresenceRefused(f"snapshot {release}: {error}") from error
        if row["kind"] not in SNAPSHOT_KINDS or row["member_kind"] not in MEMBER_KINDS:
            raise KnowledgePresenceRefused(
                f"snapshot {release} is a {row['kind']!r} of a {row['member_kind']!r} photo"
            )
        missing = [f for f in REQUIRED_DIGESTS if not _is_digest(row[f])]
        if missing or not row["gaf_url"]:
            raise KnowledgePresenceRefused(
                f"snapshot {release} carries no {missing or ['gaf_url']}: its sources are "
                "not verifiable"
            )
    if not any(int(r["release"]) == mark and r["kind"] == "photo" for r in rows):
        raise KnowledgePresenceRefused(
            f"the mark {mark} is not a snapshot of kind photo: a store's mark is the "
            "instance's cut, one of the loaded photos"
        )


def verify_store(
    folder: Path, manifest_sha256: str, deployed_root: Path | None = None
) -> VerifiedStore:
    """The store in ``folder``, refused unless every check of the module docstring holds.

    Reads no database: what it checks is the folder, its records and the running code,
    whose files are those under ``deployed_root`` (by default :data:`DEPLOYED_ROOT`).
    """
    store = _opened(Path(folder), manifest_sha256)
    manifest = store.manifest
    key_rule = refuse_another_format(manifest)
    rows = _snapshot_rows(store.folder, manifest)
    refuse_a_later_snapshot(rows, store.mark)
    refuse_another_builder(manifest, deployed_root or DEPLOYED_ROOT)
    return VerifiedStore(
        folder=store.folder,
        manifest_sha256=manifest_sha256,
        manifest=manifest,
        key_rule=key_rule,
        snapshots=tuple(rows),
        presence_keys=pq.ParquetFile(store.folder / "keys.parquet").metadata.num_rows,
        member_runs=pq.ParquetFile(store.folder / "members.parquet").metadata.num_rows,
    )


def loaded_photos(session: Session, verified: VerifiedStore) -> dict[int, CutPhoto]:
    """The loaded photo of every snapshot of kind ``photo``, refused unless it is that photo."""
    found: dict[int, CutPhoto] = {}
    for row in verified.snapshots:
        if row["kind"] != "photo":
            continue
        release = int(row["release"])
        photo = session.execute(
            select(CutPhoto).where(CutPhoto.cut_release == release)
        ).scalar_one_or_none()
        if photo is None:
            raise KnowledgePresenceRefused(
                f"snapshot {release} is a loaded photo in the store, and no photo of cut "
                f"{release} is loaded"
            )
        if photo.manifest_sha256 != row["photo_manifest_sha256"]:
            raise KnowledgePresenceRefused(
                f"the store's photo of cut {release} has the manifest "
                f"{row['photo_manifest_sha256']}; the loaded photo of cut {release} has "
                f"{photo.manifest_sha256}"
            )
        found[release] = photo
    return found


def store_keys(mark: int, manifest_sha256: str) -> dict[str, str]:
    """Each file of a store, the manifest last, with its key in the artifact store."""
    prefix = f"{PREFIX}/{int(mark)}/{manifest_sha256}"
    return {name: f"{prefix}/{name}" for name in (*CONTENT_FILES, MANIFEST)}


def _object_sha256(store: ArtifactStore, key: str) -> str:
    digest = hashlib.sha256()
    for chunk in store.iter_chunks(key):
        digest.update(chunk)
    return digest.hexdigest()


def plan_puts(store: ArtifactStore, verified: VerifiedStore) -> list[tuple[str, str]]:
    """The files still to put, as (name, key); refused when a key holds other bytes."""
    recorded = {**verified.manifest["files"], MANIFEST: verified.manifest_sha256}
    planned = []
    for name, key in store_keys(verified.mark, verified.manifest_sha256).items():
        if not store.exists(key):
            planned.append((name, key))
        elif _object_sha256(store, key) != recorded[name]:
            raise KnowledgePresenceRefused(
                f"the artifact store holds another object at {key}: a store's keys hold its "
                "own bytes only"
            )
    return planned


def put_store(
    store: ArtifactStore, verified: VerifiedStore, planned: Sequence[tuple[str, str]]
) -> str:
    """Put the planned files in the artifact store; return the folder's URI."""
    for name, key in planned:
        store.put(key, verified.folder / name)
    return str(store.url(f"{PREFIX}/{verified.mark}/{verified.manifest_sha256}"))


def _kinds(verified: VerifiedStore) -> str:
    counts = {kind: sum(r["kind"] == kind for r in verified.snapshots) for kind in SNAPSHOT_KINDS}
    return ", ".join(f"{n} {kind}" for kind, n in counts.items() if n)


def descriptors(verified: VerifiedStore) -> tuple[str, str]:
    """ADR-D58's short and long descriptors, derived from the manifest, never typed."""
    n, mark = len(verified.snapshots), verified.mark
    short = f"knowledge-presence-{mark}-{n}-snapshots-{verified.manifest_sha256[:12]}"
    releases = [int(r["release"]) for r in verified.snapshots]
    job_id = verified.manifest.get("job_id")
    job = f"job {job_id}" if job_id else "a local build"
    return short[:SHORT_NAME_MAX], (
        f"The knowledge presence store of mark {mark} (ADR-D74): {verified.presence_keys:,} "
        f"presence keys over {n} snapshots ({_kinds(verified)}; releases {releases[0]} to "
        f"{releases[-1]}) and {verified.member_runs:,} member runs, built on the cluster by "
        f"{job} at revision {str(verified.manifest['revision'])[:12]}. History and "
        "transitions read the truth-only member rule; the intermediate snapshots are rows "
        "only, with no annotation row and no ontology loaded."
    )


def new_set(
    verified: VerifiedStore, mark_photo: CutPhoto, uris: tuple[str, str]
) -> KnowledgePresenceSet:
    """The set row a verified store declares; ``uris`` are its folder's and its manifest's."""
    manifest = verified.manifest
    short_name, description = descriptors(verified)
    return KnowledgePresenceSet(
        id=uuid.uuid4(),
        mark_release=verified.mark,
        mark_cut_photo_id=mark_photo.id,
        store_uri=uris[0],
        store_sha256=store_content_sha256(manifest["files"]),
        manifest=manifest,
        manifest_uri=uris[1],
        manifest_sha256=verified.manifest_sha256,
        build_id=str(manifest["build_id"]),
        key_rule=verified.key_rule,
        alias_sha256=record_sha256(manifest.get("aliases") or []),
        member_rule=TRUTH_ONLY,
        snapshots=len(verified.snapshots),
        presence_keys=verified.presence_keys,
        member_runs=verified.member_runs,
        short_name=short_name,
        description=description,
        code_revision=code_revision(),
        builder_revision=str(manifest["revision"]),
        builder_files_sha256=dict(manifest["builder_files"]),
        builder_job_id=str(manifest.get("job_id") or "") or None,
    )


def _date(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def new_snapshots(
    set_id: uuid.UUID, verified: VerifiedStore, photos: Mapping[int, CutPhoto]
) -> list[KnowledgePresenceSnapshot]:
    """One row per snapshot; a loaded photo names its cut photo, no other snapshot does."""
    out = []
    for row in verified.snapshots:
        photo = photos.get(int(row["release"])) if row["kind"] == "photo" else None
        out.append(
            KnowledgePresenceSnapshot(
                set_id=set_id,
                ordinal=int(row["ordinal"]),
                release=int(row["release"]),
                goa_date=_date(row["goa_date"]),
                kind=str(row["kind"]),
                member_kind=str(row["member_kind"]),
                gaf_url=str(row["gaf_url"]),
                gaf_sha256=str(row["gaf_sha256"]),
                photo_manifest_sha256=str(row["photo_manifest_sha256"]),
                go_release=_date(row["go_release"]),
                obo_sha256=str(row["obo_sha256"]),
                uniprot_release=str(row["uniprot_release"]),
                uniprot_published=_date(row["uniprot_published"]),
                uniprot_archive_sha256=str(row["uniprot_archive_sha256"]),
                uniprot_gap_days=int(row["uniprot_gap_days"]),
                go_gap_days=int(row["go_gap_days"]),
                secondaries_sha256=row["secondaries_sha256"] or None,
                protein_existence_sha256=row["protein_existence_sha256"] or None,
                photo_rows=int(row["photo_rows"]),
                presence_keys=int(row["presence_keys"]),
                cut_photo_id=photo.id if photo is not None else None,
            )
        )
    return out


class LoadKnowledgePresenceOperation:
    """Register a knowledge presence store built on the cluster as a declared set."""

    name = "load_knowledge_presence"
    description = (
        "Verify a knowledge presence store built on the cluster (its manifest and files, its "
        "snapshots against the loaded photos, its builder against this revision's) and declare "
        "it as a set, one row per store and one per snapshot; it reads no label."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"knowledge presence {digest} <- {payload.get('store_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = LoadKnowledgePresencePayload.model_validate(contract_payload(payload))
        existing = session.execute(
            select(KnowledgePresenceSet).where(
                KnowledgePresenceSet.manifest_sha256 == p.manifest_sha256
            )
        ).scalar_one_or_none()
        if existing is not None:
            emit(
                "load_knowledge_presence.already_loaded",
                None,
                {"short_name": existing.short_name},
                "info",
            )
            return OperationResult(
                result={
                    "set_id": str(existing.id),
                    "short_name": existing.short_name,
                    "skipped": True,
                }
            )
        # Every refusal comes before the first write: the folder, the photos, the store's keys.
        verified = verify_store(Path(p.store_dir), p.manifest_sha256)
        photos = loaded_photos(session, verified)
        store = artifact_store()
        planned = plan_puts(store, verified)
        store_uri = put_store(store, verified, planned)
        manifest_uri = str(store.url(store_keys(verified.mark, p.manifest_sha256)[MANIFEST]))
        row = new_set(verified, photos[verified.mark], (store_uri, manifest_uri))
        row.job_id = job_id_from_payload(payload)
        same_content = list(
            session.execute(
                select(KnowledgePresenceSet.short_name)
                .where(KnowledgePresenceSet.store_sha256 == row.store_sha256)
                .order_by(KnowledgePresenceSet.short_name)
            ).scalars()
        )
        session.add(row)
        session.flush()
        session.add_all(new_snapshots(row.id, verified, photos))
        session.flush()
        result = {
            "set_id": str(row.id),
            "short_name": row.short_name,
            "mark_release": row.mark_release,
            "snapshots": row.snapshots,
            "presence_keys": row.presence_keys,
            "member_runs": row.member_runs,
            "store_uri": store_uri,
            "manifest_uri": manifest_uri,
            "same_content_as": same_content,
        }
        emit("load_knowledge_presence.done", None, result, "info")
        return OperationResult(result=result)


# The readers -------------------------------------------------------------------------------


def knowledge_presence_set(session: Session, set_id: uuid.UUID | str) -> KnowledgePresenceSet:
    """A declared store's row; refused when none has that id."""
    row = session.get(KnowledgePresenceSet, uuid.UUID(str(set_id)))
    if row is None:
        raise KnowledgePresenceRefused(f"no knowledge presence set has the id {set_id}")
    return row


def local_folder(store_uri: str) -> Path:
    """The local folder of a ``file://`` store URI; another scheme is refused."""
    parsed = urlparse(store_uri)
    if parsed.scheme != "file":
        raise KnowledgePresenceRefused(
            f"the store's folder is at {store_uri}; the reader opens a local folder (file://)"
        )
    return Path(unquote(parsed.path))


def opened_store(session: Session, set_id: uuid.UUID | str) -> tuple[KnowledgePresenceSet, Store]:
    """A declared store, opened from its folder and verified against its row.

    The folder must hash as its manifest records (:func:`open_store`), under the manifest
    the row names, and its content files must make the row's content digest.
    """
    row = knowledge_presence_set(session, set_id)
    store = _opened(local_folder(row.store_uri), row.manifest_sha256)
    if store_content_sha256(store.manifest["files"]) != row.store_sha256:
        raise KnowledgePresenceRefused(
            f"the content files of {row.short_name} do not make the digest its row records"
        )
    return row, store


__all__ = [
    "DEPLOYED_ROOT",
    "KEY_RULE_OF_FORMAT",
    "PREFIX",
    "KnowledgePresenceRefused",
    "LoadKnowledgePresenceOperation",
    "LoadKnowledgePresencePayload",
    "VerifiedStore",
    "descriptors",
    "knowledge_presence_set",
    "loaded_photos",
    "local_folder",
    "new_set",
    "new_snapshots",
    "opened_store",
    "plan_puts",
    "put_store",
    "record_sha256",
    "refuse_a_later_snapshot",
    "refuse_another_builder",
    "refuse_another_format",
    "store_content_sha256",
    "store_keys",
    "verify_store",
]
