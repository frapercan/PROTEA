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
  records for it, and every digest a snapshot must carry is there; the releases and the GOA
  dates increase with the ordinal and the mark is the last snapshot; the build id is the one
  the manifest's sources, its mark, its format and its revision make (invariant 4); the
  store's code, electronic-kind and channel lists are the running revision's;
- nothing is after the mark: the mark is at or before the platform's
  (:data:`protea.core.marks.MARK_RELEASE`), no snapshot is after the mark, no paired GO or
  UniProt release is after its snapshot (by its dates, and the gap columns are the days
  between them), and no UniProt release is at or after the ceiling;
- the store is the deploy's (invariant 28): the builder files the manifest records are
  exactly the running revision's builder closure
  (:func:`protea.core.knowledge_presence.manifest.builder_files`), file for file and byte
  for byte; a store built by other code is rebuilt at the deploy revision, never loaded;
- the mark is a snapshot of kind ``photo``, every snapshot of kind ``photo`` is the loaded
  photo of its release (the same photo manifest sha256, ADR-D59) paired with the GO
  release of that photo's ontology (and the same obo bytes when the ontology records
  their sha256), and no snapshot of another kind is the cut of a loaded photo.

Then it puts the manifest and the content files in the artifact store under
``knowledge-presence/<mark>/<manifest sha256>/``. A file already there with the same bytes,
as when the store was fetched into the store's own folder, is kept. A key that holds other
bytes can only be left by an earlier put that did not finish, since the keys are named by
the manifest's sha256 and no row declares that manifest yet: it is put again and reported
as ``replaced``. Then it writes one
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
``member_runs``, ``store_uri``, ``manifest_uri``, ``replaced`` (the artifact-store keys an
unfinished earlier put had left with other bytes, put again) and ``same_content_as`` (the
short names of the sets loaded before whose content files are byte-identical to this
store's); or, for a
manifest loaded before, ``set_id``, ``short_name`` and ``skipped``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import pairwise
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
from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence.keys import CODES, ELECTRONIC_KINDS
from protea.core.knowledge_presence.manifest import (
    CONTENT_FILES,
    MANIFEST,
    StoreUnverified,
    build_id,
    builder_files,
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
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.storage import ArtifactStore, stored_sha256

#: Where a store lives in the artifact store: ``<PREFIX>/<mark>/<manifest sha256>/``.
PREFIX = "knowledge-presence"
#: The store formats this revision reads, each with the presence key it holds.
KEY_RULE_OF_FORMAT: dict[int, str] = {
    1: "accession_term_code_negation_assigner_electronic_kind",
}
#: The revision this loader runs: the folder whose builder files a store must match.
DEPLOYED_ROOT = Path(__file__).resolve().parents[3]
#: Where a reader keeps the local copy of a store the artifact store holds remotely (MinIO):
#: one folder per store, ``<root>/<mark>/<manifest sha256>``, verified each time it is opened.
STORE_CACHE_ENV = "PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR"
STORE_CACHE_DEFAULT = DEPLOYED_ROOT / "data" / "knowledge_presence_cache"
#: A fetch's staging folder (``.fetching-*``) left by a process killed before its cleanup is
#: removed by the next fetch into the same mark once it is this old.
STALE_FETCH_SECONDS = 24 * 3600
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
#: The dictionaries a store's integer columns are decoded with, as the running code holds them.
DICTIONARIES: dict[str, tuple[str, ...]] = {
    "codes": tuple(CODES),
    "electronic_kinds": tuple(ELECTRONIC_KINDS),
    "channels": tuple(CHANNELS),
}
#: The date a loaded ontology's ``obo_version`` names (``releases/2024-01-17``).
OBO_VERSION_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})")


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
    """Invariant 28: the recorded builder files are the running revision's, both ways.

    Every recorded file is in the running revision with the same bytes, and every file of
    the running revision's builder closure is recorded: a build whose code folder lacked a
    module (imported from another ``protea`` on the cluster's path) recorded nothing for it.
    """
    disagreements = builder_files_disagreements(manifest, deployed_root)
    recorded = manifest.get("builder_files") or {}
    disagreements += [
        f"{name}: in the deployed builder, not recorded by the store"
        for name in sorted(set(builder_files(deployed_root)) - set(recorded))
    ]
    if disagreements:
        named = "; ".join(disagreements[:NAMED_DISAGREEMENTS])
        raise KnowledgePresenceRefused(
            f"the store was built by other code than this revision's (invariant 28): "
            f"{len(disagreements)} builder files disagree ({named}). Rebuild it at this "
            "revision."
        )


def refuse_other_dictionaries(manifest: Mapping[str, Any]) -> None:
    """The store's code, electronic-kind and channel lists are the ones the readers decode with."""
    differing = [
        name for name, running in DICTIONARIES.items() if tuple(manifest.get(name) or ()) != running
    ]
    if differing:
        raise KnowledgePresenceRefused(
            f"the store's {differing} are not this revision's: its integer columns would be "
            "decoded with other lists. Rebuild it at this revision."
        )


def refuse_another_build_id(manifest: Mapping[str, Any]) -> None:
    """Invariant 4: the build id is the sha256 of the sources, the parameters and the revision."""
    parameters = {"mark": manifest["mark"], "format": manifest["format"]}
    expected = build_id(list(manifest.get("sources") or []), parameters, str(manifest["revision"]))
    if str(manifest.get("build_id")) != expected:
        raise KnowledgePresenceRefused(
            f"the manifest's build id {manifest.get('build_id')} is not the one its sources, "
            f"mark, format and revision make ({expected})"
        )


def _date(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def refuse_out_of_order(rows: Sequence[Mapping[str, Any]], mark: int) -> None:
    """A higher ordinal is a later snapshot: releases and GOA dates increase, the mark last."""
    for before, after in pairwise(rows):
        if int(after["release"]) <= int(before["release"]) or _date(after["goa_date"]) <= _date(
            before["goa_date"]
        ):
            raise KnowledgePresenceRefused(
                f"snapshot {after['release']} (ordinal {after['ordinal']}) does not come after "
                f"snapshot {before['release']}: releases and GOA dates must increase with the "
                "ordinal"
            )
    if int(rows[-1]["release"]) != mark:
        raise KnowledgePresenceRefused(
            f"the last snapshot is {rows[-1]['release']}, not the store's mark {mark}"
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
        goa_date = _date(row["goa_date"])
        go_release, published = _date(row["go_release"]), _date(row["uniprot_published"])
        go_gap, uniprot_gap = int(row["go_gap_days"]), int(row["uniprot_gap_days"])
        if go_release > goa_date or published > goa_date or min(go_gap, uniprot_gap) < 0:
            raise KnowledgePresenceRefused(
                f"snapshot {release} is paired with a GO or UniProt release after its GOA date"
            )
        if (go_gap, uniprot_gap) != ((goa_date - go_release).days, (goa_date - published).days):
            raise KnowledgePresenceRefused(
                f"snapshot {release}: its gap columns ({go_gap}, {uniprot_gap} days) are not the "
                "days from its GO release and its UniProt publication to its GOA date"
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
    refuse_out_of_order(rows, mark)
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
    refuse_another_build_id(manifest)
    refuse_other_dictionaries(manifest)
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


def refuse_another_ontology(row: Mapping[str, Any], ontology: OntologySnapshot) -> None:
    """A photo snapshot is paired with its loaded photo's GO release, and its obo bytes.

    The own-ontology axis reads a photo's ontology from the database on the platform and
    from the manifest's obo file on the cluster: both must be the same release. Both
    digests are of the uncompressed obo bytes, so they are compared when the loaded
    ontology records one.
    """
    release = int(row["release"])
    named = OBO_VERSION_DATE.search(ontology.obo_version or "")
    if named is None or named.group(1) != _date(row["go_release"]).isoformat():
        raise KnowledgePresenceRefused(
            f"snapshot {release} is paired with GO {_date(row['go_release']).isoformat()}; the "
            f"loaded photo of cut {release} has the ontology {ontology.obo_version!r}"
        )
    if ontology.obo_sha256 and ontology.obo_sha256 != row["obo_sha256"]:
        raise KnowledgePresenceRefused(
            f"snapshot {release}: the store's obo file hashes to {row['obo_sha256']}; the "
            f"loaded photo's ontology {ontology.obo_version} to {ontology.obo_sha256}"
        )


def loaded_photos(session: Session, verified: VerifiedStore) -> dict[int, CutPhoto]:
    """The loaded photo of every snapshot of kind ``photo``, refused unless it is that photo.

    A snapshot of another kind whose release is the cut of a loaded photo is refused too:
    its row would name no cut photo and its photo would go unchecked.
    """
    found: dict[int, CutPhoto] = {}
    for row in verified.snapshots:
        release = int(row["release"])
        photo = session.execute(
            select(CutPhoto).where(CutPhoto.cut_release == release)
        ).scalar_one_or_none()
        if row["kind"] != "photo":
            if photo is not None:
                raise KnowledgePresenceRefused(
                    f"snapshot {release} is a {row['kind']!r} snapshot, and a photo of cut "
                    f"{release} is loaded: it is a snapshot of kind photo"
                )
            continue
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
        ontology = session.get(OntologySnapshot, photo.ontology_snapshot_id)
        if ontology is None:
            raise KnowledgePresenceRefused(f"the loaded photo of cut {release} has no ontology")
        refuse_another_ontology(row, ontology)
        found[release] = photo
    return found


def store_keys(mark: int, manifest_sha256: str) -> dict[str, str]:
    """Each file of a store, the manifest last, with its key in the artifact store."""
    prefix = f"{PREFIX}/{int(mark)}/{manifest_sha256}"
    return {name: f"{prefix}/{name}" for name in (*CONTENT_FILES, MANIFEST)}


@dataclass(frozen=True)
class PutPlan:
    """The files still to put, as (name, key), and the keys among them that held other bytes."""

    puts: tuple[tuple[str, str], ...]
    replaced: tuple[str, ...]


def plan_puts(store: ArtifactStore, verified: VerifiedStore) -> PutPlan:
    """The files still to put: those missing and those whose key holds other bytes.

    Called once no row declares the manifest: its keys are named by the manifest's sha256,
    which records every file's sha256, so other bytes there were left by an earlier put that
    did not finish (a truncated copy), never by another store. They are put again.
    """
    recorded = {**verified.manifest["files"], MANIFEST: verified.manifest_sha256}
    puts, replaced = [], []
    for name, key in store_keys(verified.mark, verified.manifest_sha256).items():
        held = stored_sha256(store, key)
        if held == recorded[name]:
            continue
        puts.append((name, key))
        if held is not None:
            replaced.append(key)
    return PutPlan(puts=tuple(puts), replaced=tuple(replaced))


def put_store(store: ArtifactStore, verified: VerifiedStore, planned: PutPlan) -> str:
    """Put the planned files in the artifact store; return the folder's URI."""
    for name, key in planned.puts:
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
        # Every refusal comes before the first write: the folder and the photos.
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
            "replaced": list(planned.replaced),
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


def store_cache_root() -> Path:
    """The folder that keeps local copies of remote stores.

    Read from ``PROTEA_KNOWLEDGE_PRESENCE_CACHE_DIR``.
    """
    return Path(os.environ.get(STORE_CACHE_ENV) or STORE_CACHE_DEFAULT)


def remove_stale_fetches(parent: Path, now: float | None = None) -> list[Path]:
    """Remove the staging folders of fetches killed before their cleanup; return them.

    Only ``.fetching-*`` folders older than :data:`STALE_FETCH_SECONDS` are removed: a live
    fetch of a store takes seconds, so a younger one may still be writing.
    """
    cutoff = (time.time() if now is None else now) - STALE_FETCH_SECONDS
    removed = []
    for path in sorted(parent.glob(".fetching-*")):
        try:
            stale = path.stat().st_mtime < cutoff
        except OSError:
            continue
        if stale:
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path)
    return removed


def store_folder(
    row: KnowledgePresenceSet, store: ArtifactStore | None = None, cache_root: Path | None = None
) -> Path:
    """The local folder a declared store is opened from.

    A ``file://`` store is opened where it is. A store held on a remote artifact store
    (``s3://`` on MinIO) is fetched once into ``<cache root>/<mark>/<manifest sha256>``. Each
    file is read by the row's own URI, so a store of this node that does not hold that bucket
    refuses it by name, and is written to disk and synced. The fetched folder is verified
    against its manifest (:func:`open_store`) before it is renamed into place, so only a
    verified copy ever takes that name, and a fetch cut short or refused leaves nothing there.
    Any other scheme, a manifest digest that is not a sha256, or a URI that is not the
    store's folder by mark and digest is refused before anything is fetched.

    The copy is still verified on every open (:func:`opened_store`). A copy damaged after it
    landed is refused, never fetched over: delete the folder to fetch it again.
    """
    scheme = urlparse(row.store_uri).scheme
    if scheme == "file":
        return local_folder(row.store_uri)
    if scheme != "s3":
        raise KnowledgePresenceRefused(
            f"the store's folder is at {row.store_uri!r}; a reader opens a file:// folder or "
            "fetches an s3:// one"
        )
    mark, sha256 = int(row.mark_release), str(row.manifest_sha256)
    if not _is_digest(sha256):
        raise KnowledgePresenceRefused(f"the row names the manifest {sha256!r}, not a sha256")
    base = row.store_uri.rstrip("/")
    if not base.endswith(f"/{PREFIX}/{mark}/{sha256}"):
        raise KnowledgePresenceRefused(
            f"the store's folder is at {row.store_uri}, not at {PREFIX}/{mark}/{sha256}"
        )
    parent = (cache_root or store_cache_root()) / str(mark)
    folder = parent / sha256
    if folder.is_dir():
        return folder
    parent.mkdir(parents=True, exist_ok=True)
    remove_stale_fetches(parent)
    source = store or artifact_store()
    staging = parent / f".fetching-{sha256}-{uuid.uuid4().hex[:12]}"
    staged = staging / sha256
    staged.mkdir(parents=True)
    try:
        for name in store_keys(mark, sha256):
            with (staged / name).open("wb") as out:
                for chunk in source.iter_chunks(f"{base}/{name}"):
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
        _opened(staged, sha256)
        try:
            staged.rename(folder)
        except OSError:
            if not folder.is_dir():  # another reader's fetch did not land it either
                raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return folder


def opened_store(
    session: Session, set_id: uuid.UUID | str, deployed_root: Path | None = None
) -> tuple[KnowledgePresenceSet, Store]:
    """A declared store, opened from its folder and verified against its row and the code.

    The folder is the store's own for a ``file://`` URI, or its local copy for a store held in
    a remote artifact store (:func:`store_folder`).

    The folder must hash as its manifest records (:func:`open_store`), under the manifest
    the row names, and its content files must make the row's content digest. The store
    must also be the running revision's (invariant 28, :func:`refuse_another_builder`), with
    the dictionaries the readers decode its integer columns with: a store loaded under an
    earlier deploy that changed the builder is refused, never decoded with other lists.
    """
    row = knowledge_presence_set(session, set_id)
    store = _opened(store_folder(row), row.manifest_sha256)
    if store_content_sha256(store.manifest["files"]) != row.store_sha256:
        raise KnowledgePresenceRefused(
            f"the content files of {row.short_name} do not make the digest its row records"
        )
    refuse_other_dictionaries(store.manifest)
    refuse_another_builder(store.manifest, deployed_root or DEPLOYED_ROOT)
    return row, store


__all__ = [
    "DEPLOYED_ROOT",
    "KEY_RULE_OF_FORMAT",
    "PREFIX",
    "STALE_FETCH_SECONDS",
    "STORE_CACHE_DEFAULT",
    "STORE_CACHE_ENV",
    "KnowledgePresenceRefused",
    "PutPlan",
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
    "refuse_another_build_id",
    "refuse_another_builder",
    "refuse_another_format",
    "refuse_another_ontology",
    "refuse_other_dictionaries",
    "refuse_out_of_order",
    "remove_stale_fetches",
    "store_cache_root",
    "store_content_sha256",
    "store_folder",
    "store_keys",
    "verify_store",
]
