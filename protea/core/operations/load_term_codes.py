"""Register the GO term codes a cluster built, one weights row per opening cut and source.

The cluster stage (``deploy/cluster/term_codes.sh``, :mod:`protea.core.term_codes.build`)
writes one file per opening cut's ontology snapshot and ``term_code_source`` and the
manifest that lists them, ``term-codes.json``. This operation refuses before writing
anything unless:

- the manifest hashes to the sha256 the payload names, its status is ``complete``, and
  every file it lists hashes and weighs as listed and states what the manifest says
  (:func:`protea.core.term_codes.manifest.verified_files`), was built at the revision the
  manifest names, and is reduced by the signal-subspace rule (never the parity whitener);
- each file's cut has a loaded photo, at or before the mark, whose ontology snapshot is the
  file's: the same ``data-version``, an archived OBO hashing to the sha256 the file records,
  and the same live GO terms, the file's axis;
- no GO release is dated after the cut it serves, and the text encoder a ``text`` file
  names is the pinned one, released before the date of the latest cut the manifest lists
  (the instance's cut);
- no other build's codes of the same cut and source are registered: one row per cut and
  source, so a reader finds exactly one (:func:`term_codes_weights_of_cut`).

Then it puts the manifest in the store under ``term-codes/<sha256>/term-codes.json`` and
each file as ``model_weights``, its key content-addressed and named
``term-codes-<source>-<cut>``: kind ``term_ontology_vectors`` for ``ontology`` and
``typed_relation_profile``, ``term_text_vectors`` for ``text``. They read no label, so no
annotation set is named. The same manifest again is a no-op.

Registers the GO term codes built on the cluster, one weights row per opening cut's
snapshot and source, after verifying their manifest, their files and their snapshots;
label-free. A job on ``protea.jobs``. Events: ``load_term_codes.registered``,
``load_term_codes.already_loaded`` and ``load_term_codes.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``term_codes_dir``
     - The stage's output folder, holding ``term-codes.json`` and the files it lists.
   * - ``manifest_sha256``
     - The sha256 of its ``term-codes.json``.

.. rubric:: Result fields

``manifest_sha256``, ``registered`` (per file: ``model_weights_id``, ``name``, ``kind``,
``term_code_source``, ``cut_release``, ``dimension``) and ``already_loaded`` (the names
of the rows this manifest had registered before).
"""

from __future__ import annotations

import hashlib
import uuid
from datetime import date
from pathlib import Path
from typing import Any

from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.method_write import artifact_store
from protea.core.source_guards import SourceGuardError, refuse_a_dated_source
from protea.core.term_codes.codes import (
    TERM_CODE_SOURCES,
    WEIGHTS_KIND_OF_SOURCE,
    TermCodes,
    TermCodesRefused,
    read_term_codes,
)
from protea.core.term_codes.manifest import (
    MANIFEST_FILE,
    VerifiedFile,
    read_manifest,
    verified_files,
)
from protea.core.term_codes.ontology import release_date
from protea.core.term_codes.text import TEXT_ENCODER, TEXT_ENCODER_RELEASED, TEXT_ENCODER_REVISION
from protea.core.term_codes.whitening import SIGNAL_SUBSPACE
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.services import model_weights_service as weights_service

#: Where a manifest lives in the store: its sha256.
PREFIX = "term-codes"


class LoadTermCodesPayload(ProteaPayload, frozen=True):
    """Where the stage's output is and what its manifest hashes to; the rest is read there."""

    term_codes_dir: str
    manifest_sha256: str

    @field_validator("manifest_sha256", mode="before")
    @classmethod
    def digest_must_be_hex64(cls, v: Any) -> str:
        text = str(v).strip().lower()
        if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
            raise ValueError("manifest_sha256 must be 64 hexadecimal characters")
        return text


def weights_name(term_code_source: str, cut_release: int) -> str:
    """``term-codes-<source>-<cut>``, the source's underscores written as hyphens."""
    return f"term-codes-{term_code_source.replace('_', '-')}-{int(cut_release)}"


def _photo_of(session: Session, cut_release: int) -> CutPhoto:
    photo = session.execute(
        select(CutPhoto).where(CutPhoto.cut_release == cut_release)
    ).scalar_one_or_none()
    if photo is None:
        raise TermCodesRefused(f"no photo of cut {cut_release} is loaded")
    return photo


def _live_terms(session: Session, snapshot_id: uuid.UUID) -> set[str]:
    return set(
        session.execute(
            select(GOTerm.go_id).where(
                GOTerm.ontology_snapshot_id == snapshot_id, GOTerm.is_obsolete.is_(False)
            )
        ).scalars()
    )


def refuse_another_snapshot(session: Session, file: VerifiedFile) -> OntologySnapshot:
    """The cut's ontology snapshot, refused unless it is the one the file was built from."""
    codes = file.codes
    photo = _photo_of(session, codes.cut_release)
    snapshot = session.get(OntologySnapshot, photo.ontology_snapshot_id)
    obo_version = codes.document["obo_version"]
    if snapshot is None or snapshot.obo_version != obo_version:
        raise TermCodesRefused(
            f"{file.path.name} is of {obo_version}; cut {codes.cut_release}'s snapshot is "
            f"{getattr(snapshot, 'obo_version', None)}"
        )
    if snapshot.obo_sha256 != codes.document["archived_obo_sha256"]:
        raise TermCodesRefused(
            f"{file.path.name} was built from an OBO hashing to "
            f"{codes.document['archived_obo_sha256']}; the snapshot's archived OBO hashes to "
            f"{snapshot.obo_sha256}"
        )
    try:
        refuse_a_dated_source(
            source=f"the GO release {obo_version}",
            published=release_date(obo_version),
            cut_release=photo.cut_release,
            cut_date=photo.cut_date,
        )
    except SourceGuardError as error:
        raise TermCodesRefused(str(error)) from error
    live, held = _live_terms(session, snapshot.id), set(codes.go_ids)
    if live != held:
        raise TermCodesRefused(
            f"{file.path.name} holds {len(held - live)} GO ids the snapshot does not hold live "
            f"and lacks {len(live - held)} of its live terms"
        )
    return snapshot


def refuse_another_encoder(codes: TermCodes, instance_cut_date: date) -> None:
    """A text file's encoder must be the pinned one, released before the instance's cut."""
    encoder = codes.document["construction"].get("encoder") or {}
    pinned = (TEXT_ENCODER, TEXT_ENCODER_REVISION, TEXT_ENCODER_RELEASED)
    named = (encoder.get("repository"), encoder.get("revision"), encoder.get("released"))
    if named != pinned:
        raise TermCodesRefused(
            f"the text codes of cut {codes.cut_release} name {named}, not {pinned}"
        )
    if date.fromisoformat(TEXT_ENCODER_RELEASED[:10]) > instance_cut_date:
        raise TermCodesRefused(
            f"the text encoder was released on {TEXT_ENCODER_RELEASED}, after the instance's "
            f"cut ({instance_cut_date})"
        )


def refuse_another_revision(file: VerifiedFile, manifest_revision: Any) -> None:
    """A file must be of the revision its manifest names: one build, one code."""
    revision = file.codes.document["code_revision"]
    if not isinstance(manifest_revision, str) or revision != manifest_revision:
        raise TermCodesRefused(
            f"{file.path.name} was built at {revision}; its manifest names the revision "
            f"{manifest_revision}"
        )


def refuse_the_parity_rule(file: VerifiedFile) -> None:
    """Only codes reduced by the signal-subspace rule are registered; the laboratory's
    whitener is for the port check alone."""
    rule = file.codes.whitening.record.get("rule")
    if rule != SIGNAL_SUBSPACE:
        raise TermCodesRefused(
            f"{file.path.name} is whitened by the rule {rule!r}; only {SIGNAL_SUBSPACE!r} codes "
            "are registered"
        )


def verify(
    session: Session, payload: LoadTermCodesPayload
) -> list[tuple[VerifiedFile, OntologySnapshot]]:
    """The manifest's files, each with its cut's snapshot, checked against it."""
    directory = Path(payload.term_codes_dir)
    document = read_manifest(directory, payload.manifest_sha256)
    files = verified_files(directory, document)
    for file in files:
        refuse_another_revision(file, document.get("code_revision"))
        refuse_the_parity_rule(file)
    instance_cut = max(f.codes.cut_release for f in files)
    instance_cut_date = _photo_of(session, instance_cut).cut_date
    checked = []
    for file in files:
        checked.append((file, refuse_another_snapshot(session, file)))
        if file.codes.source == "text":
            refuse_another_encoder(file.codes, instance_cut_date)
    return checked


def weights_meta(
    file: VerifiedFile, snapshot: OntologySnapshot, record: dict[str, str]
) -> dict[str, Any]:
    """What a term-codes row says beside its bytes."""
    codes = file.codes
    return {
        "term_code_source": codes.source,
        "cut_release": codes.cut_release,
        "ontology_snapshot_id": str(snapshot.id),
        "obo_version": codes.document["obo_version"],
        "archived_obo_sha256": codes.document["archived_obo_sha256"],
        "dimension": codes.dimension,
        "input_dimension": codes.whitening.input_dimension,
        "live_terms": codes.document["live_terms"],
        "zero_vector_count": codes.document["zero_vector_count"],
        "whitening": codes.whitening.record,
        "construction": codes.document["construction"],
        "term_codes_record": record,
        "code_revision": codes.document["code_revision"],
    }


def _description(codes: TermCodes) -> str:
    record = codes.whitening.record
    return (
        f"The GO term codes of the source {codes.source} at cut {codes.cut_release} "
        f"({codes.document['obo_version']}): {codes.document['live_terms']:,} live terms, "
        f"{record['input_dimension']} raw values reduced to {record['kept_dimension']} by the "
        "signal-subspace rule; label-free, built on the cluster."
    )


def _registered_from(session: Session, file: VerifiedFile, key: str, manifest: str) -> bool:
    """True when this manifest registered the file before; refused when another build did."""
    codes = file.codes
    kind = WEIGHTS_KIND_OF_SOURCE[codes.source]
    name = weights_name(codes.source, codes.cut_release)
    rows = session.execute(
        select(ModelWeights).where(ModelWeights.kind == kind, ModelWeights.name == name)
    ).scalars()
    for row in rows:
        loaded_from = ((row.meta or {}).get("term_codes_record") or {}).get("sha256")
        if row.uri != key or loaded_from != manifest:
            raise TermCodesRefused(
                f"{name} is already registered ({row.uri}, from manifest {loaded_from}): one "
                "set of codes per cut and source"
            )
        return True
    return False


class LoadTermCodesOperation:
    """Register the GO term codes built on the cluster, one row per cut and source."""

    name = "load_term_codes"
    description = (
        "Verify a manifest of GO term codes built on the cluster (its files, each cut's "
        "ontology snapshot and live terms, the text encoder) and register each file as "
        "weights, one row per opening cut's snapshot and source; they read no label."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        digest = str(payload.get("manifest_sha256", ""))[:12]
        return f"term codes {digest} <- {payload.get('term_codes_dir', '')}" if digest else ""

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = LoadTermCodesPayload.model_validate(contract_payload(payload))
        # Every refusal comes before the first write: the files, their snapshots, the rows.
        planned = []
        for file, snapshot in verify(session, p):
            name = weights_name(file.codes.source, file.codes.cut_release)
            kind = WEIGHTS_KIND_OF_SOURCE[file.codes.source]
            key = weights_service.content_key(kind, name, file.entry["sha256"], ".npz")
            loaded = _registered_from(session, file, key, p.manifest_sha256)
            planned.append((file, snapshot, name, key, loaded))
        store = artifact_store()
        manifest = Path(p.term_codes_dir) / MANIFEST_FILE
        uri = str(store.put(f"{PREFIX}/{p.manifest_sha256}/{MANIFEST_FILE}", manifest))
        record = {"uri": uri, "sha256": p.manifest_sha256}
        registered, already = [], []
        for file, snapshot, name, key, loaded in planned:
            if loaded:
                already.append(name)
                emit("load_term_codes.already_loaded", None, {"name": name}, "info")
                continue
            done = _register(session, store, (file, snapshot), key, record)
            registered.append(done)
            emit("load_term_codes.registered", None, done, "info")
        result = {
            "manifest_sha256": p.manifest_sha256,
            "registered": registered,
            "already_loaded": already,
        }
        emit("load_term_codes.done", None, result, "info")
        return OperationResult(result=result)


def _register(
    session: Session,
    store: Any,
    checked: tuple[VerifiedFile, OntologySnapshot],
    key: str,
    record: dict[str, str],
) -> dict[str, Any]:
    """One file put in the store at its key and registered by reference."""
    file, snapshot = checked
    codes = file.codes
    kind = WEIGHTS_KIND_OF_SOURCE[codes.source]
    store.put(key, file.path)
    info = weights_service.WeightsInfo(
        kind=kind,
        name=weights_name(codes.source, codes.cut_release),
        description=_description(codes),
        meta=weights_meta(file, snapshot, record),
    )
    row = weights_service.register_by_reference(session, store, info, key, file.entry["sha256"])
    return {
        "model_weights_id": str(row.id),
        "name": info.name,
        "kind": kind,
        "term_code_source": codes.source,
        "cut_release": codes.cut_release,
        "dimension": codes.dimension,
    }


# The readers -------------------------------------------------------------------------------


def term_codes_weights_of_cut(
    session: Session, *, cut_release: int, term_code_source: str
) -> ModelWeights:
    """The one weights row of a cut's codes from one source; refused when none or several."""
    if term_code_source not in TERM_CODE_SOURCES:
        raise TermCodesRefused(f"unknown term_code_source {term_code_source!r}")
    rows = list(
        session.execute(
            select(ModelWeights).where(
                ModelWeights.kind == WEIGHTS_KIND_OF_SOURCE[term_code_source],
                ModelWeights.name == weights_name(term_code_source, cut_release),
            )
        ).scalars()
    )
    if len(rows) != 1:
        raise TermCodesRefused(
            f"{len(rows)} weights rows of the {term_code_source} codes at cut {cut_release}; "
            "one is needed"
        )
    return rows[0]


def registered_term_codes(
    session: Session, store: Any, model_weights_id: uuid.UUID | str
) -> tuple[ModelWeights, TermCodes]:
    """A term-codes row and its codes, refused unless the store holds the bytes it names."""
    row = session.get(ModelWeights, uuid.UUID(str(model_weights_id)))
    meta = (row.meta or {}) if row is not None else {}
    source = meta.get("term_code_source")
    if row is None or source not in TERM_CODE_SOURCES or row.kind != WEIGHTS_KIND_OF_SOURCE[source]:
        raise TermCodesRefused(f"weights {model_weights_id} are not GO term codes")
    blob = store.get(row.uri)
    if hashlib.sha256(blob).hexdigest() != row.sha256:
        raise TermCodesRefused(f"{row.uri} does not hash to the sha256 its row records")
    codes = read_term_codes(blob)
    if (codes.source, codes.cut_release) != (source, meta.get("cut_release")):
        raise TermCodesRefused(
            f"{row.uri} holds the codes of {codes.source} at {codes.cut_release}"
        )
    return row, codes


__all__ = [
    "PREFIX",
    "LoadTermCodesOperation",
    "LoadTermCodesPayload",
    "refuse_another_encoder",
    "refuse_another_revision",
    "refuse_another_snapshot",
    "refuse_the_parity_rule",
    "registered_term_codes",
    "term_codes_weights_of_cut",
    "verify",
    "weights_meta",
    "weights_name",
]
