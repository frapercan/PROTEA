"""The loaded photos a knowledge presence store's snapshots of kind ``photo`` must be.

``load_knowledge_presence`` refuses a store unless every snapshot of kind ``photo`` is the
loaded photo of its release (the same photo manifest sha256, ADR-D59), paired with the GO
release of that photo's ontology (and the same obo bytes when the loaded ontology records
their sha256), and no snapshot of another kind is the cut of a loaded photo.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.operations._knowledge_presence_local_copy import KnowledgePresenceRefused
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.ontology_snapshot import OntologySnapshot

#: The date a loaded ontology's ``obo_version`` names (``releases/2024-01-17``).
OBO_VERSION_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})")


class HasSnapshots(Protocol):
    """A verified store: its rows of ``snapshots.parquet``."""

    @property
    def snapshots(self) -> Sequence[Mapping[str, Any]]: ...


def _date(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value))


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


def loaded_photos(session: Session, verified: HasSnapshots) -> dict[int, CutPhoto]:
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


__all__ = ["OBO_VERSION_DATE", "HasSnapshots", "loaded_photos", "refuse_another_ontology"]
