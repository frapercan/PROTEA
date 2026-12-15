"""A presence store's links to the ontology history and protein facts stores (ADR-D75).

A store of format 2 built from a list that names the two history stores records, in
``snapshots.parquet``, each snapshot's ordinal on the GO axis of the ontology history store
with its GO release's go.obo sha256, and its ordinal on the UniProt axis of the protein
facts store; its manifest names both stores by their manifest sha256 (``history_stores``,
:mod:`protea.core.knowledge_presence.history_links`), and so does its build id.

``load_knowledge_presence`` declares such a store only after both stores: the set row names
them by foreign key, and every snapshot's ordinals are checked again against the declared
stores' own records (the snapshots each GO release pairs, and the UniProt ordinal of each
snapshot) before anything is written. A store that names neither carries no ordinal and no
go.obo sha256, and its row names no history store. Every snapshot of a store of format 2
names its photo companion and any-row record by sha256.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.operations._knowledge_presence_local_copy import KnowledgePresenceRefused
from protea.infrastructure.orm.models.annotation.knowledge_history_sets import (
    OntologyHistorySet,
    ProteinFactsSet,
)

#: The manifest's names of the two stores, by manifest sha256.
HISTORY_STORES = "history_stores"
#: The columns a snapshot of format 2 carries beyond format 1's.
SIDE_DIGESTS: tuple[str, ...] = ("companion_sha256", "gaf_presence_sha256")
LINK_FIELDS: tuple[str, ...] = ("go_obo_sha256", "go_ordinal", "uniprot_ordinal")


def _is_digest(value: Any) -> bool:
    text = str(value or "")
    return len(text) == 64 and all(c in "0123456789abcdef" for c in text)


def history_stores(manifest: Mapping[str, Any]) -> dict[str, str] | None:
    """The two stores a manifest names, or None."""
    named = manifest.get(HISTORY_STORES)
    return dict(named) if named else None


def refuse_unlinked_rows(rows: Sequence[Mapping[str, Any]], manifest: Mapping[str, Any]) -> None:
    """Every snapshot of format 2 names its companion; links in every row, or in none."""
    form, named = int(manifest["format"]), history_stores(manifest)
    if named is not None and (form != 2 or not all(_is_digest(v) for v in named.values())):
        raise KnowledgePresenceRefused(
            f"a store of format {form} names the history stores {named}: only a store of "
            "format 2 does, each by its manifest sha256"
        )
    for row in rows:
        release = row["release"]
        if form == 2 and not all(_is_digest(row.get(f)) for f in SIDE_DIGESTS):
            raise KnowledgePresenceRefused(
                f"snapshot {release} of a store of format 2 names no companion by sha256"
            )
        linked = [row.get(f) is not None for f in LINK_FIELDS]
        partial = any(linked) and not all(linked)
        if partial or any(linked) != (named is not None):
            raise KnowledgePresenceRefused(
                f"snapshot {release}: its links to the history stores are {linked}; a store "
                "that names both stores links every snapshot, and one that names neither none"
            )
        if named is not None and not _is_digest(row.get("go_obo_sha256")):
            raise KnowledgePresenceRefused(f"snapshot {release} names no go.obo by sha256")


def _declared(session: Session, model: Any, sha256: str, noun: str) -> Any:
    row = session.execute(select(model).where(model.manifest_sha256 == sha256)).scalar_one_or_none()
    if row is None:
        raise KnowledgePresenceRefused(
            f"the store links its snapshots to the {noun} {sha256}, which is not declared: "
            "load it first"
        )
    return row


def linked_sets(
    session: Session, manifest: Mapping[str, Any], rows: Sequence[Mapping[str, Any]]
) -> tuple[OntologyHistorySet | None, ProteinFactsSet | None]:
    """The declared stores a presence store links to, its ordinals checked against theirs."""
    named = history_stores(manifest)
    if named is None:
        return None, None
    ontology = _declared(
        session, OntologyHistorySet, named["ontology_history"], "ontology history store"
    )
    facts = _declared(session, ProteinFactsSet, named["protein_facts"], "protein facts store")
    go_of = {
        int(snapshot): int(release["ordinal"])
        for release in ontology.manifest["releases"]
        for snapshot in release["snapshots"]
    }
    uniprot_of = {
        int(record["release"]): int(record["uniprot_ordinal"])
        for record in facts.manifest["snapshots"]
    }
    for row in rows:
        release = int(row["release"])
        placed = (go_of.get(release), uniprot_of.get(release))
        if placed != (row["go_ordinal"], row["uniprot_ordinal"]):
            raise KnowledgePresenceRefused(
                f"snapshot {release} is at GO ordinal {row['go_ordinal']} and UniProt ordinal "
                f"{row['uniprot_ordinal']}; the declared stores place it at {placed}"
            )
    return ontology, facts


def history_columns(row: Mapping[str, Any], form: int) -> dict[str, Any]:
    """The columns a snapshot row gains: the format, the companion and the links."""
    return {
        "format": form,
        **{name: row.get(name) or None for name in (*SIDE_DIGESTS, "go_obo_sha256")},
        **{name: row.get(name) for name in ("go_ordinal", "uniprot_ordinal")},
    }


__all__ = [
    "HISTORY_STORES",
    "LINK_FIELDS",
    "SIDE_DIGESTS",
    "history_columns",
    "history_stores",
    "linked_sets",
    "refuse_unlinked_rows",
]
