"""Reading a protein facts store at a snapshot.

:func:`open_store` verifies a folder as the knowledge presence store's folders are verified
(the manifest hashes to the folder's name and every content file as the manifest records)
and refuses a store whose manifest says refused unless asked. :func:`facts_at` reads the
facts of some accessions at one snapshot, and nothing else: no reader holds a whole store.

**Nothing later than the snapshot (invariant 44, invariant 6 extended).** At a snapshot a
reader asks a Swiss-Prot fact's presence word about the snapshot's paired release only,
and a fact seen through the GAF about the snapshot only; a bit of a later release or a
later snapshot is never read. A protein is read from Swiss-Prot when its paired release
holds it, from its GAF rows when it is outside Swiss-Prot and its rows name facts, and is
masked otherwise. Every reading carries the pairing beside it: the release, its gap in
days, whether it is a same-day pairing and the GAF's own generation date (addendum 5.1).

``pyarrow`` and the standard library.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pyarrow.parquet as pq

from protea.core.knowledge_presence.manifest import StoreUnverified, verify_folder
from protea.core.protein_facts.families import family_name
from protea.core.protein_facts.files import CONTENT_FILES, FACTS, RELEASES, SEEN, SNAPSHOTS

#: Where a protein's facts at a snapshot are read from.
SWISS_PROT: Final[str] = "swiss_prot"
SEEN_THROUGH_GAF: Final[str] = "seen_through_gaf"
MASKED: Final[str] = "masked"


@dataclass(frozen=True)
class ProteinFactsStore:
    """An opened store: its folder, its manifest, its snapshots and its releases."""

    folder: Path
    manifest: dict[str, Any]
    snapshots: tuple[dict[str, Any], ...]
    releases: tuple[dict[str, Any], ...]

    @property
    def mark(self) -> int:
        return int(self.manifest["mark"])

    def snapshot(self, release: int) -> dict[str, Any]:
        """The row of ``snapshots.parquet`` of a GOA release; one the store lacks is refused."""
        for row in self.snapshots:
            if int(row["release"]) == release:
                return row
        raise KeyError(f"the protein facts store of mark {self.mark} has no snapshot {release}")


def open_store(
    folder: Path, expected_sha256: str | None = None, *, allow_refused: bool = False
) -> ProteinFactsStore:
    """A verified store folder; a refused store only when ``allow_refused``."""
    manifest = verify_folder(folder, expected_sha256, CONTENT_FILES)
    if manifest.get("store") != "protein-facts":
        raise StoreUnverified(f"{folder} is a {manifest.get('store')} store")
    if manifest.get("status") != "complete" and not allow_refused:
        raise StoreUnverified(f"{folder} is {manifest.get('status')}: {manifest.get('refusals')}")
    return ProteinFactsStore(
        folder=folder,
        manifest=manifest,
        snapshots=tuple(pq.read_table(folder / SNAPSHOTS).to_pylist()),
        releases=tuple(pq.read_table(folder / RELEASES).to_pylist()),
    )


def present(low: int, high: int, ordinal: int) -> bool:
    """Whether bit ``ordinal`` of a presence word pair is set; the only test of one."""
    return bool(((high << 64) | low) >> ordinal & 1)


#: The rows of some accessions in the two facts files: the Swiss-Prot ones, then the seen.
FactRows = tuple[list[dict[str, Any]], list[dict[str, Any]]]


def _rows(path: Path, accessions: list[str]) -> list[dict[str, Any]]:
    if not accessions:
        return []
    return pq.read_table(path, filters=[("accession", "in", accessions)]).to_pylist()


def rows_of(store: ProteinFactsStore, accessions: Iterable[str]) -> FactRows:
    """The rows of ``accessions`` in both facts files, every presence bit with them.

    Read once, they give the reading at any snapshot (:func:`reading_at`).
    """
    asked = sorted(set(accessions))
    return _rows(store.folder / FACTS, asked), _rows(store.folder / SEEN, asked)


def _facts(rows: list[dict[str, Any]], ordinal: int) -> dict[str, list[list[str]]]:
    found: dict[str, list[list[str]]] = {}
    for row in rows:
        if present(int(row["presence_low"]), int(row["presence_high"]), ordinal):
            found.setdefault(row["accession"], []).append(
                [family_name(int(row["family"])), row["value"]]
            )
    return found


def pairing(row: dict[str, Any]) -> dict[str, Any]:
    """The pairing of a snapshot, reported beside every reading."""
    return {
        "uniprot_release": row["uniprot_release"],
        "uniprot_gap_days": int(row["uniprot_gap_days"]),
        "same_day_pairing": bool(row["same_day_pairing"]),
        "gaf_date_generated": row["gaf_date_generated"],
    }


def reading_at(
    store: ProteinFactsStore, release: int, accessions: Iterable[str], rows: FactRows
) -> dict[str, Any]:
    """Each accession's facts at a snapshot from rows :func:`rows_of` read, and the pairing.

    Only the snapshot's paired release's bit and the snapshot's own bit are asked.
    """
    row = store.snapshot(release)
    asked = sorted(set(accessions))
    swiss_prot = _facts(rows[0], int(row["uniprot_ordinal"]))
    seen = _facts(rows[1], int(row["ordinal"]))
    proteins: dict[str, Any] = {}
    for accession in asked:
        if accession in swiss_prot:
            proteins[accession] = {"source": SWISS_PROT, "facts": swiss_prot[accession]}
        elif accession in seen:
            proteins[accession] = {"source": SEEN_THROUGH_GAF, "facts": seen[accession]}
        else:
            proteins[accession] = {"source": MASKED, "facts": []}
    return {"release": release, "pairing": pairing(row), "proteins": proteins}


def facts_at(store: ProteinFactsStore, release: int, accessions: Iterable[str]) -> dict[str, Any]:
    """Each accession's facts at a snapshot, where they come from, and the pairing."""
    store.snapshot(release)
    asked = sorted(set(accessions))
    return reading_at(store, release, asked, rows_of(store, asked))


def dumps(value: Any) -> str:
    """A reading as compared byte for byte: sorted keys, no spaces left to chance."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


__all__ = [
    "MASKED",
    "FactRows",
    "SEEN_THROUGH_GAF",
    "SWISS_PROT",
    "ProteinFactsStore",
    "dumps",
    "facts_at",
    "open_store",
    "pairing",
    "present",
    "reading_at",
    "rows_of",
]
