"""A store's truth views against the ontologies the platform loaded (invariant 30, on dev).

The addendum's rule 4 (2.7): the ontologies the platform loaded have views equal to the
store's. A loaded snapshot is joined to one file of one release of the store by its OBO
file's sha256 or, when it records none or none matches, by its data-version as written
(``ontology_snapshot.obo_version``), never by the folder date (photo 194's pin is
2019-11-02, its folder 2019-11-01). The joined file's view, go-basic's or go.obo's as the
store's truth check recorded it, is compared with the loaded snapshot's view by their
canonical sha256 (:func:`.truth.view_sha256`).

The database is read by ``scripts/check_ontology_history_truth_views.py``; this module
takes the loaded snapshots as rows and reads their views through a callable, so it imports
the standard library and ``pyarrow`` only. A loaded snapshot that joins no file of the store
is counted, never read.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.ontology_history.read import Store
from protea.core.ontology_history.truth import view_sha256
from protea.core.row_alignment import lookup_by


@dataclass(frozen=True)
class LoadedSnapshot:
    """One ontology snapshot the platform loaded: its id, data-version and file sha256."""

    snapshot_id: str
    obo_version: str
    obo_sha256: str | None


def store_files(store: Store) -> list[dict[str, Any]]:
    """Every file whose view the store's truth checks record, go-basic before go.obo."""
    releases = pq.read_table(store.folder / "ontology_releases.parquet").to_pylist()
    checks = lookup_by(
        pq.read_table(store.folder / "truth_view_checks.parquet").to_pylist(),
        lambda row: row["ordinal"],
        context="truth_view_checks.parquet",
    )
    found = []
    for release in releases:
        check = checks[release["ordinal"]]
        files = (
            ("go-basic.obo", "go_basic_sha256", "go_basic_data_version", "go_basic_view_sha256"),
            ("go.obo", "go_obo_sha256", "data_version", "go_obo_view_sha256"),
        )
        for name, sha, version, view in files:
            if release[sha]:
                found.append(
                    {
                        "ordinal": release["ordinal"],
                        "folder": release["folder"].isoformat(),
                        "file": name,
                        "sha256": release[sha],
                        "data_version": release[version],
                        "view_sha256": check[view],
                    }
                )
    return found


def _join(
    snapshot: LoadedSnapshot, files: list[dict[str, Any]]
) -> tuple[dict[str, Any] | None, str]:
    if snapshot.obo_sha256:
        for entry in files:
            if entry["sha256"] == snapshot.obo_sha256:
                return entry, "sha256"
    matched = [
        entry
        for entry in files
        if entry["data_version"] and entry["data_version"] == snapshot.obo_version
    ]
    if len({entry["view_sha256"] for entry in matched}) > 1:
        # A folder of two builds the release stamped alike (decision B15): the data-version
        # names both of its files and their views differ, so which file this snapshot was
        # loaded from cannot be told from the version alone. Saying so beats guessing the
        # first, which would report a faithful snapshot as a difference.
        return None, "ambiguous"
    if matched:
        return matched[0], "data_version"
    return None, ""


def compare_loaded(
    store: Store,
    loaded: Iterable[LoadedSnapshot],
    view_of: Callable[[str], EndOntology],
) -> dict[str, Any]:
    """Each loaded snapshot the store holds, its view against the store's; the differences.

    ``view_of`` reads a loaded snapshot's view by its id (on the platform,
    ``load_end_ontology``). A view that cannot be read counts as a difference. A snapshot
    with no recorded obo sha256 whose data-version names two files of one folder with
    differing views (decision B15) is listed under ``ambiguous`` and compared against
    neither, because which file it was loaded from cannot be told from the version alone.
    """
    files = store_files(store)
    compared: list[dict[str, Any]] = []
    ambiguous: list[str] = []
    not_in_store = 0
    for snapshot in loaded:
        entry, joined_by = _join(snapshot, files)
        if entry is None:
            if joined_by == "ambiguous":
                ambiguous.append(snapshot.snapshot_id)
            else:
                not_in_store += 1
            continue
        try:
            loaded_sha = view_sha256(view_of(snapshot.snapshot_id))
            error = ""
        except ValueError as exc:
            loaded_sha, error = "", str(exc)
        compared.append(
            {
                "snapshot_id": snapshot.snapshot_id,
                "obo_version": snapshot.obo_version,
                "joined_by": joined_by,
                **{k: entry[k] for k in ("ordinal", "folder", "file")},
                "store_view_sha256": entry["view_sha256"],
                "loaded_view_sha256": loaded_sha,
                "equal": loaded_sha == entry["view_sha256"],
                "error": error,
            }
        )
    return {
        "store": store.folder.name,
        "compared": compared,
        "differ": sum(1 for row in compared if not row["equal"]),
        "not_in_store": not_in_store,
        "ambiguous": sorted(ambiguous),
    }


__all__ = ["LoadedSnapshot", "compare_loaded", "store_files"]
