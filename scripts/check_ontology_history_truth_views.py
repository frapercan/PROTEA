"""Read only: does an ontology history store's truth view equal each ontology the platform loaded?

Invariant 30, the database half (the design addendum on the history of the ontology and
of the annotation set, 2.7 rule 4): every loaded ontology snapshot the store holds, joined
by its OBO file's sha256 or its data-version as written, never by the folder date, has a
view (``load_end_ontology``: live terms, ``is_a`` and ``part_of`` pairs inside an aspect,
``alt_id`` and ``replaced_by``) whose canonical sha256 equals the one the store's truth
check recorded for that file (:mod:`protea.core.ontology_history.loaded`). A snapshot the
store does not hold is counted, never read.

Run against dev, with the dev environment, on a store folder held locally:

    python scripts/check_ontology_history_truth_views.py --store FOLDER [--expected-sha256 S]

Prints the comparison as JSON. Exit status 0 when every joined snapshot is equal, 1 when
one differs or its view cannot be read, 2 when no loaded snapshot joins the store or the
store does not verify.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from sqlalchemy import text  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

from protea.core._own_graph_frame_data import load_end_ontology  # noqa: E402
from protea.core.ontology_history.loaded import LoadedSnapshot, compare_loaded  # noqa: E402
from protea.core.ontology_history.manifest import StoreUnverified  # noqa: E402
from protea.core.ontology_history.read import open_store  # noqa: E402


def loaded_snapshots(session: Session) -> list[LoadedSnapshot]:
    """Every ontology snapshot the platform loaded: id, data-version, OBO sha256."""
    rows = session.execute(
        text("SELECT id, obo_version, obo_sha256 FROM ontology_snapshot ORDER BY obo_version")
    )
    return [LoadedSnapshot(str(row[0]), str(row[1]), row[2]) for row in rows]


def report(session: Session, folder: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    """The store's truth views against every loaded snapshot it holds."""
    store = open_store(folder, expected_sha256)
    return compare_loaded(
        store,
        loaded_snapshots(session),
        lambda snapshot_id: load_end_ontology(session, uuid.UUID(snapshot_id)),
    )


def status(found: dict[str, Any]) -> int:
    if not found["compared"]:
        return 2
    return 1 if found["differ"] else 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="check_ontology_history_truth_views.py")
    parser.add_argument("--store", required=True, type=Path, help="the store's folder")
    parser.add_argument("--expected-sha256", default=None, help="the store's manifest sha256")
    args = parser.parse_args(argv)
    from protea.infrastructure.session import build_session_factory
    from protea.infrastructure.settings import load_settings

    factory = build_session_factory(load_settings(PROJECT_ROOT).db_url)
    with factory() as session:
        session.execute(text("SET TRANSACTION READ ONLY"))
        try:
            found = report(session, args.store, args.expected_sha256)
        except StoreUnverified as exc:
            print(json.dumps({"status": "unverified", "reason": str(exc)}))
            return 2
        finally:
            session.rollback()
    print(json.dumps(found, indent=1, sort_keys=True))
    return status(found)


if __name__ == "__main__":
    sys.exit(main())
