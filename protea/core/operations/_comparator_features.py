"""What two of the identity gate's comparators read of the homology source, per protein.

Two literature comparators switch or weigh on the homology source's evidence:
Schutze et al.'s cascade on the protein's best e-value, InterLabelGO+'s mix on
``IDbar``, the mean of the protein's top five identities (``nident / max(qlen,
slen)``, global). Both are read from the homology vote's evidence artifact, which
names each written row's best voter: the best e-value is the smallest e-value among
the protein's best voters, and ``IDbar`` the mean of the five largest global
identities among its distinct best donors (a twin at 1). A protein the homology
source wrote nothing for has no e-value and an ``IDbar`` of 0, so the mix reads the
neighbour alone, as InterLabelGO+ does for a protein without hits.
"""

from __future__ import annotations

import io
from collections.abc import Sequence
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.calibration.maximum import top_identity_mean
from protea.core.homology import transfer
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import AttributeReader, set_row

ComparatorFeatures = tuple[dict[str, float], dict[str, float]]


def _evidence(store: Any, row: dict[str, Any]) -> dict[str, list[Any]]:
    evidence = (row.get("meta") or {}).get("evidence_artifact") or {}
    if not evidence.get("uri"):
        raise CalibrationRefused(
            f"homology set {row['id']} records no evidence artifact, so the comparators cannot "
            "read its e-values and identities"
        )
    blob = fetch_and_verify(store, evidence["uri"], evidence.get("sha256"), f"evidence {row['id']}")
    table = pq.read_table(io.BytesIO(blob))
    columns = ("accession", "best_donor_md5", "best_fident", "best_alnlen")
    return {c: table[c].to_pylist() for c in (*columns, "best_evalue", "best_is_twin")}


def comparator_features(
    session: Session, reader: AttributeReader, homology_set_id: str
) -> ComparatorFeatures:
    """Each protein's best e-value and ``IDbar`` under the homology set on the reader's window."""
    data = _evidence(reader.store, set_row(session, homology_set_id))
    proteins = data["accession"]
    members = reader.members(sorted(set(proteins)))
    md5s = [m for m in (*members.md5.values(), *data["best_donor_md5"]) if m]
    lengths = reader.lengths(md5s)
    evalue: dict[str, float] = {}
    identities: dict[str, dict[str, float]] = {}
    for protein, donor, fident, alnlen, e, twin in zip(
        proteins,
        data["best_donor_md5"],
        data["best_fident"],
        data["best_alnlen"],
        data["best_evalue"],
        data["best_is_twin"],
        strict=True,
    ):
        if e is not None:
            evalue[protein] = min(evalue.get(protein, np.inf), float(e))
        query = members.md5.get(protein)
        if twin:
            value = 1.0
        elif query and donor and query in lengths and donor in lengths:
            value = transfer.global_identity(
                float(fident), int(alnlen), lengths[query], lengths[donor]
            )
        else:
            continue
        identities.setdefault(protein, {})[str(donor)] = value
    idbar = {p: top_identity_mean(list(found.values())) for p, found in identities.items()}
    return evalue, idbar


def per_row(features: ComparatorFeatures, proteins: Sequence[str]) -> tuple[np.ndarray, np.ndarray]:
    """Each row's protein's comparator features: ``IDbar`` (0 without) and e-value (inf without)."""
    evalue, idbar = features
    return (
        np.array([idbar.get(p, 0.0) for p in proteins], dtype=np.float64),
        np.array([evalue.get(p, np.inf) for p in proteins], dtype=np.float64),
    )


__all__ = ["ComparatorFeatures", "comparator_features", "per_row"]
