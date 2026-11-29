"""What two of the identity gate's comparators read of the homology source, per protein.

Two literature comparators switch or weigh on the homology evidence of a target:
Schutze et al.'s cascade on the protein's best e-value, InterLabelGO+'s mix on
``IDbar``, the mean of the protein's five largest global identities over its hits.

- ``IDbar`` is read from the cut's homology table (:meth:`AttributeReader.hits`): every
  hit of the target's sequence, at its global identity ``nident / max(qlen, slen)``
  (:func:`protea.core.homology.transfer.global_identity`), and a member sharing the
  target's sequence under another accession (a twin, which the table cannot hold, as
  it drops self hits) at 1; the five largest are averaged
  (:func:`protea.core.calibration.maximum.top_identity_mean`).
- The best e-value is read from the homology vote's evidence artifact, which names
  each written row's best voter: the smallest e-value among the protein's best voters,
  so the cascade switches on a homolog the vote could transfer from.

A protein without a hit has an ``IDbar`` of 0, so the mix reads the neighbour alone,
as InterLabelGO+ does for a protein without hits; one the homology source wrote
nothing for has no e-value.
"""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.calibration.maximum import top_identity_mean
from protea.core.homology import transfer
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import AttributeReader, set_row

ComparatorFeatures = tuple[dict[str, float], dict[str, float]]

#: The sequences of a photo held by more than one member: each member's twin is a hit at 1.
_TWINNED = text(
    "SELECT sequence_md5 FROM cut_photo_member WHERE photo_id = CAST(:p AS uuid) "
    "AND sequence_md5 = ANY(:m) GROUP BY sequence_md5 HAVING count(*) > 1"
)


def _best_evalues(store: Any, row: dict[str, Any]) -> dict[str, float]:
    """Each protein's smallest e-value among its best voters, from the vote's evidence."""
    evidence = (row.get("meta") or {}).get("evidence_artifact") or {}
    if not evidence.get("uri"):
        raise CalibrationRefused(
            f"homology set {row['id']} records no evidence artifact, so the cascade cannot "
            "read its e-values"
        )
    blob = fetch_and_verify(store, evidence["uri"], evidence.get("sha256"), f"evidence {row['id']}")
    table = pq.read_table(io.BytesIO(blob), columns=["accession", "best_evalue"])
    out: dict[str, float] = {}
    for protein, value in zip(
        table["accession"].to_pylist(), table["best_evalue"].to_pylist(), strict=True
    ):
        if value is not None:
            out[protein] = min(out.get(protein, np.inf), float(value))
    return out


def top_global_identities(
    query: str,
    hits: Mapping[str, transfer.Hit],
    lengths: Mapping[str, int],
    twinned: bool,
) -> float:
    """``IDbar`` of one sequence: the mean of its five largest global identities, a twin at 1."""
    values = [
        transfer.global_identity(hit.fident, hit.alnlen, lengths[query], lengths[hit.md5])
        for hit in hits.values()
        if hit.md5 in lengths and query in lengths
    ]
    if twinned:
        values.append(1.0)
    return top_identity_mean(values)


def comparator_features(
    session: Session, reader: AttributeReader, homology_set_id: str
) -> ComparatorFeatures:
    """Each protein's best e-value (from the vote) and ``IDbar`` (from the cut's hits)."""
    evalue = _best_evalues(reader.store, set_row(session, homology_set_id))
    targets = set(reader.side.targets)
    members = reader.members(reader.side.targets)
    queries = {p: m for p, m in members.md5.items() if m and p in targets}
    hits = reader.hits()
    lengths = reader.lengths(
        [*queries.values(), *(md5 for q in queries.values() for md5 in hits.get(q, {}))]
    )
    twinned = {
        str(md5)
        for (md5,) in session.execute(
            _TWINNED, {"p": str(reader.side.photo.id), "m": sorted(set(queries.values()))}
        )
    }
    idbar = {
        protein: top_global_identities(query, hits.get(query, {}), lengths, query in twinned)
        for protein, query in queries.items()
    }
    return evalue, idbar


def per_row(features: ComparatorFeatures, proteins: Sequence[str]) -> tuple[np.ndarray, np.ndarray]:
    """Each row's protein's comparator features: ``IDbar`` (0 without) and e-value (inf without)."""
    evalue, idbar = features
    return (
        np.array([idbar.get(p, 0.0) for p in proteins], dtype=np.float64),
        np.array([evalue.get(p, np.inf) for p in proteins], dtype=np.float64),
    )


__all__ = ["ComparatorFeatures", "comparator_features", "per_row", "top_global_identities"]
