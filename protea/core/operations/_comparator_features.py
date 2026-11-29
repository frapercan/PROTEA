"""What two of the identity gate's comparators read of the homology source, per protein.

Two literature comparators switch or weigh on the homology evidence of a target:
Schutze et al.'s cascade on the protein's best e-value, InterLabelGO+'s mix on
``IDbar``, the mean of the protein's five largest global identities over its hits.

- ``IDbar`` is read from the cut's homology table (:meth:`AttributeReader.hits`): every
  hit of the target's sequence held by a donor at the homology arm's level (a member, in
  the arm's donor set when it names one, with an admitted state at t0 under the arm's
  donor policy, as the vote reads its donors), at its global identity
  ``nident / max(qlen, slen)`` (:func:`protea.core.homology.transfer.global_identity`),
  and such a donor sharing the target's sequence under another accession (a twin, which
  the table cannot hold, as it drops self hits) at 1; the five largest are averaged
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
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from protea_contracts.payloads import DonorPolicy
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.calibration.maximum import top_identity_mean
from protea.core.homology import transfer
from protea.core.operations._calibration_frame import CalibrationRefused
from protea.core.operations._calibration_rows import AttributeReader, set_row
from protea.core.operations._homology_transfer_inputs import donor_states, donors_by_md5

ComparatorFeatures = tuple[dict[str, float], dict[str, float]]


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


def arm_donors(
    session: Session, reader: AttributeReader, row: dict[str, Any], md5s: set[str]
) -> dict[str, list[str]]:
    """Each of ``md5s`` held by a donor at the homology arm's level, to those donors.

    The arm's donors as its vote reads them (``run_homology_transfer``): the photo's
    members of each sequence, in the arm's donor set when its policy names one, with a
    non-empty state at t0 from the rows its policy admits.
    """
    policy = DonorPolicy.model_validate((row.get("meta") or {}).get("donor_policy") or {})
    side = reader.side
    by_md5 = donors_by_md5(session, side.photo, md5s, policy.donor_set_id)
    accessions = {a for found in by_md5.values() for a in found}
    states = donor_states(
        session, SimpleNamespace(photo=side.photo, eset=side.window), accessions, policy
    )
    donors = {md5: [a for a in found if a in states.terms] for md5, found in by_md5.items()}
    return {md5: found for md5, found in donors.items() if found}


def comparator_features(
    session: Session, reader: AttributeReader, homology_set_id: str
) -> ComparatorFeatures:
    """Each protein's best e-value (from the vote) and ``IDbar`` (from its donors' hits)."""
    row = set_row(session, homology_set_id)
    evalue = _best_evalues(reader.store, row)
    targets = set(reader.side.targets)
    members = reader.members(reader.side.targets)
    queries = {p: m for p, m in members.md5.items() if m and p in targets}
    hits = reader.hits()
    hit_md5s = {md5 for q in queries.values() for md5 in hits.get(q, {})}
    donors = arm_donors(session, reader, row, {*queries.values(), *hit_md5s})
    lengths = reader.lengths([*queries.values(), *(m for m in hit_md5s if m in donors)])
    idbar = {
        protein: top_global_identities(
            query,
            {md5: hit for md5, hit in hits.get(query, {}).items() if md5 in donors},
            lengths,
            any(accession != protein for accession in donors.get(query, ())),
        )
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


__all__ = [
    "ComparatorFeatures",
    "arm_donors",
    "comparator_features",
    "per_row",
    "top_global_identities",
]
