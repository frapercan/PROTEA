"""How the ground truth becomes a parquet, and comes back.

Extracted from :mod:`protea.core.evaluation`, which was at the file-LOC
budget, and extracted as this unit because it is the one group in it that
answers a single question: the shape the delta takes on disk and in the
artifact store, as opposed to how the delta is computed.

Re-exported from ``protea.core.evaluation`` so every existing import keeps
working; the names are the public surface, not the module path.

THE STRICT REUSE RULE LIVES HERE. ``load_evaluation_data_for_set`` raises
rather than recomputing a missing artifact. An evaluation that silently
rebuilt its own ground truth would be comparing against a truth nobody
sealed, which is the whole reason the artifact exists.
"""

from __future__ import annotations

import io
import uuid
import warnings
from collections import defaultdict
from pathlib import Path
from typing import NamedTuple

from sqlalchemy.orm import Session

from protea.core._artifact_identity import (
    ArtifactMismatch,
    fetch_and_verify,
    fetch_verified_to_file,
)
from protea.core.evaluation import _GROUNDTRUTH_BUCKETS, EvaluationData


def _eval_data_to_dataframe(data: EvaluationData):
    """Flatten EvaluationData's five buckets into a long DataFrame.

    Columns: ``protein_accession`` (str), ``go_id`` (str), ``bucket`` (categorical
    one of nk/lk/pk/known/pk_known). One row per (protein, go_id, bucket) triple.
    """
    import pandas as pd

    rows: list[tuple[str, str, str]] = []
    for bucket_name, bucket_dict in (
        ("nk", data.nk),
        ("lk", data.lk),
        ("pk", data.pk),
        ("known", data.known),
        ("pk_known", data.pk_known),
        ("removed", data.removed),
    ):
        for protein, go_ids in bucket_dict.items():
            for go_id in go_ids:
                rows.append((protein, go_id, bucket_name))
    df = pd.DataFrame(rows, columns=["protein_accession", "go_id", "bucket"])
    df["bucket"] = df["bucket"].astype(pd.CategoricalDtype(categories=list(_GROUNDTRUTH_BUCKETS)))
    return df


def _dataframe_to_eval_data(df) -> EvaluationData:
    """Inverse of ``_eval_data_to_dataframe``."""
    nk: dict[str, set[str]] = defaultdict(set)
    lk: dict[str, set[str]] = defaultdict(set)
    pk: dict[str, set[str]] = defaultdict(set)
    known: dict[str, set[str]] = defaultdict(set)
    pk_known: dict[str, set[str]] = defaultdict(set)
    removed: dict[str, set[str]] = defaultdict(set)
    # Files written before the removed bucket existed simply carry no such
    # rows, so an older artifact deserializes with removed empty rather than
    # failing.
    bucket_to_dict = {
        "nk": nk,
        "lk": lk,
        "pk": pk,
        "known": known,
        "pk_known": pk_known,
        "removed": removed,
    }
    for protein, go_id, bucket in df[["protein_accession", "go_id", "bucket"]].itertuples(
        index=False, name=None
    ):
        bucket_to_dict[str(bucket)][str(protein)].add(str(go_id))
    return EvaluationData(
        nk=dict(nk),
        lk=dict(lk),
        pk=dict(pk),
        known=dict(known),
        pk_known=dict(pk_known),
        removed=dict(removed),
    )


def serialize_evaluation_data_to_parquet(data: EvaluationData, dest: Path) -> Path:
    """Write ``data`` to a parquet file at ``dest`` (creates parent dirs).

    Returns ``dest`` for convenience. Uses snappy compression and the long
    layout produced by ``_eval_data_to_dataframe`` — kept stable since
    consumers parse it back with ``deserialize_evaluation_data_from_bytes``.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    df = _eval_data_to_dataframe(data)
    df.to_parquet(dest, index=False, compression="snappy")
    return dest


def deserialize_evaluation_data_from_bytes(blob: bytes) -> EvaluationData:
    """Parse parquet bytes (as returned by ``ArtifactStore.get``) into EvaluationData."""
    import pandas as pd

    df = pd.read_parquet(io.BytesIO(blob))
    return _dataframe_to_eval_data(df)


class GroundTruthRead(NamedTuple):
    """The bytes of a window's truth, and what could be said about them.

    ``verified`` is the field that matters and it is THREE-valued in effect:
    True when the row's sha matched, False when the row has no sha, and no
    value at all when something raised. A caller that produces a number has
    to record it; see :func:`read_groundtruth`.
    """

    blob: bytes
    verified: bool
    key: str


def read_groundtruth(session: Session, eval_set) -> GroundTruthRead:
    """THE door to a window's truth parquet. Core and API both come through here.

    THERE WERE TWO, WITH TWO DIFFERENT LOCATORS, which is worse than one
    unverified door. The core recomputed the key from
    :func:`groundtruth_key_for`; ``api/routers/graph.py`` split the SAVED
    ``groundtruth_uri`` and fetched that. So the row's uri was used by exactly
    one reader and ignored by the other, and nothing compared them. A test
    here was called "the only reader" and only looked at the core one.

    THE LOCATOR IS CHECKED AGAINST THE ROW. The key is derived, and then the
    stored uri has to end in it. They cannot disagree without one of them
    being wrong about which object this window's truth is, and a mismatch is
    refused rather than resolved by preferring either: preferring the derived
    key hides a row that points elsewhere, and preferring the uri hides a
    renamed object.
    """
    key = _checked_key(eval_set)
    expected = getattr(eval_set, "groundtruth_sha256", None)
    blob = fetch_and_verify(
        _store(),
        key,
        expected,
        f"the ground truth of evaluation set {eval_set.id}",
        on_unverified=lambda msg: warnings.warn(msg, RuntimeWarning, stacklevel=2),
    )
    return GroundTruthRead(blob=blob, verified=expected is not None, key=key)


def fetch_groundtruth_to_file(eval_set, dest: Path) -> Path:
    """A window's truth parquet streamed into ``dest``, verified against its recorded sha256.

    The same door as :func:`read_groundtruth`, with the same derived key checked
    against the row's uri, for a reader that must not go on unverified and need not
    hold the bytes: a window derived from another one reads its parent's truth this
    way. A row with no sha256 is refused, never read in silence.
    """
    key = _checked_key(eval_set)
    expected = getattr(eval_set, "groundtruth_sha256", None)
    if not expected:
        raise ArtifactMismatch(
            f"evaluation set {eval_set.id} records no groundtruth_sha256, so its truth "
            "cannot be verified, and a set derived from it would rest on unverified bytes."
        )
    return fetch_verified_to_file(
        _store(), key, expected, dest, f"the ground truth of evaluation set {eval_set.id}"
    )


def _checked_key(eval_set) -> str:
    """The key a window's id derives, refused when the row's uri names another object."""
    key = groundtruth_key_for(eval_set.id)
    stored = (eval_set.groundtruth_uri or "").rstrip("/")
    if stored and not stored.endswith(key):
        raise ArtifactMismatch(
            f"evaluation set {eval_set.id} stores groundtruth_uri {stored!r}, which does "
            f"not name the key its id derives, {key!r}. One of the two is wrong about "
            "which object holds this window's truth, and guessing which would hide "
            "either a row pointing elsewhere or an object that was renamed."
        )
    return key


def _store():
    from protea.infrastructure.settings import load_settings
    from protea.infrastructure.storage import get_artifact_store

    return get_artifact_store(load_settings(Path(__file__).resolve().parents[2]))


def load_evaluation_data_for_set(session: Session, eval_set) -> tuple[EvaluationData, uuid.UUID]:
    """Load ground-truth for an EvaluationSet row.

    Strict reuse path: if ``eval_set.groundtruth_uri`` is set, deserializes the
    persisted parquet via the configured ArtifactStore and returns it. If not
    set, raises — recomputation on-the-fly is intentionally not allowed (see
    the project's "no on-the-fly reuse" rule). ``generate_evaluation_set``
    persists the parquet in the transaction that inserts the row, so a row
    without it predates the column. Re-submitting that row's window does not
    repair it: the operation serves an existing row as it stands.

    Returns the EvaluationData plus the pivot OntologySnapshot ID — the caller
    should use the pivot snapshot (not the old set's) when loading the OBO for
    cafaeval, since propagated go_ids live in pivot term space.
    """
    pivot_id = pivot_snapshot_id_of(session, eval_set)

    if not eval_set.groundtruth_uri:
        raise RuntimeError(
            f"EvaluationSet {eval_set.id} has no groundtruth_uri: the row "
            "predates the persisted ground truth. Re-submitting its window to "
            "/annotations/evaluation-sets/generate serves this row as it "
            "stands and writes no parquet."
        )

    # Through read_groundtruth and never store.get: it is the one door, and it
    # also checks that the row's uri names the key its id derives.
    read = read_groundtruth(session, eval_set)
    data = deserialize_evaluation_data_from_bytes(read.blob)
    return data, pivot_id


def pivot_snapshot_id_of(session: Session, eval_set) -> uuid.UUID:
    """The ontology snapshot a window's truth is expressed on: its pivot.

    The one the window recorded in ``stats``, or else its closing corpus's
    snapshot, or else its opening corpus's. :func:`load_evaluation_data_for_set`
    returns it beside the truth; a caller that needs the pivot without the truth,
    such as one rebuilding the window's terms of interest, reads it here.
    """
    from protea.infrastructure.orm.models.annotation.annotation_set import AnnotationSet

    ann_old = session.get(AnnotationSet, eval_set.old_annotation_set_id)
    ann_new = session.get(AnnotationSet, eval_set.new_annotation_set_id)

    pivot_raw = (eval_set.stats or {}).get("pivot_ontology_snapshot_id")
    if pivot_raw:
        return uuid.UUID(str(pivot_raw))
    # Both ann_new and ann_old are validated non-None by the caller
    # (evaluate_prediction_set); the ternary short-circuits before
    # dereferencing ann_old when ann_new is set.
    return ann_new.ontology_snapshot_id if ann_new else ann_old.ontology_snapshot_id  # type: ignore[union-attr]


def groundtruth_key_for(eval_set_id) -> str:
    """Storage key under which an EvaluationSet's ground-truth parquet lives."""
    return f"eval_groundtruth/{eval_set_id}/groundtruth.parquet"
