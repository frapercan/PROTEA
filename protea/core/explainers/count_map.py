"""A count map's rows explained on request, along the writer's own reading (ADR-D65).

``run_count_map`` writes compact rows (``prediction_score``: set, protein, terms and
scores) and no explanation per row. What its reading read of every target goes to
the artifact store instead, as the set's ``evidence_artifact``: the reading-inputs
file, one row per target and aspect (:data:`READING_INPUTS_SCHEMA`):

* ``aspect`` and ``accession``: which reading the row is;
* ``units``: the units the target carries (its row of :class:`Targets` ``units``);
* ``excluded_terms`` and ``excluded_states``: the term columns and the summed
  states of the donors its exclusion group takes out (its row of ``excluded``);
* ``excluded_count``: how many donors that group holds (``excluded_n``);
* ``denied_terms``: the term columns it is denied at the cut, its NOT terms and
  their descendants (its row of ``denied``).

Every column is a fact at the window's start (t0) and nothing later: the units are
the lexicon's or the families' at the cut, the states and the denials t0's own.

:func:`explain_target` reads the map the set's method pins (its ``count_map``
weights) and that target's rows of the file, rebuilds the target's one-row view
(:func:`protea.core.count_map.reading.one_target`) and reads it with the method's
depth through :func:`protea.core.count_map.reading.read`, the function the writer
read every target with. A target's rows depend on its own row alone, so the scores
come back bit for bit as written, in the writer's order, and each row's witness
(:func:`protea.core.count_map.reading.witness`) is the payload the writer stored
while it wrote one per row. The recomputed scores are checked against the stored
ones; on any difference the explanation is ``not available`` and the stored scores
are served alone.

The witness names the unit the reading picked among units of equal score, which no
score can check. So the file records the sha256 of the reading's own code
(:data:`READING_CODE_SHA256`, the bytes of :mod:`protea.core.count_map.reading`,
where the pick, the floor and :func:`~protea.core.count_map.reading.witness` live)
in its schema metadata, and a target is explained only when the running reading is
that code: under any other the answer is ``not available``, with the stored scores,
rather than a witness the writer may not have read. ``explained_by`` also names the
revisions the set recorded (``written_under``). A stored input that cannot be read
(deleted after a backup, or replaced) answers ``not available`` the same way; the
store is asked on every request whether it still holds each input, so a deleted file
is not served from the cache (:func:`_load`).

A set written before this (go_prediction rows and one ``prediction_explanation``
per row, the wide form) keeps its stored explanations, served as ``stored``.
"""

from __future__ import annotations

import hashlib
import io
import threading
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.count_map import reading as reading_code
from protea.core.count_map.reading import CountMap, Targets, one_target, read, witness
from protea.core.method_runtime.count_map import AspectMap, read_map
from protea.core.method_write import artifact_store, revisions_of
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The explainer's name, as an explanation's ``explained_by`` names it.
EXPLAINER = "count_map"
#: The reading-inputs file: one row per target and aspect (see the module docstring).
READING_INPUTS_SCHEMA = pa.schema(
    [
        ("aspect", pa.string()),
        ("accession", pa.string()),
        ("units", pa.list_(pa.int64())),
        ("excluded_terms", pa.list_(pa.int64())),
        ("excluded_states", pa.list_(pa.float64())),
        ("excluded_count", pa.float64()),
        ("denied_terms", pa.list_(pa.int64())),
    ]
)
#: The bytes of parsed maps and reading-inputs files a process keeps, newest first, by their
#: sha256. A full set's file is a few MB and a map tens of MB (INFERRED), so this holds the
#: few sets a page explains at once; one file larger than the cap is kept alone.
CACHED_BYTES = 256 << 20
#: The schema metadata key of the reading code's sha256 in the reading-inputs file.
READING_CODE_KEY = b"reading_code_sha256"

COMPUTED = "computed"
STORED = "stored"
NOT_AVAILABLE = "not available"


def reading_code_sha256() -> str:
    """The sha256 of the reading's code: the bytes of :mod:`protea.core.count_map.reading`."""
    return hashlib.sha256(Path(str(reading_code.__file__)).read_bytes()).hexdigest()


#: The running reading's code, as the writer records it and the explainer compares it.
READING_CODE_SHA256 = reading_code_sha256()


class NotACountMapSet(ValueError):
    """The set named is not a count map's, or is not there."""


@dataclass(frozen=True)
class ExplainedRow:
    """One row of a target: the term, its aspect, the stored score and its explanation."""

    go_id: str
    aspect: str
    score: float
    explanation: dict[str, Any] | None


@dataclass(frozen=True)
class ExplainedTarget:
    """A target's rows, how they were explained (``status``) and from which inputs."""

    prediction_set_id: str
    accession: str
    status: str
    explained_by: dict[str, Any]
    rows: tuple[ExplainedRow, ...] = field(default_factory=tuple)


def _rows_of(targets: Targets) -> Iterator[tuple[np.ndarray, ...]]:
    """Each target's row of the four matrices: units, excluded columns and states, denied."""
    units, excluded, denied = (m.tocsr() for m in (targets.units, targets.excluded, targets.denied))
    for i in range(units.shape[0]):
        u = slice(units.indptr[i], units.indptr[i + 1])
        e = slice(excluded.indptr[i], excluded.indptr[i + 1])
        d = slice(denied.indptr[i], denied.indptr[i + 1])
        yield units.indices[u], excluded.indices[e], excluded.data[e], denied.indices[d]


def reading_inputs_table(readings: list[tuple[str, Targets]], accessions: list[str]) -> pa.Table:
    """The reading-inputs file of one set: per aspect read (``readings``), a row per target."""
    columns: dict[str, list[Any]] = {name: [] for name in READING_INPUTS_SCHEMA.names}
    for aspect, targets in readings:
        for accession, (units, terms, states, denied), count in zip(
            accessions, _rows_of(targets), targets.excluded_n, strict=True
        ):
            columns["aspect"].append(aspect)
            columns["accession"].append(accession)
            columns["units"].append(units.astype(np.int64).tolist())
            columns["excluded_terms"].append(terms.astype(np.int64).tolist())
            columns["excluded_states"].append(np.asarray(states, dtype=np.float64).tolist())
            columns["excluded_count"].append(float(count))
            columns["denied_terms"].append(denied.astype(np.int64).tolist())
    schema = READING_INPUTS_SCHEMA.with_metadata({READING_CODE_KEY: READING_CODE_SHA256.encode()})
    return pa.table(columns, schema=schema)


_CACHE: OrderedDict[str, tuple[Any, int]] = OrderedDict()
_CACHE_LOCK = threading.Lock()


def _bytes_of(value: Any) -> int:
    """About how many bytes a parsed file holds: a table's buffers, or a map's arrays."""
    if isinstance(value, pa.Table):
        return int(value.nbytes)
    total = 0
    for found in value.values():
        counts = found.cmap.counts
        arrays = (counts.data, counts.indices, counts.indptr, found.cmap.carried)
        total += sum(a.nbytes for a in (*arrays, found.cmap.base_rate))
        total += sum(len(t) for t in found.terms)
    return total


def _cached(sha256: str, load: Callable[[], Any]) -> Any:
    """``load()`` kept by the sha256 of the bytes it parsed, within :data:`CACHED_BYTES`.

    The cache is shared by the threads of one process, so every read and change of it
    holds :data:`_CACHE_LOCK`; the load runs outside it, and two threads that load the
    same file at once keep one copy.
    """
    with _CACHE_LOCK:
        if sha256 in _CACHE:
            _CACHE.move_to_end(sha256)
            return _CACHE[sha256][0]
    value = load()
    with _CACHE_LOCK:
        _CACHE[sha256] = (value, _bytes_of(value))
        _CACHE.move_to_end(sha256)
        while len(_CACHE) > 1 and sum(size for _, size in _CACHE.values()) > CACHED_BYTES:
            _CACHE.popitem(last=False)
    return value


def _pinned_map(session: Session, pset: PredictionSet) -> ModelWeights:
    """The ``count_map`` weights the set's method pins, refused unless the pin names them."""
    method = pset.method
    pin = next((p for p in (method.pins if method else ()) if p.role == "count-map"), None)
    if pin is None:
        raise NotACountMapSet(f"prediction set {pset.id} is not a count map's: no count-map pin")
    for ref in pin.refs or ():
        table, _, rest = str(ref).partition(":")
        if table == "model_weights":
            weights = session.get(ModelWeights, uuid.UUID(rest))
            if weights is not None and weights.sha256 == pin.sha256:
                return weights
    raise NotACountMapSet(f"the count map pinned by set {pset.id} is not registered as pinned")


_STORED_SCORES = text(
    "SELECT t.go_id, t.aspect, u.score FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = :a"
)
_STORED_EXPLANATIONS = text(
    "SELECT t.go_id, t.aspect, p.method_score, e.payload FROM go_prediction p "
    "JOIN go_term t ON t.id = p.go_term_id "
    "LEFT JOIN prediction_explanation e ON e.prediction_set_id = p.prediction_set_id "
    "AND e.accession = p.protein_accession AND e.go_term_id = p.go_term_id "
    "WHERE p.prediction_set_id = :s AND p.protein_accession = :a "
    "ORDER BY p.method_score DESC, t.go_id"
)


def _recomputed(
    maps: dict[str, AspectMap], inputs: pa.Table, top: int | None
) -> list[ExplainedRow]:
    """The target's rows of every aspect, read as the writer read them, in its order."""
    out: list[ExplainedRow] = []
    by_aspect = {a: i for i, a in enumerate(inputs.column("aspect").to_pylist())}
    for aspect, found in maps.items():
        if aspect not in by_aspect:
            continue
        row = {k: v[0] for k, v in inputs.slice(by_aspect[aspect], 1).to_pydict().items()}
        cmap: CountMap = found.cmap
        targets = one_target(
            cmap.counts.shape,
            np.asarray(row["units"], dtype=np.int64),
            (
                np.asarray(row["excluded_terms"], dtype=np.int64),
                np.asarray(row["excluded_states"], dtype=np.float64),
                float(row["excluded_count"]),
            ),
            np.asarray(row["denied_terms"], dtype=np.int64),
        )
        rows = read(cmap, targets, top=top)
        for i in range(len(rows)):
            go_id = found.terms[int(rows.term[i])]
            out.append(ExplainedRow(go_id, aspect, float(rows.score[i]), witness(cmap, rows, i)))
    return out


def _not_a_target(accession: str) -> str:
    return f"{NOT_AVAILABLE}: {accession} is not a target the set read"


def _legacy(
    session: Session, pset: PredictionSet, accession: str
) -> tuple[str, list[ExplainedRow]]:
    """A wide set's rows of the target with the explanations it stored, or why they are not.

    A wide set names its targets by its rows only; a count map gives every target its
    prior's rows, so a protein without a row is not a target, answered as the compact
    form answers it. A row without its stored explanation leaves the target's
    explanation not available, with the stored scores, as a compact set's would be.
    """
    found = [
        ExplainedRow(str(g), str(a), float(s), w)
        for g, a, s, w in session.execute(_STORED_EXPLANATIONS, {"s": pset.id, "a": accession})
    ]
    if not found:
        return _not_a_target(accession), []
    missing = sum(1 for r in found if r.explanation is None)
    if missing:
        reason = f"{missing} of the target's {len(found)} rows hold no stored explanation"
        return f"{NOT_AVAILABLE}: {reason}", [
            ExplainedRow(r.go_id, r.aspect, r.score, None) for r in found
        ]
    return STORED, found


def _load(store: Any, uri: str, sha256: str, label: str, parse: Callable[[bytes], Any]) -> Any:
    """The file at ``uri`` checked against ``sha256`` and parsed, kept by its sha256.

    The store is asked on every request whether it still holds ``uri`` (one existence
    check, no read), so a file deleted after it was cached answers as a missing one and
    is never served from the cache. A file replaced in place is refused when it is next
    read from the store, its bytes no longer hashing to ``sha256``; until the cache drops
    it, the cache serves the bytes that were checked against that sha256.
    """
    if not store.exists(uri):
        raise FileNotFoundError(f"the {label} file {uri} is no longer in the artifact store")
    return _cached(sha256, lambda: parse(fetch_and_verify(store, uri, sha256, label)))


def _explained(
    session: Session, pset: PredictionSet, weights: ModelWeights, accession: str, store: Any
) -> tuple[str, list[ExplainedRow]]:
    """A compact set's target: its rows recomputed with their witnesses, or why they are not."""
    evidence = pset.meta["evidence_artifact"]
    stored = [
        ExplainedRow(str(g), str(a), float(s), None)
        for g, a, s in session.execute(_STORED_SCORES, {"s": pset.id, "a": accession})
    ]
    scores_only = sorted(stored, key=lambda r: (-r.score, r.go_id))
    try:
        maps = _load(
            store, weights.uri, weights.sha256, "count map", lambda b: read_map(io.BytesIO(b))
        )
        table = _load(
            store,
            evidence["uri"],
            evidence["sha256"],
            "reading inputs",
            lambda b: pq.read_table(io.BytesIO(b)),
        )
    except Exception as exc:  # any store's missing object, a digest mismatch, a bad file
        reason = f"a stored input could not be read ({type(exc).__name__}: {exc})"
        return f"{NOT_AVAILABLE}: {reason}", scores_only
    recorded = (table.schema.metadata or {}).get(READING_CODE_KEY, b"").decode()
    if recorded != READING_CODE_SHA256:
        reason = (
            f"the set was read by reading code {recorded or 'it did not record'}, and the "
            f"running reading is {READING_CODE_SHA256}"
        )
        return f"{NOT_AVAILABLE}: {reason}", scores_only
    mine = table.filter(pc.equal(table.column("accession"), accession))
    if mine.num_rows == 0:
        return _not_a_target(accession), scores_only
    method = pset.method
    if method is None:  # _pinned_map refused it already; the reading's depth is the method's
        raise NotACountMapSet(f"prediction set {pset.id} names no method")
    rows = _recomputed(maps, mine, method.recipe.get("top"))
    if sorted((r.go_id, r.score) for r in rows) != sorted((r.go_id, r.score) for r in stored):
        return f"{NOT_AVAILABLE}: the recomputed scores differ from the stored ones", scores_only
    return COMPUTED, rows


def explain_target(
    session: Session,
    prediction_set_id: uuid.UUID | str,
    accession: str,
    go_id: str | None = None,
    *,
    store: Any = None,
) -> ExplainedTarget:
    """One target's rows of a count map's set with their witnesses; one term's with ``go_id``.

    A compact set's (``meta.evidence_artifact``) are recomputed from the pinned map and
    the reading-inputs file, both checked against their sha256, and served ``computed``
    when every recomputed score equals the stored one; otherwise the stored scores are
    served with the status ``not available: <reason>``; so are they when an input cannot
    be read or the running reading is not the code the file records. A wide set's stored
    explanations are served ``stored``; a protein it holds no row of, or a row without its
    stored explanation, answers ``not available`` as a compact set does. ``store`` is the
    artifact store; the checkout's when None.
    """
    pset = session.get(PredictionSet, uuid.UUID(str(prediction_set_id)))
    if pset is None:
        raise NotACountMapSet(f"prediction set {prediction_set_id} not found")
    weights = _pinned_map(session, pset)
    evidence = (pset.meta or {}).get("evidence_artifact")
    if not evidence:
        status, rows = _legacy(session, pset, accession)
        by: dict[str, Any] = {"explainer": "prediction_explanation", "inputs": {}}
    else:
        status, rows = _explained(session, pset, weights, accession, store or artifact_store())
        by = {
            "explainer": EXPLAINER,
            "inputs": {"count_map": weights.sha256, "reading_inputs": evidence["sha256"]},
            "reading_code": READING_CODE_SHA256,
        }
    by["written_under"] = revisions_of(pset)
    picked = tuple(r for r in rows if go_id is None or r.go_id == go_id)
    return ExplainedTarget(str(pset.id), accession, status, by, picked)


__all__ = [
    "CACHED_BYTES",
    "COMPUTED",
    "EXPLAINER",
    "NOT_AVAILABLE",
    "READING_CODE_SHA256",
    "READING_INPUTS_SCHEMA",
    "STORED",
    "ExplainedRow",
    "ExplainedTarget",
    "NotACountMapSet",
    "explain_target",
    "reading_inputs_table",
]
