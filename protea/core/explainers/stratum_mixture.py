"""A stratum mixture's rows explained on request, along the writer's own code.

``apply_stratum_mixture`` writes compact rows (``prediction_score``) and no explanation
per row. Every fact its explanations are read from is already in the set's
``evidence_artifact``, one parquet row per written row: ``accession``, ``go_id``,
``stratum`` (the protein's leaf in the term's aspect, as
:func:`~protea.core.stratum_mixture.table.key_text` spells it), ``level``,
``top_member``, ``score`` (the written score), ``mixed_score`` (None for a row the
restoration added) and ``member_probabilities`` (each member's calibrated probability,
in the table's member order). The table the rows were mixed by is the one the set's
method pins (its ``stratum-mixture`` weights, whose document holds the table), and the
set's meta records the table's sha256 (``table_sha256``).

:func:`explain_target` reads that table and the target's rows of the parquet, both
checked against their sha256, and recomputes every row along the writer's code: the
mixed score and top member through :func:`~protea.core.stratum_mixture.mixed_scores`
and the payload through :func:`~protea.core.stratum_mixture.row_explanation`, the
function the writer explains every row with. The payload is the one the writer stored
per row in ``prediction_explanation`` before this module existed: ``{stratum, level,
weights, top_member}``. The recomputed mixed scores, levels, top members and strata
are checked against the ones the parquet records, and its scores against the stored
ones; on any difference the explanation is ``not available`` and the stored scores are
served alone. Nothing here is fitted: the table is the fit's, the probabilities are
the members' on the window, so nothing learned after the fitting windows' cut enters.

The mixed score is checked, but the top member among members of equal weighted
probability and the node a path reads are rules of the code, which no score can check.
So the parquet records the sha256 of the mixture's explaining code
(:data:`MIXTURE_CODE_SHA256`, over the bytes of :mod:`protea.core.stratum_mixture.apply`,
where :func:`~protea.core.stratum_mixture.explanation`, ``row_explanation`` and the top
member's rule live, of :mod:`protea.core.stratum_mixture.table`, where the node a path
reads, the weights' rendering and the stratum's spelling live, and of
:mod:`protea.core.operations.apply_stratum_mixture`, whose ``explained_rows`` picks the
score and the top member each row is explained with) in its schema metadata, and a target is explained only when the running code is that code; under any
other the answer is ``not available``, with the stored scores. A digest of those two
files, rather than the set's recorded revision, keeps explanations available across
deploys that leave the mixture's code untouched; the mix itself
(:func:`~protea.core.stratum_mixture.mix`) is covered by the mixed-score check.
``explained_by`` also names the revisions the set recorded (``written_under``). A stored
input that cannot be read (deleted after a backup, or replaced) answers ``not available``
the same way; the store is asked on every request whether it still holds each input, so
a deleted file is not served from the cache (:func:`_load`).

A set written before this (one ``prediction_explanation`` per row) keeps its stored
explanations, served as ``stored``.
"""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import threading
import uuid
from collections import OrderedDict
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy import text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import fetch_and_verify
from protea.core.explainers.count_map import (
    COMPUTED,
    NOT_AVAILABLE,
    STORED,
    ExplainedRow,
    ExplainedTarget,
)
from protea.core.method_write import artifact_store, revisions_of
from protea.core.stratum_mixture.apply import mixed_scores, row_explanation
from protea.core.stratum_mixture.table import MixtureTable, key_text
from protea.core.stratum_mixture.table import Path as LeafPath
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The explainer's name, as an explanation's ``explained_by`` names it.
EXPLAINER = "stratum_mixture"
#: The weights kind a mixture's method pins, and the role its pin carries.
WEIGHTS_KIND = "stratum_mixture_weights"
PIN_ROLE = "stratum-mixture"
#: The schema metadata key of the mixture code's sha256 in the set's evidence parquet.
MIXTURE_CODE_KEY = b"mixture_code_sha256"
#: The modules whose bytes the mixture code's sha256 covers (see the module docstring),
#: found without importing them: the apply operation imports this module.
MIXTURE_CODE_MODULES = (
    "protea.core.stratum_mixture.apply",
    "protea.core.stratum_mixture.table",
    "protea.core.operations.apply_stratum_mixture",
)
#: The bytes of parsed tables and evidence files a process keeps, newest first, by their
#: sha256. A full set's evidence is 27-28 MB and a table about 90 KB, so this holds the
#: few sets a page explains at once; one file larger than the cap is kept alone.
CACHED_BYTES = 256 << 20


def mixture_code_sha256() -> str:
    """The sha256 of the mixture's explaining code: each module's name and bytes, in order."""
    digest = hashlib.sha256()
    for name in MIXTURE_CODE_MODULES:
        spec = importlib.util.find_spec(name)
        if spec is None or spec.origin is None:
            raise ImportError(f"the mixture's code module {name} cannot be found")
        digest.update(name.encode() + b"\0")
        digest.update(Path(spec.origin).read_bytes())
    return digest.hexdigest()


#: The running mixture code, as the writer records it and the explainer compares it.
MIXTURE_CODE_SHA256 = mixture_code_sha256()


class NotAMixtureSet(ValueError):
    """The set named is not a stratum mixture's, or is not there."""


class _Differs(ValueError):
    """The recomputation does not give back what the writer recorded."""


_CACHE: OrderedDict[str, tuple[Any, int]] = OrderedDict()
_CACHE_LOCK = threading.Lock()


def _cached(sha256: str, load: Callable[[], tuple[Any, int]]) -> Any:
    """``load()``'s value kept by the sha256 of the bytes it parsed, within :data:`CACHED_BYTES`.

    ``load`` returns the value and about how many bytes it holds. Every read and change
    of the cache holds :data:`_CACHE_LOCK`; the load runs outside it, and two threads
    that load the same file at once keep one copy.
    """
    with _CACHE_LOCK:
        if sha256 in _CACHE:
            _CACHE.move_to_end(sha256)
            return _CACHE[sha256][0]
    value, size = load()
    with _CACHE_LOCK:
        _CACHE[sha256] = (value, size)
        _CACHE.move_to_end(sha256)
        while len(_CACHE) > 1 and sum(held for _, held in _CACHE.values()) > CACHED_BYTES:
            _CACHE.popitem(last=False)
    return value


def _parsed_table(blob: bytes) -> tuple[MixtureTable, int]:
    return MixtureTable.from_document(json.loads(blob)["table"]), len(blob)


def _parsed_evidence(blob: bytes) -> tuple[pa.Table, int]:
    found = pq.read_table(io.BytesIO(blob))
    return found, int(found.nbytes)


def _load(
    store: Any, uri: str, sha256: str, label: str, parse: Callable[[bytes], tuple[Any, int]]
) -> Any:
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


def _pinned_table(session: Session, pset: PredictionSet) -> ModelWeights:
    """The mixture weights the set's method pins, refused unless the pin names them."""
    method = pset.method
    pin = next((p for p in (method.pins if method else ()) if p.role == PIN_ROLE), None)
    if pin is None:
        raise NotAMixtureSet(f"prediction set {pset.id} is not a stratum mixture's: no pin")
    for ref in pin.refs or ():
        kind, _, rest = str(ref).partition(":")
        if kind == "model_weights":
            weights = session.get(ModelWeights, uuid.UUID(rest))
            if weights is not None and weights.sha256 == pin.sha256:
                if weights.kind != WEIGHTS_KIND:
                    raise NotAMixtureSet(f"the weights pinned by set {pset.id} are not a mixture")
                return weights
    raise NotAMixtureSet(f"the mixture pinned by set {pset.id} is not registered as pinned")


_STORED_SCORES = text(
    "SELECT t.go_id, t.aspect, u.score FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = :a"
)
_STORED_EXPLANATIONS = text(
    "SELECT t.go_id, t.aspect, u.score, e.payload FROM prediction_score s "
    "CROSS JOIN LATERAL unnest(s.go_term_ids, s.scores) AS u(go_term_id, score) "
    "JOIN go_term t ON t.id = u.go_term_id "
    "LEFT JOIN prediction_explanation e ON e.prediction_set_id = s.prediction_set_id "
    "AND e.accession = s.protein_accession AND e.go_term_id = u.go_term_id "
    "WHERE s.prediction_set_id = :s AND s.protein_accession = :a"
)
_HOLDS_STORED_EXPLANATIONS = text(
    "SELECT EXISTS (SELECT 1 FROM prediction_explanation WHERE prediction_set_id = :s)"
)


def _ordered(rows: list[ExplainedRow]) -> list[ExplainedRow]:
    return sorted(rows, key=lambda r: (-r.score, r.go_id))


def _not_a_target(accession: str) -> str:
    return f"{NOT_AVAILABLE}: {accession} is not a target the set read"


def _legacy(
    session: Session, pset: PredictionSet, accession: str
) -> tuple[str, list[ExplainedRow]]:
    """A set written with one explanation per row: the target's rows with the ones it stored."""
    found = _ordered(
        [
            ExplainedRow(str(g), str(a), float(s), w)
            for g, a, s, w in session.execute(_STORED_EXPLANATIONS, {"s": pset.id, "a": accession})
        ]
    )
    if not found:
        return _not_a_target(accession), []
    missing = sum(1 for r in found if r.explanation is None)
    if missing:
        reason = f"{missing} of the target's {len(found)} rows hold no stored explanation"
        return f"{NOT_AVAILABLE}: {reason}", [
            ExplainedRow(r.go_id, r.aspect, r.score, None) for r in found
        ]
    return STORED, found


def _path_of(stratum: str) -> LeafPath:
    """A leaf path from its spelling, ``"NK:MFO|30-60|<=512"``, refused unless it spells back."""
    cell, *bands = stratum.split("|")
    category, _, aspect = cell.partition(":")
    if len(bands) != 2:
        raise _Differs(f"stratum {stratum!r} is not a leaf")
    path: LeafPath = (category, aspect, bands[0], bands[1])
    if key_text(path) != stratum:
        raise _Differs(f"stratum {stratum!r} does not spell back as {key_text(path)!r}")
    return path


def recomputed_payloads(table: MixtureTable, rows: pa.Table) -> list[tuple[str, float, Any]]:
    """Each evidence row's (go_id, written score, payload), recomputed along the writer's code.

    Refused (:class:`ValueError`) when a recomputed mixed score, level, top member or
    stratum is not the one the row records.
    """
    found = rows.to_pydict()
    paths = [_path_of(str(s)) for s in found["stratum"]]
    probabilities = found["member_probabilities"]
    mixed_at = [i for i, p in enumerate(probabilities) if p is not None]
    distinct = sorted({paths[i] for i in mixed_at})
    index = {path: i for i, path in enumerate(distinct)}
    matrix = np.asarray([probabilities[i] for i in mixed_at], dtype=np.float64).reshape(
        len(mixed_at), len(table.members)
    )
    mixed = mixed_scores(
        table, matrix, distinct, np.asarray([index[paths[i]] for i in mixed_at], dtype=np.int64)
    )
    row_of = {i: j for j, i in enumerate(mixed_at)}
    out: list[tuple[str, float, Any]] = []
    for i, path in enumerate(paths):
        score = float(found["score"][i])
        recorded = found["mixed_score"][i]
        j = row_of.get(i)
        if j is None:
            if recorded is not None:
                raise _Differs(f"row {i} records a mixed score and no member probabilities")
            node, mixed_score, top = table.node_for(path), None, None
        else:
            node, mixed_score = int(mixed.nodes[j]), float(mixed.scores[j])
            top = int(mixed.top_members[j])
            if recorded is None or mixed_score != float(recorded):
                raise _Differs(f"row {i}'s recomputed mixed score differs from the recorded one")
        payload = row_explanation(table, path, node, mixed_score, score, top)
        said = (payload["stratum"], payload["level"], payload["top_member"])
        if said != (found["stratum"][i], found["level"][i], found["top_member"][i]):
            raise _Differs(f"row {i}'s recomputed stratum, level or top member differs")
        out.append((str(found["go_id"][i]), score, payload))
    return out


def _explained(
    session: Session, pset: PredictionSet, weights: ModelWeights, accession: str, store: Any
) -> tuple[str, list[ExplainedRow]]:
    """A compact set's target: its rows recomputed with their explanations, or why they are not."""
    stored = _ordered(
        [
            ExplainedRow(str(g), str(a), float(s), None)
            for g, a, s in session.execute(_STORED_SCORES, {"s": pset.id, "a": accession})
        ]
    )
    meta = pset.meta or {}
    evidence = meta.get("evidence_artifact")
    if not evidence:
        return f"{NOT_AVAILABLE}: the set records no evidence artifact", stored
    try:
        table = _load(store, weights.uri, weights.sha256, "mixture weights", _parsed_table)
        facts = _load(
            store, evidence["uri"], evidence["sha256"], "mixture evidence", _parsed_evidence
        )
    except Exception as exc:  # any store's missing object, a digest mismatch, a bad file
        reason = f"a stored input could not be read ({type(exc).__name__}: {exc})"
        return f"{NOT_AVAILABLE}: {reason}", stored
    if table.sha256 != meta.get("table_sha256"):
        return f"{NOT_AVAILABLE}: the pinned table is not the one the set records", stored
    held = facts.schema.metadata or {}
    recorded = held.get(MIXTURE_CODE_KEY, b"").decode()
    if recorded != MIXTURE_CODE_SHA256:
        reason = (
            f"the set was explained by mixture code {recorded or 'it did not record'}, and the "
            f"running mixture code is {MIXTURE_CODE_SHA256}"
        )
        return f"{NOT_AVAILABLE}: {reason}", stored
    if held.get(b"members", b"").decode() != ",".join(table.members):
        return f"{NOT_AVAILABLE}: the evidence's members are not the table's", stored
    mine = facts.filter(pc.equal(facts.column("accession"), accession))
    if mine.num_rows == 0 and not stored:
        return _not_a_target(accession), stored
    try:
        recomputed = recomputed_payloads(table, mine)
    except Exception as exc:  # a row the writer's code does not give back
        reason = f"the recomputation differs from the evidence ({type(exc).__name__}: {exc})"
        return f"{NOT_AVAILABLE}: {reason}", stored
    written = sorted((r.go_id, r.score) for r in stored)
    if sorted((go_id, score) for go_id, score, _ in recomputed) != written:
        return f"{NOT_AVAILABLE}: the evidence's scores differ from the stored ones", stored
    payload_of = {go_id: payload for go_id, _, payload in recomputed}
    return COMPUTED, [ExplainedRow(r.go_id, r.aspect, r.score, payload_of[r.go_id]) for r in stored]


def explain_target(
    session: Session,
    prediction_set_id: uuid.UUID | str,
    accession: str,
    go_id: str | None = None,
    *,
    store: Any = None,
) -> ExplainedTarget:
    """One target's rows of a mixture's set with their explanations; one term's with ``go_id``.

    A set written without explanation rows has them recomputed from the pinned table and
    the evidence parquet, both checked against their sha256, and served ``computed`` when
    the recomputation gives back every fact the parquet records and its scores are the
    stored ones; otherwise the stored scores are served with the status
    ``not available: <reason>``; so are they when an input cannot be read or the running
    mixture code is not the code the parquet records. A set written with one explanation
    per row has them served ``stored``; a protein it holds no row of answers
    ``not available`` as the other form does. Rows come highest score first. ``store`` is
    the artifact store; the checkout's when None.
    """
    pset = session.get(PredictionSet, uuid.UUID(str(prediction_set_id)))
    if pset is None:
        raise NotAMixtureSet(f"prediction set {prediction_set_id} not found")
    weights = _pinned_table(session, pset)
    by: dict[str, Any]
    if session.execute(_HOLDS_STORED_EXPLANATIONS, {"s": pset.id}).scalar_one():
        status, rows = _legacy(session, pset, accession)
        by = {"explainer": "prediction_explanation", "inputs": {}}
    else:
        status, rows = _explained(session, pset, weights, accession, store or artifact_store())
        evidence = (pset.meta or {}).get("evidence_artifact") or {}
        by = {
            "explainer": EXPLAINER,
            "inputs": {"mixture_weights": weights.sha256, "evidence": evidence.get("sha256")},
            "mixture_code": MIXTURE_CODE_SHA256,
        }
    by["written_under"] = revisions_of(pset)
    picked = tuple(r for r in rows if go_id is None or r.go_id == go_id)
    return ExplainedTarget(str(pset.id), accession, status, by, picked)


__all__ = [
    "CACHED_BYTES",
    "EXPLAINER",
    "MIXTURE_CODE_KEY",
    "MIXTURE_CODE_SHA256",
    "NotAMixtureSet",
    "explain_target",
    "mixture_code_sha256",
    "recomputed_payloads",
]
