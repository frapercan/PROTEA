"""A router's rows explained on request, along the writer's own code and its own booster.

``apply_stratum_router`` writes compact rows (``prediction_score``) and no explanation per row.
Every fact its explanations are read from is already in the set's ``evidence_artifact``, one
parquet row per written row: ``accession``, ``go_id``, ``leading_member``, ``score`` (the written
score), ``routed_score`` (None for a row the restoration added) and ``member_probabilities``
(each member's calibrated probability, in the fit's member order), with the members, the sha256
of the router's explaining code (:data:`ROUTER_CODE_SHA256`), the LightGBM version that scored
the rows and the sha256 of the booster that scored them in its schema metadata. The booster is
the one the fit registered over every fitting row, named in the weights document the set's method
pins (its ``stratum-router`` weights) and recorded in the set's meta under ``input_artifacts``.

:func:`explain_target` reads the weights document, that booster and the target's rows of the
parquet, each checked against its sha256, and recomputes every row along the writer's code: the
row's columns through the fit's own :func:`~protea.core.stratum_router.features`, the routed
score through :func:`~protea.core.stratum_router.routed_scores` and the payload through
:func:`~protea.core.stratum_router.row_explanation`, the function the writer explains every row
with. The recomputed routed scores and leading members are checked against the ones the parquet
records, and its scores against the stored ones; on any difference the explanation is ``not
available`` and the stored scores are served alone. Nothing here is fitted: the booster is the
fit's and the probabilities are the members' on the window, so nothing learned after the fitting
windows' cut enters.

What a row says, and what it cannot. A mixture names the weights that mixed it, because its
score IS a weighted sum. A router's score is a tree ensemble's, so there is no weight and no
member contribution that adds up to it. The row names instead the booster's input row (each
member's probability and the shape of that vector), the score the booster gave it, the member
whose probability was the largest, and, member by member, the score the same booster gives the
same row with that member muted, with the member whose muting lowers it most named as the one
the row is answered from (:mod:`protea.core.stratum_router.apply`). The muted scores are not a
decomposition and nothing is attributed by subtracting them. The per-feature attribution a tree
model does admit, LightGBM's ``pred_contrib`` (log-odds contributions that sum with the base
value to the raw margin), is NOT stored by the writer and is not served here either: it is
exactly recomputable from the stored member vector and the pinned booster, which is why storing
it would be storing a function of what is already stored, at one more float per member and per
row of a written set.

The routed score is checked, but the leading member among members of equal probability, the
muting rule and the choice of which vector each row is explained with are rules of the code,
which no score can check. So the parquet records the sha256 of the router's explaining code
(:data:`ROUTER_CODE_SHA256`, over the bytes of :mod:`protea.core.stratum_router.columns`, where the
columns and their order live, of :mod:`protea.core.stratum_router.apply`, where the explanation,
the leading member and the muting live, and of
:mod:`protea.core.operations.apply_stratum_router`, whose ``explained_rows`` picks the score and
the vector each row is explained with), and a target is explained only when the running code is
that code; under any other the answer is ``not available``, with the stored scores. The LightGBM
version is recorded and checked beside it, which is the one guard this explainer needs and the
mixture does not: the numbers come from the library rather than from our bytes, so the library's
version is part of the explaining code, and an upgrade that moves the last bits of a prediction
says so instead of only differing.

A set written before this (one ``prediction_explanation`` per row) keeps its stored
explanations, served as ``stored``, through the shared reader the mixture reads them with.
"""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from protea.core.explainers.shared import (
    COMPUTED,
    HOLDS_STORED_EXPLANATIONS,
    NOT_AVAILABLE,
    STORED,
    ExplainedRow,
    ExplainedTarget,
    load_checked,
    not_a_target,
    not_available,
    stored_explanations_target,
    stored_rows,
)
from protea.core.method_write import artifact_store, revisions_of
from protea.core.stratum_router import (
    column_names,
    features,
    muted_explanation,
    muted_scores,
    routed_scores,
    row_explanation,
)
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet

#: The explainer's name, as an explanation's ``explained_by`` names it.
EXPLAINER = "stratum_router"
#: The weights kind a router's method pins, and the role its pin carries.
WEIGHTS_KIND = "stratum_router_weights"
PIN_ROLE = "stratum-router"
#: The name the apply records the booster it read under, in the set's ``input_artifacts``.
BOOSTER_ARTIFACT = "booster_over_every_fitting_row"
#: The schema metadata keys of the router code's sha256, of the booster that scored the rows
#: and of the LightGBM version that scored them, in the set's evidence parquet.
ROUTER_CODE_KEY = b"router_code_sha256"
BOOSTER_KEY = b"booster_sha256"
LIGHTGBM_KEY = b"lightgbm_version"
#: The modules whose bytes the router code's sha256 covers (see the module docstring), found
#: without importing them: the apply operation imports this module.
#: The modules whose bytes decide what a stored row says. The FIT is deliberately not among
#: them: changing how the boosters are trained cannot change what any row already written says,
#: and digesting it would invalidate every stored explanation for a change to, say, the shape
#: block's defaults. This is the mixture's rule too, which digests its apply and its table and
#: not its fit.
ROUTER_CODE_MODULES = (
    "protea.core.stratum_router.columns",
    "protea.core.stratum_router.apply",
    "protea.core.operations.apply_stratum_router",
)


def router_code_sha256() -> str:
    """The sha256 of the router's explaining code: each module's name and bytes, in order."""
    digest = hashlib.sha256()
    for name in ROUTER_CODE_MODULES:
        spec = importlib.util.find_spec(name)
        if spec is None or spec.origin is None:
            raise ImportError(f"the router's code module {name} cannot be found")
        digest.update(name.encode() + b"\0")
        digest.update(Path(spec.origin).read_bytes())
    return digest.hexdigest()


#: The running router code, as the writer records it and the explainer compares it.
ROUTER_CODE_SHA256 = router_code_sha256()


class NotARouterSet(ValueError):
    """The set named is not a router's, or is not there."""


class _Differs(ValueError):
    """The recomputation does not give back what the writer recorded."""


def _parsed_document(blob: bytes) -> tuple[dict[str, Any], int]:
    document: dict[str, Any] = json.loads(blob)
    return document, len(blob)


def _parsed_model_text(blob: bytes) -> tuple[str, int]:
    """The booster's model TEXT, which is what the cache keeps.

    A :class:`lightgbm.Booster` is C++ state and the cache is shared by the threads of one
    process, so the text is cached and the booster is built per request from it, which is
    milliseconds for a fit of a few hundred rounds.
    """
    return blob.decode(), len(blob)


def _parsed_evidence(blob: bytes) -> tuple[pa.Table, int]:
    found = pq.read_table(io.BytesIO(blob))
    return found, int(found.nbytes)


def _pinned_boosters(session: Session, pset: PredictionSet) -> ModelWeights:
    """The router weights the set's method pins, refused unless the pin names them."""
    method = pset.method
    pin = next((p for p in (method.pins if method else ()) if p.role == PIN_ROLE), None)
    if pin is None:
        raise NotARouterSet(f"prediction set {pset.id} is not a router's: no pin")
    for ref in pin.refs or ():
        kind, _, rest = str(ref).partition(":")
        if kind == "model_weights":
            weights = session.get(ModelWeights, uuid.UUID(rest))
            if weights is not None and weights.sha256 == pin.sha256:
                if weights.kind != WEIGHTS_KIND:
                    raise NotARouterSet(f"the weights pinned by set {pset.id} are not a router's")
                return weights
    raise NotARouterSet(f"the router pinned by set {pset.id} is not registered as pinned")


@dataclass(frozen=True)
class _Inputs:
    """The three files a router's explanation is recomputed from, each checked by its sha256."""

    document: dict[str, Any]
    model: dict[str, Any]
    booster: lgb.Booster
    facts: pa.Table
    members: tuple[str, ...]


def _read_inputs(store: Any, weights: ModelWeights, evidence: Mapping[str, Any]) -> _Inputs:
    """The weights document, the booster over every fitting row and the set's evidence."""
    document = load_checked(store, weights.uri, weights.sha256, "router weights", _parsed_document)
    model = document["boosters"]["full"]
    text = load_checked(store, model["uri"], model["sha256"], "router model", _parsed_model_text)
    facts = load_checked(
        store, evidence["uri"], evidence["sha256"], "router evidence", _parsed_evidence
    )
    members = tuple(str(label) for label in document["record"]["members"])
    return _Inputs(document, model, lgb.Booster(model_str=text), facts, members)


def recorded_booster(meta: Mapping[str, Any]) -> dict[str, Any]:
    """The booster the set records having read, among its ``input_artifacts``.

    Empty when the set records none, or records the name twice, which is the same answer to
    the question this is asked for: the set does not say which booster scored its rows.
    """
    found = [
        entry
        for entry in (meta.get("input_artifacts") or ())
        if entry.get("name") == BOOSTER_ARTIFACT
    ]
    return dict(found[0]) if len(found) == 1 else {}


def _disagreement(meta: Mapping[str, Any], inputs: _Inputs) -> str | None:
    """Why these inputs cannot explain this set, or None when they can.

    The booster the set recorded reading must be the one the pinned document names (the
    router's analogue of the mixture's ``table_sha256`` check), the evidence must name the
    members the document records, and the code and the library that wrote the numbers must be
    the running ones.
    """
    if recorded_booster(meta).get("sha256") != inputs.model["sha256"]:
        return "the pinned booster is not the one the set records"
    held = inputs.facts.schema.metadata or {}
    code = held.get(ROUTER_CODE_KEY, b"").decode()
    if code != ROUTER_CODE_SHA256:
        return (
            f"the set was explained by router code {code or 'it did not record'}, and the "
            f"running router code is {ROUTER_CODE_SHA256}"
        )
    if held.get(b"members", b"").decode() != ",".join(inputs.members):
        return "the evidence's members are not the document's"
    if held.get(BOOSTER_KEY, b"").decode() != inputs.model["sha256"]:
        return "the evidence was written from another booster than the pinned one"
    version = held.get(LIGHTGBM_KEY, b"").decode()
    if version != lgb.__version__:
        return (
            f"the set's rows were scored by LightGBM {version or 'it did not record'}, and the "
            f"running LightGBM is {lgb.__version__}"
        )
    if inputs.booster.feature_name() != list(column_names(inputs.members)):
        return "the pinned booster does not read this fit's members in this fit's order"
    return None


def recomputed_payloads(
    booster: lgb.Booster, members: tuple[str, ...], rows: pa.Table, model: Mapping[str, Any]
) -> list[tuple[str, float, Any]]:
    """Each evidence row's (go_id, written score, payload), recomputed along the writer's code.

    ``model`` is the pinned document's entry for the booster, which the payload names so a row
    says which model scored it. Refused (:class:`ValueError`) when a recomputed routed score or
    leading member is not the one the row records.
    """
    found = rows.to_pydict()
    probabilities = found["member_probabilities"]
    scored_at = [i for i, p in enumerate(probabilities) if p is not None]
    matrix = np.asarray([probabilities[i] for i in scored_at], dtype=np.float64).reshape(
        len(scored_at), len(members)
    )
    columns = features(matrix)
    routed = routed_scores(booster, columns)
    muted = muted_scores(booster, matrix)
    row_of = {i: j for j, i in enumerate(scored_at)}
    read = {"sha256": model["sha256"], "rows_trained": model.get("rows_trained")}
    out: list[tuple[str, float, Any]] = []
    for i in range(rows.num_rows):
        score = float(found["score"][i])
        recorded = found["routed_score"][i]
        j = row_of.get(i)
        if j is None and recorded is not None:
            raise _Differs(f"row {i} records a routed score and no member probabilities")
        routed_score = None if j is None else float(routed[j])
        if j is not None and (recorded is None or routed_score != float(recorded)):
            raise _Differs(f"row {i}'s recomputed routed score differs from the recorded one")
        payload = {
            **row_explanation(
                members, None if j is None else [float(v) for v in columns[j]], routed_score, score
            ),
            **muted_explanation(
                members, routed_score, None if j is None else [float(v) for v in muted[j]], score
            ),
            "booster": read,
        }
        if payload["leading_member"] != found["leading_member"][i]:
            raise _Differs(f"row {i}'s recomputed leading member differs from the recorded one")
        out.append((str(found["go_id"][i]), score, payload))
    return out


def _explained(
    pset: PredictionSet,
    weights: ModelWeights,
    accession: str,
    store: Any,
    stored: list[ExplainedRow],
) -> tuple[str, list[ExplainedRow]]:
    """A compact set's target: its rows recomputed with their explanations, or why they are not.

    ``stored`` is the target's stored scores, highest first.
    """
    meta = pset.meta or {}
    evidence = meta.get("evidence_artifact")
    if not evidence:
        return not_available("the set records no evidence artifact"), stored
    try:
        inputs = _read_inputs(store, weights, evidence)
    except Exception as exc:  # any store's missing object, a digest mismatch, a bad file
        reason = f"a stored input could not be read ({type(exc).__name__}: {exc})"
        return not_available(reason), stored
    refused = _disagreement(meta, inputs)
    if refused is not None:
        return not_available(refused), stored
    # One vectorised pass over the cached evidence's accession column, as the mixture's is.
    facts = inputs.facts
    mine = facts.filter(pc.equal(facts.column("accession"), accession))
    if mine.num_rows == 0 and not stored:
        return not_a_target(accession), stored
    try:
        recomputed = recomputed_payloads(inputs.booster, inputs.members, mine, inputs.model)
    except Exception as exc:  # a row the writer's code does not give back
        reason = f"the recomputation differs from the evidence ({type(exc).__name__}: {exc})"
        return not_available(reason), stored
    written = sorted((r.go_id, r.score) for r in stored)
    if sorted((go_id, score) for go_id, score, _ in recomputed) != written:
        return not_available("the evidence's scores differ from the stored ones"), stored
    payload_of = {go_id: payload for go_id, _, payload in recomputed}
    return COMPUTED, [ExplainedRow(r.go_id, r.aspect, r.score, payload_of[r.go_id]) for r in stored]


def explain_target(
    session: Session,
    prediction_set_id: uuid.UUID | str,
    accession: str,
    go_id: str | None = None,
    *,
    store: Any = None,
    stored: list[ExplainedRow] | None = None,
) -> ExplainedTarget:
    """One target's rows of a router's set with their explanations; one term's with ``go_id``.

    A set written without explanation rows has them recomputed from the pinned booster and the
    evidence parquet, both checked against their sha256, and served ``computed`` when the
    recomputation gives back every fact the parquet records and its scores are the stored ones;
    otherwise the stored scores are served with the status ``not available: <reason>``; so are
    they when an input cannot be read, or the running router code or LightGBM is not the one the
    parquet records. A set written with one explanation per row has them served ``stored``; a
    protein it holds no row of answers ``not available`` as the other form does. Rows come
    highest score first. ``store`` is the artifact store; the checkout's when None. ``stored``
    is the target's stored scores, when the caller has read them already (every term, highest
    first); read here when None.
    """
    pset = session.get(PredictionSet, uuid.UUID(str(prediction_set_id)))
    if pset is None:
        raise NotARouterSet(f"prediction set {prediction_set_id} not found")
    weights = _pinned_boosters(session, pset)
    by: dict[str, Any]
    if session.execute(HOLDS_STORED_EXPLANATIONS, {"s": pset.id}).scalar_one():
        status, rows = stored_explanations_target(session, pset.id, accession)
        by = {"explainer": "prediction_explanation", "inputs": {}}
    else:
        scores = stored if stored is not None else stored_rows(session, pset.id, accession)
        status, rows = _explained(pset, weights, accession, store or artifact_store(), scores)
        meta = pset.meta or {}
        evidence = meta.get("evidence_artifact") or {}
        by = {
            "explainer": EXPLAINER,
            "inputs": {
                "router_weights": weights.sha256,
                "booster": recorded_booster(meta).get("sha256"),
                "evidence": evidence.get("sha256"),
            },
            "router_code": ROUTER_CODE_SHA256,
            "lightgbm": lgb.__version__,
        }
    by["written_under"] = revisions_of(pset)
    picked = tuple(r for r in rows if go_id is None or r.go_id == go_id)
    return ExplainedTarget(str(pset.id), accession, status, by, picked)


__all__ = [
    "BOOSTER_ARTIFACT",
    "BOOSTER_KEY",
    "COMPUTED",
    "EXPLAINER",
    "LIGHTGBM_KEY",
    "NOT_AVAILABLE",
    "PIN_ROLE",
    "ROUTER_CODE_KEY",
    "ROUTER_CODE_SHA256",
    "STORED",
    "WEIGHTS_KIND",
    "NotARouterSet",
    "explain_target",
    "recomputed_payloads",
    "recorded_booster",
    "router_code_sha256",
]
