"""Explainers: a set's rows explained on request from the inputs its meta names.

One module per method family; each recomputes a row's explanation together with its
score along the writer's own code, so a writer need not store an explanation per row.

The registry (:data:`EXPLAINERS`) picks one explainer per set. The set's meta says who
wrote it: ``meta.algorithm`` is ``native_method`` for a method run inside the platform,
and ``meta.method`` names that method (its short name). The method's pins say which
family it is: a count map's method pins its map (role ``count-map``), a stratum
mixture's its table (role ``stratum-mixture``) and a router's its boosters (role
``stratum-router``). Each explainer reads only the inputs the
set's meta and its method's pins name, checks their sha256, and recomputes the scores
with the explanations; it answers ``not available: <reason>`` when an input is missing
or a recomputed score differs from the stored one, and serves a set written with one
explanation per row (``prediction_explanation``) as ``stored``.

:func:`explain` answers any set. A kind without an explainer serves the explanations a
set written with one explanation per row stored (``stored``), and otherwise scores
only, with the status :data:`NO_EXPLAINER`.
"""

from __future__ import annotations

import importlib
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.explainers.shared import (
    COMPUTED,
    NOT_AVAILABLE,
    STORED,
    ExplainedRow,
    ExplainedTarget,
    not_available,
)
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.prediction_explanation import PredictionExplanation

#: The ``meta.algorithm`` of a set a method run inside the platform wrote.
NATIVE_ALGORITHM = "native_method"
#: The status of every row of a kind no explainer is registered for.
NO_EXPLAINER = not_available("no explainer for this kind")
#: The status of a row of a set written with stored explanations that holds none.
NO_STORED_EXPLANATION = not_available("the row holds no stored explanation")


@dataclass(frozen=True)
class Asked:
    """What an explainer is handed besides the target: the store, and the stored scores.

    ``stored`` is the target's every stored score of the compact form (highest first)
    when the caller read them, so the explainer does not read them again; None
    otherwise. ``store`` is the artifact store; the checkout's when None.
    """

    store: Any = None
    stored: list[ExplainedRow] | None = None


@dataclass(frozen=True)
class Explainer:
    """One method family's explainer: the pin role that marks the family and its module.

    The module is imported on first use: the writers import their explainer's module,
    so the registry imports none of them at its own import.
    """

    name: str
    pin_role: str
    module: str

    def explain_target(
        self,
        session: Session,
        prediction_set_id: uuid.UUID | str,
        accession: str,
        go_id: str | None,
        asked: Asked,
    ) -> ExplainedTarget:
        """The module's ``explain_target`` for one target of one set."""
        found = importlib.import_module(self.module)
        return found.explain_target(
            session, prediction_set_id, accession, go_id, store=asked.store, stored=asked.stored
        )


#: Every registered explainer. Deploy 20 adds the co-annotation, homology, term
#: frequency, supervised head, calibration, calibrated maximum, coverage guarantee and
#: trees explainers.
EXPLAINERS: tuple[Explainer, ...] = (
    Explainer("count_map", "count-map", "protea.core.explainers.count_map"),
    Explainer("stratum_mixture", "stratum-mixture", "protea.core.explainers.stratum_mixture"),
    Explainer("stratum_router", "stratum-router", "protea.core.explainers.stratum_router"),
)


def explainer_for(pset: PredictionSet) -> Explainer | None:
    """The explainer of the set's kind, or None when no explainer is registered for it.

    Only a set a native method wrote has one: ``meta.algorithm`` is
    :data:`NATIVE_ALGORITHM` and ``meta.method`` is the short name of the method the set
    names, whose pins carry the family's role.
    """
    meta = pset.meta or {}
    method = pset.method
    if meta.get("algorithm") != NATIVE_ALGORITHM or method is None:
        return None
    if meta.get("method") != method.short_name:
        return None
    roles = {pin.role for pin in method.pins}
    return next((e for e in EXPLAINERS if e.pin_role in roles), None)


def _stored_explanations(
    session: Session, prediction_set_id: uuid.UUID, accession: str
) -> dict[str, dict[str, Any]]:
    """go_id -> the explanation a set stored for one protein's row; empty when none.

    Keyed by the term's go_id, never by ``go_term_id``: the surrogate is per snapshot.
    """
    found = session.execute(
        select(GOTerm.go_id, PredictionExplanation.payload)
        .join(GOTerm, GOTerm.id == PredictionExplanation.go_term_id)
        .where(
            PredictionExplanation.prediction_set_id == prediction_set_id,
            PredictionExplanation.accession == accession,
        )
    ).all()
    return {str(go_id): payload for go_id, payload in found}


def explain(
    session: Session,
    pset: PredictionSet,
    accession: str,
    rows: list[tuple[str, str, float]],
    go_id: str | None = None,
    asked: Asked | None = None,
) -> ExplainedTarget:
    """One target of any set explained: by its kind's explainer, or what the set stored.

    ``rows`` are the target's (go_id, aspect, stored score) as the caller read them; a
    kind without an explainer answers them, with the explanations the set stored for
    them (``stored``) or with none (:data:`NO_EXPLAINER`). ``asked`` is handed to the
    explainer: the store and the stored scores (:class:`Asked`); the checkout's store
    and none when None.
    """
    chosen = explainer_for(pset)
    if chosen is not None:
        return chosen.explain_target(session, pset.id, accession, go_id, asked or Asked())
    picked = [r for r in rows if go_id is None or r[0] == go_id]
    stored = _stored_explanations(session, pset.id, accession) if picked else {}
    if not stored:
        answered = tuple(ExplainedRow(g, a, s, None) for g, a, s in picked)
        return ExplainedTarget(str(pset.id), accession, NO_EXPLAINER, None, answered)
    answered = tuple(ExplainedRow(g, a, s, stored.get(g)) for g, a, s in picked)
    by = {"explainer": "prediction_explanation", "inputs": {}}
    return ExplainedTarget(str(pset.id), accession, STORED, by, answered)


__all__ = [
    "COMPUTED",
    "Asked",
    "EXPLAINERS",
    "NATIVE_ALGORITHM",
    "NOT_AVAILABLE",
    "NO_EXPLAINER",
    "NO_STORED_EXPLANATION",
    "STORED",
    "ExplainedRow",
    "ExplainedTarget",
    "Explainer",
    "explain",
    "explainer_for",
]
