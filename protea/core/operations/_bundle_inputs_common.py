"""What every export of a native set's bundle inputs shares.

The donors a native set read, as an image-run code names them; the refusals that keep a bundle
to the set it reproduces (its method, its population); the recipe as the native operation writes
it today; and the store's key of a written file. :mod:`protea.core.operations.export_bundle_inputs`
reads them for every rung it exports.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from protea_contracts.payloads import DonorPolicy
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core.contracts.method import MethodSpec
from protea.core.file_stage import file_sha256
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import (
    DeclaredDonors,
)
from protea.core.method_write import (
    DeclaredTargets,
    population_spelling,
)
from protea.core.operations import run_own_annotations as own
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import JobEvent
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet


def donor_set_rule(
    session: Session, donor_set_id: str
) -> tuple[int, frozenset[str], frozenset[str]] | None:
    """The cut a declared donor set is taken at (its photo's) and the flag rule it chose its
    members by, as its declaring job recorded it (``any_of``, ``all_of``); None for a set no
    plain rule names (not a set of photo members, a sample, or a rule that excludes)."""
    row = session.get(QuerySet, uuid.UUID(donor_set_id))
    if row is None or row.source_kind != "photo_members" or row.job_id is None:
        return None
    photo = session.get(CutPhoto, row.cut_photo_id)
    if photo is None:
        return None
    fields = session.execute(
        select(JobEvent.fields)
        .where(JobEvent.job_id == row.job_id, JobEvent.event == "job.succeeded")
        .order_by(JobEvent.id.desc())
        .limit(1)
    ).scalar_one_or_none()
    result = (fields or {}).get("result") or {}
    rule = result.get("rule") or {}
    if result.get("sample") or rule.get("none_of"):
        return None
    any_of, all_of = frozenset(rule.get("any_of") or ()), frozenset(rule.get("all_of") or ())
    return (int(photo.cut_release), any_of, all_of) if any_of or all_of else None


def donors_of(
    session: Session, pset: PredictionSet, window: EvaluationSet
) -> DeclaredDonors | None:
    """The donors a native set read, as an image-run code names them: the cut they are taken
    at, the rule of their set and the channels; None for a set whose receipt names no
    donors, or donors no declared code could name. Every member is the photo the window
    opens on."""
    meta = pset.meta or {}
    if "donor_policy" not in meta:
        return None
    policy = DonorPolicy.model_validate(meta["donor_policy"])
    if (
        policy.reviewed_only
        or policy.evidence_codes
        or policy.exclude_reference_prefixes
        or policy.admitted_by_release is not None
        or not policy.evidence_channels
    ):
        return None
    if policy.donor_set_id is not None:
        rule = donor_set_rule(session, str(policy.donor_set_id))
    else:
        rule = (int(own.resolve(session, str(window.id))[1].cut_release), frozenset(), frozenset())
    if rule is None:
        return None
    return DeclaredDonors(rule[0], rule[1], rule[2], frozenset(policy.evidence_channels))


def refuse_another_method(pset: PredictionSet, rebuilt: Method | uuid.UUID) -> None:
    """Refuse when the method rebuilt from the set's recipe and receipt is not the set's."""
    rebuilt_id = rebuilt if isinstance(rebuilt, uuid.UUID) else rebuilt.id
    if rebuilt_id != pset.method_id:
        raise BundleRefused(
            f"the set's recipe and receipt rebuild method {rebuilt_id}, not the set's "
            f"{pset.method_id}: its photo, tables or self scores are not the ones it pinned"
        )


def spec_as_stored(spec: MethodSpec, method: Method) -> MethodSpec:
    """The rebuilt spec under the code the set's method row stores, when that code is an
    earlier spelling of the rebuilt one (:mod:`protea.core.earlier_names`): the method the
    native operation wrote before its code was renamed by its content, everything else as
    the rebuilt spec has it. Any other spec is returned as it is."""
    if earlier_names.method_code_successor(method.code) == spec.code:
        return replace(spec, code=method.code)
    return spec


def current_recipe(method: Method) -> dict[str, Any]:
    """The native method's recipe as the native operation writes it today: a term frequency
    variant stored under its earlier name reads as its current one
    (:data:`protea.core.earlier_names.TERM_FREQUENCY_VARIANTS`). Nothing else a native
    recipe of rungs 0, 1, 2a or 2b holds was renamed."""
    recipe = dict(method.recipe)
    variant = recipe.get("variant")
    if isinstance(variant, str):
        recipe["variant"] = earlier_names.current(earlier_names.TERM_FREQUENCY_VARIANTS, variant)
    return recipe


def refuse_another_population(
    pset: PredictionSet, targets: Sequence[str], declared: DeclaredTargets | None
) -> None:
    """Refuse when the proteins read now are not the ones the set was asked about."""
    spelled = population_spelling(targets, declared)
    now = (spelled["query_set_id"], (spelled["population"] or {}).get("sha256"))
    then = (pset.query_set_id, ((pset.meta or {}).get("query_population") or {}).get("sha256"))
    if now != then:
        raise BundleRefused(
            f"the window's targets are now {now}, and the set was asked about {then}: a bundle "
            "written now would answer other proteins"
        )


def stored(
    store: Any,
    pset: PredictionSet,
    window: EvaluationSet,
    path: Path,
    refs: Sequence[str],
    native: str | None = None,
) -> dict[str, Any]:
    """Put one written file in the store under its sha256; its input as the bundle lists it.

    The key names the native method (``native``, for an arm whose set names none)."""
    sha256 = file_sha256(path)
    name = native or pset.method.short_name
    key = f"bundle-inputs/{name}/{window.id}/{sha256}/{path.name}"
    return {"path": path.name, "uri": str(store.put(key, path)), "sha256": sha256, "refs": refs}


__all__ = [
    "current_recipe",
    "donor_set_rule",
    "donors_of",
    "refuse_another_method",
    "refuse_another_population",
    "spec_as_stored",
    "stored",
]
