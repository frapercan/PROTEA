"""Write the inputs of a native set's image-run method, ready for ``build_method_bundle``.

A method of rungs 0, 1, 2a, 2b or 12a applied through the runtime image reads a bundle of
what its native operation read at the cut (ADR-D70; the files are declared in
:mod:`protea.core.method_runtime.methods`). This operation writes those files for one
native set. From the set, its method, its window and its receipt it reads, at the
window's t0, what the native operation read when it wrote the set, through the same
functions; writes the files the image-run method's bundle holds; puts each in the store
under its sha256; and returns the payload ``build_method_bundle`` takes: the image-run
code (the native code plus ``-container``), the window, the native method's recipe, and
each input by its path, key, sha256 and references.

- **Term frequency (rung 0)**: the set's evidence artifact, the count table, is the
  bundle's one input, and nothing is written.
- **Own annotations (rung 1)**: each target's kept terms (``own-annotations.parquet``),
  read as ``run_own_annotations`` reads them.
- **Homology transfer (rungs 2a and 2b)**: what ``run_homology_transfer`` gathers at the
  cut (the rule, the hits, the donors' states, the sequences' lengths and self scores),
  with the donor policy and the self exclusion the set records.
- **Count map (rung 12a)**: the map the set's method pins (its ``count_map`` weights, as
  they stand in the store), the reading its recipe states, and what ``run_count_map``
  reads at the cut, by its own functions, for the photo's truth and superset members and
  the window's targets: their units from the lexicon bank or the segment families the
  method pins, every donor's state at t0 and every protein's denied terms at t0, each
  restricted to the map's columns. A bundle so built reads any of those members, not
  only the window's targets.

THE IMAGE-RUN CODE is the one this revision declares for the set's native code and
donors (:func:`protea.core.method_runtime.methods.image_declaration`): the ladder's arms
of the top hit and of S2 differ only in their donors, so their image-run codes say what
the donors are. A native code renamed by its content is read under its current name, as
every reader reads it (:mod:`protea.core.earlier_names`): a set its method row stores as
``term-frequency-lafa-direct`` serves ``term-frequency-direct-reviewed-experimental``'s
image-run code, and the recipe the payload carries names its variant by its current name,
as the native operation writes it today. The donors are read from the set's receipt: the evidence channels its
donor policy admits, and the cut and flag rule of its donor set, as the job that
declared the set recorded the rule (every member of the photo the window opens on when
there is no set). A set whose donors no declared code names is refused.

Two checks keep the files the set's own: the method the native operation would write
from the set's recipe and receipt, under the code the set's method row stores, must be
the set's method (so its photo, tables and self scores are the ones it pinned), and the population read must be the set's (a
window whose declared targets changed since is refused, since the bundle would answer
other proteins). Every input names the photo the window opens on (``cut_photo:<uuid>``),
which the bundle's leakage guard dates at its cut; a homology input also names its
table and its self scores, as the native method's pins do.

It reads labels at t0 and nothing later, and writes no prediction set. A job on
``protea.training``, working in the node's ``operation.method_scratch_dir``. The files
are stored under ``bundle-inputs/<native method>/<window>/<sha256>/<file>``; the
contract is :doc:`/architecture/method-interface`. Event:
``export_bundle_inputs.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``prediction_set_id``
     - A set written by a native method of rungs 0, 1, 2a, 2b or 12a whose image-run code the
       runtime of this revision declares.

.. rubric:: Result fields

``native_method`` (the native method's short name), ``prediction_set_id``, and
``payload``: ``method_code``, ``evaluation_set_id``, ``recipe`` and ``inputs``, the
payload of ``build_method_bundle``.
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from protea_contracts.payloads import DonorPolicy
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core._cut_state import window_state
from protea.core.contracts.method import MethodSpec
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.count_map import inputs as units_of
from protea.core.file_stage import file_sha256
from protea.core.method_runtime import (
    count_map,
    homology_transfer,
    own_annotations,
    term_frequency,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import (
    DeclaredDonors,
    MethodDeclaration,
    image_declaration,
)
from protea.core.method_write import (
    DeclaredTargets,
    artifact_store,
    population_spelling,
    window_targets,
)
from protea.core.operations import run_count_map as counted
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own
from protea.core.operations.run_method import scratch_root
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import JobEvent
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet


class ExportBundleInputsPayload(ProteaPayload, frozen=True):
    """The native set whose image-run method's bundle inputs are written."""

    prediction_set_id: str

    @field_validator("prediction_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def native_set(
    session: Session, prediction_set_id: str
) -> tuple[PredictionSet, Method, EvaluationSet, MethodDeclaration]:
    """The native set, its method, its window and the image-run method's declaration."""
    pset = session.get(PredictionSet, uuid.UUID(prediction_set_id))
    if pset is None:
        raise BundleRefused(f"prediction set {prediction_set_id} not found")
    method = pset.method
    if method is None or method.runtime != "native":
        raise BundleRefused(
            f"prediction set {pset.id} was not written by a native method, so no native "
            "operation's inputs stand behind it"
        )
    window_id = (pset.meta or {}).get("evaluation_set_id")
    window = session.get(EvaluationSet, uuid.UUID(str(window_id))) if window_id else None
    if window is None:
        raise BundleRefused(f"prediction set {pset.id} names no window it was read on")
    code = earlier_names.method_code_successor(method.code) or method.code
    return pset, method, window, image_declaration(code, donors_of(session, pset, window))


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
    store: Any, pset: PredictionSet, window: EvaluationSet, path: Path, refs: Sequence[str]
) -> dict[str, Any]:
    """Put one written file in the store under its sha256; its input as the bundle lists it."""
    sha256 = file_sha256(path)
    key = f"bundle-inputs/{pset.method.short_name}/{window.id}/{sha256}/{path.name}"
    return {"path": path.name, "uri": str(store.put(key, path)), "sha256": sha256, "refs": refs}


def term_frequency_inputs(
    pset: PredictionSet, window: EvaluationSet, photo: CutPhoto
) -> list[dict[str, Any]]:
    """Rung 0: the set's count table, as it stands in the store."""
    evidence = (pset.meta or {}).get("evidence_artifact") or {}
    if not evidence.get("uri") or not evidence.get("sha256"):
        raise BundleRefused(f"prediction set {pset.id} records no count table")
    return [
        {
            "path": term_frequency.COUNT_TABLE,
            "uri": evidence["uri"],
            "sha256": evidence["sha256"],
            "refs": [f"cut_photo:{photo.id}"],
        }
    ]


def own_annotation_inputs(
    session: Session, store: Any, pset: PredictionSet, window: EvaluationSet, work: Path
) -> list[dict[str, Any]]:
    """Rung 1: each target's kept terms, read as run_own_annotations reads them."""
    eset, photo = own.resolve(session, str(window.id))
    channels = pset.method.recipe.get("evidence_channels")
    rebuilt = own.method_spec(photo, eset.truth_profile, channels)
    refuse_another_method(pset, spec_as_stored(rebuilt, pset.method).method_id)
    read = own.read_own(session, eset, photo, channels)
    refuse_another_population(pset, read.targets, read.declared)
    path = work / own_annotations.OWN_TERMS_TABLE
    own_annotations.write_own_terms(path, read.terms)
    return [stored(store, pset, window, path, [f"cut_photo:{photo.id}"])]


def transfer_payload(
    pset: PredictionSet, window: EvaluationSet
) -> homology.RunHomologyTransferPayload:
    """The native operation's payload, rebuilt from the set's recipe and receipt."""
    recipe: Mapping[str, Any] = pset.method.recipe
    meta: Mapping[str, Any] = pset.meta or {}
    return homology.RunHomologyTransferPayload.model_validate(
        {
            "evaluation_set_id": str(window.id),
            "rule": recipe["rule"],
            "identity": recipe.get("identity"),
            "denominator": recipe.get("denominator"),
            "multiplicity": recipe.get("multiplicity", "accession"),
            "hit_cap": recipe.get("hit_cap"),
            "donor_policy": meta.get("donor_policy") or {},
            "self_exclusion": meta.get("self_exclusion", "accession"),
        }
    )


def homology_inputs(
    session: Session, store: Any, pset: PredictionSet, window: EvaluationSet, work: Path
) -> list[dict[str, Any]]:
    """Rungs 2a and 2b: what run_homology_transfer gathers at the cut for the set's targets."""
    p = transfer_payload(pset, window)
    src = homology.resolve(session, p)
    refuse_another_method(pset, spec_as_stored(homology.method_spec(src, p), pset.method).method_id)
    targets, declared = window_targets(session, src.eset)
    refuse_another_population(pset, targets, declared)
    data = homology.gather(session, src, p, targets)
    written = homology_transfer.write_transfer_inputs(
        work, data, p.rule_of(), p.self_exclusion, p.donor_policy.model_dump()
    )
    refs = [f"cut_photo:{src.photo.id}", f"homology_table:{src.table.id}"]
    if src.scores is not None:
        refs.append(f"homology_self_scores:{src.scores.id}")
    return [stored(store, pset, window, written[name], refs) for name in homology_transfer.FILES]


def _pinned_row(method: Method, role: str, table: str) -> str:
    """The id of the row the method's pin of ``role`` names, as ``<table>:<uuid>``."""
    for pin in method.pins:
        if pin.role == role:
            for ref in pin.refs or ():
                found, _, rest = str(ref).partition(":")
                if found == table:
                    return str(uuid.UUID(rest))
    raise BundleRefused(f"method {method.short_name} pins no {table} as its {role}")


def count_map_payload(pset: PredictionSet, window: EvaluationSet) -> counted.RunCountMapPayload:
    """The native operation's payload, rebuilt from the set's recipe and its method's pins."""
    method = pset.method
    recipe: Mapping[str, Any] = method.recipe
    exclusions = {words: key for key, words in counted.EXCLUSION.items()}
    if recipe.get("exclusion") not in exclusions:
        raise BundleRefused(f"method {method.short_name} states no exclusion this revision reads")
    families = recipe.get("units") == "families"
    return counted.RunCountMapPayload.model_validate(
        {
            "evaluation_set_id": str(window.id),
            "lexicon_bank_id": _pinned_row(method, "lexicon-bank", "lexicon_bank"),
            "units": recipe.get("units", "themes"),
            "segment_families_id": (
                _pinned_row(method, "segment-families", "segment_families") if families else None
            ),
            "scope": recipe.get("scope"),
            "top": recipe.get("top"),
            "exclusion": exclusions[recipe["exclusion"]],
        }
    )


def pinned_map(session: Session, method: Method) -> ModelWeights:
    """The ``count_map`` weights the method pins, refused unless the row holds the pinned bytes."""
    row = session.get(ModelWeights, uuid.UUID(_pinned_row(method, "count-map", "model_weights")))
    pinned = next(pin.sha256 for pin in method.pins if pin.role == "count-map")
    if row is None or (row.kind, row.sha256) != ("count_map", pinned):
        raise BundleRefused(f"method {method.short_name}'s count map is not the registered map")
    return row


def count_map_rows(
    state: Any, donors: Mapping[str, str]
) -> tuple[list[tuple[str, str, str, str]], list[tuple[str, str, str]]]:
    """Every donor's state and every protein's denied terms, restricted to the map's columns."""
    columns = {
        aspect: set(found.terms) for aspect, found in units_of.columns_of(state.aspect).items()
    }
    held = [
        (md5, accession, go_id, aspect)
        for accession, md5 in donors.items()
        for aspect, terms in state.positives.get(accession, {}).items()
        for go_id in terms
        if go_id in columns.get(aspect, ())
    ]
    denied = [
        (accession, go_id, state.aspect[go_id])
        for accession, terms in state.negatives.items()
        for go_id in terms
        if go_id in columns.get(state.aspect.get(go_id, ""), ())
    ]
    return held, denied


def count_map_inputs(
    session: Session,
    store: Any,
    pset: PredictionSet,
    declared: MethodDeclaration,
    work: Path,
) -> list[dict[str, Any]]:
    """Rung 12a: the pinned map, its reading, and what the native run reads at the cut.

    The units are read for the photo's truth and superset members and the window's
    targets, by the native operation's own functions, so the bundle reads any of them.
    """
    window = session.get(EvaluationSet, uuid.UUID(str((pset.meta or {})["evaluation_set_id"])))
    p = count_map_payload(pset, window)
    src = counted.resolve(session, p)
    weights = pinned_map(session, pset.method)
    rebuilt = counted.method_spec(src, weights, p)
    refuse_another_method(pset, spec_as_stored(rebuilt, pset.method).method_id)
    state = window_state(session, src.eset)
    donors = units_of.member_md5s(session, src.photo.id)
    targets, _ = window_targets(session, src.eset)
    wanted = (
        set(donors.values())
        | set(units_of.truth_and_superset_md5s(session, src.photo.id).values())
        | set(units_of.member_md5s(session, src.photo.id, targets).values())
    )
    if src.families is None:
        units = units_of.theme_units(store, list(src.bank.shards), wanted)
    else:
        units = units_of.family_units(store, list(src.families.outputs), str(src.scope), wanted)
    held, denied = count_map_rows(state, donors)
    reading = count_map.Reading(declared.reproduces, p.units, p.scope, p.exclusion, p.top)
    written = count_map.write_count_map_inputs(
        work, reading, {md5: units.get(md5, ()) for md5 in wanted}, held, denied
    )
    photo = [f"cut_photo:{src.photo.id}"]
    sources = [f"lexicon_bank:{src.bank.id}"]
    if src.families is not None:
        sources.append(f"segment_families:{src.families.id}")
    refs = {count_map.UNITS_FILE: [*photo, *sources]}
    the_map = {
        "path": count_map.MAP_FILE,
        "uri": weights.uri,
        "sha256": weights.sha256,
        "refs": photo,
    }
    return [the_map] + [
        stored(store, pset, window, written[name], refs.get(name, photo))
        for name in count_map.FILES
        if name != count_map.MAP_FILE
    ]


class ExportBundleInputsOperation:
    """Write a native set's image-run bundle inputs and return build_method_bundle's payload."""

    name = "export_bundle_inputs"
    description = (
        "Write the inputs of a native set's image-run method (ADR-D70): what the native "
        "operation of rungs 0, 1, 2a, 2b or 12a read at the window's t0 for the set, by the "
        "same functions, as the files the method's bundle holds, each in the store by its "
        "sha256; returns the payload build_method_bundle takes."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"bundle inputs of set {str(payload.get('prediction_set_id', ''))[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportBundleInputsPayload.model_validate(contract_payload(payload))
        pset, method, window, declared = native_set(session, p.prediction_set_id)
        paths = [i.path for i in declared.inputs]
        store = artifact_store()
        with tempfile.TemporaryDirectory(prefix="protea-inputs-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            if paths == [term_frequency.COUNT_TABLE]:
                photo = own.resolve(session, str(window.id))[1]
                inputs = term_frequency_inputs(pset, window, photo)
            elif paths == [own_annotations.OWN_TERMS_TABLE]:
                inputs = own_annotation_inputs(session, store, pset, window, work)
            elif tuple(paths) == homology_transfer.FILES:
                inputs = homology_inputs(session, store, pset, window, work)
            elif tuple(paths) == count_map.FILES:
                inputs = count_map_inputs(session, store, pset, declared, work)
            else:
                raise BundleRefused(f"{declared.code} reads {paths}, which no export writes")
        result = {
            "native_method": method.short_name,
            "prediction_set_id": str(pset.id),
            "payload": {
                "method_code": declared.code,
                "evaluation_set_id": str(window.id),
                "recipe": current_recipe(method),
                "inputs": inputs,
            },
        }
        emit("export_bundle_inputs.done", declared.code, result, "info")
        return OperationResult(result=result)


__all__ = [
    "ExportBundleInputsOperation",
    "ExportBundleInputsPayload",
    "current_recipe",
    "donor_set_rule",
    "donors_of",
    "native_set",
    "spec_as_stored",
]
