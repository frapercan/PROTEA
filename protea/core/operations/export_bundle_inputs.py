"""Write the inputs of a native set's image-run method, ready for ``build_method_bundle``.

A method of rungs 0, 1, 2a or 2b applied through the runtime image reads a bundle of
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
- **The own-annotation ranker (rung 9)**, given its fit (``model_weights_id``): the set
  is the own annotations set of the window the ranker is applied to, whose rows are the
  candidates. The bundle holds the fit's full model (as the store holds it), how the
  model reads the table (``model-inputs.json``), the window's feature table read at its
  t0 under the channels the fit counted (``candidates.parquet``) and each candidate
  term's ancestors under the window's ontology (``term-ancestors.parquet``); the
  recipe is the fit's. The model names the fit's weights and its fitting windows, so
  the method that applies the bundle pins the fit and names those windows as its
  training windows, and a window that one of them reaches past is refused by the
  bundle's leakage guard.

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
     - A set written by a native method of rungs 0, 1, 2a or 2b whose image-run code the
       runtime of this revision declares; with ``model_weights_id``, the own annotations
       set of the window the fit is applied to.
   * - ``model_weights_id``
     - Optional: the native fit whose model the bundle applies (``own_annotation_ranker``
       weights).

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

import pyarrow.parquet as pq
from protea_contracts.payloads import DonorPolicy
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import earlier_names
from protea.core.contracts.method import MethodSpec
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.file_stage import file_sha256
from protea.core.method_runtime import homology_transfer, own_annotations, term_frequency
from protea.core.method_runtime import own_annotation_ranker as ranker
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
from protea.core.operating_point.hierarchy import ancestry_from_obo
from protea.core.operations import _calibration_records as records
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own
from protea.core.operations._calibration_frame import window_obo
from protea.core.operations.run_method import scratch_root
from protea.core.own_annotation_ranker.apply import ModelInputs
from protea.core.own_annotation_ranker.facts import (
    opening_photo,
    own_graph_window,
    window_features,
)
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.job import JobEvent
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet


class ExportBundleInputsPayload(ProteaPayload, frozen=True):
    """The native set whose image-run method's bundle inputs are written, and a fit it applies."""

    prediction_set_id: str
    model_weights_id: str | None = None

    @field_validator("prediction_set_id", "model_weights_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str | None:
        return None if v is None else str(uuid.UUID(str(v)))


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


def ranker_inputs(
    session: Session, store: Any, weights_id: str, prediction_set_id: str, work: Path
) -> tuple[EvaluationSet, dict[str, Any], list[dict[str, Any]]]:
    """Rung 9: the fit's model and the window's candidates at its t0 (the module docstring).

    Returns the window, the fit's recipe and the inputs.
    """
    registered = records.read_fit(session, store, weights_id, (ranker.APPLIED_KIND,))
    document, weights = registered.document, registered.weights
    pset = session.get(PredictionSet, uuid.UUID(prediction_set_id))
    window_id = ((pset.meta or {}) if pset is not None else {}).get("evaluation_set_id")
    if window_id is None:
        raise BundleRefused(f"prediction set {prediction_set_id} names no window it was read on")
    channels = tuple(document["recipe"]["evidence_channels"])
    built = window_features(session, str(window_id), prediction_set_id, channels)
    window = own_graph_window(session, str(window_id))
    photo = opening_photo(session, window)
    ancestry = ancestry_from_obo(window_obo(session, window, work / "ontology"))
    terms = sorted(set(built.table["go_id"].to_pylist()))
    ranker.write_term_ancestors(
        work / ranker.TERM_ANCESTORS_FILE, ((t, ancestry.ancestors_of(t)) for t in terms)
    )
    pq.write_table(built.table, work / ranker.CANDIDATES_FILE, compression="zstd")
    booster = document["boosters"]["full"]
    record = {
        "model_weights_id": str(weights.id),
        "model_weights_sha256": weights.sha256,
        "booster_sha256": booster["sha256"],
        "evidence_channels": list(channels),
        "fitting_windows": list(document["fitting_windows"]),
    }
    inputs_document = ModelInputs.from_document(document["model_inputs"])
    ranker.write_model_inputs(work / ranker.MODEL_INPUTS_FILE, inputs_document, record)
    fitted = [f"model_weights:{weights.id}"]
    windows = [f"evaluation_set:{w}" for w in document["fitting_windows"]]
    at_cut = [f"cut_photo:{photo.id}"]
    inputs = [
        {
            "path": ranker.BOOSTER_FILE,
            "uri": booster["uri"],
            "sha256": booster["sha256"],
            "refs": fitted + windows,
        },
        ranked_input(store, window, work / ranker.MODEL_INPUTS_FILE, fitted),
        ranked_input(store, window, work / ranker.CANDIDATES_FILE, at_cut),
        ranked_input(store, window, work / ranker.TERM_ANCESTORS_FILE, at_cut),
    ]
    return window, dict(document["recipe"]), inputs


def ranked_input(store: Any, window: EvaluationSet, path: Path, refs: list[str]) -> dict[str, Any]:
    """Put one written file of the ranker's bundle in the store under its sha256; its input."""
    sha256 = file_sha256(path)
    key = f"bundle-inputs/{ranker.CODE}/{window.id}/{sha256}/{path.name}"
    return {"path": path.name, "uri": str(store.put(key, path)), "sha256": sha256, "refs": refs}


class ExportBundleInputsOperation:
    """Write a native set's image-run bundle inputs and return build_method_bundle's payload."""

    name = "export_bundle_inputs"
    description = (
        "Write the inputs of a native set's image-run method (ADR-D70): what the native "
        "operation of rungs 0, 1, 2a or 2b read at the window's t0 for the set, by the same "
        "functions, as the files the method's bundle holds, each in the store by its sha256; "
        "returns the payload build_method_bundle takes."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"bundle inputs of set {str(payload.get('prediction_set_id', ''))[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportBundleInputsPayload.model_validate(contract_payload(payload))
        if p.model_weights_id is not None:
            return self._ranker(session, p, emit)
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

    @staticmethod
    def _ranker(session: Session, p: ExportBundleInputsPayload, emit: EmitFn) -> OperationResult:
        """Rung 9's inputs: the fit's model and the window's candidates (:func:`ranker_inputs`)."""
        store = artifact_store()
        with tempfile.TemporaryDirectory(prefix="protea-inputs-", dir=scratch_root()) as scratch:
            window, recipe, inputs = ranker_inputs(
                session, store, str(p.model_weights_id), p.prediction_set_id, Path(scratch)
            )
        result = {
            "native_method": None,
            "prediction_set_id": p.prediction_set_id,
            "model_weights_id": p.model_weights_id,
            "payload": {
                "method_code": ranker.CODE,
                "evaluation_set_id": str(window.id),
                "recipe": recipe,
                "inputs": inputs,
            },
        }
        emit("export_bundle_inputs.done", ranker.CODE, result, "info")
        return OperationResult(result=result)


__all__ = [
    "ExportBundleInputsOperation",
    "ExportBundleInputsPayload",
    "current_recipe",
    "donor_set_rule",
    "donors_of",
    "native_set",
    "ranker_inputs",
    "spec_as_stored",
]
