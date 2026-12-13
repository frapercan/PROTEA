"""Package a method's inputs into its bundle, store it in its compartment and register it.

The method interface (ADR-D70) applies a method from the runtime image of a revision,
reading a bundle: the files the method needs, listed with their sha256 in a
``MANIFEST.json`` and named as a whole by the bundle's root sha256. This operation is
how a bundle is made, as a platform job, for a method the runtime declares
(:mod:`protea.core.method_runtime.methods`):

1. The window names the instance: the full photo it opens on gives the bundle's cut
   and ontology snapshot, and its t0 bounds everything the bundle may hold.
2. The leakage guard dates every reference of every input before a byte is fetched:
   a photo by its cut, an annotation set by its release, a window by the release it
   ends at, a weights row by the corpus it was fitted on. A reference that ends after
   the window's t0, or that cannot be dated, is refused, all of them in one refusal.
   An input whose store key is a registered weights file is dated by that row whether
   or not the payload names it.
3. Each input is fetched from the store by its key and checked against its sha256, the
   inputs manifest is written, and the bundle is built in-process by
   :func:`protea.core.method_runtime.bundle.build_bundle`, the function the image's
   ``build`` verb runs, so the bundle the platform builds and the one the image builds
   from the same inputs are the same bytes.
4. The bundle goes to its compartment, ``methods/<family>/<code>/bundle/<bundle
   sha256>/``, ``SHA256SUMS`` last, and is registered as ``model_weights`` of kind
   ``method_bundle``: its key is the compartment's ``SHA256SUMS``, whose sha256 is the
   bundle's root, and its corpus the latest one its inputs reach (none for a
   label-free bundle), which the evaluator's guard reads through the method's pin.
5. The method is written from its spec: the declared family and code at the window's
   instance, the payload's recipe, the runtime ``container``, and one pin of role
   ``bundle`` that names the bundle's root sha256 and its weights row. A method the
   image applies in place of a native apply (the own-annotation ranker) also pins the
   fit whose model the bundle holds, under the role of its weights kind, so its sets are
   read at the fit's declared thresholds; the ranker's method is named by that fit, and a
   code that names another fit is refused (``refuse_another_fit``). The windows the
   inputs name (``evaluation_set:<uuid>``) are its training windows.

It packages and never fits: a bundle holds a fit's registered outputs or label-free
inputs. Built again from the same inputs it finds its compartment registered, stores
nothing, and returns the same weights row and method. A job on ``protea.training``,
working in the node's ``operation.method_scratch_dir``.

Packages the inputs of a method the runtime image declares into its bundle, stores
the bundle in its compartment and registers it (ADR-D70; the contract is
:doc:`/architecture/method-interface`). A job on ``protea.training``, working in the node's
``operation.method_scratch_dir``. It packages and never fits: a bundle holds a fit's
registered outputs or label-free inputs.

The window names the instance: the full photo it opens on gives the bundle's cut and
ontology snapshot, and its t0 bounds what the bundle may hold. Before a byte is
fetched, the leakage guard dates every reference of every input (a photo by its cut,
an annotation set by its release, a window by the release it ends at, a weights row
by the corpus it was fitted on, the row that registers an input's store key whether
or not the payload names it) and refuses, in one ``LeakageRefusal``, every one that
ends after t0 or cannot be dated. Each input is then fetched by its key and checked
against its sha256, the inputs manifest is written, and the bundle is built in-process
by :func:`protea.core.method_runtime.bundle.build_bundle`, the function the image's
``build`` verb runs. A second method of the same code at the same cut (another bundle
or another recipe) is refused before anything is stored, and so is a method named by a
fit (the own-annotation ranker's) whose inputs name another fit. The bundle goes to
``methods/<family>/<code>/bundle/<bundle_sha256>/``, ``SHA256SUMS`` last, and is
registered as ``model_weights`` of kind ``method_bundle`` (its key the compartment's
``SHA256SUMS``, its sha256 the root, its corpus the latest one the inputs reach).
Last, the method is written from its spec: runtime ``container``, one pin of role
``bundle`` (and, for a method that applies a native fit's model, one pin of that fit's
weights under the role of their kind), and the windows the inputs name as its training
windows. Built again from
the same inputs it finds its compartment registered, stores nothing and returns the
same weights row and method. Events: ``build_method_bundle.fetching`` and
``build_method_bundle.storing`` every ten minutes while those last,
``build_method_bundle.inputs``, ``build_method_bundle.built`` and
``build_method_bundle.done``.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``method_code``
     - A code the runtime of this revision declares
       (:func:`protea.core.method_runtime.methods.declaration`: one of its ``DECLARED``, or
       a fit of the own-annotation ranker's code plus ``-container``).
   * - ``evaluation_set_id``
     - The window: it opens on a loaded full photo, the bundle's instance, and its
       t0 bounds every reference.
   * - ``recipe``
     - The method's recipe, part of its id; for a method the image runs in a native
       method's place, the native recipe.
   * - ``inputs``
     - Each input's ``path`` in the bundle, ``uri`` (its key in the store, or a URI the
       store returned; a weights file is recognised by its key), ``sha256`` and
       ``refs`` (``cut_photo:<uuid>``, ``annotation_set:<uuid>``,
       ``evaluation_set:<uuid>``, ``model_weights:<uuid>``, or a locator).

.. rubric:: Result fields

``method_id`` and ``method`` (its short name), ``model_weights_id``,
``bundle_sha256``, ``compartment``, ``bytes`` (the bundle's files together),
``inputs_manifest_sha256``, ``trained_on_annotation_set_id``, ``training_windows``,
and ``compartment_found`` (true when the compartment was already registered and
nothing was stored).
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any

from pydantic import AfterValidator, Field, field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core._evaluation_leakage import ReachedCorpus, frame_of, reached_corpus
from protea.core.contracts.method import (
    Family,
    InstanceCut,
    MethodSpec,
    Pin,
    TrainingWindow,
    canonical_json,
    row_reference,
)
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.file_stage import file_sha256
from protea.core.leakage_guard import Frame, LeakageRefusal, training_cut_verdict
from protea.core.method_runtime import own_annotation_ranker
from protea.core.method_runtime.bundle import (
    INPUTS_FILE,
    LINES_FILE,
    MANIFEST_FILE,
    BundleInput,
    InputsManifest,
    build_bundle,
    checked_path,
    checked_reference,
    compartment,
    write_inputs_manifest,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import MethodDeclaration, declaration
from protea.core.method_write import artifact_store, ensure_method
from protea.core.operations import _calibration_records as records
from protea.core.operations._calibration_records import method_name_of_kind
from protea.core.operations.run_method import HEARTBEAT_SECONDS, beating, scratch_root
from protea.core.utils import contract_payload
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.method.method import Method
from protea.services import model_weights_service as weights_service

#: The weights kind a bundle is registered under (ADR-D54 lists it).
KIND = "method_bundle"
#: The role of the pin that names a method's bundle.
BUNDLE_ROLE = "bundle"
#: A photo named in an input's references, dated by its cut.
PHOTO_REFERENCE = "cut_photo"

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


def _as_refusal(check: Any, value: Any) -> Any:
    """A runtime check as a payload validation: its refusal becomes a ``ValueError``."""
    try:
        return check(value)
    except BundleRefused as exc:
        raise ValueError(str(exc)) from None


def _path(value: str) -> str:
    return str(_as_refusal(checked_path, value))


def _reference(value: str) -> str:
    """A reference: a locator, or a dated row whose id is a uuid."""
    _as_refusal(checked_reference, value)
    table, _, rest = value.partition(":")
    if table == PHOTO_REFERENCE:
        uuid.UUID(rest)
    row_reference(value)
    return value


class BundleInputPayload(ProteaPayload, frozen=True):
    """One input: its path in the bundle, its key in the store, its sha256, its references."""

    path: Annotated[str, AfterValidator(_path)]
    uri: str = Field(min_length=1)
    sha256: Sha256
    refs: list[Annotated[str, AfterValidator(_reference)]] = Field(default_factory=list)


class BuildMethodBundlePayload(ProteaPayload, frozen=True):
    """The method, the window whose t0 bounds it, its recipe and the inputs of its bundle."""

    method_code: str = Field(min_length=1)
    evaluation_set_id: str
    recipe: dict[str, Any]
    inputs: list[BundleInputPayload] = Field(min_length=1)

    @field_validator("evaluation_set_id", mode="before")
    @classmethod
    def must_be_a_uuid(cls, v: Any) -> str:
        return str(uuid.UUID(str(v)))


def resolve_window(session: Session, evaluation_set_id: str) -> tuple[CutPhoto, Frame]:
    """The photo the window opens on (the bundle's instance) and the window's frame."""
    window = session.get(EvaluationSet, uuid.UUID(evaluation_set_id))
    if window is None:
        raise BundleRefused(f"evaluation set {evaluation_set_id} not found")
    frame = frame_of(session, window)
    if frame is None:
        raise BundleRefused(
            f"the releases of window {window.id} cannot be read, so nothing can be dated "
            "against its t0"
        )
    photo = session.execute(
        select(CutPhoto).where(
            CutPhoto.annotation_set_id == window.old_annotation_set_id, CutPhoto.kind == "full"
        )
    ).scalar_one_or_none()
    if photo is None:
        raise BundleRefused(
            f"window {window.id} does not open on a loaded full photo, whose cut and ontology "
            "snapshot are a bundle's instance"
        )
    return photo, frame


def with_registered_weights(
    session: Session, inputs: Sequence[BundleInputPayload]
) -> list[BundleInputPayload]:
    """Each input, with the weights row that registers its store key among its references."""
    dated: list[BundleInputPayload] = []
    for item in inputs:
        row = session.execute(
            select(ModelWeights).where(ModelWeights.uri == item.uri)
        ).scalar_one_or_none()
        if row is not None and row.sha256 != item.sha256:
            raise BundleRefused(
                f"{item.uri} is registered as weights {row.id} with sha256 {row.sha256}; the "
                f"payload gives {item.sha256}"
            )
        ref = f"model_weights:{row.id}" if row is not None else None
        if ref is not None and ref not in item.refs:
            item = item.model_copy(update={"refs": [*item.refs, ref]})
        dated.append(item)
    return dated


def _reached(session: Session, ref: str) -> ReachedCorpus | None:
    """The corpus a reference reaches; a photo reaches the corpus of its cut."""
    table, _, rest = ref.partition(":")
    if table != PHOTO_REFERENCE:
        return reached_corpus(session, ref)
    photo = session.get(CutPhoto, uuid.UUID(rest))
    if photo is None:
        return ReachedCorpus(None, None)
    return ReachedCorpus(photo.annotation_set_id, int(photo.cut_release))


def date_inputs(
    session: Session, inputs: Sequence[BundleInputPayload], frame: Frame
) -> list[ReachedCorpus]:
    """The corpora the inputs reach, refused unless every one ends by the window's t0."""
    late: list[str] = []
    reached: list[ReachedCorpus] = []
    for item in inputs:
        for ref in item.refs:
            corpus = _reached(session, ref)
            if corpus is None:
                continue
            verdict = training_cut_verdict(
                fitted=True, training_release=corpus.release, frame=frame
            )
            if verdict == "contaminated":
                late.append(f"{item.path} through {ref} reaches release {corpus.release}")
            elif verdict == "undeclared":
                late.append(f"{item.path} through {ref} cannot be dated")
            else:
                reached.append(corpus)
    if late:
        raise LeakageRefusal(
            f"the bundle cannot be built at the {frame.start} to {frame.end} window: "
            + "; ".join(late)
            + f". Everything a bundle holds must end at or before release {frame.start}, "
            "where the window starts."
        )
    return reached


def latest_corpus(reached: Sequence[ReachedCorpus]) -> uuid.UUID | None:
    """The latest corpus the inputs reach, the bundle's training corpus; None when label-free."""
    dated = [c for c in reached if c.annotation_set_id is not None and c.release is not None]
    if not dated:
        return None
    return max(dated, key=lambda c: (c.release or 0, str(c.annotation_set_id))).annotation_set_id


def fitting_windows(inputs: Sequence[BundleInputPayload]) -> list[TrainingWindow]:
    """The windows the inputs name: the training windows of the method that applies them."""
    named: set[uuid.UUID] = set()
    for item in inputs:
        for ref in item.refs:
            row = row_reference(ref)
            if row is not None and row[0] == "evaluation_set":
                named.add(row[1])
    return [TrainingWindow(window, "fit") for window in sorted(named, key=str)]


def fetch_inputs(
    store: Any, inputs: Sequence[BundleInputPayload], folder: Path
) -> list[BundleInput]:
    """Each input from the store into the inputs folder, checked against its sha256."""
    fetched: list[BundleInput] = []
    for item in inputs:
        target = folder / item.path
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("wb") as handle:
            for chunk in store.iter_chunks(item.uri):
                handle.write(chunk)
        sha256 = file_sha256(target)
        if sha256 != item.sha256:
            raise BundleRefused(f"{item.uri} has sha256 {sha256}; the payload gives {item.sha256}")
        size = target.stat().st_size
        fetched.append(BundleInput(item.path, sha256, size, tuple(item.refs)))
    return fetched


def refuse_a_second_method(
    session: Session,
    declared: MethodDeclaration,
    photo: CutPhoto,
    recipe: dict[str, Any],
    bundle_sha256: str,
) -> None:
    """Refuse a bundle or recipe that would make a second method of one code at one cut.

    A method's short name is its code and its instance release, unique among methods
    (ADR-D58), and a method never changes: another bundle or another recipe is another
    method, which at the same cut needs a code of its own. Checked before anything is
    stored, so a refused build leaves no compartment behind.
    """
    existing = session.execute(
        select(Method).where(
            Method.code == declared.code, Method.instance_release == photo.cut_release
        )
    ).scalar_one_or_none()
    if existing is None:
        return
    same_bundle = (BUNDLE_ROLE, bundle_sha256) in {(pin.role, pin.sha256) for pin in existing.pins}
    if same_bundle and canonical_json(existing.recipe) == canonical_json(recipe):
        return
    raise BundleRefused(
        f"method {existing.short_name} ({existing.id}) already applies another bundle or recipe; "
        "a method that changes is another method, so at the same cut it needs a code of its own "
        "or the old method deleted first"
    )


def _upload_order(record: dict[str, Any]) -> list[str]:
    """The bundle's files in the order they are stored: its inputs, then its own, the root last."""
    content = sorted(f["path"] for f in record["files"] if f["path"] != INPUTS_FILE)
    return [*content, INPUTS_FILE, MANIFEST_FILE, LINES_FILE]


def store_bundle(
    session: Session,
    store: Any,
    bundle: Path,
    record: dict[str, Any],
    info: weights_service.WeightsInfo,
) -> tuple[ModelWeights, bool]:
    """Store the bundle in its compartment and register it; a registered one is found instead."""
    prefix = compartment(
        record["method"]["family"], record["method"]["code"], record["bundle_sha256"]
    )
    key = f"{prefix}/{LINES_FILE}"
    found = session.execute(
        select(ModelWeights).where(ModelWeights.uri == key)
    ).scalar_one_or_none()
    if found is not None:
        if (found.kind, found.sha256) != (KIND, record["bundle_sha256"]):
            raise BundleRefused(f"{key} is registered as {found.kind} {found.sha256}")
        return found, True
    for path in _upload_order(record):
        store.put(f"{prefix}/{path}", bundle / path)
    return weights_service.register_by_reference(
        session, store, info, key, record["bundle_sha256"]
    ), False


def weights_info(
    declared: MethodDeclaration,
    photo: CutPhoto,
    record: dict[str, Any],
    fitted_on: uuid.UUID | None,
) -> weights_service.WeightsInfo:
    """What the bundle's weights row says: its name, its description, its files and corpus."""
    files = record["files"]
    total = sum(int(f["size"]) for f in files)
    prefix = compartment(declared.family, declared.code, record["bundle_sha256"])
    return weights_service.WeightsInfo(
        kind=KIND,
        name=f"{declared.code}-{photo.cut_release}",
        description=(
            f"The bundle of method {declared.code} at cut {photo.cut_release}: {len(files)} "
            f"files, {total} bytes, packaged by build_method_bundle from its inputs and read by "
            "the method runtime image (ADR-D70)."
        ),
        meta={
            "compartment": prefix,
            "files": files,
            "bytes": total,
            "inputs_manifest_sha256": record["inputs_manifest_sha256"],
        },
        trained_on_annotation_set_id=fitted_on,
    )


def applied_pins(
    session: Session, declared: MethodDeclaration, inputs: Sequence[BundleInputPayload]
) -> tuple[Pin, ...]:
    """The pin of the native fit whose model the bundle holds, for a method that applies one.

    A method the image applies in place of a native apply (``applies_weights``) names
    the fit's weights row among its inputs' references; the method pins it under the
    role of the kind's fitted method (:func:`method_name_of_kind`: ``own_annotation_ranker``
    as ``own-annotation-ranker``, ``stratum_mixture_weights`` as ``stratum-mixture``), the
    role by which a set's method says which weights it applied, so the set is read at
    the fit's declared thresholds. Refused unless exactly one row of that kind is named.
    """
    if declared.applies_weights is None:
        return ()
    named = {
        row
        for item in inputs
        for ref in item.refs
        if (row := row_reference(ref)) is not None and row[0] == "model_weights"
    }
    rows = [session.get(ModelWeights, row_id) for _, row_id in sorted(named, key=str)]
    fitted = [w for w in rows if w is not None and w.kind == declared.applies_weights]
    if len(fitted) != 1:
        raise BundleRefused(
            f"{declared.code} applies the model of a {declared.applies_weights} fit, and its "
            f"inputs name {len(fitted)} weights rows of that kind; a bundle holds one fit's model"
        )
    role = method_name_of_kind(declared.applies_weights)
    return (Pin(role, fitted[0].sha256, (f"model_weights:{fitted[0].id}",)),)


def refuse_another_fit(
    session: Session, store: Any, declared: MethodDeclaration, applied: tuple[Pin, ...]
) -> None:
    """Refused when the method is named by a fit and its inputs name another fit.

    The own-annotation ranker's method is named by the fit it applies
    (:data:`protea.core.method_runtime.own_annotation_ranker.CODE`): its code is the code of
    the fit it pins, the weights kind and the first twelve characters of the fit's content
    digest (:func:`protea.core.operations._calibration_records.method_code`), plus
    ``-container``. A payload that carried another fit's code would write a method under
    that fit's name that applies this fit's model, and the named fit's own bundle would then
    be refused on it. A regime calibration's source holds the same rule in its bundle
    (:func:`protea.core.method_runtime.regime_calibration.read_source`).
    """
    if not own_annotation_ranker.CODE.fullmatch(declared.code):
        return
    pinned = row_reference(applied[0].refs[0]) if applied else None
    if pinned is None:
        raise BundleRefused(f"{declared.code} is named by a fit, and it pins no fit's weights")
    weights_id = pinned[1]
    fit = records.read_fit(session, store, str(weights_id), (own_annotation_ranker.APPLIED_KIND,))
    named = records.method_code(fit.weights.kind, records.content_digest(fit.document))
    if f"{named}-container" != declared.code:
        raise BundleRefused(
            f"{declared.code} is named by the fit {declared.reproduces}, and its inputs name the "
            f"fit {named} (model_weights:{weights_id}); a method named by a fit applies that "
            "fit's model"
        )


def method_spec(
    declared: MethodDeclaration,
    photo: CutPhoto,
    recipe: dict[str, Any],
    weights: ModelWeights,
    applied: tuple[Pin, ...] = (),
) -> MethodSpec:
    """The method that applies the bundle: the declared code at the window's instance.

    ``applied`` are the pins of the fit whose model the bundle holds (:func:`applied_pins`).
    """
    return MethodSpec(
        family=Family(declared.family),
        code=declared.code,
        instance=InstanceCut(photo.cut_release, photo.ontology_snapshot_id),
        recipe=recipe,
        pins=(Pin(BUNDLE_ROLE, weights.sha256, (f"model_weights:{weights.id}",)), *applied),
        runtime="container",
        explains=declared.explains,
    )


class BuildMethodBundleOperation:
    """Package a declared method's inputs into a bundle, store it and register it."""

    name = "build_method_bundle"
    description = (
        "Package the inputs of a method the runtime image declares (a fit's registered "
        "outputs or label-free inputs, never a fit) into a bundle with its MANIFEST.json and "
        "root sha256, every input dated at or before the window's t0; store it in its sha256 "
        "compartment and register it as method_bundle weights, pinned by the method that "
        "applies it."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        window = str(payload.get("evaluation_set_id", ""))[:8]
        return f"bundle of {payload.get('method_code', '?')} for window {window}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = BuildMethodBundlePayload.model_validate(contract_payload(payload))
        declared = declaration(p.method_code)
        photo, frame = resolve_window(session, p.evaluation_set_id)
        if declared.donors is not None and declared.donors.cut_release != photo.cut_release:
            raise BundleRefused(
                f"{declared.code} names donors taken at cut {declared.donors.cut_release}, and "
                f"the window opens at cut {photo.cut_release}"
            )
        inputs = with_registered_weights(session, p.inputs)
        fitted_on = latest_corpus(date_inputs(session, inputs, frame))
        applied = applied_pins(session, declared, inputs)
        store = artifact_store()
        refuse_another_fit(session, store, declared, applied)
        with tempfile.TemporaryDirectory(prefix="protea-bundle-", dir=scratch_root()) as scratch:
            work = Path(scratch)
            record = self._build(store, declared, photo, inputs, work, emit)
            refuse_a_second_method(session, declared, photo, p.recipe, record["bundle_sha256"])
            info = weights_info(declared, photo, record, fitted_on)
            with beating(emit, "build_method_bundle.storing", HEARTBEAT_SECONDS):
                weights, found = store_bundle(session, store, work / "bundle", record, info)
        windows = fitting_windows(inputs)
        spec = method_spec(declared, photo, p.recipe, weights, applied)
        method = ensure_method(session, spec, windows)
        result = self._result(method, weights, windows, found)
        emit("build_method_bundle.done", method.short_name, result, "info")
        return OperationResult(result=result)

    @staticmethod
    def _build(
        store: Any,
        declared: MethodDeclaration,
        photo: CutPhoto,
        inputs: Sequence[BundleInputPayload],
        work: Path,
        emit: EmitFn,
    ) -> dict[str, Any]:
        """Fetch the inputs, write their manifest and build the bundle in ``work``."""
        with beating(emit, "build_method_bundle.fetching", HEARTBEAT_SECONDS):
            fetched = fetch_inputs(store, inputs, work / "inputs")
        size = sum(i.size for i in fetched)
        emit("build_method_bundle.inputs", f"{len(fetched)} inputs", {"bytes": size}, "info")
        manifest = InputsManifest(
            declared.code, photo.cut_release, str(photo.ontology_snapshot_id), tuple(fetched)
        )
        path = write_inputs_manifest(work / "inputs", manifest)
        record = build_bundle(path, work / "bundle", declared)
        fields = {"bundle_sha256": record["bundle_sha256"]}
        emit("build_method_bundle.built", f"{len(record['files'])} files", fields, "info")
        return record

    @staticmethod
    def _result(
        method: Method, weights: ModelWeights, windows: Sequence[TrainingWindow], found: bool
    ) -> dict[str, Any]:
        meta = weights.meta or {}
        fitted_on = weights.trained_on_annotation_set_id
        return {
            "method_id": str(method.id),
            "method": method.short_name,
            "model_weights_id": str(weights.id),
            "bundle_sha256": weights.sha256,
            "compartment": meta.get("compartment"),
            "bytes": meta.get("bytes"),
            "inputs_manifest_sha256": meta.get("inputs_manifest_sha256"),
            "trained_on_annotation_set_id": str(fitted_on) if fitted_on else None,
            "training_windows": [str(w.evaluation_set_id) for w in windows],
            "compartment_found": found,
        }


__all__ = [
    "BUNDLE_ROLE",
    "applied_pins",
    "KIND",
    "BuildMethodBundleOperation",
    "BuildMethodBundlePayload",
    "BundleInputPayload",
]
