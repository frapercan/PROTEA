"""Write the inputs of a native set's image-run method, ready for ``build_method_bundle``.

A method of rungs 0, 1, 2a, 2b, 10, 12a or 12b applied through the runtime image reads a
bundle of what its native operation read at the cut (ADR-D70; the files are declared in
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
- **A supervised head (rung 10)**: a set ``apply_supervised_head`` wrote names its head
  through its method's pin; the bundle holds the head's weights, the stored vectors of the
  window's targets and of the head's training members, and their embedding backend
  (:mod:`protea.core.operations._supervised_head_inputs`).
- **The segment encoder's neighbours (rung 12b)**: a nearest-neighbour arm's scored set,
  which names no method but an embedding configuration (``jepa-segments/<sha256>``). Its
  window is the payload's ``evaluation_set_id``, or the one window that declares the
  set's query set. From what ``predict_go_terms`` and ``score_prediction_set`` read: the
  donors' admitted rows (``read_admitted_rows``, the batch's own read) with their
  members' sequences, the encoder's vectors of the donors and of the held targets (the
  set's queries, the window's targets and the photo's truth and superset members) from
  ``sequence_embedding``, the held targets' denials (``protea.core.denials``), and the
  search and its reading from the two sets' receipts. A set whose search or reading this
  revision does not read (another depth, arithmetic or exclusion) is refused. They are read
  where the search's batch runs (below).
- **The own-annotation ranker (rung 9)**, given its fit (``model_weights_id``): the set
  is the own annotations set of the window the ranker is applied to, whose rows are the
  candidates. The bundle holds the fit's full model (as the store holds it), how the
  model reads the table (``model-inputs.json``), the window's feature table read at its
  t0 under the channels the fit counted (``candidates.parquet``) and each candidate
  term's ancestors under the window's ontology (``term-ancestors.parquet``); the
  recipe is the fit's. The model names the fit's weights and its fitting windows, so
  the method that applies the bundle pins the fit and names those windows as its
  training windows, and a window that one of them reaches past is refused by the
  bundle's leakage guard. That method is named by the fit, the fit's code plus
  ``-container`` (``own-annotation-ranker-<the first twelve characters of the fit's
  content digest>-container``,
  :data:`protea.core.method_runtime.own_annotation_ranker.CODE`): another fit at the
  same cut is another method, and the same fit exported again names the same one.
- **A source of a regime calibration (rung 7)**, given its fit (``model_weights_id``): the
  set is one ``apply_regime_calibration`` wrote, whose input names the source by its label
  and picks the image-run method of that source
  (:func:`protea.core.method_runtime.methods.calibrated_declaration`). The bundle holds the
  fit's document (as the store holds it) and what the apply reads of the input on the
  window at its t0, by the apply's own functions: its rows restored, each with the route
  and the band its evidence gives, every target's t0 category per aspect and the rows'
  terms' ancestors (:mod:`protea.core.operations._regime_calibration_inputs`). The fit and
  its fitting windows are named as the ranker's are; a set that checks the fit on one of
  its fitting windows is refused, and the input is certified on the window, as the
  evaluator certifies a set's inputs.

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

A NEAREST-NEIGHBOUR ARM'S INPUTS ARE READ ON THE BATCH'S QUEUE. The job checks the set and
its reading, then waits (deferred, one stage counted) for its stage
:mod:`protea.core.operations.export_segment_encoder_inputs` on ``protea.predictions.batch``,
which reads every donor's rows and vectors in that queue's worker and closes the job with
the export's result.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``prediction_set_id``
     - A set written by a native method of rungs 0, 1, 2a, 2b, 10, 12a or 12b whose image-run
       code the runtime of this revision declares; with ``model_weights_id``, the own
       annotations set of the window the ranker is applied to, or a set the regime
       calibration's apply wrote.
   * - ``model_weights_id``
     - Optional: the native fit whose model the bundle applies (``own_annotation_ranker``
       or ``regime_calibration`` weights).

.. rubric:: Result fields

``native_method`` (the native method's short name), ``prediction_set_id``, and
``payload``: ``method_code``, ``evaluation_set_id``, ``recipe`` and ``inputs``, the
payload of ``build_method_bundle``.
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import numpy as np
from protea_contracts.payloads import DonorPolicy
from pydantic import field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core import denials, earlier_names, queues
from protea.core._cut_state import window_state
from protea.core.contracts.operation import EmitFn, OperationResult, ProteaPayload
from protea.core.count_map import inputs as units_of
from protea.core.method_runtime import (
    count_map,
    homology_transfer,
    own_annotations,
    regime_calibration,
    segment_encoder,
    supervised_head,
    term_frequency,
)
from protea.core.method_runtime.contract import BundleRefused
from protea.core.method_runtime.methods import (
    MethodDeclaration,
    configuration_code,
    image_declaration,
)
from protea.core.method_write import (
    artifact_store,
    window_targets,
)
from protea.core.operations import run_count_map as counted
from protea.core.operations import run_homology_transfer as homology
from protea.core.operations import run_own_annotations as own
from protea.core.operations._bundle_inputs_common import (
    current_recipe,
    donor_set_rule,
    donors_of,
    refuse_another_method,
    refuse_another_population,
    spec_as_stored,
    stored,
)
from protea.core.operations._own_annotation_ranker_inputs import ranker_inputs
from protea.core.operations._regime_calibration_inputs import calibration_inputs
from protea.core.operations._supervised_head_inputs import supervised_head_inputs
from protea.core.operations._world_model_inputs import WORLD_MODEL_FILES, world_model_inputs
from protea.core.operations.predict_go_terms._aspect_rows import read_admitted_rows
from protea.core.operations.run_method import scratch_root
from protea.core.utils import contract_payload
from protea.core.vector_storage import refuse_sparse_configuration
from protea.infrastructure.orm.models.annotation.cut_photo import CutPhoto
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.annotation.go_term import GOTerm
from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
from protea.infrastructure.orm.models.embedding.model_weights import ModelWeights
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.orm.models.sequence.sequence import Sequence as SequenceRow


class ExportBundleInputsPayload(ProteaPayload, frozen=True):
    """The native set whose image-run method's bundle inputs are written, its window when the
    set names none (a nearest-neighbour arm's), and a fit it applies."""

    prediction_set_id: str
    evaluation_set_id: str | None = None
    model_weights_id: str | None = None

    @field_validator("prediction_set_id", "evaluation_set_id", "model_weights_id", mode="before")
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


#: The rows of ``sequence_embedding`` one statement reads for an export.
_EMBEDDED_CHUNK = 20_000


def configuration_window(session: Session, pset: PredictionSet, named: str | None) -> EvaluationSet:
    """The window a nearest-neighbour arm's set was read on: the one named, or the one
    window that declares the set's query set as its targets (its sample or its set)."""
    if named is not None:
        window = session.get(EvaluationSet, uuid.UUID(named))
        if window is None:
            raise BundleRefused(f"evaluation set {named} not found")
        return window
    found = set(
        session.execute(
            select(EvaluationSet.id).where(EvaluationSet.target_query_set_id == pset.query_set_id)
        ).scalars()
    ) | set(
        session.execute(
            select(QuerySet.evaluation_set_id).where(
                QuerySet.id == pset.query_set_id, QuerySet.evaluation_set_id.is_not(None)
            )
        ).scalars()
    )
    if pset.query_set_id is None or len(found) != 1:
        raise BundleRefused(
            f"prediction set {pset.id} names no window, and its query set names {len(found)}: "
            "name the window it was read on (evaluation_set_id)"
        )
    window = session.get(EvaluationSet, found.pop())
    assert window is not None
    return window


def configuration_set(
    session: Session, pset: PredictionSet, named: str | None
) -> tuple[EvaluationSet, EmbeddingConfig, MethodDeclaration]:
    """A nearest-neighbour arm's scored set: its window, its configuration and the image-run
    method its configuration and donors name (:func:`configuration_code`)."""
    meta = pset.meta or {}
    config = (
        session.get(EmbeddingConfig, pset.embedding_config_id)
        if pset.embedding_config_id is not None
        else None
    )
    if config is None or not meta.get("scored_from"):
        raise BundleRefused(
            f"prediction set {pset.id} names no method, and is not a scored nearest-neighbour "
            "set of an embedding configuration"
        )
    window = configuration_window(session, pset, named)
    donors = donors_of(session, pset, window)
    if donors is None:
        raise BundleRefused(f"no image-run code names the donors of prediction set {pset.id}")
    return window, config, image_declaration(configuration_code(config.model_name, donors), donors)


def retrieval_of(
    pset: PredictionSet, candidates: PredictionSet, config: EmbeddingConfig
) -> segment_encoder.Retrieval:
    """The search and its reading the two sets' receipts state, refused unless the image reads
    them: depth 1 with the embedding_only arithmetic over an exact cosine search, aspect by
    aspect, the query's own accession out, nothing propagated, no threshold."""
    meta, scoring = pset.meta or {}, (pset.meta or {}).get("scoring") or {}
    weights = {k: float(v) for k, v in (scoring.get("weights") or {}).items() if v}
    depth = scoring.get("depth") or {}
    read = (
        scoring.get("formula"),
        weights,
        bool(scoring.get("evidence_weights") or scoring.get("params")),
        (depth.get("max_k_position"), depth.get("max_distance"), depth.get("max_sequence_rank")),
    )
    searched = (
        meta.get("aspect_separated_knn"),
        meta.get("exclude_self_neighbour"),
        meta.get("self_exclusion"),
        bool(meta.get("expand_votes_to_ancestors") or meta.get("embedding_transform")),
        meta.get("metric", "cosine"),
        meta.get("search_backend", "numpy"),
        candidates.distance_threshold,
    )
    if read != ("linear", {"embedding_similarity": 1.0}, False, (1, None, None)) or searched != (
        True,
        True,
        "accession",
        False,
        "cosine",
        "numpy",
        None,
    ):
        raise BundleRefused(
            f"prediction set {pset.id} reads {read} over the search {searched}; this revision "
            "reads a nearest-neighbour arm at depth 1 with embedding_only over an exact cosine "
            "search, aspect by aspect, its own accession out"
        )
    return segment_encoder.Retrieval(config.model_name, int(candidates.limit_per_entry))


def embedded(session: Session, config_id: uuid.UUID, md5s: set[str]) -> dict[str, Any]:
    """The configuration's vector of each sequence that has one, by md5, in half precision."""
    refuse_sparse_configuration(session, config_id, "export_bundle_inputs", BundleRefused)
    wanted, found = sorted(md5s), {}
    for start in range(0, len(wanted), _EMBEDDED_CHUNK):
        rows = session.execute(
            select(SequenceRow.sequence_hash, SequenceEmbedding.embedding)
            .join(SequenceEmbedding, SequenceEmbedding.sequence_id == SequenceRow.id)
            .where(
                SequenceEmbedding.embedding_config_id == config_id,
                SequenceEmbedding.chunk_index_s == 0,
                SequenceRow.sequence_hash.in_(wanted[start : start + _EMBEDDED_CHUNK]),
            )
        )
        for md5, vector in rows:
            found[str(md5)] = np.asarray(vector.to_list(), dtype=np.float16)
    return found


def held_targets(
    session: Session, pset: PredictionSet, window: EvaluationSet, photo: CutPhoto
) -> dict[str, str]:
    """accession -> md5 of the targets a bundle holds: the set's queries, the window's
    targets and the photo's truth and superset members, by their sequences at the cut."""
    held = units_of.truth_and_superset_md5s(session, photo.id)
    targets, _ = window_targets(session, window)
    held |= units_of.member_md5s(session, photo.id, targets)
    if pset.query_set_id is not None:
        entries = session.execute(
            select(QuerySetEntry.accession, SequenceRow.sequence_hash)
            .join(SequenceRow, SequenceRow.id == QuerySetEntry.sequence_id)
            .where(QuerySetEntry.query_set_id == pset.query_set_id)
        )
        held |= {str(a): str(m) for a, m in entries}
    return held


def admitted_donor_rows(
    session: Session, pset: PredictionSet, photo: CutPhoto
) -> tuple[dict[str, str], list[tuple[str, str, str, str, str, str]]]:
    """Each donor's sequence at the photo, and the rows its policy admits, as the batch reads
    them (``read_admitted_rows``): (md5, accession, GO id, aspect, evidence code, qualifier),
    each term named by its own row, whatever snapshot it belongs to."""
    policy = DonorPolicy.model_validate(pset.meta["donor_policy"])
    donors: set[str] = set()
    _, go_maps = read_admitted_rows(
        session, pset.annotation_set_id, policy, segment_encoder.ASPECTS, donors=donors
    )
    md5_of = units_of.member_md5s(session, photo.id, donors)
    ids = {int(n["go_term_id"]) for per in go_maps.values() for a in per.values() for n in a}
    go_id = dict(session.execute(select(GOTerm.id, GOTerm.go_id).where(GOTerm.id.in_(ids))).all())
    rows = [
        (
            md5_of[a],
            a,
            str(go_id[int(n["go_term_id"])]),
            aspect,
            n["evidence_code"] or "",
            n["qualifier"] or "",
        )
        for aspect, per_donor in go_maps.items()
        for a, annotations in per_donor.items()
        if a in md5_of
        for n in annotations
    ]
    return md5_of, rows


def held_denials(
    session: Session, pset: PredictionSet, held: Iterable[str]
) -> list[tuple[str, str, str]]:
    """The held targets' denied terms at t0, as both native steps drop them
    (``protea.core.denials``), each with its aspect in the set's snapshot."""
    denied = denials.denied_pairs(session, pset.annotation_set_id, pset.ontology_snapshot_id, held)
    aspect_of = dict(
        session.execute(
            select(GOTerm.go_id, GOTerm.aspect).where(
                GOTerm.ontology_snapshot_id == pset.ontology_snapshot_id,
                GOTerm.go_id.in_(sorted({g for _, g in denied})),
            )
        ).all()
    )
    return [(a, g, str(aspect_of[g])) for a, g in denied if g in aspect_of]


def checked_reading(
    session: Session, pset: PredictionSet, window: EvaluationSet, config: EmbeddingConfig
) -> tuple[segment_encoder.Retrieval, CutPhoto]:
    """A nearest-neighbour arm's search and reading, and its window's photo, checked before any
    donor's row or vector is read: a reading the image does not take (:func:`retrieval_of`), or
    a set that transfers from another corpus than the photo's, is refused."""
    candidates = session.get(PredictionSet, uuid.UUID(str(pset.meta["scored_from"])))
    assert candidates is not None
    retrieval = retrieval_of(pset, candidates, config)
    photo = own.resolve(session, str(window.id))[1]
    if photo.annotation_set_id != pset.annotation_set_id:
        raise BundleRefused(
            f"prediction set {pset.id} transfers from another corpus than the window's photo"
        )
    return retrieval, photo


def segment_encoder_inputs(
    session: Session,
    store: Any,
    pset: PredictionSet,
    window: EvaluationSet,
    arm: tuple[EmbeddingConfig, MethodDeclaration],
    work: Path,
) -> list[dict[str, Any]]:
    """Rung 12b: the donors' admitted rows and vectors, the held targets' vectors and
    denials, and the search and its reading, read as the native arm read them."""
    config, declared = arm
    retrieval, photo = checked_reading(session, pset, window, config)
    md5_of, rows = admitted_donor_rows(session, pset, photo)
    held = held_targets(session, pset, window, photo)
    vectors = embedded(session, config.id, set(md5_of.values()) | set(held.values()))
    written = segment_encoder.write_segment_encoder_inputs(
        work,
        retrieval,
        vectors,
        [r for r in rows if r[0] in vectors],
        held_denials(session, pset, held),
    )
    refs = [f"cut_photo:{photo.id}", f"annotation_set:{pset.annotation_set_id}"]
    refs.append(f"embedding_config:{config.id}")
    native = f"{declared.reproduces}-{photo.cut_release}"
    return [stored(store, pset, window, written[n], refs, native) for n in segment_encoder.FILES]


#: The stage that reads a nearest-neighbour arm's inputs
#: (:mod:`protea.core.operations.export_segment_encoder_inputs`), and the queue it runs on:
#: the nearest-neighbour batch's, whose work is reading that reference whole.
SEGMENT_ENCODER_STAGE = "export_segment_encoder_inputs"
_BATCH_QUEUE = queues.PREDICTIONS_BATCH


class ExportBundleInputsOperation:
    """Write a native set's image-run bundle inputs and return build_method_bundle's payload."""

    name = "export_bundle_inputs"
    description = (
        "Write the inputs of a native set's image-run method (ADR-D70): what the native "
        "operation of rungs 0, 1, 2a, 2b, 10, 12a or 12b read at the window's t0 for the set, "
        "or, given a fit the image applies (rungs 7 and 9), the fit's model and what its apply "
        "reads, by the same functions, as the files the method's bundle holds, each in the "
        "store by its sha256; returns the payload build_method_bundle takes."
    )

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        return f"bundle inputs of set {str(payload.get('prediction_set_id', ''))[:8]}"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        p = ExportBundleInputsPayload.model_validate(contract_payload(payload))
        if p.model_weights_id is not None:
            fit = session.get(ModelWeights, uuid.UUID(p.model_weights_id))
            if fit is not None and fit.kind == regime_calibration.APPLIED_KIND:
                return self._calibration(session, p, emit)
            return self._ranker(session, p, emit)
        found = session.get(PredictionSet, uuid.UUID(p.prediction_set_id))
        if found is not None and found.method_id is None:
            return self._configuration_arm(session, found, p.evaluation_set_id, payload)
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
            elif tuple(paths) == supervised_head.FILES:
                inputs = supervised_head_inputs(session, store, pset, window, work)
            elif tuple(paths) == WORLD_MODEL_FILES:
                inputs = world_model_inputs(session, store, pset, window, work)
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
    def _configuration_arm(
        session: Session, pset: PredictionSet, named: str | None, payload: Mapping[str, Any]
    ) -> OperationResult:
        """A nearest-neighbour arm's set, which names an embedding configuration and no method:
        checked here before any donor's row or vector is read, then read by its stage on the
        batch's queue, which closes this job with the export's result (the module docstring)."""
        window, config, declared = configuration_set(session, pset, named)
        checked_reading(session, pset, window, config)
        if not payload.get("_job_id"):
            raise BundleRefused(
                f"prediction set {pset.id} is read by {SEGMENT_ENCODER_STAGE} on {_BATCH_QUEUE}, "
                "which closes the job that asked for it: run the export as a job"
            )
        job_id = str(uuid.UUID(str(payload["_job_id"])))
        read = {"prediction_set_id": str(pset.id), "evaluation_set_id": str(window.id)}
        message = {
            "operation": SEGMENT_ENCODER_STAGE,
            "job_id": job_id,
            "payload": {**read, "parent_job_id": job_id},
        }
        return OperationResult(
            result={**read, "method_code": declared.code, "stage": SEGMENT_ENCODER_STAGE},
            progress_current=0,
            progress_total=1,
            deferred=True,
            publish_operations=[(_BATCH_QUEUE, message)],
        )

    @staticmethod
    def _ranker(session: Session, p: ExportBundleInputsPayload, emit: EmitFn) -> OperationResult:
        """Rung 9's inputs: the fit's model and the window's candidates (:func:`ranker_inputs`),
        for the method named by the fit."""
        store = artifact_store()
        with tempfile.TemporaryDirectory(prefix="protea-inputs-", dir=scratch_root()) as scratch:
            window, declared, recipe, inputs = ranker_inputs(
                session, store, str(p.model_weights_id), p.prediction_set_id, Path(scratch)
            )
        result = {
            "native_method": None,
            "prediction_set_id": p.prediction_set_id,
            "model_weights_id": p.model_weights_id,
            "payload": {
                "method_code": declared.code,
                "evaluation_set_id": str(window.id),
                "recipe": recipe,
                "inputs": inputs,
            },
        }
        emit("export_bundle_inputs.done", declared.code, result, "info")
        return OperationResult(result=result)

    @staticmethod
    def _calibration(
        session: Session, p: ExportBundleInputsPayload, emit: EmitFn
    ) -> OperationResult:
        """Rung 7's inputs: the fit and one source's rows (:func:`calibration_inputs`)."""
        store = artifact_store()
        with tempfile.TemporaryDirectory(prefix="protea-inputs-", dir=scratch_root()) as scratch:
            found = calibration_inputs(
                session, store, str(p.model_weights_id), p.prediction_set_id, Path(scratch)
            )
        result = {
            "native_method": found.native_method,
            "prediction_set_id": p.prediction_set_id,
            "model_weights_id": p.model_weights_id,
            "payload": {
                "method_code": found.declared.code,
                "evaluation_set_id": found.window_id,
                "recipe": found.recipe,
                "inputs": found.inputs,
            },
        }
        emit("export_bundle_inputs.done", found.declared.code, result, "info")
        return OperationResult(result=result)


__all__ = [
    "ExportBundleInputsOperation",
    "ExportBundleInputsPayload",
    "configuration_set",
    "configuration_window",
    "current_recipe",
    "donor_set_rule",
    "donors_of",
    "native_set",
    "ranker_inputs",
    "spec_as_stored",
]
