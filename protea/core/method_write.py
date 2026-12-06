"""How a native method's results enter the platform (ADR-D64, decision 1).

A method fitted and run inside the platform writes three things, and this module
is the one way to write them:

- its ``method`` row, derived from its spec (``Method.from_spec``): the same spec
  is the same row, so a deterministic refit finds the row it made before;
- a ``prediction_set`` that names the method and no embedding configuration;
- its scores, in one of the two forms the evaluator reads: ``go_prediction`` rows
  whose score is ``method_score`` (the scorer reads them under the
  ``method_score`` formula), with one ``prediction_explanation`` per row when its
  spec says it explains; or, for a method whose rows carry nothing but a score,
  one ``prediction_score`` row per protein with its terms and their scores
  (:func:`copy_scores`), about thirty times smaller.

The rows go in by COPY or by one insert per block of proteins: the set is new, its
id was made here, and every (protein, term) pair is written once, so nothing can
conflict.

TWO MORE THINGS A NATIVE WRITER SAYS. The facts behind its rows (a homology vote's
donors, a term's counts, the channels of an own annotation) go to the artifact
store (:func:`artifact_store`) as one parquet named by its sha256
(:func:`store_evidence`), which the set records as ``evidence_artifact``. And the
proteins it was asked about are spelled one way (:func:`declared_targets`): a
window that declares its targets (a toy window's sample, ``target_query_set_id``;
a full window's ``evaluation_targets`` set) names them by that query set, which
the set records as its ``query_set_id``; a window that declares none is asked
about its truth's targets, recorded by their digest (``query_population``) as
before.

A STORED SET IS HANDED BACK ONLY WHEN THE RUNNING CODE WROTE IT. A writer asked
again for what it already wrote (the same method on the same window, for the same
declared targets, from the same inputs) hands the stored set back only when its
``code_revision`` and ``dependency_revisions`` equal the running code's: the fields
the method seal compares, compared as it compares them (:func:`decide_reuse`). Code
that names no code (an ``unknown`` or ``+dirty`` revision, no sibling commit) is
handed nothing back, since such values agree with nothing
(:mod:`protea.core.code_revision`). Otherwise the writer runs again and writes a set
that records the running revision, and its job result names the newest sets it did
not reuse (``sets_not_reused``). A set handed back under other code carries a revision
the running code never had, and the seal refuses every comparison of it with the sets
the running code wrote: on 2026-12-06 a calibration's apply handed back a set written
six days earlier under another revision, and every comparison of that ladder stage
against it was refused.
"""

from __future__ import annotations

import io
import json
import math
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import insert, select, text
from sqlalchemy.orm import Session

from protea.core._artifact_identity import sha256_of_bytes
from protea.core.code_revision import code_revision, dependency_revisions, is_identifying
from protea.core.contracts.method import MethodSpec, TrainingWindow
from protea.core.evaluation import load_evaluation_data_for_set
from protea.core.operations._window_on_sample import declared_sample
from protea.core.query_population import population_of
from protea.infrastructure.orm.models.annotation.evaluation_set import EvaluationSet
from protea.infrastructure.orm.models.embedding.prediction_score import PredictionScore
from protea.infrastructure.orm.models.embedding.prediction_set import PredictionSet
from protea.infrastructure.orm.models.method.method import Method
from protea.infrastructure.orm.models.query.query_set import QuerySet, QuerySetEntry
from protea.infrastructure.settings import load_settings
from protea.infrastructure.storage import get_artifact_store

#: Proteins per insert of compact scores: a block of arrays, not one statement per row.
_SCORE_BLOCK = 500
#: Unknown term ids named in a refusal, at most.
_NAMED = 10


class NativeWriteRefused(ValueError):
    """Rows a native method may not write, or targets it cannot read, with the reason."""


def ensure_method(
    session: Session, spec: MethodSpec, windows: Sequence[TrainingWindow] = ()
) -> Method:
    """The method row of ``spec``, created on first use."""
    row = session.get(Method, spec.method_id)
    if row is None:
        row = Method.from_spec(spec, windows)
        session.add(row)
        session.flush()
    return row


@dataclass(frozen=True)
class SetContext:
    """What a method's prediction set says besides its rows."""

    annotation_set_id: uuid.UUID
    ontology_snapshot_id: uuid.UUID
    limit_per_entry: int
    description: str
    meta: dict[str, Any] = field(default_factory=dict)
    job_id: uuid.UUID | None = None
    #: The proteins the method was asked about (protea.core.query_population):
    #: a window's targets for a method that reads a window.
    population: dict[str, Any] | None = None
    #: The declared query set it was asked about instead (:func:`declared_targets`).
    #: A set names its population one way: by this set, or by the digest above.
    query_set_id: uuid.UUID | None = None


def new_prediction_set(session: Session, method: Method, context: SetContext) -> PredictionSet:
    """A prediction set produced by ``method``, flushed so its rows can name it."""
    if context.query_set_id is not None and context.population:
        raise NativeWriteRefused(
            "a set names the proteins it was asked about once: by its query set or by the "
            "digest of the list it was handed, not both"
        )
    row = PredictionSet(
        id=uuid.uuid4(),
        embedding_config_id=None,
        method_id=method.id,
        annotation_set_id=context.annotation_set_id,
        ontology_snapshot_id=context.ontology_snapshot_id,
        query_set_id=context.query_set_id,
        limit_per_entry=context.limit_per_entry,
        description=context.description,
        meta={
            "algorithm": "native_method",
            "method": method.short_name,
            **context.meta,
            # Written last, so a method's own keys cannot stand in for them: the
            # code and libraries that wrote the rows, as a retrieval's receipt
            # records them, and the proteins asked about. A comparison refuses a
            # set that does not say all three (protea.core.method_seal).
            **running_revisions(),
            **({"query_population": context.population} if context.population else {}),
        },
        job_id=context.job_id,
        producer_git_sha=code_revision(),
    )
    session.add(row)
    session.flush()
    return row


#: The fields a set records for the code that wrote it (:func:`new_prediction_set`): the
#: repository's revision and the commit of each pinned sibling
#: (:mod:`protea.core.code_revision`). The method seal holds both equal across a comparison and
#: refuses a set that does not record them (``protea.core.method_seal``: method identity in
#: ``MUST_BE_RECORDED``); :func:`decide_reuse` holds them equal before it hands a set back.
REVISION_FIELDS: tuple[str, ...] = ("code_revision", "dependency_revisions")

#: Stored sets a rerun's ``sets_not_reused`` names, at most: the newest. A request asked
#: again after every deploy keeps one set per revision until a retention rule removes old
#: ones, and the message of the event that reports the rerun says how many it left out.
NOT_REUSED_NAMED = 10


def running_revisions() -> dict[str, Any]:
    """The revisions a set written now records (:func:`new_prediction_set`), by the seal's names.

    The repository's revision this process loaded and the commit of each pinned
    sibling, under :data:`REVISION_FIELDS`.
    """
    running = {"code_revision": code_revision(), "dependency_revisions": dependency_revisions()}
    return {name: running[name] for name in REVISION_FIELDS}


def revisions_of(pset: PredictionSet) -> dict[str, Any]:
    """The revisions a stored set recorded, by the seal's names; None where it recorded none."""
    meta = pset.meta or {}
    return {name: meta.get(name) for name in REVISION_FIELDS}


def unnamed_running_code(running: dict[str, Any]) -> str | None:
    """Why the running code cannot call a stored set its own, or None when it can.

    A ``code_revision`` that identifies no code (``unknown``, or a tree with uncommitted
    changes: :func:`protea.core.code_revision.is_identifying`) and an empty map of sibling
    commits name no code, and :mod:`protea.core.code_revision` treats such values as
    agreeing with nothing, as the predict batch's guard and the evaluation set's reuse
    read them. Two of them compare equal and say nothing about the code behind either.
    """
    reasons = []
    if not is_identifying(running["code_revision"]):
        reasons.append(f"the running code_revision {running['code_revision']!r} names no code")
    if not running["dependency_revisions"]:
        reasons.append("the running code records no sibling commit (dependency_revisions is {})")
    return " and ".join(reasons) or None


@dataclass(frozen=True)
class ReuseDecision:
    """What a memoized writer may hand back for its request, and what it may not.

    ``reused`` is the oldest stored set of the request that the running code wrote,
    or None. ``not_reused`` names, oldest first, every stored set of the request that
    another code wrote: its ``prediction_set_id``, the revision fields it differs in
    (``differs_in``) and the value it recorded for each of them, under the field's own
    name. ``not_compared_because`` says why no stored set was compared at all, when the
    running code names no code (:func:`unnamed_running_code`): text for an event's
    message, never a stored field.
    """

    reused: PredictionSet | None
    not_reused: tuple[dict[str, Any], ...] = ()
    not_compared_because: str | None = None

    def reuse_record(self) -> dict[str, Any]:
        """What a reuse records: the set handed back and the revision it shares with the
        running code (``same_revision``)."""
        if self.reused is None:
            raise ValueError("no stored set of this request was written by the running code")
        return {
            "prediction_set_id": str(self.reused.id),
            "same_revision": revisions_of(self.reused),
        }

    def reuse_result(self) -> dict[str, Any]:
        """A reuse's job result: :meth:`reuse_record`, ``skipped`` as every memoized writer
        says it."""
        return {**self.reuse_record(), "skipped": True}

    def rerun_record(self) -> dict[str, Any]:
        """What the job result of a set written instead records: the newest
        :data:`NOT_REUSED_NAMED` stored sets of the request it did not reuse and why
        (``sets_not_reused``); nothing when there were none. The set itself records the
        running revision, as any set does."""
        named = self.not_reused[-NOT_REUSED_NAMED:]
        if not named:
            return {}
        return {"sets_not_reused": [dict(entry) for entry in named]}

    def rerun_message(self, said: str | None = None) -> str | None:
        """The message of the event that reports a set written instead: ``said``, then why no
        stored set was compared, then how many older sets ``sets_not_reused`` leaves out;
        None when there is nothing to say."""
        notes = [said, self.not_compared_because]
        left_out = len(self.not_reused) - NOT_REUSED_NAMED
        if left_out > 0:
            notes.append(
                f"sets_not_reused names the newest {NOT_REUSED_NAMED} of the "
                f"{len(self.not_reused)} stored sets of this request that other code wrote; "
                f"{left_out} older ones are left out"
            )
        return "; ".join(note for note in notes if note) or None


def decide_reuse(found: Iterable[PredictionSet]) -> ReuseDecision:
    """Reuse a stored set only when the running code wrote it.

    ``found`` are the stored sets of one request (the same method on the same window,
    for the same declared targets, from the same inputs), oldest first. A set is the
    running code's when each field of :data:`REVISION_FIELDS` it recorded equals the
    value the running code records (:func:`running_revisions`), compared as the method
    seal compares two sets; a set that recorded none of them is never the running code's.
    The oldest such set is reused. Every other set is named with the fields it differs in
    and the values it recorded, and the writer runs again: the set it writes records the
    running revision, so the seal compares it with every set the running code wrote.

    Running code that names no code (:func:`unnamed_running_code`) reuses nothing and
    names no set, since equal values of that kind do not say the same code wrote both:
    the writer runs again, and the decision says why in ``not_compared_because``. Such a
    set is never handed back later either, since it names no code itself.
    """
    running = running_revisions()
    unnamed = unnamed_running_code(running)
    if unnamed is not None:
        stored = sum(1 for _ in found)
        return ReuseDecision(
            None,
            not_compared_because=(
                f"{unnamed}, so none of the {stored} stored sets of this request was compared "
                "or handed back, and the set written now will not be handed back either"
            ),
        )
    reused: PredictionSet | None = None
    not_reused: list[dict[str, Any]] = []
    for pset in found:
        recorded = revisions_of(pset)
        differs = [name for name in REVISION_FIELDS if recorded[name] != running[name]]
        if not differs:
            if reused is None:
                reused = pset
            continue
        not_reused.append(
            {
                "prediction_set_id": str(pset.id),
                "differs_in": differs,
                **{name: recorded[name] for name in differs},
            }
        )
    return ReuseDecision(reused, tuple(not_reused))


def decide_reuse_on_window(
    session: Session,
    method_id: uuid.UUID,
    window_id: uuid.UUID | str,
    declared: DeclaredTargets | None,
    same_request: Callable[[PredictionSet], bool] | None = None,
) -> ReuseDecision:
    """What method ``method_id`` already wrote on window ``window_id`` for this request,
    as a reuse.

    The sets the method wrote on the window (``meta.evaluation_set_id``) for the proteins
    the request asks about, oldest first, those for which ``same_request`` holds (the same
    inputs, the same receipt; every set when it is None), decided by :func:`decide_reuse`.
    The proteins are the window's declared target set (``declared``,
    :func:`declared_targets`), which a set records as its ``query_set_id``; a window that
    declares none is asked about its truth's targets, and its sets record no query set. A
    set written before the window declared its targets is another request: the seal
    refuses it wherever a set naming the declared set is required.
    """
    asked = declared.query_set_id if declared is not None else None
    found = session.execute(
        select(PredictionSet)
        .where(
            PredictionSet.method_id == method_id,
            PredictionSet.meta["evaluation_set_id"].astext == str(window_id),
            PredictionSet.query_set_id.is_not_distinct_from(asked),
        )
        .order_by(PredictionSet.created_at, PredictionSet.id)
    ).scalars()
    return decide_reuse(pset for pset in found if same_request is None or same_request(pset))


def _raw(session: Session) -> Any:
    return session.connection().connection.driver_connection


def copy_predictions(
    session: Session, pset: PredictionSet, rows: Iterable[tuple[str, int, float]]
) -> int:
    """(accession, go_term_id, score) rows into ``go_prediction``; how many went in."""
    name = str(pset.meta["method"])
    count = 0
    with _raw(session).cursor() as cur:
        with cur.copy(
            "COPY go_prediction (prediction_set_id, protein_accession, go_term_id, "
            "ref_protein_accession, method_score) FROM STDIN"
        ) as copy:
            for accession, term_id, score in rows:
                copy.write_row((pset.id, accession, int(term_id), name, float(score)))
                count += 1
    return count


def copy_explanations(
    session: Session, pset: PredictionSet, rows: Iterable[tuple[str, int, dict[str, Any]]]
) -> int:
    """(accession, go_term_id, payload) rows into ``prediction_explanation``."""
    count = 0
    with _raw(session).cursor() as cur:
        with cur.copy(
            "COPY prediction_explanation (prediction_set_id, accession, go_term_id, payload) "
            "FROM STDIN"
        ) as copy:
            for accession, term_id, payload in rows:
                copy.write_row((pset.id, accession, int(term_id), json.dumps(payload)))
                count += 1
    return count


def _by_protein(rows: Iterable[tuple[str, int, float]]) -> dict[str, dict[int, float]]:
    """The rows grouped by protein, refusing a pair given twice or a score that is no probability."""
    grouped: dict[str, dict[int, float]] = defaultdict(dict)
    for accession, term_id, score in rows:
        terms = grouped[accession]
        term, value = int(term_id), float(score)
        if term in terms:
            raise NativeWriteRefused(
                f"term {term} of {accession} is given twice; a set scores a pair once"
            )
        if not math.isfinite(value) or not 0.0 <= value <= 1.0:
            raise NativeWriteRefused(
                f"term {term} of {accession} scores {value!r}; a native method's score is a "
                "finite number between 0 and 1"
            )
        terms[term] = value
    return grouped


def copy_scores(
    session: Session, pset: PredictionSet, rows: Iterable[tuple[str, int, float]]
) -> int:
    """(accession, go_term_id, score) rows as compact ``prediction_score`` rows; how many pairs.

    ``prediction_score`` holds its terms in an array, which cannot carry a foreign
    key, and a native writer has no candidate rows to take its ids from. So every
    term id is checked against the set's ontology snapshot, the window's t0
    snapshot for a native writer (its pivot, which LAFA's frame reads at t0), and a
    set naming an id the snapshot does not hold is refused, with the ids named,
    before a row is written. One row per protein, its terms ascending.
    """
    grouped = _by_protein(rows)
    asked = sorted({term for terms in grouped.values() for term in terms})
    known = set(
        session.execute(
            text("SELECT id FROM go_term WHERE ontology_snapshot_id = :s AND id = ANY(:ids)"),
            {"s": pset.ontology_snapshot_id, "ids": asked},
        ).scalars()
    )
    unknown = [term for term in asked if term not in known]
    if unknown:
        raise NativeWriteRefused(
            f"{len(unknown)} term ids are not terms of the set's ontology snapshot "
            f"{pset.ontology_snapshot_id} (first {unknown[:_NAMED]}); an array cannot carry a "
            "foreign key, so the writer checks them and writes nothing"
        )
    blocks: list[dict[str, Any]] = [
        {
            "prediction_set_id": pset.id,
            "protein_accession": accession,
            "go_term_ids": sorted(terms),
            "scores": [terms[term] for term in sorted(terms)],
        }
        for accession, terms in sorted(grouped.items())
        if terms
    ]
    for start in range(0, len(blocks), _SCORE_BLOCK):
        session.execute(insert(PredictionScore), blocks[start : start + _SCORE_BLOCK])
    return sum(len(terms) for terms in grouped.values())


class DeclaredTargets(NamedTuple):
    """A window's declared target set: the query set and its proteins, sorted."""

    query_set_id: uuid.UUID
    source_kind: str
    accessions: tuple[str, ...]


def _declared_set(session: Session, eset: EvaluationSet) -> QuerySet | None:
    """The window's one ``evaluation_targets`` set, or None when it has none."""
    found = (
        session.execute(
            select(QuerySet).where(
                QuerySet.evaluation_set_id == eset.id,
                QuerySet.source_kind == "evaluation_targets",
            )
        )
        .scalars()
        .all()
    )
    if len(found) > 1:
        raise NativeWriteRefused(
            f"window {eset.id} has {len(found)} evaluation_targets sets "
            f"({sorted(str(s.id) for s in found)}); a method must know which population "
            "it is asked about"
        )
    return found[0] if found else None


def declared_targets(session: Session, eset: EvaluationSet) -> DeclaredTargets | None:
    """The window's declared target set, or None for a window that declares none.

    A toy window names its sample (``target_query_set_id``), read as every reader
    of a declared sample reads one (:func:`declared_sample`): a ``window_sample``
    set whose entries hash to its own sha256, the digest of its sorted accessions.
    A full window names its ``evaluation_targets`` set, when it has exactly one:
    the one the ladder's driver declares before any apply. A window with neither
    keeps today's reading of its truth's targets, and the caller says so by the
    digest.
    """
    query_set: QuerySet | None
    if eset.target_query_set_id is not None:
        sample = declared_sample(session, eset.target_query_set_id)
        query_set, accessions = sample.query_set, sample.accessions
    else:
        query_set = _declared_set(session, eset)
        if query_set is None:
            return None
        accessions = frozenset(
            session.execute(
                select(QuerySetEntry.accession).where(QuerySetEntry.query_set_id == query_set.id)
            ).scalars()
        )
    if not accessions:
        raise NativeWriteRefused(f"the target set {query_set.id} of window {eset.id} is empty")
    return DeclaredTargets(query_set.id, str(query_set.source_kind), tuple(sorted(accessions)))


def window_targets(
    session: Session, eset: EvaluationSet
) -> tuple[list[str], DeclaredTargets | None]:
    """The proteins a native method reads on ``eset``, and the set that declares them.

    The declared target set when the window has one, without reading the window's
    truth; otherwise the proteins its truth scores in any category, as every
    native writer read them before (and their stored rows do not change).
    """
    declared = declared_targets(session, eset)
    if declared is not None:
        return list(declared.accessions), declared
    truth, _ = load_evaluation_data_for_set(session, eset)
    return sorted(set(truth.nk) | set(truth.lk) | set(truth.pk)), None


def population_spelling(targets: Iterable[str], declared: DeclaredTargets | None) -> dict[str, Any]:
    """The ``SetContext`` fields that name the proteins asked about, spelled one way."""
    if declared is not None:
        return {"query_set_id": declared.query_set_id, "population": None}
    return {"query_set_id": None, "population": population_of(targets)}


def artifact_store() -> Any:
    """The artifact store this checkout's settings name: what a native writer reads and writes."""
    return get_artifact_store(load_settings(Path(__file__).resolve().parents[2]))


def store_evidence(
    store: Any, table: pa.Table, *, method_name: str, evaluation_set_id: uuid.UUID
) -> dict[str, Any]:
    """Put the facts behind a set's rows in the artifact store; the record its meta keeps.

    One parquet, named by the sha256 of its bytes under the method and the window,
    so the same facts written again land on the same key. The record is the
    set's ``evidence_artifact``: the uri, the sha256 and the rows.
    """
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    blob = buffer.getvalue()
    digest = sha256_of_bytes(blob)
    key = f"method-evidence/{method_name}/{evaluation_set_id}/{digest}.parquet"
    return {"uri": str(store.put(key, blob)), "sha256": digest, "rows": table.num_rows}


__all__ = [
    "NOT_REUSED_NAMED",
    "REVISION_FIELDS",
    "DeclaredTargets",
    "NativeWriteRefused",
    "ReuseDecision",
    "SetContext",
    "artifact_store",
    "copy_explanations",
    "copy_predictions",
    "copy_scores",
    "decide_reuse",
    "decide_reuse_on_window",
    "declared_targets",
    "ensure_method",
    "new_prediction_set",
    "population_spelling",
    "revisions_of",
    "running_revisions",
    "store_evidence",
    "unnamed_running_code",
    "window_targets",
]
