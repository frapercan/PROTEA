"""Give the universe its sequences, its audit dates and its merged accessions.

WHY THIS IS ITS OWN OPERATION, AND WHY IT RUNS ONCE. ``extract_goa_universe``
walks a GAF and writes accessions; nothing it writes needs UniProt. The sequences
do, and they are needed ONCE, over the union of all 75 releases, after the series
is finished. Doing it per release instead -- which is what ``ensure_goa_universe``
did -- asked UniProt again at every release that annotates the same protein, and
asked again for accessions UniProt does not serve at all: measured at 34% of the
requests across the ten passes that ran that way.

So the shape here is the one 8 of the platform's 9 networked operations already
have: one declared source, one pass over the population, transport in the
``protea_sources`` plugin. ``protea.core.operations._universe_http`` -- a private
115-line copy of the plugin's retry logic, down to the same ``{429, 500, 502, 503,
504}`` set and the same ``Retry-After`` handling -- is gone with it.

WHAT "THE POPULATION" IS, and why it is a query rather than a payload. Every
``protein`` row with no ``sequence_id``. That is not a scope somebody chose, it is
the definition of what is missing, read from the table at the moment the job runs.
A list of accessions in a payload would be a hypothesis about the state of the
database frozen at submission time, and the campaign has already been bitten once
by a scope that lived in a payload (``search_criteria: reviewed:true``, 2026-09-15).

THREE PASSES, AND THEY ARE NOT THE SAME QUESTION.

*Sequences.* ``/uniprotkb/accessions`` in batches of a thousand, TSV, asking for
the sequence and the three audit dates in one request. An accession UniProt no
longer serves is simply absent from the answer -- a well-formed but unknown
identifier gives 200 and is omitted, while a MALFORMED one gives 400 for the whole
batch, which is why the grammar gate runs first. So ``fetched`` is smaller than
``candidates`` by exactly the number of proteins that existed when their GAF was
published and do not exist now. That difference is the quantity the old silent
filter threw away.

*Merges.* See SECONDARY ACCESSIONS below. Asked of whatever still has no sequence
after the first pass, and asked of the DATABASE rather than of arithmetic:
``candidates`` minus ``fetched`` counts correctly but does not say WHO is missing,
and who is missing is what has to be resolved and what has to be recorded if it
is not.

*Audit dates.* A separate pass with a separate predicate, ``date_created IS
NULL``, over the whole table and not just over what this run fetched. Every
protein ``insert_proteins`` loaded carries NULL in all three columns -- roughly
575.000 of some 680.000 rows at the time this was written -- so a date filter
would have silently excluded 85% of the corpus while looking like it worked. Four
independent reviewers flagged that on 2026-10-05 before it shipped. The request is
``fields``-only, no sequence, so the responses are small, and the pass is a no-op
once it has run.

SECONDARY ACCESSIONS, THE ROUTE THAT LOOKS LIKE A DELETION.
``/uniprotkb/accessions`` matches PRIMARY accessions only. An accession merged into
another entry -- a *secondary* -- is not returned, and UniProt counts it in
``X-Total-Results`` regardless, so the response reports "7 results" with an empty
body and a 200. Measured 2026-10-05 over seven accessions, in FASTA (0 bytes) and
in JSON (``{"results":[]}``). The single-entry route DOES follow the merge and
redirects, so the same accession looks alive one way and deleted the other:

    P30456  ->  secondary of P04439 (HLA-A, which carries 135 secondaries)
    Q9NPA5  ->  secondary of Q9NTW7
    E1BZ05  ->  secondary of P02542

HOW MUCH. On GOA 156, of 10,791 reliable accessions the batch endpoint did not
return, a systematic sample of 600 resolved **18.2%** as merges; the rest are
DELETED with no successor. Of the recoverable ones, 72% already had their primary
in ``protein`` and 28% did not. Extrapolated: ~1,960 recoverable, ~558 proteins
genuinely absent and ~1,403 annotations the foreign key would have dropped even
though the protein was present under its primary accession.

WHAT THIS FIXES BEYOND COVERAGE. If GOA used P30456 in 2016 and P04439 today, a
series over accessions sees one disappearance and one appearance where there is a
single protein. That contaminates the very delta the campaign measures, and no
amount of counting fixes it -- only recording the link does.

HOW IT IS STORED, AND WHY IT DOES NOT DUPLICATE EMBEDDINGS. Two rows exist: the
primary as usual, and the secondary with ``canonical_accession`` pointing at it,
``is_canonical=False`` and ``isoform_index=None``. Both share a ``sequence_id``,
because :func:`protea.core.operations._protein_store.store_records` deduplicates
sequences by hash -- and embeddings are keyed on ``Sequence`` rather than
``Protein`` (``compute_embeddings.py``), so two accessions over one sequence yield
ONE embedding and ONE neighbour in the KNN bank.

``is_canonical`` is the population filter in every code path that counts proteins
(``proteins_stats``, ``proteins``, ``showcase``), and a merged secondary is not a
distinct protein to count, so the value is the correct one. What distinguishes it
from an isoform is ``isoform_index``: an integer for an isoform, ``None`` for a
merge alias.

WHAT CANNOT BE RESCUED, AND WHY IT IS A LIST AND NOT A NUMBER. An accession
deleted from UniProt has no sequence to fetch, so it can never be embedded. Those
are written out as ``sin_resolver.txt`` in the artifact store, not just counted:
a number cannot be audited, a list can. Their annotations stay in the corpus --
the protein took part in the deltas -- and every query that needs a chain filters
on ``sequence_id IS NOT NULL``.

| **How to invoke this:** see *Give the universe its sequences* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``Protein`` (update, plus insert for merge aliases), ``Sequence`` (insert, deduplicated by MD5).
| **Decision record:** :doc:`ADR-D49 </adr/D49-corpus-is-four-tiers-of-the-gaf-series>`.

Fetches from UniProt everything the GAF cannot say. Runs ONCE, after the last
``extract_goa_universe`` pass of the series, over the union of the releases:
annotations are historical and must be loaded release by release, a sequence is
a property of the protein and only today's UniProt has it.

Its population is a QUERY, not a payload field: every ``protein`` row with no
``sequence_id``, read from the table at the moment the job runs. Three internal
passes with three different predicates:

#. **Sequences.** ``/uniprotkb/accessions`` in batches of a thousand, TSV,
   asking for the sequence and the three audit dates in one request. An
   accession UniProt no longer serves is simply absent from the answer.
#. **Merged accessions.** The batch endpoint matches PRIMARY accessions only, so
   a merged accession looks deleted. The search endpoint resolves it, and both
   rows are stored sharing one ``sequence_id``. Embeddings are keyed on
   ``Sequence``, so a merge costs no extra vector and no extra KNN neighbour.
   A *demerged* accession points at several entries and is recorded with its
   destinations rather than resolved, because choosing one is a curatorial
   decision.
#. **Audit dates.** Predicate ``date_created IS NULL``, which is a different and
   much larger population: every protein ``insert_proteins`` loaded has a
   sequence and no dates.

Transport (retries, backoff, ``Retry-After``) belongs to the
``protea_sources`` UniProt plugin. This operation imports no HTTP library, which
``tests/test_resolve_protein_sequences.py`` pins by reading the module's AST.

.. rubric:: Payload fields

.. list-table::
   :header-rows: 1
   :widths: 25 18 57

   * - Field
     - Default
     - Description
   * - ``timeout_seconds``
     - ``120``
     - Per-request timeout. The other transport knobs (six retries, backoff from
       2s capped at 60s, half a second of jitter) are measured facts about
       UniProt's rate limiting and are not payload fields.
   * - ``max_accessions``
     - ``null``
     - Stop after this many candidates, for a smoke run. Reported back as
       ``limit`` so a capped run cannot be read as a complete one.
   * - ``dry_run``
     - ``false``
     - Count the candidates and write nothing.

.. rubric:: Artifacts

Published under ``protein_resolution/<job_id>/`` in the ``ArtifactStore``:

- ``fusiones.tsv``: the GAF accession and the primary it merged into. Without
  it a protein that changed accession mid-series looks like one disappearance
  and one appearance.
- ``sin_resolver.txt``: the accessions UniProt no longer serves, by name. This
  used to be a count, and a count cannot be audited.
- ``demerges.tsv``: a split accession and every entry it points at.

Annotations of a protein whose sequence never arrives are KEPT: the protein took
part in the deltas. Queries that need a chain filter on ``sequence_id IS NOT NULL``.
"""

from __future__ import annotations

import time
from typing import Annotated, Any

from protea_contracts import UniProtProteinRecord, compute_sequence_hash
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from protea.core.contracts.operation import EmitFn, Operation, OperationResult, ProteaPayload
from protea.core.operations._protein_store import StoreCounts, store_records
from protea.core.operations._universe_sources import (
    _DATE_FIELDS,
    _TSV_FIELDS,
    ACCESSION_GRAMMAR,
    _audit_dates_of,
    _FetchOutcome,
    _parse_dates_tsv,
    _parse_tsv,
    _store_dates,
    candidates_from,
    classify,
    resolution_report,
)
from protea.core.utils import chunks, contract_payload
from protea.infrastructure.orm.models.protein.protein import Protein

#: Chunk size for the ``IN`` lookups. Well under the 65535 bind-parameter ceiling
#: of the Postgres wire protocol, which the candidate set reaches many times over.
_DB_CHUNK = 20000


def resolution_key_for(job_id: Any, name: str) -> str:
    """Storage key for one artifact of this operation."""
    return f"protein_resolution/{job_id}/{name}"


class ResolveProteinSequencesPayload(ProteaPayload, frozen=True):
    timeout_seconds: Annotated[int, Field(gt=0)] = 120
    dry_run: bool = False
    #: Stop after this many candidates, for a smoke run before the real one. The
    #: value is REPORTED in the result as ``limit``, so a capped run can never be
    #: read as a complete one -- which is the whole hazard of a bound like this.
    max_accessions: Annotated[int, Field(gt=0)] | None = None


class ResolveProteinSequencesOperation(Operation):
    """Fetch from UniProt everything the GAF could not say.

    Runs ONCE, after the last ``extract_goa_universe`` pass of the series and
    before the embeddings. Safe to re-run: its population is "whatever still has
    no sequence", so a second run asks only about what a first run could not
    resolve -- which is bounded by the number of deleted accessions, some tens of
    thousands, a few seconds of requests.

    Runs on ``protea.jobs``.
    """

    name = "resolve_protein_sequences"
    payload_model = ResolveProteinSequencesPayload
    description = (
        "Fetch sequences, audit dates and merged-accession links from UniProt for "
        "every protein row that lacks them. Runs once, after the GAF series has "
        "been extracted, because the sequences are needed over the union of the "
        "releases and not per release. Accessions UniProt no longer serves are "
        "written out as a list of names rather than reported as a count."
    )

    def __init__(self) -> None:
        from protea_sources.uniprot import plugin as _uniprot_plugin

        self._uniprot = _uniprot_plugin

    def summarize_payload(self, payload: dict[str, Any]) -> str:
        bits = []
        if payload.get("max_accessions"):
            bits.append(f"limit={payload['max_accessions']}")
        if payload.get("dry_run"):
            bits.append("dry-run")
        return " · ".join(bits) or "whole universe"

    def execute(
        self, session: Session, payload: dict[str, Any], *, emit: EmitFn
    ) -> OperationResult:
        t0 = time.perf_counter()
        p = ResolveProteinSequencesPayload.model_validate(contract_payload(payload))
        outcome = _FetchOutcome()

        candidates = self._without_sequence(session, p.max_accessions)
        outcome.candidates = len(candidates)
        emit(
            "resolve_protein_sequences.start",
            None,
            {"candidates": len(candidates), "limit": p.max_accessions},
            "info",
        )

        if not p.dry_run and candidates:
            self._fetch_sequences(session, candidates, p, emit, outcome)
            self._resolve_merges(session, candidates, p, emit, outcome)
            self._resolve_retired(session, candidates, p, emit, outcome)
        if not p.dry_run:
            self._backfill_dates(session, p, emit, outcome)
            outcome.artefactos = self._store_artifacts(payload.get("_job_id"), outcome)

        result = resolution_report(
            dry_run=p.dry_run,
            outcome=outcome,
            elapsed=round(time.perf_counter() - t0, 1),
        )
        result["limit"] = p.max_accessions
        emit("resolve_protein_sequences.done", None, result, "info")
        return OperationResult(result=result)

    # ---- the population ----

    def _without_sequence(self, session: Session, limit: int | None) -> list[str]:
        """Accessions of every ``protein`` row with no sequence, in order.

        Ordered so a capped run is reproducible and a second capped run continues
        where the first stopped rather than re-asking the same thousand.

        Filtered through the accession grammar: a single malformed member answers
        400 for the whole batch of a thousand, and this table can be written by
        more than one operation.
        """
        stmt = (
            select(Protein.accession)
            .where(Protein.sequence_id.is_(None))
            .order_by(Protein.accession)
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return [a for a in session.scalars(stmt).all() if ACCESSION_GRAMMAR.match(a)]

    # ---- pass one: sequences and the dates that ride with them ----

    def _fetch_sequences(
        self,
        session: Session,
        candidates: list[str],
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        outcome: _FetchOutcome,
    ) -> None:
        """Ask for the sequence and the three audit dates in one request per batch.

        One request, not two: the TSV route carries both, where the FASTA route the
        first version used carried no dates and would have doubled the traffic.
        """
        from protea_sources.uniprot import accession_batches

        counts = StoreCounts()
        for batch in accession_batches(candidates, fields=_TSV_FIELDS):
            parsed = _parse_tsv(
                self._uniprot.fetch_accessions_tsv(
                    batch, fields=_TSV_FIELDS, emit=emit, knobs=self._knobs(p)
                )
            )
            records: list[UniProtProteinRecord] = [r for r, _d in parsed]
            outcome.fetched += len(records)
            if records:
                counts.add(store_records(session, records, emit))
                _store_dates(session, [(r.accession, d) for r, d in parsed])
                session.commit()
            emit(
                "resolve_protein_sequences.batch",
                None,
                {
                    "requested": len(batch),
                    "returned": len(records),
                    "fetched_total": outcome.fetched,
                    "_progress_current": outcome.fetched,
                    "_progress_total": len(candidates),
                },
                "info",
            )
        outcome.updated += counts.proteins_updated
        outcome.inserted += counts.proteins_inserted
        outcome.sequences += counts.sequences_inserted

    # ---- pass two: what the batch endpoint does not return ----

    def _resolve_merges(
        self,
        session: Session,
        candidates: list[str],
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        outcome: _FetchOutcome,
    ) -> None:
        """Rescue the FUSED accessions, and name the ones that are simply gone.

        The question is put to the database and not to the arithmetic: which of
        the candidates STILL has no sequence. ``candidates`` minus ``fetched``
        counts right but does not say who.
        """
        from protea_sources.uniprot import MAX_OR_CONDITIONS

        pending = self._still_without_sequence(session, candidates)
        if not pending:
            return
        counts = StoreCounts()
        for batch in chunks(pending, MAX_OR_CONDITIONS):
            counts.add(self._merge_batch(session, batch, p, emit, outcome))
        outcome.unresolved = sorted(set(pending) - set(outcome.alias))
        outcome.updated += counts.proteins_updated
        outcome.inserted += counts.proteins_inserted
        outcome.sequences += counts.sequences_inserted
        emit(
            "resolve_protein_sequences.secondary",
            None,
            {
                "pending": len(pending),
                "resolved_as_merge": len(outcome.alias),
                "unresolved": len(outcome.unresolved),
            },
            "info",
        )

    def _merge_batch(
        self,
        session: Session,
        batch: list[str],
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        outcome: _FetchOutcome,
    ) -> StoreCounts:
        """One ``sec_acc:`` query and what it resolves.

        Its own method because the batch is the unit UniProt's cap defines, and
        because the decision inside it is per accession rather than per batch: an
        accession that appears in SEVERAL entries is a demerge, not a merge, and
        that cannot be decided until the whole response has been read.
        """
        body = self._uniprot.search_secondary_accessions(batch, emit=emit, knobs=self._knobs(p))
        candidates, entry_by_acc = candidates_from(body, set(batch))
        records = classify(candidates, outcome.alias, outcome.demerges)
        counts = StoreCounts()
        if records:
            counts.add(store_records(session, records, emit))
            _store_dates(
                session,
                [
                    (r.accession, _audit_dates_of(entry_by_acc[r.accession]))
                    for r in records
                    if r.accession in entry_by_acc
                ],
            )
            session.commit()
        emit(
            "resolve_protein_sequences.secondary_batch",
            None,
            {
                "requested": len(batch),
                "resolved": len(outcome.alias),
                "demerged": len(outcome.demerges),
                "rows": len(records),
            },
            "info",
        )
        return counts

    # ---- pass three: what UniProtKB no longer serves, from UniParc ----

    def _resolve_retired(
        self,
        session: Session,
        candidates: list[str],
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        outcome: _FetchOutcome,
    ) -> None:
        """Rescue from UniParc the accessions UniProtKB has stopped serving.

        The two passes before this one ask UniProtKB, and UniProtKB answers
        about entries it still has. An accession it deleted is absent from the
        batch endpoint while ``X-Total-Results`` counts it, and its own URL
        answers 200 with an empty body -- so after the merge pass what is left
        is not "unknown", it is "gone from UniProtKB". UniParc keeps the
        sequence of every entry UniProtKB has ever held, deleted ones included.
        Measured 2026-10-11 over a random sample of 600 of the 28.868 a full
        pass could not place: 600 resolved.

        WHY IT IS WORTH A PASS. The ones missing are not missing at random. By
        tier over the 74 releases, 9,2% of the proteins that EVER carried
        experimental evidence have no sequence, and 7,8% of the curated
        inference tier, against 0,07% of the rest. In an early cut that is 7,5%
        of the donor bank and in the last one it is 0%, so the hole is a
        visibility gradient that looks exactly like the bank growing -- which is
        one of the two things a longitudinal dataset exists to measure.
        """
        from protea_sources.uniprot import MAX_UNIPARC_OR_CONDITIONS

        pending = self._still_without_sequence(session, candidates)
        if not pending:
            return
        counts = StoreCounts()
        recuperadas: set[str] = set()
        for batch in chunks(pending, MAX_UNIPARC_OR_CONDITIONS):
            counts.add(self._uniparc_batch(session, batch, p, emit, recuperadas))
        outcome.recovered_from_uniparc = sorted(recuperadas)
        outcome.unresolved = sorted(set(pending) - recuperadas)
        outcome.updated += counts.proteins_updated
        outcome.inserted += counts.proteins_inserted
        outcome.sequences += counts.sequences_inserted
        emit(
            "resolve_protein_sequences.uniparc",
            None,
            {
                "pending": len(pending),
                "recovered": len(recuperadas),
                "unresolved": len(outcome.unresolved),
            },
            "info",
        )

    @staticmethod
    def _newest_per_accession(tsv: str, pedidas: set[str]) -> dict[str, Any]:
        """The newest UniParc row for each accession that was asked for.

        Both filters are here because both are decisions. An accession answers
        one row per sequence version it ever had, and the one with the latest
        ``last_seen`` is the sequence it held when it disappeared. A row answers
        for every accession sharing that exact sequence, and only the ones in
        this batch are ours to write: the rest may be perfectly alive entries
        belonging to somebody else's question.

        The version suffix is stripped for MATCHING only (``A0A014NDJ0.1`` is
        the accession ``A0A014NDJ0``), and the row keeps it, so nothing is lost.
        """
        from protea_sources.uniprot import parse_uniparc_tsv

        mejor: dict[str, Any] = {}
        for fila in parse_uniparc_tsv(tsv):
            for cruda in fila.accessions:
                acc = cruda.split(".")[0]
                if acc not in pedidas:
                    continue
                previa = mejor.get(acc)
                if previa is None or fila.last_seen > previa.last_seen:
                    mejor[acc] = fila
        return mejor

    def _uniparc_batch(
        self,
        session: Session,
        batch: list[str],
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        recuperadas: set[str],
    ) -> StoreCounts:
        """One UniParc query, and the two choices it forces.

        WHICH ROW. An accession can answer several, one per sequence version
        UniParc has ever seen: 670 rows came back for a sample of 600. This
        takes the one with the latest ``last_seen``, which is the sequence the
        accession held when it disappeared. The alternative -- the version
        current at each cut -- would be a better answer and a different corpus:
        every other protein here carries the sequence UniProt serves TODAY, so
        picking the newest keeps the whole store on one convention instead of
        making these 28.868 the only ones with a second rule. The dates are
        recorded so a later pass can revisit that without asking UniParc again.

        WHICH ACCESSION. Identical sequences share a UPI, so one row answers for
        entries nobody asked about. Only the ones in this batch are written: the
        rest are somebody else's accessions and may be perfectly alive.

        ``reviewed`` is left NULL on purpose, see ``store_records``.
        """
        tsv = self._uniprot.search_uniparc_tsv(
            batch,
            fields="upi,accession,first_seen,last_seen,length,sequence",
            emit=emit,
            knobs=self._knobs(p),
        )
        mejor = self._newest_per_accession(tsv, set(batch))
        if not mejor:
            return StoreCounts()
        records = [
            UniProtProteinRecord(
                accession=acc,
                canonical_accession=acc,
                is_canonical=True,
                reviewed=False,
                sequence=fila.sequence,
                length=len(fila.sequence),
                sequence_hash=compute_sequence_hash(fila.sequence),
            )
            for acc, fila in sorted(mejor.items())
        ]
        counts = store_records(session, records, emit, asserts_reviewed=False)
        recuperadas.update(mejor)
        session.commit()
        return counts

    def _still_without_sequence(self, session: Session, candidates: list[str]) -> list[str]:
        pending: list[str] = []
        for chunk in chunks(candidates, _DB_CHUNK):
            pending.extend(
                session.scalars(
                    select(Protein.accession).where(
                        Protein.accession.in_(chunk),
                        Protein.sequence_id.is_(None),
                    )
                ).all()
            )
        return sorted(pending)

    # ---- pass four: the dates of everything that already had a sequence ----

    def _backfill_dates(
        self,
        session: Session,
        p: ResolveProteinSequencesPayload,
        emit: EmitFn,
        outcome: _FetchOutcome,
    ) -> None:
        """Fill the audit dates of every row that still lacks them.

        A different predicate from the first pass and therefore a different
        population: ``date_created IS NULL`` includes every protein
        ``insert_proteins`` loaded, which has a sequence and no dates.
        """
        pending = session.scalars(
            select(Protein.accession)
            .where(Protein.date_created.is_(None))
            .order_by(Protein.accession)
        ).all()
        outcome.dates_pending = len(pending)
        if not pending:
            return
        from protea_sources.uniprot import accession_batches

        for batch in accession_batches(pending, fields=_DATE_FIELDS):
            rows = _parse_dates_tsv(
                self._uniprot.fetch_accessions_tsv(
                    batch, fields=_DATE_FIELDS, emit=emit, knobs=self._knobs(p)
                )
            )
            if rows:
                _store_dates(session, rows)
                session.commit()
                outcome.dates_written += len(rows)
        emit(
            "resolve_protein_sequences.dates_backfilled",
            None,
            {"pending": outcome.dates_pending, "written": outcome.dates_written},
            "info",
        )

    # ---- what the run leaves behind ----

    def _store_artifacts(self, job_id: Any, outcome: _FetchOutcome) -> dict[str, Any]:
        """Persist the merge map and the accessions nothing could resolve.

        ``not_retrievable`` used to be a number with no names: proteins carrying
        curated experimental evidence that do not enter the corpus and could not
        be cited. A number cannot be audited; a list can.
        """
        if job_id is None:
            return {}
        import csv
        import tempfile
        from pathlib import Path

        from protea.infrastructure.settings import load_settings
        from protea.infrastructure.storage import get_artifact_store

        store = get_artifact_store(load_settings(Path(__file__).resolve().parents[3]))
        out: dict[str, Any] = {}
        with tempfile.TemporaryDirectory() as tmp:
            if outcome.alias:
                path = Path(tmp) / "fusiones.tsv"
                with path.open("w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh, delimiter="\t")
                    w.writerow(["accesion_gaf", "accesion_primaria"])
                    w.writerows(sorted(outcome.alias.items()))
                out["fusiones"] = {
                    "uri": store.put(resolution_key_for(job_id, "fusiones.tsv"), str(path)),
                    "filas": len(outcome.alias),
                }
            if outcome.unresolved:
                path = Path(tmp) / "sin_resolver.txt"
                path.write_text("\n".join(outcome.unresolved) + "\n", encoding="utf-8")
                out["sin_resolver"] = {
                    "uri": store.put(resolution_key_for(job_id, "sin_resolver.txt"), str(path)),
                    "filas": len(outcome.unresolved),
                }
            if outcome.demerges:
                # Apart from the deleted ones, and with their destinations: a
                # deleted accession has nowhere to go, a demerge has several, and
                # choosing is a curatorial decision this operation cannot take.
                path = Path(tmp) / "demerges.tsv"
                with path.open("w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh, delimiter="\t")
                    w.writerow(["accesion_gaf", "destinos"])
                    w.writerows((k, ",".join(v)) for k, v in sorted(outcome.demerges.items()))
                out["demerges"] = {
                    "uri": store.put(resolution_key_for(job_id, "demerges.tsv"), str(path)),
                    "filas": len(outcome.demerges),
                }
        return out

    @staticmethod
    def _knobs(p: ResolveProteinSequencesPayload) -> Any:
        """The plugin's transport knobs, with this payload's timeout.

        Everything else keeps the plugin's measured defaults: six retries,
        exponential backoff from 2s capped at 60s, half a second of jitter. Those
        are facts about UniProt's rate limiting, not choices a caller makes, which
        is why they are not payload fields.
        """
        from protea_sources.uniprot import RetryKnobs

        return RetryKnobs(timeout_seconds=p.timeout_seconds)
