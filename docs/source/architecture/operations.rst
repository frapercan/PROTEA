Operations
==========

.. contents:: On this page
   :local:
   :depth: 2

An **Operation** is the fundamental unit of domain logic in PROTEA. Every task
that a worker can execute (from a health-check ping to a full UniProt ingest)
is encapsulated in a class that satisfies the ``Operation`` protocol.

.. seealso::

   - :doc:`/appendix/howto_guides`: task-oriented recipes that submit each
     of these operations through the HTTP API with concrete payloads.
   - :doc:`/architecture/data_model`: the ORM tables that operations read
     from and write to (``Sequence``, ``Protein``, ``GOTerm``, ``AnnotationSet``,
     ``EmbeddingConfig``, ``GOPrediction``, ``EvaluationSet``…).
   - :doc:`/architecture/job_lifecycle`: how the worker layer dispatches
     these operations and tracks their progress.

The Operation protocol
----------------------

.. code-block:: python

   class Operation(Protocol):
       name: str

       def execute(
           self,
           session: Session,
           payload: dict[str, Any],
           *,
           emit: EmitFn,
       ) -> OperationResult: ...

``name``
   A stable string identifier used to route jobs. Must be unique across all
   registered operations and must match the ``operation`` field in the ``Job``
   row.

``execute``
   Receives an open SQLAlchemy session, a raw ``dict`` payload (validated
   internally), and an ``emit`` callback. Returns an ``OperationResult``.
   Must not manage sessions, queue connections, or threads.

``EmitFn``
   Type alias for ``Callable[[str, str | None, dict[str, Any], Level], None]``.
   Calling ``emit(event, message, fields, level)`` writes a ``JobEvent`` row
   in real time, visible on the frontend timeline.

``OperationResult``
   Frozen dataclass with four fields: ``result`` (stored in ``Job.meta``),
   optional ``progress_current`` / ``progress_total`` written back to
   the ``Job`` row for the progress bar, and ``deferred`` (bool) which tells
   ``BaseWorker`` that job completion will be signalled by child workers
   rather than immediately.

Payload validation
------------------

Every operation defines a **payload** class that extends ``ProteaPayload``:

.. code-block:: python

   class ProteaPayload(BaseModel, frozen=True):
       model_config = ConfigDict(strict=True)

``ProteaPayload`` is an immutable, strictly-typed Pydantic (2.x) base. Strict
mode prevents silent coercions (``"yes"`` is not a valid ``bool``). Each
operation calls ``MyPayload.model_validate(payload)`` at the top of
``execute()``; validation errors surface as ``FAILED`` jobs with a clear
error message, before any DB writes occur.

Shared HTTP / retry behaviour
------------------------------

Both ``insert_proteins`` and ``fetch_uniprot_metadata`` implement an identical
resilience strategy against the UniProt REST API:

- **Cursor-based pagination.** The ``link`` response header carries the next
  cursor token. Iteration stops when no ``rel="next"`` link is present.
- **Exponential backoff with jitter.** On retriable errors (``429``, ``5xx``,
  network exceptions), the wait time is
  ``min(base × 2^(attempt-1), max) + uniform(0, jitter)``.
- **Retry-After header.** If UniProt returns a ``429`` with a ``Retry-After``
  header, that duration (capped at ``backoff_max_seconds``) is used directly.
- **max_retries.** After this many attempts the exception is re-raised,
  transitioning the job to ``FAILED``.

Every retry is logged via ``emit("http.retry", ...)`` so the frontend timeline
always shows when and why a delay occurred.

insert_proteins
---------------

**Operation name:** ``insert_proteins``; queue: ``protea.jobs``

| **How to invoke this:** see *Submit a job via the API* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``Protein`` and ``Sequence`` (see :doc:`/architecture/data_model`).

Fetches protein sequences from the UniProt REST API in FASTA format and
upserts them into the ``protein`` and ``sequence`` tables.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 10 65

   * - Field
     - Default
     - Description
   * - ``search_criteria``
     - *(required)*
     - Raw UniProt query string. Example: ``reviewed:true AND organism_id:9606``
   * - ``page_size``
     - ``500``
     - Results per page (1 – ∞). Larger values reduce round-trips.
   * - ``total_limit``
     - ``null``
     - Stop after this many records (useful for testing).
   * - ``timeout_seconds``
     - ``60``
     - HTTP request timeout per page.
   * - ``include_isoforms``
     - ``true``
     - Append ``includeIsoform=true`` to the UniProt query.
   * - ``compressed``
     - ``false``
     - Request gzip-compressed responses.
   * - ``max_retries``
     - ``6``
     - Maximum retry attempts per page before raising.
   * - ``backoff_base_seconds``
     - ``0.8``
     - Exponential backoff base (seconds).
   * - ``backoff_max_seconds``
     - ``20.0``
     - Maximum wait between retries (seconds).
   * - ``jitter_seconds``
     - ``0.4``
     - Random jitter added to each backoff wait.
   * - ``user_agent``
     - *PROTEA/insert_proteins ...*
     - ``User-Agent`` header sent to UniProt.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. validate payload (Pydantic)
   2. for each FASTA page from UniProt:
      a. parse FASTA → list of records (accession, sequence, metadata)
      b. compute MD5 hash per sequence
      c. bulk-load existing Sequence rows by hash (chunks of 5 000)
      d. INSERT missing Sequence rows → obtain IDs
      e. bulk-load existing Protein rows by accession (chunks of 5 000)
      f. INSERT new Protein rows / conservative UPDATE existing rows
      g. session.flush(): no commit per page (commit on job success)
      h. emit("insert_proteins.page_done", ...)
   3. if total_limit reached → emit warning + break
   4. emit("insert_proteins.done", ...)
   5. return OperationResult(result={counts and timing})

Sequence deduplication
~~~~~~~~~~~~~~~~~~~~~~~

``Sequence`` rows are keyed by ``sequence_hash`` (MD5 of the amino-acid
string). Many ``Protein`` rows can point to the same ``Sequence`` row;
``sequence_id`` is deliberately non-unique. This eliminates redundant storage
for identical sequences across species or isoforms.

Conservative protein update
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For proteins that already exist, ``insert_proteins`` applies a
*fill-in-blanks* policy: it only overwrites a field if the current DB value
is ``None`` or empty. Existing non-null values are never overwritten. This
prevents a re-ingestion from degrading data that was enriched by a later step.

Isoform handling
~~~~~~~~~~~~~~~~

Accessions of the form ``<canonical>-<n>`` are parsed by
``Protein.parse_isoform()``. Both the isoform accession and the canonical
accession are stored. ``is_canonical = False`` for isoforms;
``isoform_index`` stores the numeric suffix.

fetch_uniprot_metadata
-----------------------

**Operation name:** ``fetch_uniprot_metadata``; queue: ``protea.jobs``

| **How to invoke this:** see *Fetch UniProt metadata for existing proteins* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``ProteinUniProtMetadata`` (see :doc:`/architecture/data_model`).

Fetches functional annotations from the UniProt REST API in TSV format and
upserts ``ProteinUniProtMetadata`` rows, one per canonical accession.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 10 65

   * - Field
     - Default
     - Description
   * - ``search_criteria``
     - *(required)*
     - Raw UniProt query string.
   * - ``page_size``
     - ``500``
     - Results per TSV page.
   * - ``total_limit``
     - ``null``
     - Stop after this many rows.
   * - ``timeout_seconds``
     - ``60``
     - HTTP timeout per page.
   * - ``compressed``
     - ``true``
     - Request gzip-compressed TSV.
   * - ``max_retries``
     - ``6``
     - Maximum retry attempts.
   * - ``backoff_base_seconds``
     - ``0.8``
     - Backoff base (seconds).
   * - ``backoff_max_seconds``
     - ``20.0``
     - Maximum wait (seconds).
   * - ``jitter_seconds``
     - ``0.4``
     - Jitter added to backoff.
   * - ``commit_every_page``
     - ``true``
     - Commit after each page (reduces memory pressure on large ingests).
   * - ``update_protein_core``
     - ``true``
     - Backfill ``reviewed``, ``organism``, ``gene_name``, ``length`` on
       existing ``Protein`` rows if those fields are currently ``null``.
   * - ``user_agent``
     - *PROTEA/fetch_uniprot_metadata ...*
     - ``User-Agent`` header.

TSV field mapping
~~~~~~~~~~~~~~~~~

The operation requests 25 TSV fields from UniProt and maps them to
``ProteinUniProtMetadata`` columns:

.. list-table::
   :header-rows: 1

   * - DB column
     - UniProt TSV header
   * - ``function_cc``
     - Function [CC]
   * - ``catalytic_activity``
     - Catalytic activity
   * - ``ec_number``
     - EC number
   * - ``pathway``
     - Pathway
   * - ``kinetics``
     - Kinetics
   * - ``absorption``
     - Absorption
   * - ``active_site``
     - Active site
   * - ``binding_site``
     - Binding site
   * - ``cofactor``
     - Cofactor
   * - ``dna_binding``
     - DNA binding
   * - ``activity_regulation``
     - Activity regulation
   * - ``ph_dependence``
     - pH dependence
   * - ``redox_potential``
     - Redox potential
   * - ``rhea_id``
     - Rhea ID
   * - ``site``
     - Site
   * - ``temperature_dependence``
     - Temperature dependence
   * - ``keywords``
     - Keywords
   * - ``features``
     - Features

Isoform scoping
~~~~~~~~~~~~~~~

Because ``ProteinUniProtMetadata`` is keyed by ``canonical_accession``, all
isoforms of a protein share a single metadata record. The canonical accession
is resolved via ``Protein.parse_isoform(accession)[0]`` for each row in the
TSV response.

load_ontology_snapshot
----------------------

**Operation name:** ``load_ontology_snapshot``; queue: ``protea.jobs``

| **How to invoke this:** see *Load a GO ontology snapshot* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``OntologySnapshot``, ``GOTerm``, ``GOTermRelationship`` (see *GO ontology* in :doc:`/architecture/data_model`).

Downloads a GO OBO file and populates ``OntologySnapshot`` + ``GOTerm`` +
``GOTermRelationship`` rows. Idempotent: if a snapshot with the same
``obo_version`` already exists and its relationships are present, the
operation returns immediately without writing anything.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 10 65

   * - Field
     - Default
     - Description
   * - ``obo_url``
     - *(required)*
     - Direct HTTP(S) URL to the ``.obo`` file (e.g. the EBI GO release).
   * - ``timeout_seconds``
     - ``120``
     - HTTP download timeout in seconds.
   * - ``force_relationships``
     - ``false``
     - Re-insert relationships even if the snapshot already exists with relationships.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. validate payload
   2. download OBO text (HTTP GET, single request)
   3. extract ``data-version`` header → obo_version
   4. check DB for existing OntologySnapshot with that obo_version
      a. exists + has relationships → skip (idempotent)
      b. exists + no relationships → backfill relationships only
      c. does not exist → full insert
   5. parse OBO stanzas → GOTerm rows (aspect mapped from namespace)
   6. session.add_all(go_terms)
   7. parse relationship edges → GOTermRelationship rows
   8. session.add_all(relationships)
   9. emit("load_ontology_snapshot.done", ...)
   10. return OperationResult(result={snapshot_id, term_count, rel_count})

extract_goa_universe
--------------------

**Operation name:** ``extract_goa_universe``; queue: ``protea.jobs``

| **How to invoke this:** see *Build the protein universe from a GOA release* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``Protein`` (insert only, accession and canonicality; see *Proteins and sequences* in :doc:`/architecture/data_model`).
| **Decision record:** :doc:`ADR-D49 </adr/D49-corpus-is-four-tiers-of-the-gaf-series>`.

Scans one GOA GAF and makes every accession it admits exist in ``protein`` as an
**accession-only row**: accession, ``canonical_accession``, ``is_canonical``,
``isoform_index`` and ``first_admitted_release``, with no sequence and no
UniProt metadata. It runs BEFORE ``load_goa_annotations`` for the same release
and on the same cached file, because
``protein_go_annotation.protein_accession`` is a foreign key and the loader can
only skip what is not there.

It opens no connection but the one that fetches the GAF. Sequences, audit dates
and merged accessions are ``resolve_protein_sequences``' job, once, after the
series. That makes a release pass a pure function of a cached file, and
therefore safe to re-run.

Admission is four tiers, declared in the payload rather than hardcoded, and the
evidence sets with the measurement behind each inclusion live in
``protea/core/operations/_universe_sources.py``. ``NOT``-qualified rows admit:
a ``NOT`` is curated knowledge and the evaluation propagates it.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 18 57

   * - Field
     - Default
     - Description
   * - ``gaf_url``
     - *(required)*
     - HTTP(S) URL to the GAF file (plain or ``.gz``), or a local cache server.
   * - ``release``
     - *(required)*
     - GOA release number, written onto every inserted row as
       ``protein.first_admitted_release``. Required rather than parsed out of
       the URL, because a number read from a filename is a guess and this one
       goes into the corpus.
   * - ``admit``
     - ``["truth", "curated_inference", "swissprot_of_release"]``
     - Which tiers admit a protein. An unknown tier name raises; an empty list
       raises. See ADR-D49 for what each tier is and what it measured.
   * - ``timeout_seconds``
     - ``120``
     - HTTP stream timeout for the GAF fetch.
   * - ``dry_run``
     - ``false``
     - Scan and report without writing a row.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. validate payload; resolve the evidence codes the requested tiers admit
   2. stream the GAF with a RAW-COLUMN predicate (0,24% of lines survive it,
      so building a record first would cost 11,5 min a release instead of 4,4):
      a. admit if the evidence code is in the tiers' code set
      b. else reject and COUNT if the code is unknown to the ECO mapping
      c. else admit if tier swissprot_of_release and the GAF's entry name
         says the entry is reviewed at this release
      d. reject rows whose DB Object Type is not a protein, counted apart
   3. gate the surviving accessions through the UniProtKB accession grammar
   4. query protein for which of them are already there
   5. Core-INSERT the absent ones, accession only, committing per chunk
   6. UPDATE first_admitted_release where it IS NULL or greater (a minimum,
      so an out-of-order run still leaves the true earliest release)
   7. emit("extract_goa_universe.done", ...)
   8. return OperationResult(result={admissible_accessions, missing,
      proteins_inserted, first_release_written, malformed_accessions,
      rows_not_a_protein, filas_por_nivel, codigos_desconocidos, ...})

resolve_protein_sequences
-------------------------

**Operation name:** ``resolve_protein_sequences``; queue: ``protea.jobs``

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

Payload fields
~~~~~~~~~~~~~~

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

Artifacts
~~~~~~~~~

Published under ``protein_resolution/<job_id>/`` in the ``ArtifactStore``:

- ``fusiones.tsv``: the GAF accession and the primary it merged into. Without
  it a protein that changed accession mid-series looks like one disappearance
  and one appearance.
- ``sin_resolver.txt``: the accessions UniProt no longer serves, by name. This
  used to be a count, and a count cannot be audited.
- ``demerges.tsv``: a split accession and every entry it points at.

Annotations of a protein whose sequence never arrives are KEPT: the protein took
part in the deltas. Queries that need a chain filter on ``sequence_id IS NOT NULL``.

link_protein_sequences
----------------------

**Operation name:** ``link_protein_sequences``; queue: ``protea.jobs``

| **Tables touched:** ``Protein`` (``sequence_id`` and ``updated_at`` only).

Links every protein with no sequence to the one its latest cut photo records. Each
photo keeps every member's sequence at its cut by md5
(``cut_photo_member.sequence_md5``), and the embedding banks were built from exactly
those sequences, so a protein linked here is linked to the vectors the banks hold. A
protein whose sequence changed between cuts takes the latest cut's. Nothing is asked
of UniProt; ``resolve_protein_sequences`` is the networked alternative, and a protein
already linked by either one is left alone.

resolve_protein_metadata
------------------------

**Operation name:** ``resolve_protein_metadata``; queue: ``protea.jobs``

| **Tables touched:** ``ProteinUniProtMetadata`` (insert and update). Never ``Protein``.

Fetches each canonical protein's current UniProt entry, to SHOW it and to annotate
today: names, organism, length, reviewed, function, catalytic activity, cofactors,
pathways, sites, keywords. Every row is stamped with the UniProt release that
served it (``uniprot_release``, ``uniprot_release_date``, from the
``X-UniProt-Release`` headers), and a batch whose answer names no release is
refused rather than stamped with a guess.

What an entry says today was not known at an earlier cut, so nothing that
predicts, builds features, exports a training set or evaluates on a cut reads
``protein_uniprot_metadata``; ``tests/test_current_metadata_stays_out_of_experiments.py``
pins it by reading the source. For the same reason the operation never writes the
``Protein`` row, whose organism and taxonomy feature code reads. A protein's
organism at a cut is in that cut's photo (``cut_photo_member.taxon_id``).

Its population is a query, as in ``resolve_protein_sequences``: every canonical
accession with no metadata row, or with a row that names no release, in order and
through the accession grammar. Accessions UniProt no longer serves are counted as
``absent`` in the result and get no row. Transport belongs to the
``protea_sources`` UniProt plugin (``fetch_accessions``).

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 18 57

   * - Field
     - Default
     - Description
   * - ``timeout_seconds``
     - ``120``
     - Per-request timeout; the other transport knobs are the plugin's measured defaults.
   * - ``max_accessions``
     - ``null``
     - Stop after this many candidates, for a smoke run. Reported back as
       ``limit`` so a capped run cannot be read as a complete one.
   * - ``dry_run``
     - ``false``
     - Count the candidates and write nothing.

load_goa_annotations
---------------------

**Operation name:** ``load_goa_annotations``; queue: ``protea.jobs``

| **How to invoke this:** see *Load GOA annotations* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``AnnotationSet``, ``ProteinGOAnnotation`` (see *Annotation sets* in :doc:`/architecture/data_model`).

Streams a GOA GAF 2.2 file (plain or gzip) and bulk-inserts
``AnnotationSet`` + ``ProteinGOAnnotation`` rows. Only accessions already
present in the ``protein`` table are retained; all others are silently
skipped.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 25 10 65

   * - Field
     - Default
     - Description
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` row these annotations belong to.
   * - ``gaf_url``
     - *(required)*
     - HTTP(S) URL to the GAF file (plain or ``.gz``).
   * - ``source_version``
     - *(required)*
     - Human-readable version label stored in ``AnnotationSet.source_version``.
   * - ``page_size``
     - ``10000``
     - Lines buffered per commit cycle.
   * - ``timeout_seconds``
     - ``300``
     - HTTP stream timeout.
   * - ``commit_every_page``
     - ``true``
     - Commit after each page to bound memory use (recommended for large GAFs).
   * - ``total_limit``
     - ``null``
     - Stop after this many annotation rows (for testing).
   * - ``enqueue_evaluation_set_against_prior``
     - ``false``
     - When the load ends, enqueue a ``generate_evaluation_set`` between the
       latest prior ``goa`` release and this one, as every load did before
       the flag existed. Off by default: the universe of ADR-D60 declares
       every frame with its role and its truth rules, and a frame opened by
       every load declares neither.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. validate payload; resolve OntologySnapshot and canonical accession set
   2. create AnnotationSet row (source="goa")
   3. stream GAF lines:
      a. skip comment lines (starting with "!")
      b. parse 15-column tab-separated record
      c. filter against canonical accessions; skip unknown
      d. resolve go_term_id from go_id; skip if term unknown in snapshot
      e. buffer ProteinGOAnnotation rows
      f. flush + commit every page_size rows
   4. only with enqueue_evaluation_set_against_prior: enqueue the frame
      (prior goa release -> this one) as a generate_evaluation_set child job
   5. emit("load_goa_annotations.done", ...)
   6. return OperationResult(result={annotation_set_id, inserted, skipped})

load_quickgo_annotations
-------------------------

**Operation name:** ``load_quickgo_annotations``; queue: ``protea.jobs``

| **How to invoke this:** see *Load QuickGO annotations* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``AnnotationSet``, ``ProteinGOAnnotation`` (see *Annotation sets* in :doc:`/architecture/data_model`).

Streams GO annotations from the QuickGO bulk download TSV API. Proteins
are determined by the canonical accessions already in the DB; no external
accession list is needed. Supports optional ECO ID → evidence code mapping,
taxon filtering, and aspect filtering.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` row.
   * - ``source_version``
     - *(required)*
     - Version label for ``AnnotationSet.source_version``.
   * - ``quickgo_base_url``
     - *EBI QuickGO*
     - Base URL for the QuickGO download endpoint.
   * - ``gene_product_ids``
     - ``null``
     - Explicit accession filter; ``null`` = use DB accessions.
   * - ``use_db_accessions``
     - ``true``
     - Pull the accession filter from the ``protein`` table.
   * - ``eco_mapping_url``
     - ``null``
     - URL to a GAF-ECO mapping file for evidence code resolution.
   * - ``page_size``
     - ``10000``
     - Rows buffered per commit.
   * - ``timeout_seconds``
     - ``300``
     - HTTP stream timeout per QuickGO request, in seconds.
   * - ``commit_every_page``
     - ``true``
     - Commit after each page.
   * - ``total_limit``
     - ``null``
     - Row cap (for testing).
   * - ``gene_product_batch_size``
     - ``200``
     - Accessions per QuickGO API request when using ``use_db_accessions``.

compute_embeddings
------------------

**Operation name:** ``compute_embeddings``; queue: ``protea.embeddings``
(coordinator, serialised; waits via ``RetryLaterError`` while the card is busy, see
*The card is one resource* below)

| **How to invoke this:** see *Compute sequence embeddings* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``EmbeddingConfig``, ``SequenceEmbedding`` (see *Embeddings* in :doc:`/architecture/data_model`).
| **Lifecycle pattern:** parent-child coordinator with deferred completion (see :doc:`/architecture/job_lifecycle`).

Coordinator operation: determines which sequences need embeddings and fans
out ``ComputeEmbeddingsBatchOperation`` messages to ``protea.embeddings.batch``.
Does **not** run GPU inference directly; returns ``OperationResult(deferred=True)``
immediately after publishing batch messages.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` that defines model, layers, pooling.
   * - ``accessions``
     - ``null``
     - List of UniProt accessions to embed; ``null`` = embed all proteins.
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet`` (alternative to ``accessions``).
   * - ``sequences_per_job``
     - ``64``
     - Sequences per batch message. Tune to GPU memory.
   * - ``device``
     - ``"cuda"``
     - Device for batch workers (``"cuda"`` or ``"cpu"``).
   * - ``skip_existing``
     - ``true``
     - Skip sequences that already have an embedding for this config.
   * - ``batch_size``
     - ``1``
     - Model forward-pass batch size inside each batch worker. Default of
       ``1`` is deliberate: the largest supported backend
       (``prot_t5_xl_uniref50`` at ``max_length=2048``) OOMs on a 12 GB
       GPU with anything higher. Callers running smaller models on roomier
       GPUs can raise this explicitly.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. resolve embedding config; raise RetryLaterError(delay=60s) if another
      embedding job is RUNNING (GPU exclusive lock)
   2. resolve sequence IDs from accessions or query_set_id
   3. if skip_existing: filter out sequence IDs that already have embeddings
   4. partition sequence IDs into batches of sequences_per_job
   5. publish N ComputeEmbeddingsBatch messages to protea.embeddings.batch
   6. publish N StoreEmbeddings slots to protea.embeddings.write
   7. update Job.progress_total = N
   8. return OperationResult(deferred=True, result={"batches": N})

Batch and write workers
~~~~~~~~~~~~~~~~~~~~~~~

The ``compute_embeddings_batch`` (OperationConsumer on ``protea.embeddings.batch``)
runs GPU inference per batch and publishes float32 vectors to ``protea.embeddings.write``.
The ``store_embeddings`` (OperationConsumer on ``protea.embeddings.write``) bulk-inserts
``SequenceEmbedding`` rows and atomically increments ``Job.progress_current``,
closing the parent job when all batches are done.

predict_go_terms
----------------

**Operation name:** ``predict_go_terms``; queue: ``protea.predictions``
(coordinator; fans out KNN batch workers on ``protea.predictions.batch``)

| **How to invoke this:** see *Predict GO terms* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``PredictionSet``, ``GOPrediction``, ``PredictionNeighbourhood`` (see *Predictions* in :doc:`/architecture/data_model`).
| **Lifecycle pattern:** parent-child coordinator with deferred completion (see :doc:`/architecture/job_lifecycle`).
| **KNN backend rationale:** see :doc:`/adr/001-knn-without-pgvector`.

Coordinator operation: loads reference embeddings into a process-level cache,
partitions query proteins into batches, and fans out ``PredictGOTermsBatch``
messages to ``protea.predictions.batch``. Returns ``OperationResult(deferred=True)``.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` used for both query and reference embeddings.
   * - ``annotation_set_id``
     - *(required)*
     - UUID of the ``AnnotationSet`` supplying GO labels for reference proteins.
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` used to resolve GO terms.
   * - ``query_accessions``
     - ``null``
     - List of query protein accessions; ``null`` = use all proteins.
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet`` (alternative to ``query_accessions``).
   * - ``limit_per_entry``
     - ``5``
     - Maximum GO predictions per query protein.
   * - ``distance_threshold``
     - ``null``
     - Discard neighbors beyond this distance; ``null`` = no threshold.
   * - ``batch_size``
     - ``1024``
     - Query proteins per batch message.
   * - ``search_backend``
     - ``"numpy"``
     - KNN backend: ``"numpy"`` (brute-force) or ``"faiss"``.
   * - ``metric``
     - ``"cosine"``
     - Distance metric (``"cosine"`` or ``"l2"``).
   * - ``faiss_index_type``
     - ``"Flat"``
     - FAISS index type: ``"Flat"``, ``"IVFFlat"``, or ``"HNSW"``.
   * - ``faiss_nlist``
     - ``100``
     - Number of Voronoi cells when ``faiss_index_type="IVFFlat"``. Larger
       values give finer partitioning at higher build cost. Ignored for
       ``Flat`` and ``HNSW``.
   * - ``faiss_nprobe``
     - ``10``
     - Number of Voronoi cells visited per query when
       ``faiss_index_type="IVFFlat"``. Trades recall against query latency.
       Ignored for ``Flat`` and ``HNSW``.
   * - ``faiss_hnsw_m``
     - ``32``
     - HNSW graph degree (edges per node) when
       ``faiss_index_type="HNSW"``. Larger values raise recall and memory.
       Ignored for ``Flat`` and ``IVFFlat``.
   * - ``faiss_hnsw_ef_search``
     - ``64``
     - HNSW search-time queue size when ``faiss_index_type="HNSW"``.
       Larger values raise recall at the cost of query latency.
       Ignored for ``Flat`` and ``IVFFlat``.
   * - ``compute_alignments``
     - ``true``
     - Compute NW + SW pairwise alignments (parasail) for each prediction.
   * - ``compute_taxonomy``
     - ``true``
     - Compute taxonomic distance (ete3 NCBITaxa) for each prediction.
   * - ``compute_reranker_features``
     - ``true``
     - Compute 5 aggregate re-ranker features per prediction: ``vote_count``,
       ``k_position``, ``go_term_frequency``, ``ref_annotation_density``, and
       ``neighbor_distance_std``.
   * - ``compute_v6_features``
     - ``false``
     - Compute the 25-column ``v6_features`` family: 6 anc2vec ancestry signals,
       3 taxonomic-voter aggregates, 16 PCA-projected embedding columns. PCA
       state is fit once per ``EmbeddingConfig`` and persisted; enabling this
       flag adds those 25 columns to every ``GOPrediction`` row.
   * - ``expand_votes_to_ancestors``
     - ``false``
     - Synthesise the ``is_a`` / ``part_of`` ancestor closure of every leaf
       candidate as additional records. Matches the candidate distribution
       a lab booster sees when trained with ancestor expansion enabled.
   * - ``aspect_separated_knn``
     - ``true``
     - Build three separate KNN indices, one per GO aspect (BPO/MFO/CCO),
       so every query receives candidates in every aspect even when its
       nearest neighbours in a unified index happen to be annotated only
       in one or two. A common cause of BPO recall ceilings.
   * - ``exclude_self_neighbour``
     - ``false``
     - Whether the query is excluded from its own neighbourhood. Recorded on
       every receipt, false included.
   * - ``self_exclusion``
     - ``null``
     - Who leaves with the query: ``"sequence"`` (its twins too, the flag's
       meaning when this is unset), ``"accession"`` (the query alone), both
       asking as many neighbours deeper as the drop can cost; or
       ``"accession_after_retrieval"`` (LAFA's own search: the asked depth is
       retrieved from the pool as it stands and the query is dropped after,
       so a query in the pool keeps one neighbour fewer; needs the flag true).
       ``"none"`` drops nobody.
   * - ``embedding_transform``
     - ``null``
     - The space the search runs in: ``center``, ``standardize``, ``whiten``,
       ``remove_dominant_directions`` or ``remove_dominant_directions_fixed_count``,
       read from the statistics of the configuration's space at the run's cut photo
       (``compute_embedding_space_statistics``). ``null`` is the configuration's own
       space. Refused beside ``compute_v6_features``, over a sparse bank, and where
       the cut has no statistics. See *Search space* below.
   * - ``donor_policy``
     - permissive
     - Which proteins may donate and which of their annotations: ``reviewed_only``,
       ``evidence_codes``, ``exclude_reference_prefixes``, ``admitted_by_release``,
       and the two restrictions read at the run's cut photo, ``donor_set_id`` (a
       ``photo_members`` query set of that photo; the coordinator refuses any other
       set, and a run over an annotation set no photo loaded) and
       ``evidence_channels`` (the channels of ``CHANNELS``; a row's channel is read
       with the photo's channel table and the member's review status at the cut).
       Combined, every restriction applies. See *Donor pool* below.
   * - ``reranker_model_id``
     - ``null``
     - Optional UUID of a registered ``RerankerModel`` (typically produced
       by ``protea-reranker-lab`` and registered via
       ``scripts/register_reranker.py``). When set, the coordinator looks
       up ``artifact_uri`` and ``feature_schema_sha``, validates both are
       present (raises ``ValueError`` otherwise), and emits a
       ``predict_go_terms.reranker_bound`` event. The snapshotted
       ``artifact_uri`` / ``feature_schema_sha`` are then propagated into
       every batch payload so workers do not have to re-query the row.

Reranker scoring and schema-SHA guard
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

As of T2B.4 the reranker scoring path lives in a dedicated compositive
class, :class:`~protea.core.operations.predict_go_terms._reranker_scorer.RerankerScorer`,
rather than in the former ``_RerankerMixin`` hierarchy.
``PredictGOTermsBatchOperation`` receives a ``RerankerScorer`` instance
via its constructor (default: one instance per operation) and delegates
the full score-and-emit cycle to it. The legacy
:mod:`protea.core.operations.predict_go_terms._batch_op_reranker` module
is retained as a backward-compat shim that re-exports ``load_reranker``,
``apply_reranker``, and friends so existing tests patching the legacy
module path continue to work.

When ``reranker_model_id`` is set, ``RerankerScorer.score`` is invoked
after ``prediction_dicts`` has been built. The flow is:

1. Compute ``live_sha = compute_feature_schema_sha(active_families)``
   from the live ``compute_alignments`` / ``compute_taxonomy`` /
   ``compute_v6_features`` flags.
2. If ``live_sha != reranker_feature_schema_sha``, the scorer emits
   ``reranker.schema_mismatch`` (level ``error``) and raises
   :class:`~protea.core.operations.predict_go_terms._reranker_scorer.SchemaShaMismatchError`
   (FARM-EXP.5 guard). The base worker catches this as an operation
   failure, transitions the batch job to ``FAILED`` with
   ``error_code="SchemaShaMismatchError"``, and **does not continue
   with KNN ordering**. Silent prediction with a stale booster layout
   is the exact failure mode this guard exists to prevent.
3. On match, the scorer attaches the GOTerm aspect to each dict,
   calls :func:`protea.core.reranker.apply_reranker`, and writes the
   ``reranker_score`` field into every prediction dict in memory.

``reranker_score`` is **in-memory only**: ``GOPrediction`` does not yet
have a column for it, so the score is surfaced through the
``predict_go_terms_batch.done`` event (nested ``reranker`` block with
applied/skipped/mean_score/etc.) but is not persisted.

.. note::
   The lab contract is imported lazily in the batch worker. If the
   production image ships without ``protea_reranker_lab`` installed the
   worker emits ``reranker.skipped`` with ``reason=contracts_unavailable``
   and proceeds with KNN ordering.

Donor pool
~~~~~~~~~~

The reference pool is every protein with a vector of the configuration and an
annotation the donor policy admits, and the same rows are the ones a donor may
donate. Four readers apply a donor policy, and they share one definition of
each predicate and one row admission
(``protea.core.operations._donor_admission``, which imports no part of the
predict pipeline): the pool's query, the build of the per-aspect indices and
their annotation arrays, the per-batch donation loader and the homology
transfer's donor rows (``run_homology_transfer``). The self prior reads a
query's own rows through the same admission, with the run's channels alone.
The predict coordinator and the homology transfer refuse a donor set with one
check.

- **Admission through a positive row.** A donor is admitted only through a row
  that passes the policy's filters and whose qualifier carries no ``NOT``. The
  aspect indices and the donation loader always read positive rows only; the
  pool's query did not, so a unified pool held donors whose admitted rows were
  all ``NOT`` rows, which took neighbour slots and donated nothing.
  Aspect-separated retrieval is unchanged (its indices only ever held donors
  with a positive row in the aspect, and its candidate rows are byte-identical);
  unified retrieval no longer admits such donors. **Unified runs made before this
  change are not reproduced by it**: their prediction sets carry the earlier code
  revision, and the method seal refuses to compare two code revisions without
  evidence. The pool cache's epoch moved from ``e4`` to ``e5`` with it, so no
  pool cached under the old admission is ever served.
- **Codes and prefixes.** ``evidence_codes`` admits the listed codes, and an
  empty list admits every code, as an unset one does (the pool's cache key reads
  it so). ``exclude_reference_prefixes`` drops a row whose reference starts with
  a prefix, read literally: an underscore or a percent sign in a prefix is that
  character, not a ``LIKE`` wildcard. A row with no reference stays.
- **Donor set.** ``donor_set_id`` keeps the donors a declared set of photo members
  lists (``declare_photo_member_set``), by one ``EXISTS`` semi-join on
  ``query_set_entry``; the aspect indices are cut from the unified pool, so both
  retrievals follow.
- **Evidence channels.** ``evidence_channels`` admits a row whose channel at the
  cut is listed: ``evidence_channel_of`` with the photo's channel table, the row's
  code, reference and with/from, and the member's ``superset`` flag (a field
  translation is ``reviewed_field_electronic`` on a reviewed entry and
  ``signature_electronic`` on an unreviewed one). Every channel but ``no_data``
  admits exactly what every evidence code but ``ND`` does. The function is not
  called row by row over a cut's 15 to 22 million positive rows: a code that
  decides its channel alone (every code but ``IEA``) is matched by a hashed lookup
  of the (code, review state) pairs whose channel is listed, and an ``IEA`` row by
  its (reference, with/from) key among the distinct keys of the rows read,
  classified once under each review state. The Postgres tests hold the two
  predicates equal on every key of the table.
- **One scan per build.** On a cache miss the pool is counted, sized and streamed
  by three to five statements. The admitted donors are written once, in a
  temporary table of the job's transaction, and those statements read it; a
  fresh cache builds nothing.
- **The self prior.** ``compute_self_prior`` marks a candidate the query already
  carries among its own non-experimental rows. On a run that names channels it
  reads those rows through them (ADR-D67, decision 2: the recipe never reads the
  mirror channel, the query's own rows included); the policy's codes never reach
  it, since an experimental-only list would empty it.

The donor set, the channels and the exclusion after retrieval are part of the
arm's identity on every surface that names an arm (``_arm_identity``: the donor
policy column names the set and the channels, and ``self-excluded-after-retrieval``
is a level of its own), in the window summary (``donor_set``,
``evidence_channels``) and in the window panel's labels; the run's receipt names
them, and the prediction set's description says them.

**On a photo's run with a query set, the query side's taxa are the members' at the
cut.** ``compute_taxonomy`` reads each query's taxon from
``cut_photo_member.taxon_id``, as the donors' already were, where a run given a
query set read ``protein.taxonomy_id`` (today's entry, empty for a protein a
photo inserted). **Runs with ``compute_taxonomy`` made before this change are not
reproduced by it.**

Search space
~~~~~~~~~~~~

``embedding_transform`` maps the pool and the queries with the label-free
statistics of the configuration's space at the run's cut: the
``embedding_space_statistics`` row of (configuration, photo), its artifact
verified against the row's sha256 and read once per process
(``protea.core.operations.predict_go_terms._search_space``). The transforms are
``protea.core.embedding_space.transforms``.

- **The pool** is mapped in the float32 copy the search reads, in place and in
  chunks, after the half-precision vectors are widened and before the cosine
  normalisation (``protea.core.disk_cache._dense_f32_views``). No second copy of
  the pool is made: mapping a 2,560-dimension pool holds two or three float64
  chunks of 4,096 rows beside it. The half-precision pool and its disk cache stay
  raw, so a transformed run reuses a raw run's cache; the in-process cache key
  carries the transform and the statistics' sha256.
- **The queries** are mapped in the batch with the same statistics, so a bank
  vector asked as a query lands on its row of the mapped pool (within 1e-6).
  protea-method normalises the queries itself and takes the bank as normalised,
  so it needs no change.
- **The receipt** writes an ``embedding_transform`` block (the transform, the
  statistics' id and sha256, ``n``, ``d``, the Ledoit-Wolf shrinkage and the
  count of leading directions a removal takes out: ``floor(d / 100)`` under
  ``remove_dominant_directions_fixed_count``, the scree elbow's otherwise) only
  when a space was declared; the method seal classifies it as identity. The
  prediction set's description says the transform and the statistics row's id
  after its donor sentences, and reads as before for a search in the
  configuration's own space.
- **The surfaces** name the space under ``search_space``: the window summary's
  arm and the receipt endpoint's search block carry the block, and the shared arm
  identity carries the transform's name (NULL for a search in the configuration's
  own space), which the strata list and the per-protein stratum view hand on, so
  the window panel, the graph panels' levels and the stratum page's arm picker
  tell a raw and a transformed arm of one model apart. The stratum page reads a
  NULL as the configuration's own space.
- **Refused** by the coordinator before the prediction set is written, and by a
  batch too: a sparse bank, which has no dense copy to map;
  ``compute_v6_features``, whose PCA state is fitted once per configuration on
  the raw space; an annotation set no photo loaded; a cut without statistics for
  the configuration; and a transform its statistics cannot build, since the
  coordinator builds it once on no rows: a name this revision does not run, a
  singular shrunk covariance under ``whiten`` and a dimension without variance
  under ``standardize``.

Reference cache
~~~~~~~~~~~~~~~

Reference embeddings are loaded once per
``(embedding_config_id, annotation_set_id, aspect_separated_knn,
need_cos, need_plain, donor policy, search space)`` tuple and stored as a process-level dict in
``_REF_CACHE`` (max 1 entry, LRU-evicted on config change). This avoids
reloading hundreds of thousands of vectors for every batch.

The ``need_cos`` / ``need_plain`` flags control which float32 copies are
materialised from the float16 base array:

- ``need_cos`` (the L2-normalised ``embeddings_f32_cos`` view) is set
  when ``metric == "cosine"``.
- ``need_plain`` (the raw ``embeddings_f32`` view) is set when the metric
  is not cosine, **or** when the embedding-PCA artefact for this config
  is not yet cached on disk (the PCA fit needs the raw f32 pool; once the
  artefact exists on disk it is loaded from there and the plain copy is
  no longer needed).

Unused copies are set to ``None``; downstream readers select by metric
and the PCA pool builder guards with ``is not None``. The per-aspect
float16 slice that was previously written alongside the unified pool has
been removed; it was never read by any consumer.

For high-dimensional PLMs (ESM2-3B at 2560 dims), each f32 copy of a
500 K-vector pool is roughly 5 GB. Materialising only the copy the run
actually reads reduces peak RAM from around 53 GB to around 21 GB for
ESM2-3B (see ADR :doc:`/adr/D41-lean-f32-refpool-highdim-plm`).

On a miss the pool is written to the disk cache (``PROTEA_REF_CACHE_DIR``): the
half-precision vectors and accessions, and per aspect the index array, its pool
fingerprint and the annotation arrays. The tuning switch
``reference_pool_disk_write`` (``PROTEA_TUNING__operation__reference_pool_disk_write``,
default on) turns the writes off for a pool only one run reads: the pool is built
in the worker's memory and nothing is written, and the same pool is served
either way. A cache already on disk is still read.

Batch and write workers
~~~~~~~~~~~~~~~~~~~~~~~

The ``predict_go_terms_batch`` (OperationConsumer on ``protea.predictions.batch``)
runs KNN search and GO transfer per batch. The ``store_predictions``
(OperationConsumer on ``protea.predictions.write``) bulk-inserts
``GOPrediction`` rows and atomically increments ``Job.progress_current``.

ping
----

**Operation name:** ``ping``; queue: ``protea.ping``

Smoke-test operation. Accepts no required payload fields, emits a single
``ping.pong`` event, and returns immediately. Used to verify end-to-end
connectivity of the job queue without touching the protein data tables.

generate_evaluation_set
-----------------------

**Operation name:** ``generate_evaluation_set``; queue: ``protea.jobs``

Computes the CAFA-style evaluation delta between two ``AnnotationSet`` rows
(old → new) and stores an ``EvaluationSet`` row with summary statistics.
Follows the CAFA5 evaluation protocol exactly.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 35 10 55

   * - Field
     - Default
     - Description
   * - ``old_annotation_set_id``
     - *(required)*
     - UUID of the older annotation set (t0, used as reference).
   * - ``new_annotation_set_id``
     - *(required)*
     - UUID of the newer annotation set (t1, ground truth source).
   * - ``pivot_ontology_snapshot_id``
     - ``null``
     - Optional UUID of an ``OntologySnapshot`` to use as the pivot for
       NOT-propagation when the two annotation sets reference different
       snapshots. Ignored when both sets share a snapshot.
   * - ``target_query_set_id``
     - ``null``
     - Optional UUID of a ``window_sample`` query set: the window is then its
       parent's (the sample's window) kept to the sample's proteins. Part of the
       window's identity.

If ``pivot_ontology_snapshot_id`` is not set, both annotation sets must
share the same ``ontology_snapshot_id``; the operation raises
``ValueError`` otherwise.

A window on a declared sample
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

With ``target_query_set_id`` the operation computes no delta. The sample (a
``window_sample`` query set, ``declare_window_sample``) names its parent window;
the identity asked for (the two annotation sets, the pivot, the two natives, the
four truth rules and the target population, copied from the parent's row) must be
the parent's, and so must the truth rules the running code applies to it. The
parent's groundtruth parquet is streamed from the store and verified against its
recorded sha256, and every bucket (``nk``, ``lk``, ``pk``, ``known``, ``pk_known``,
``removed``) is kept to the sample's proteins, so the window's truth is the
parent's filtered, exact by construction whatever revision built the parent. The
sample's entries must hash to its sha256, and a sampled protein that is not a
target of the parent is refused (the count named).

The row's ``stats`` start as a copy of the parent's (its mode, pivot, rules, terms
of interest, LAFA steps and population counts), so every reader resolves the same
pivot and the same terms of interest; the counts the truth itself gives are then
the kept truth's; and ``target_set_restriction`` records the parent's id and
groundtruth sha256, the sample's id and sha256, the proteins kept and left out per
bucket, and the copied keys that count the parent's build rather than this
window's. Its own truth parquet is written with its own sha256, so placements,
native methods and the evaluator read the sample without a change.

The identity constraint ``uq_evaluation_set_identity`` holds eleven columns, the
declared sample last, ``NULLS NOT DISTINCT``: a NULL sample is the whole
population, so two unrestricted windows still collide, a window on a sample does
not collide with its parent, and two on one sample do.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   0. validate payload; load AnnotationSet rows; assert same ontology snapshot
   1. idempotency check: if an EvaluationSet already exists for the
      (old, new) pair, return its summary immediately (no recompute).
      The DB-level UNIQUE constraint (alembic b8e3f1a7c2d9) enforces the
      same invariant at the schema layer; the short-circuit avoids paying
      the delta compute cost on re-submission.
   2. call compute_evaluation_data(); see protea.core.evaluation:
      a. load GO DAG children map (is_a / part_of only)
      b. build NOT-propagation exclusion set (negated terms + GO descendants)
      c. load experimental annotations for old and new sets, filtered by
         exclusion set and evidence codes (EXP, IDA, IMP, IGI, IEP, IPI, …)
      d. classify per (protein, namespace) into NK / LK / PK:
         - NK: protein had NO annotations in any namespace at t0
         - LK: protein had annotations in some namespaces but not in namespace S;
               novel terms in S are LK ground truth
         - PK: protein had annotations in namespace S at t0 and gained new terms
               in S; novel terms are PK ground truth, old terms go to pk_known
   3. emit stats (delta_proteins, nk/lk/pk counts and annotations)
   4. INSERT EvaluationSet row with stats stored in JSONB
   5. return OperationResult(result={evaluation_set_id, ...stats})

NK/LK/PK classification note
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Classification is per **(protein, namespace)**, not globally per protein.
A protein that had MFO and BPO annotations at t0 and gains new CCO and BPO
annotations at t1 will be **LK** in CCO (no prior CCO annotations) and **PK**
in BPO (had prior BPO annotations) simultaneously. This matches the CAFA5
evaluation protocol.

Ground truth files are computed on-demand by the download endpoints (not
stored in the DB) using the same ``compute_evaluation_data`` logic.

run_cafa_evaluation
-------------------

**Operation name:** ``run_cafa_evaluation``; queue: ``protea.evaluations``

| **How to invoke this:** see *Run a CAFA evaluation* in :doc:`/appendix/howto_guides`.
| **Tables touched:** ``EvaluationSet``, ``EvaluationResult`` (see *Evaluation* in :doc:`/architecture/data_model`).
| **Protocol:** :doc:`/architecture/evaluation` for the NK/LK/PK semantics.

Runs the ``cafaeval`` evaluator against NK, LK, and PK ground-truth settings
for a given ``EvaluationSet`` × ``PredictionSet`` pair. Persists an
``EvaluationResult`` row with per-namespace Fmax, precision, recall, τ, and
coverage for each setting.

It scores what a method stored and nothing else: the prediction set's
``method_score``, read as it is. Scoring a transfer method's candidates,
cutting them to a depth, reranking them, grafting InterPro onto them and
honouring the bank's denials are the method's work, done when it predicts and
written in its prediction set's record (:doc:`/architecture/scoring`). A set
that stores candidates without scores is refused before anything is staged.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``evaluation_set_id``
     - *(required)*
     - UUID of the ``EvaluationSet`` to evaluate against.
   * - ``prediction_set_id``
     - *(required)*
     - UUID of the ``PredictionSet`` whose stored scores are evaluated.
   * - ``ia_file``
     - ``null``
     - Path to an Information Accretion (IA) TSV file (two columns:
       ``go_id``, ``ia_value``). When provided, ``cafaeval`` weights each
       GO term by its IC so rare, specific terms count more than common,
       easy-to-predict ones. Without this file ``cafaeval`` runs with
       uniform IC=1, which inflates Fmax. For CAFA6 evaluations use the
       ``IA_cafa6.tsv`` file shipped with the benchmark.

Retired in the closure (steps 4 and 5, 2026-11-20 and 21), with where the work
happens now. A payload that still carries one of these with a value is refused
with the pointer; one that carries it empty asked for nothing and is accepted.

- ``scoring_config_id``, ``max_distance``, ``max_k_position``,
  ``max_sequence_rank``: ``score_prediction_set`` takes the configuration and
  the cut, and stores the scores as a set of their own.
- ``reranker_id_nk``, ``reranker_id_lk``, ``reranker_id_pk``, ``rerankers``:
  a reranker runs when the method predicts, and its score is stored as the
  row's ``method_score``.
- ``interpro_graft`` and its files and weight: the InterPro BP graft runs when
  predicting, on top of a reranker, and the record says so.
- ``softprop``: the platform no longer propagates scores; a method that
  propagates its scores stores them propagated.
- ``toi_file``, ``toi_rule``: the terms of interest are the window's. The
  evaluator scores over the terms its gain rule names, and records the rule,
  the count and the file's sha256 on the result.
- ``restrict_gt_to_predicted``: the population is the window's. Every target
  counts, an unpredicted one as a failure, with coverage beside the number, as
  LAFA scores, and the result records it as ``results.population``. A request
  that passed ``false`` asked for exactly that and is accepted.

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. load EvaluationSet + PredictionSet + OntologySnapshot from DB
   2. compute_evaluation_data(): same delta as generate_evaluation_set
   3. download OBO file from snapshot.obo_url to a temp directory
   4. write ground-truth TSVs, the window's whole truth: gt_NK.tsv, gt_LK.tsv,
      gt_PK.tsv, pk_known_terms.tsv, and the window's terms of interest
   5. write predictions in CAFA format (protein \\t go_id \\t score): the
      stored method_score of the delta proteins, as stored, at four decimals
   6. session.commit(): releases DB connection before cafaeval forks workers
   7. for each setting in (NK, LK, PK):
      a. NK pass: cafa_eval(obo, predictions/, gt_NK.tsv)
      b. LK pass: cafa_eval(obo, predictions/, gt_LK.tsv)
      c. PK pass: cafa_eval(obo, predictions/, gt_PK.tsv, exclude=pk_known_terms.tsv)
      d. parse per-namespace Fmax / precision / recall / τ / coverage
      e. write cafaeval outputs (the curve, the best tables) and the
         per-protein grid into the staging directory
   8. store them through the configured ``ArtifactStore``: the run's own
      files under ``eval_artifacts/<result>/``, each window input once under
      ``eval_inputs/<sha256>`` (skipped when another result already stored
      those bytes), and the prediction file nowhere: its sha256 is recorded
      and a copy is rebuilt from the prediction set when one is asked for
   9. INSERT EvaluationResult row with results dict (NK → {BPO, MFO, CCO}),
      beside the terms of interest and the population it was scored over
   10. return OperationResult(result={evaluation_result_id, results})

What a result stores
~~~~~~~~~~~~~~~~~~~~

``results.artifacts`` records every file the run staged, in three kinds
(``protea.core.operations._evaluation_inputs``):

- ``keys`` and ``sha256``: the files only the run produces, stored under the
  result's own prefix: each setting's ``evaluation_all.tsv``, its
  ``evaluation_best_*.tsv`` tables and its ``per_protein_grid.parquet``.
  Deleting the result deletes these.
- ``shared_inputs``: the window's inputs (``gt_NK.tsv``, ``gt_LK.tsv``,
  ``gt_PK.tsv``, ``pk_known_terms.tsv``, ``terms_of_interest.txt``), each the
  same bytes for every result on the window, so each stored once under
  ``eval_inputs/<sha256>``; the record maps the path under the result to the
  key and the sha256. Deleting a result never deletes them.
- ``rebuilt_on_demand``: the prediction file, ``predictions/predictions.tsv``,
  not stored: its bytes are the set's stored scores as the run read them, and
  its sha256 is recorded so a rebuilt copy can be checked.

``artifacts.zip`` and the route for one recorded file read each file from the
store when it is there and otherwise rebuild it through the writer that
staged it, refusing (``409``) a rebuilt file whose sha256 differs from the
recorded one. Until 2026-11-30 every result stored all of them under its own
prefix, with ``known_terms.tsv`` (read by nothing; the window serves its known
terms from its truth) and a single-threshold ``per_protein.parquet`` beside the
grid; on the development store those copies were 49.45 GB of 51.07 GB.
``scripts/delete_rebuildable_evaluation_inputs.py`` deletes the ones it can
prove rebuildable, read only unless ``--delete`` is given.

PK known-terms
~~~~~~~~~~~~~~

For the PK pass, ``pk_known_terms.tsv`` is passed to ``cafa_eval`` as the
``-known`` (``exclude``) argument. This file contains all experimental
annotations from the *old* snapshot for PK proteins in the relevant namespace.
``cafaeval`` uses this to exclude known annotations from scoring; methods
that simply repeat prior annotations receive no credit for PK predictions.

SIGTERM handling
~~~~~~~~~~~~~~~~

``cafaeval`` uses Python ``multiprocessing.Pool`` internally. Before each
``cafa_eval()`` call, the operation temporarily resets ``SIGTERM`` and
``SIGINT`` handlers to defaults so that forked pool workers can be terminated
cleanly. The original handlers are restored afterwards.

.. _train-reranker-operation:

train_reranker
--------------

.. deprecated:: contract-first-lab-integration

   LightGBM training has been decoupled from PROTEA and now lives in
   `protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_.
   ``TrainRerankerOperation`` and ``TrainRerankerAutoOperation`` are
   **no longer registered** in the ``OperationRegistry``; a ``POST /jobs``
   request with ``operation_name: train_reranker`` or ``train_reranker_auto``
   will be rejected. The classes remain importable as internal helpers
   that :ref:`export-research-dataset-operation` reuses in-process to run
   the shared KNN + feature-generation pipeline in ``dump_only`` mode.

   The narrative below (feature matrix, LightGBM hyperparameters,
   validation metrics) is retained as the canonical specification of
   the booster that the lab trains; the lab consumes the exact same
   feature schema PROTEA produces. For the live end-to-end flow, see
   :ref:`export-research-dataset-operation` below and the
   ``/reranker-models/import`` HTTP surface.

**Operation name:** ``train_reranker`` (*internal helper, not queued*)

| **How to invoke this:** no longer invocable via ``/jobs``. See
  :ref:`export-research-dataset-operation` and the ``POST /datasets``
  endpoint; booster training runs in ``protea-reranker-lab``.
| **Tables touched:** ``RerankerModel`` (written by ``/reranker-models/import``, not by this helper directly).
| **Evaluation context:** :doc:`/architecture/evaluation`; the boards this helper once fed are kept under :doc:`History </historical/index>`.

Trains a LightGBM binary classifier that re-scores GO term predictions on top
of the embedding-based KNN baseline. The input is a
``(PredictionSet, EvaluationSet)`` pair: predictions supply the feature matrix
(stored in ``GOPrediction`` columns populated at prediction time through
``compute_alignments=True`` and ``compute_taxonomy=True``), the evaluation set
supplies the ground-truth delta used to derive binary labels.

The design follows the principle of keeping the training signal
*interpretable*: the re-ranker is not an end-to-end deep network over raw
embeddings, but a gradient-boosted decision tree over hand-engineered features
that each have a well-known meaning (alignment identity, taxonomic distance,
neighbour agreement). Feature importance can therefore be inspected directly
and used to drive the iterative training loop, whose three iterations are
kept under :doc:`/historical/pre-v227`.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``prediction_set_id``
     - *(required)*
     - UUID of the ``PredictionSet`` to use as training data.
   * - ``evaluation_set_id``
     - *(required)*
     - UUID of the ``EvaluationSet`` providing ground-truth labels.

Feature matrix
~~~~~~~~~~~~~~

The feature set is defined statically in
:data:`protea.core.reranker.NUMERIC_FEATURES` and
:data:`protea.core.reranker.CATEGORICAL_FEATURES`. It comprises **20 numeric**
and **3 categorical** columns, grouped by origin:

.. list-table:: Numeric features (20)
   :header-rows: 1
   :widths: 25 15 60

   * - Feature
     - Group
     - Description
   * - ``distance``
     - KNN
     - Cosine or L2 distance from query to nearest-neighbour reference.
       Lower = closer in embedding space.
   * - ``identity_nw``
     - Alignment
     - Needleman–Wunsch global identity percentage (parasail, BLOSUM62).
   * - ``similarity_nw``
     - Alignment
     - NW similarity percentage (identical + positive-scoring substitutions).
   * - ``alignment_score_nw``
     - Alignment
     - Raw NW alignment score.
   * - ``gaps_pct_nw``
     - Alignment
     - Fraction of aligned positions that are gaps in the NW alignment.
   * - ``alignment_length_nw``
     - Alignment
     - Length of the NW alignment (number of columns).
   * - ``identity_sw``
     - Alignment
     - Smith–Waterman local identity percentage.
   * - ``similarity_sw``
     - Alignment
     - SW similarity percentage.
   * - ``alignment_score_sw``
     - Alignment
     - Raw SW alignment score.
   * - ``gaps_pct_sw``
     - Alignment
     - Gap fraction in the SW alignment.
   * - ``alignment_length_sw``
     - Alignment
     - Length of the SW alignment.
   * - ``length_query``
     - Length
     - Residue count of the query protein sequence.
   * - ``length_ref``
     - Length
     - Residue count of the matched reference sequence.
   * - ``taxonomic_distance``
     - Taxonomy
     - Distance between query and reference in the NCBI taxonomy tree
       (ete3 ``NCBITaxa``).
   * - ``taxonomic_common_ancestors``
     - Taxonomy
     - Number of common ancestors shared between query and reference taxa.
   * - ``vote_count``
     - Aggregate
     - Number of top-``k`` neighbours that transfer the same GO term to the
       query (higher = stronger consensus).
   * - ``k_position``
     - Aggregate
     - Rank of the first neighbour supporting the term (1 = top hit).
   * - ``go_term_frequency``
     - Aggregate
     - Frequency of the GO term in the entire reference set (prior).
   * - ``ref_annotation_density``
     - Aggregate
     - Average number of GO annotations per reference protein in the batch.
   * - ``neighbor_distance_std``
     - Aggregate
     - Standard deviation of KNN distances for the query
       (low = tight cluster, high = uncertain).

.. list-table:: Categorical features (3)
   :header-rows: 1
   :widths: 25 75

   * - Feature
     - Description
   * - ``qualifier``
     - GO annotation qualifier propagated from the reference
       (e.g. ``enables``, ``involved_in``, ``part_of``). ``NOT``-qualified
       references are already filtered out upstream by the evaluation
       pipeline.
   * - ``evidence_code``
     - GO evidence code of the reference annotation (EXP, IDA, IMP, …, or
       electronic IEA). Acts as a prior on annotation reliability.
   * - ``taxonomic_relation``
     - Coarse taxonomic relation between query and reference
       (``same_species``, ``same_genus``, ``same_family``, …, ``unrelated``).

All three categorical features are converted to pandas ``category`` dtype in
:func:`protea.core.reranker.prepare_dataset`; LightGBM consumes them directly,
so no manual label encoding is required. Missing values in numeric columns
are left as ``NaN``; LightGBM handles them natively by learning an optimal
direction at each split.

Training protocol
~~~~~~~~~~~~~~~~~

The training loop (now in ``protea-reranker-lab``) proceeds as follows:

1. **Label derivation.** Each row of the training DataFrame carries a binary
   ``label`` column: ``1`` if the predicted ``(protein, go_term)`` pair is
   present in the NK ∪ LK ∪ PK ground truth of the associated
   ``EvaluationSet``, ``0`` otherwise. The label is computed upstream by the
   ``/scoring/prediction-sets/{id}/training-data.tsv`` endpoint.

2. **Stratified split.** Positives and negatives are split *independently*
   into train and validation fractions (default ``val_fraction = 0.2``) so
   that the positive rate is preserved on both sides. Shuffling uses a fixed
   seed (default ``42``) for reproducibility.

3. **Optional class-balance control.** Because the raw training set is
   extremely imbalanced (positive rate typically ≤ 1 %), the caller can
   pass ``neg_pos_ratio`` to subsample negatives independently on the train
   and validation splits. The default is ``None`` (keep all negatives); the
   results chapter documents the ratios used for each re-ranker iteration.

4. **Optional per-sample weighting.** When ``sample_weight`` is provided
   (for example, the Information Accretion of each GO term), the weights
   are attached to both the training and validation datasets so that
   high-weight samples contribute more to the LightGBM loss. This lets the
   re-ranker be trained directly against the IA-weighted Fmax metric used
   in :doc:`evaluation`.

5. **LightGBM training.** The Booster is trained with the default
   hyperparameters below, merged with any overrides passed in the ``params``
   argument. Early stopping is enabled on the validation split.

.. list-table:: LightGBM default hyperparameters
   :header-rows: 1
   :widths: 30 30 40

   * - Parameter
     - Default
     - Notes
   * - ``objective``
     - ``binary``
     - Binary classification.
   * - ``metric``
     - ``["binary_logloss", "auc"]``
     - Both are reported; early stopping uses the first metric.
   * - ``boosting_type``
     - ``gbdt``
     - Standard gradient-boosted decision trees.
   * - ``num_leaves``
     - ``31``
     - LightGBM default.
   * - ``learning_rate``
     - ``0.01``
     - Low LR + early stopping; see ``num_boost_round``.
   * - ``feature_fraction``
     - ``0.8``
     - Column sub-sampling per tree (reduces overfitting).
   * - ``bagging_fraction``
     - ``0.8``
     - Row sub-sampling per boosting round.
   * - ``bagging_freq``
     - ``5``
     - Apply bagging every 5 iterations.
   * - ``seed``
     - ``42``
     - Fixed for reproducibility.
   * - ``num_boost_round``
     - ``1000``
     - Maximum boosting iterations.
   * - ``early_stopping_rounds``
     - ``50``
     - Stop if validation logloss does not improve for 50 rounds.

Validation metrics
~~~~~~~~~~~~~~~~~~

After training, the validation set is scored and the following metrics are
written to ``RerankerModel.metrics`` as a JSONB dict:

- ``best_iteration``: boosting round at which early stopping triggered.
- ``val_auc``: ROC-AUC on the validation split.
- ``val_logloss``: binary logloss at the best iteration.
- ``val_precision`` / ``val_recall`` / ``val_f1``: computed at the
  ``p ≥ 0.5`` decision threshold. These are reported for quick inspection
  but are **not** the primary objective: the re-ranker is ultimately scored
  through the full CAFA evaluation pipeline (:doc:`evaluation`), which uses
  IA-weighted Fmax per ``(category, namespace)`` cell.
- ``train_samples`` / ``val_samples``: row counts after any negative
  subsampling.
- ``positive_rate``: fraction of rows with ``label == 1`` *before* any
  subsampling.

In addition, the training step returns a
gain-based feature-importance dictionary (``feature_name → total gain``),
which is persisted in ``RerankerModel.feature_importance``. This was the
signal that drove the three iterations of the re-ranker kept under
:doc:`/historical/pre-v227`.

.. note::
   Cross-validation is **not** performed inside the training operation.
   The temporal-holdout re-ranker design uses 13 historical GOA splits
   (releases 160 through 220) as independent training folds; that
   cross-validation loop now lives in
   `protea-reranker-lab <https://github.com/frapercan/protea-reranker-lab>`_,
   which consumes the frozen parquet datasets PROTEA publishes via
   ``export_research_dataset`` (see
   :ref:`export-research-dataset-operation`). The lab fits one booster
   per split and emits the run directory consumed by
   ``scripts/register_reranker.py``. The numbers that loop produced are
   kept under :doc:`History </historical/index>`.

train_reranker_auto
~~~~~~~~~~~~~~~~~~~

**Operation name:** ``train_reranker_auto`` (*internal helper, not queued*)

.. note::

   Formerly a convenience variant that auto-selected the most recent
   ``PredictionSet`` and ``EvaluationSet`` and forwarded them to
   ``train_reranker``. Like ``train_reranker`` it is **no longer
   registered** in the ``OperationRegistry``. The class survives only
   as the in-process engine that ``ExportResearchDatasetOperation``
   drives in ``dump_only`` mode to produce the frozen parquet triple
   consumed by the lab.

.. _export-research-dataset-operation:

export_research_dataset
------------------------

**Operation name:** ``export_research_dataset``; queue: ``protea.training``

| **How to invoke this:** see *Registering a reranker from protea-reranker-lab* in :doc:`/appendix/howto_guides`.
| **Tables touched:** read-only over existing ``PredictionSet`` / feature data. Writes blobs via the configured ``ArtifactStore`` (no ORM writes).

Runs the same KNN + feature-generation pipeline as ``train_reranker_auto``
but **skips LightGBM training entirely** and publishes the resulting
``train.parquet`` / ``eval.parquet`` / ``manifest.json`` triple through the
configured :class:`~protea.infrastructure.storage.ArtifactStore`. The
produced dataset is the canonical input consumed by
``protea-reranker-lab`` for offline re-ranker training.

The manifest embeds ``schema_version=2``, the PROTEA
``producer_version`` (``protea.__version__``) and ``producer_git_sha`` so
any lab run can be traced back to the exact PROTEA HEAD that produced
its training data.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` used for KNN.
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` used to resolve GO terms.
   * - ``train_versions``
     - *(required)*
     - List of historical annotation-set versions forming the training
       snapshot pairs (must contain at least 2 entries; sorted
       ascending).
   * - ``test_versions``
     - *(required)*
     - List of annotation-set versions reserved for evaluation
       (non-empty; sorted ascending).
   * - ``annotation_source``
     - ``"goa"``
     - Annotation source tag recorded in the manifest.
   * - ``output_name``
     - *(required)*
     - Human label for the published dataset. Used as ``name`` in the
       manifest and as the store key prefix ``datasets/<output_name>/``.
   * - ``k``
     - ``5``
     - KNN neighbour count.
   * - ``search_backend``
     - ``"faiss"``
     - KNN backend (``"numpy"`` or ``"faiss"``).
   * - ``compute_alignments``
     - ``false``
     - Include NW alignment and length feature families.
   * - ``compute_taxonomy``
     - ``false``
     - Include the taxonomy-pair feature family.
   * - ``expand_votes_to_ancestors``
     - ``false``
     - Propagate neighbour votes up the GO DAG before feature
       materialisation.
   * - ``use_embedding_pca``
     - ``false``
     - Include embedding PCA and ``v6_features`` family (enables
       ``anc2vec_*``, ``emb_pca``, ``taxonomy_voters``, ``go_context``).

Execution flow
~~~~~~~~~~~~~~

.. code-block:: text

   1. validate payload (Pydantic 2.x, strict mode)
   2. load Settings; resolve ArtifactStore via get_artifact_store(settings)
   3. run train_reranker_auto in dump-only mode against a temp dir
      (per_cell training_scope, no booster trained)
   4. for each of train.parquet / eval.parquet / manifest.json:
        store.put("datasets/<output_name>/<file>", path)
   5. emit export_research_dataset.published {backend, key_prefix, files}
   6. return OperationResult(result={
        output_name, key_prefix, storage_backend,
        train_uri, eval_uri, manifest_uri, ...auto_result
      })

Emitted events
~~~~~~~~~~~~~~

The operation relays the underlying ``train_reranker_auto`` events
under its own namespace (``train_reranker_auto.*`` →
``export_research_dataset.*``) and additionally emits:

- ``export_research_dataset.started``: payload echoed back with
  resolved backend.
- ``export_research_dataset.rows_written``: n_train_rows / n_eval_rows
  per shard once the parquets are materialised.
- ``export_research_dataset.published``: ``{backend, key_prefix, files}``
  when the three artefacts have been uploaded successfully.
- ``export_research_dataset.completed``: final summary including the
  three resulting URIs (``file://…`` or ``s3://bucket/key``).

.. rubric:: InterPro annotation pipeline (IP.2/3/4)

Three operations form the **InterPro-based functional-enrichment stage**.
They run sequentially: first load the InterPro2GO mapping (IP.4a), then
annotate proteins with InterProScan (IP.2/3), then propagate GO terms
(IP.4b). All three are registered in the ``OperationRegistry`` and run on
the ``protea.jobs`` queue. The only prerequisite outside PROTEA is an
InterProScan binary install on the host (see the ``binary_path`` payload
field below).

load_interpro_go_mapping
~~~~~~~~~~~~~~~~~~~~~~~~~~

**Operation name:** ``load_interpro_go_mapping``; queue: ``protea.jobs``

| **Tables touched:** writes ``interpro_go_mapping`` (upsert).

Downloads the EBI ``interpro2go`` flat file and upserts
``(ipr_accession, go_id, source_version)`` rows into the
``interpro_go_mapping`` table. The operation is idempotent: the unique
constraint ``uq_interpro_go_mapping_pair`` on ``(ipr_accession, go_id,
source_version)`` means that re-running for the same release is a no-op.

.. list-table:: Payload fields
   :header-rows: 1
   :widths: 30 20 50

   * - Field
     - Default
     - Description
   * - ``source_version``
     - *(required)*
     - InterPro release tag stored with every row, e.g.
       ``"InterPro-104.0"``. Used as the join key by
       ``predict_go_terms_from_interpro``.
   * - ``mapping_url``
     - EBI FTP endpoint
     - URL of the ``interpro2go`` flat file. Defaults to
       ``https://ftp.ebi.ac.uk/pub/databases/GO/goa/external2go/interpro2go``.
   * - ``evidence``
     - ``"IEA"``
     - Evidence code stored with each mapping row.
   * - ``timeout_seconds``
     - ``120``
     - HTTP request timeout in seconds.
   * - ``chunk_size``
     - ``1000``
     - Upsert batch size.
   * - ``published_at``
     - ``null``
     - ISO date the mapping file was published. With ``cut_release`` and
       ``cut_date`` it dates the mapping against the cut it serves.
   * - ``cut_release``
     - ``null``
     - GOA release of the cut the mapping serves.
   * - ``cut_date``
     - ``null``
     - ISO date that GOA release was published.

The three dating fields go together: all three or none. Given, the payload
refuses a cut after the mark (227) and a mapping published after its cut,
before anything is downloaded (ADR-D60). Left out, the load runs as before. A
dated load must also name its file: the default URL serves whatever file is
current when the job runs, so nothing would tie its bytes to ``published_at``,
and the payload refuses it.

The result dict reports ``rows_parsed``, ``rows_inserted``, and
``rows_skipped_duplicate``.

run_interproscan_batch
~~~~~~~~~~~~~~~~~~~~~~~

**Operation name:** ``run_interproscan_batch``; queue: ``protea.jobs``

| **Tables touched:** writes ``interpro_annotation`` (insert).

Annotates proteins in fixed-size chunks via an InterProScan subprocess
(IP.3). Inputs are resolved from either a ``QuerySet`` or an explicit
accession list. An optional ``ipr_release_floor`` makes the run resumable:
proteins whose latest persisted annotation already meets the floor are
skipped, so re-dispatching the same payload picks up where the prior run
left off.

.. list-table:: Payload fields
   :header-rows: 1
   :widths: 30 20 50

   * - Field
     - Default
     - Description
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet``. Exactly one of ``query_set_id`` /
       ``accessions`` must be provided.
   * - ``accessions``
     - ``null``
     - Explicit list of UniProt accessions. Exactly one of
       ``query_set_id`` / ``accessions`` must be provided.
   * - ``ipr_release_floor``
     - ``null``
     - Lexicographic floor on ``ipr_release``. Proteins already
       annotated at or above this release are skipped.
   * - ``chunk_size``
     - ``50``
     - Proteins per ``interproscan.sh`` invocation. Small enough to
       bound subprocess wall-clock; large enough to amortise JVM
       startup.
   * - ``timeout_seconds``
     - ``3600``
     - Per-chunk subprocess timeout in seconds.
   * - ``binary_path``
     - ``null``
     - Full path to the ``interproscan.sh`` executable. Required if
       it is not on ``$PATH``.
   * - ``extra_args``
     - ``[]``
     - Additional arguments forwarded to ``interproscan.sh``.
   * - ``commit_every_chunk``
     - ``true``
     - Commit after each chunk so partial progress is durable.

The result dict reports ``chunks_done``, ``proteins_processed``,
``proteins_skipped``, ``annotations_inserted``, and
``ipr_releases_seen``. Progress events (``run_interproscan_batch.chunk_done``)
are emitted after each chunk.

predict_go_terms_from_interpro
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

**Operation name:** ``predict_go_terms_from_interpro``; queue: ``protea.jobs``

| **Tables touched:** writes one ``PredictionSet`` row and ``GOPrediction`` rows.

A parallel-signal GO term predictor (IP.4b). Given a set of query proteins
whose ``InterProAnnotation`` rows are already in the DB, the operation:

1. Joins each protein's distinct InterPro accessions against
   ``interpro_go_mapping`` at the requested ``source_version``.
2. Resolves GO IDs against the target ``OntologySnapshot``.
3. Aggregates per-protein votes: N distinct InterPro entries on the same
   protein mapping to the same GO term yield a vote count of N, with
   ``distance = 1.0 / N`` (matching the KNN convention).
4. Persists the result as a new ``PredictionSet`` tagged
   ``meta["algorithm"] = "interpro_propagation"``.

The operation is single-stage (no batch fan-out): the three-table join is
a cheap index scan and the per-protein InterPro hit count is O(10-100).

.. list-table:: Payload fields
   :header-rows: 1
   :widths: 30 20 50

   * - Field
     - Default
     - Description
   * - ``embedding_config_id``
     - *(required)*
     - UUID of the ``EmbeddingConfig`` used as the trace pointer for
       the new ``PredictionSet``. The model is not re-run; this field
       satisfies the NOT NULL FK on the table.
   * - ``annotation_set_id``
     - *(required)*
     - UUID of the ``AnnotationSet`` that acts as the trace pointer
       for the new ``PredictionSet``.
   * - ``ontology_snapshot_id``
     - *(required)*
     - UUID of the ``OntologySnapshot`` used to resolve GO IDs.
   * - ``source_version``
     - *(required)*
     - InterPro2GO mapping release tag (must match a previously loaded
       ``load_interpro_go_mapping`` run, e.g. ``"InterPro-104.0"``).
   * - ``query_set_id``
     - ``null``
     - UUID of a ``QuerySet``. At least one of ``query_set_id`` /
       ``query_accessions`` is required; both may be set (union used).
   * - ``query_accessions``
     - ``null``
     - Explicit list of UniProt accessions.
   * - ``ipr_release_floor``
     - ``null``
     - If set, only ``InterProAnnotation`` rows whose ``ipr_release``
       is at or above this floor contribute to the join.
   * - ``chunk_size``
     - ``1000``
     - Accession batch size for the three-table join.

The result dict reports ``prediction_set_id``, ``proteins_with_ipr``,
``proteins_with_predictions``, ``candidate_pairs``, and
``predictions_inserted``.

Ephemeral consumer operations
-----------------------------

Four operations run as :class:`OperationConsumer` workers on the high-throughput
batch queues. They differ from the operations documented above in three ways:

1. **No ``Job`` row.** The coordinator publishes payloads directly to the queue;
   the consumer executes them without creating a child ``Job`` row in the DB.
   Progress is tracked by atomically incrementing
   ``Job.progress_current`` on the *parent* job.
2. **No HTTP endpoint.** These operations cannot be submitted through
   ``POST /jobs``. They are only reachable through the fan-out logic of the
   coordinator operations ``compute_embeddings`` and ``predict_go_terms``.
3. **Payload is the full message.** Because there is no ``Job`` row to read
   from, the full :class:`ProteaPayload` is serialised into the AMQP body.

They still implement the ``Operation`` protocol and are registered alongside
the other eleven in ``protea/core/operation_catalog.py``. Bringing the
total to **18 registered operations** (14 job-backed + 4 ephemeral).

compute_embeddings_batch
~~~~~~~~~~~~~~~~~~~~~~~~

**Queue:** ``protea.embeddings.batch``; **consumer:** ``OperationConsumer``

Runs the protein language model forward pass for one batch of sequences.
Loads the model on first use, caches it at process level, performs GPU
inference (ESM-2, ESM-C, ProtT5/ProstT5, or Ankh base/large), pools
residue-level representations according to the ``EmbeddingConfig`` strategy,
converts to float32, and publishes a ``StoreEmbeddings`` message to
``protea.embeddings.write``.

Backends are selected via ``EmbeddingConfig.model_backend``:

* ``esm``:   ESM-2 family. Dispatched through the ``protea-backends`` plugin
  (``protea.backends`` entry_points group, T2A.1). The plugin calls
  ``plugin.embed_chunks``; the legacy ``_embed_esm`` shim is used only as
  a fallback when the installed plugin predates T2A.1.
* ``esm3c``: ESM SDK ``ESMC`` (ESM3c family); FP16 on GPU, no external tokenizer.
* ``t5``:    HuggingFace ``T5EncoderModel`` (ProstT5, ``prot_t5_xl_uniref50``…);
  the ``<AA2fold>`` prefix is auto-injected when the model name contains
  ``prostt5``. Runs through the local ``_embed_t5`` shim (plugin migration
  pending T2A.2).
* ``ankh``:  HuggingFace ``T5EncoderModel`` loaded via ``AutoTokenizer``
  (``ElnaggarLab/ankh-base``, ``ElnaggarLab/ankh-large``). Shares the batched
  T5 pipeline but with two mandatory deviations from the ProstT5 path,
  both verified end-to-end with real weights on 2026-04-10:

  1. **bfloat16 on CUDA, never float16.** Ankh was pre-trained on TPU in
     bfloat16 and its T5 LayerNorm overflows to ``NaN`` under FP16 on every
     forward pass. The loader pins ``torch_dtype=torch.bfloat16`` on GPU
     and ``torch.float32`` on CPU.
  2. **Char-level tokenisation with** ``is_split_into_words=True``. Ankh's
     SentencePiece vocabulary treats literal spaces as ``<unk>``, so the
     ProstT5-style ``" ".join(seq)`` path emits ~50 % ``<unk>`` tokens and
     destroys the embedding. ``_embed_ankh`` instead passes
     ``[list(seq) for seq in batch]`` with ``is_split_into_words=True``
     (verified 0 ``<unk>``). The ``<AA2fold>`` prefix is never injected.
* ``auto``:  Dispatched through the ``protea-backends`` plugin (same path as
  ``esm``, T2A.1). Falls back to the ``_embed_esm`` shim when the plugin
  is absent.

Residue-tensor convention
^^^^^^^^^^^^^^^^^^^^^^^^^

Every backend strips **all** special tokens before pooling and chunking, so
the residue tensor has exactly ``N`` rows where ``N`` is the amino-acid
length of the input sequence. This makes ``chunk_index_s`` and
``chunk_index_e`` mean the same thing on every backend: indices into the
amino-acid sequence, not into a backend-specific token tensor.

.. list-table::
   :header-rows: 1
   :widths: 15 50 15

   * - Backend
     - Tokens stripped from residue slice
     - residue_len
   * - ``esm``
     - CLS (position 0) + EOS (last position)
     - ``N``
   * - ``esm3c``
     - BOS (position 0) + EOS (last position)
     - ``N``
   * - ``t5`` (``prot_t5_xl_uniref50``)
     - EOS (last position)
     - ``N``
   * - ``t5`` (ProstT5)
     - ``<AA2fold>`` (position 0) + EOS (last position)
     - ``N``
   * - ``ankh``
     - EOS (last position)
     - ``N``

This convention was unified on 2026-04-10. Before that date, the T5 family
kept the trailing EOS and ProstT5 additionally kept the leading
``<AA2fold>`` prefix token, so chunk indices on those backends were offset
by 0–2 positions relative to the amino-acid sequence. Embeddings computed
under the old convention are not directly comparable with new ones and
must be recomputed.

A single GPU worker is typically sufficient because each batch already
saturates the device; the coordinator serialises dispatch with
``RetryLaterError(delay=60s)`` when another embedding job is ``RUNNING``.

store_embeddings
~~~~~~~~~~~~~~~~

**Queue:** ``protea.embeddings.write``; **consumer:** ``OperationConsumer``

Bulk-inserts ``SequenceEmbedding`` rows (one per chunk) into the pgvector
``VECTOR`` column, using PostgreSQL ``INSERT ... ON CONFLICT DO NOTHING`` to
tolerate re-runs. After each successful insert it atomically increments
``Job.progress_current`` on the parent ``compute_embeddings`` job and closes
the job when ``progress_current == progress_total``.

This stage is deliberately decoupled from GPU inference so that slow disk
writes never block the GPU, and so the write worker can be scaled
independently.

predict_go_terms_batch
~~~~~~~~~~~~~~~~~~~~~~

**Queue:** ``protea.predictions.batch``; **consumer:** ``OperationConsumer``

Runs the KNN + GO transfer pipeline for one batch of query proteins. As
of F2C.5 the heavy lifting is delegated to
``protea_method.pipeline.predict()`` (``protea-method >= 0.2.0``); the
in-tree adapter ``protea.core.operations._predict_go_terms_adapter``
re-derives PROTEA-only fields from the ``PredictDiagnostics`` the
unified path returns.

1. Loads query embeddings from the DB.
2. Resolves the reference cache (process-level float16 array; loaded from disk
   at ``data/ref_cache/<embedding_config>__<annotation_set>_*.npy`` if present,
   otherwise streamed from PostgreSQL in chunks of 2 000 rows and persisted).
3. Calls ``protea_method.pipeline.predict()`` with
   ``return_diagnostics=True``: per-aspect KNN search via numpy or
   FAISS (``Flat`` / ``IVFFlat`` / ``HNSW``) using the configured metric
   (``cosine`` or ``l2``), neighbour vote accumulation, and optional
   ancestor expansion live in the pure inference library.
4. The PROTEA adapter walks ``neighbors_by_aspect`` and
   ``go_map_by_aspect`` to attach ``prediction_set_id``,
   ``ref_protein_accession``, ``qualifier``, ``evidence_code`` plus the
   legacy re-ranker aggregates (``k_position``, ``go_term_frequency``,
   ``ref_annotation_density``, ``neighbor_distance_std``,
   ``neighbor_vote_fraction``). Optional alignment features (NW/SW via
   ``parasail``) and taxonomic features (``ete3`` NCBITaxa) are
   computed on top, plus the ``v6_features`` shim
   (``enrich_v6_features``) when ``compute_v6_features=true``.
5. Records every neighbour the search returned for each query, per ranked list
   (an aspect, or ``*`` for the one list of a unified search), in
   ``prediction_neighbourhood``: the lists the vote tally walked, nearest first,
   with each neighbour's accession, distance and rank in distinct sequences,
   written before any candidate is dropped and in one ``INSERT ... ON CONFLICT
   DO NOTHING`` per batch (``_neighbourhood_record``). The batch's transaction
   commits before its store messages are published, so the record of every
   query is stored before the last chunk can close the job. The receipt says
   ``neighbourhoods_recorded``; the event ``predict_go_terms_batch.neighbourhoods``
   and the batch's result (``neighbourhoods_recorded``) count the records written.
6. Drops what the bank denies about each query (:mod:`protea.core.denials`).
   A neighbour all of whose candidates are denied stays in the record, which the
   similarity-weighted vote divides by (:doc:`/architecture/scoring`).
7. Publishes a ``StorePredictions`` message to ``protea.predictions.write``.

GPU is not required: KNN search runs on CPU unless a FAISS GPU index is
configured at process startup. The re-ranker (``booster``) is applied
*after* ancestor expansion by the injected
:class:`~protea.core.operations.predict_go_terms._reranker_scorer.RerankerScorer`
collaborator (T2B.4), not inside ``protea_method.pipeline.predict``,
so the historical scoring order remains bit-exact.

store_predictions
~~~~~~~~~~~~~~~~~

**Queue:** ``protea.predictions.write``; **consumer:** ``OperationConsumer``

Bulk-inserts ``GOPrediction`` rows (one row per predicted ``(protein, go_term)``
pair) and atomically increments ``Job.progress_current`` on the parent
``predict_go_terms`` job. Uses ``INSERT ... ON CONFLICT DO NOTHING`` so that
re-delivered messages are a no-op.

All feature-engineering columns declared in :class:`GOPrediction`
(``identity_nw``, ``similarity_sw``, ``taxonomic_distance``, etc.) are written
in the same insert when they are present in the payload.

.. _gpu-torch-install:

.. rubric:: GPU torch installation

PROTEA's ``pyproject.toml`` pins torch to the ``pytorch-cpu`` PyPI source so
that CI runners and the slim production Docker image do not pull the ~6 GB
NVIDIA / triton wheel stack. Hosts that run GPU inference
(``compute_embeddings_batch`` workers, or the ``torch`` KNN backend in the
export pipeline) must override torch with a CUDA-capable wheel after every
``poetry install`` or ``poetry update``.

.. code-block:: bash

   # Default: cu128 (NVIDIA driver 570+)
   bash scripts/install_gpu_torch.sh

   # Override for older drivers
   CUDA_VARIANT=cu121 bash scripts/install_gpu_torch.sh
   CUDA_VARIANT=cu118 bash scripts/install_gpu_torch.sh

   # Point at an explicit venv (CI, smoke tests)
   VENV_PATH=/tmp/torch-smoke bash scripts/install_gpu_torch.sh

The ``CUDA_VARIANT`` default is ``cu128`` as of PR #564. The script
validates compatibility against the ``protea-method`` torch-GPU KNN backend;
cu128 is tested against NVIDIA driver 570 and 580 series.

.. rubric:: Re-running after poetry sync

Both ``poetry install`` (sync mode) and ``poetry update`` reinstall the CPU torch
wheel from ``pytorch-cpu``, silently downgrading the CUDA build. You must
re-run ``scripts/install_gpu_torch.sh`` after every sync to restore GPU
capability. A quick self-check is included in the script output:

.. code-block:: text

   >>> import torch self-check:
   torch 2.x.y+cu128 cuda_available=True

If ``cuda_available=False`` after the script, the driver is too old for
the selected variant or the CUDA runtime is not found. Try an older
variant (``cu121``) or check that ``nvidia-smi`` shows a live device.

.. rubric:: Why runtime deps are included

Torch on Linux ships its CUDA runtime through the ``nvidia-*`` PyPI
packages (``nvidia-cudnn-cu12``, ``nvidia-cublas-cu12``, etc.). Skipping
dependency resolution (e.g. via ``pip install`` with the no-deps flag)
leaves those absent and ``import torch`` fails at
load time with a missing ``libcudnn.so`` error.
The script lets pip resolve the runtime deps automatically; any unrelated
version bumps (sympy, networkx, MarkupSafe) stay inside the permissive
ranges declared in ``pyproject.toml``.

encode_residue_vocabulary
-------------------------

Keeps the sparse code of EVERY residue of a corpus under a frozen residue vocabulary
(ADR-D51). A coordinator on ``protea.embeddings`` resolves the vocabulary artifact,
creates the target configuration (backend ``residue-vocabulary``, cut taken from the
artifact's ``training_release``) and fans out ``encode_residue_vocabulary_batch``
messages to ``protea.embeddings.batch``. Each batch runs Ankh with exact attention, one
hidden state per selected layer (``embed_batch_per_layer`` in protea-backends), encodes
every residue with :mod:`protea.core.residue_vocabulary`, puts one compressed shard in the
artifact store (:mod:`protea.core.residue_code_shards`) and publishes one message to
``protea.embeddings.write``. There ``store_residue_codes``, on the host that owns the
database, checks the shard against the message, inserts one ``residue_code`` row per
sequence and advances the parent job, as ``store_embeddings`` does for
``compute_embeddings``. :func:`protea.core.residue_codes.load_residue_codes` reads the
codes back.

**Where the shard goes first.** A node that sets ``operation.residue_shard_spool_dir``
does not put the shard in the store from the card's loop: the batch writes it to that
folder on the node's disk (whole, flushed, renamed into place) and publishes its message to
``upload_residue_shard`` on ``protea.embeddings.upload`` instead, so the card encodes the
next batch while the shard goes out. On 2026-11-03 the inline put took 35 % of every batch
of the corpus pass, with the card idle throughout. A batch that finds less than
``operation.residue_shard_spool_min_free_gib`` free on the spool's file system fails before
it spends the card, because the spool only grows when nothing uploads it. A node that sets
no spool keeps the inline put.

**The card is one resource.** ``compute_embeddings``, ``encode_residue_vocabulary`` and
``encode_residue_sparse`` all send their batches to ``protea.embeddings.batch``, which the
same card consumes, and each coordinator checks the card before it dispatches
(``protea.core.operations._card_guard``). The card is busy when another of these
coordinators still has batches in flight: RUNNING (all three wait for their batches), or
FAILED by the reaper while its batches still arrive (its count short of its total and a job
event within the reaper's liveness window; a reaped coordinator silent for longer is dead).
The check reads only the job tables, never the broker. A busy card makes the coordinator wait and try again with
``RetryLaterError``; it never fails it.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``source_embedding_config_id``
     - The corpus (sequences with an embedding under it) and the model that runs.
   * - ``vocabulary_artifact_uri`` or ``vocabulary_artifact_path``
     - Exactly one: the ``residue-vocabulary`` artifact (an ``.npz`` with ``meta_json``).
   * - ``sequences_per_job``
     - Sequences per batch message (default 256).
   * - ``residues_per_call``
     - Residues per backend call, which bounds the host copy of the states (default 32768).
   * - ``sequence_id_limit``
     - Optional cap on the sequences encoded, for trials.


upload_residue_shard
--------------------

The upload stage of a node that spools its residue-code shards (ADR-D51, amended on
2026-11-03). A second worker of the node with the card, on ``protea.embeddings.upload``
and with no card, reads a shard that ``encode_residue_vocabulary_batch`` wrote to the
node's ``operation.residue_shard_spool_dir``, checks its sha256, puts it in the artifact
store, removes the file, and only then publishes the message to ``store_residue_codes``
that the batch built and carried inside its own. The server therefore never indexes a shard
the store does not hold, as with the inline put.

A delivery that finds no file belongs to an earlier one that put the shard and died before
its acknowledgement: when the store holds bytes with the shard's sha256 under its key, the
message to the server is published again; otherwise the shard is lost, the delivery fails,
and the batch's sequences stay pending for the next run of the pass. A key that could name
a file outside the spool is refused, and the message to the server must name the same shard
and validate against ``store_residue_codes``'s own payload model before anything is put.

Both workers of the node must see the same spool folder. A node whose upload worker does
not set it refuses every upload.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``shard_key`` and ``shard_sha256``
     - The shard's key in the store (under ``residue-codes/``) and the sha256 of its bytes.
   * - ``store``
     - The ``store_residue_codes`` payload, published unchanged once the shard is in the store.


run_method
----------

Runs a method from its pinned bundle through the runtime image of this revision and
hands its predictions to ``ingest_method_predictions`` (ADR-D70, decision 7; the contract
is :doc:`method-interface`). It generalises ADR-D53's ``run_lab_method``, whose name stays
an alias of this operation, so a job stored under it still resolves; its payload, the
laboratory contract (``--cut``, an image pinned by id, a bundle path), is refused with
this payload named. A job on ``protea.methods``, not an operation message: a run can take
hours, and ``QueueConsumer`` keeps the connection and the job's lease alive while it works.

The method's identity is its spec: the method must be of runtime ``container`` with one
pin of role ``bundle``, and on a window everything it declares (its instance cut, its
training windows, its dated pins, the bundle's weights row among them) must end by the
window's t0, as the evaluator certifies a method (``check_arm``); the name-derived
``ingested-method`` configuration of ``register_ingested_method`` stays for external
references only. The image is ``protea-method-runtime:<revision>`` of the revision the
worker runs: the node must hold it under that tag, and its id and digest are read there.
Its ``describe`` document gives the resources: the device, the memory ceiling and, on the
card, the free memory the run waits for. A method on the card asks the card's guard and
reads its free memory first (a held or full card raises ``RetryLaterError``); a method on
the processor does neither. The bundle is synced from its compartment into
``operation.method_bundle_root/<bundle sha256>`` on the node when absent (into a hidden
folder beside it, verified against its record and the pinned root, then renamed), and
verified when present; a folder that differs is refused, never repaired. The queries are
written by the platform, one FASTA record per protein sorted by accession: a window's
declared targets (without a declared set, the proteins its truth scores) with their
sequences at the window's opening cut, or a query set's entries; a target without a
sequence is a record with an empty sequence. The container runs ``predict`` with no
network, the bundle read only and the memory ceiling, emitting ``run_method.running``
every ten minutes, and its log is kept whatever the outcome. The record beside the TSV
must state the method's code, the instance release, the query file's sha256, the TSV's
sha256, the bundle's root and the method id, each equal to what the platform gave or
measured. The query file, the TSV, the record and the log are stored under
``methods/<family>/<code>/<method_id>/runs/<query sha256>/``, each output under a name
that carries its sha256. Last, an ``ingest_method_predictions`` child job on
``protea.methods.write`` writes the set under the method (``prediction_set.method_id``)
and the window (``evaluation_set_id``), with its receipt as the producer's record: the
record the image wrote (naming ``bundle_sha256`` and ``method_id``) with the image's
``image_digest``. How the platform ran it (the job, the node, the image's tag and id,
whether the bundle was fetched, the resources, the stored keys, the seconds) is
``method_run`` in the set's ``source``. The run
writes in the node's ``operation.method_scratch_dir``. Events: ``run_method.syncing`` and
``run_method.storing`` every ten minutes while those last, ``run_method.bundle``,
``run_method.queries``, ``run_method.running``, ``run_method.container_log``,
``run_method.stored`` and ``run_method.done``.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``method_id``
     - The method to run: of runtime ``container``, with one ``bundle`` pin.
   * - ``evaluation_set_id`` or ``query_set_id``
     - Exactly one: the window whose targets are the queries, or the query set whose
       entries are.
   * - ``timeout_hours``
     - Wall-clock limit of the container (default 12, at most 72).

Result fields
~~~~~~~~~~~~~

The run's facts (``job_id``, ``node``, ``image``, ``image_id``, ``image_digest``,
``bundle_sha256``, ``bundle_fetched``, ``resources``, ``queries``,
``queries_without_sequence``, ``queries_uri``, ``provenance_key``,
``container_log_key``, ``seconds``), and ``predictions_uri``, ``predictions_sha256``,
``method_id`` and ``ingest_job_id``.


build_method_bundle
-------------------

Packages the inputs of a method the runtime image declares into its bundle, stores
the bundle in its compartment and registers it (ADR-D70; the contract is
:doc:`method-interface`). A job on ``protea.training``, working in the node's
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
or another recipe) is refused before anything is stored. The bundle goes to
``methods/<family>/<code>/bundle/<bundle_sha256>/``, ``SHA256SUMS`` last, and is
registered as ``model_weights`` of kind ``method_bundle`` (its key the compartment's
``SHA256SUMS``, its sha256 the root, its corpus the latest one the inputs reach).
Last, the method is written from its spec: runtime ``container``, one pin of role
``bundle``, and the windows the inputs name as its training windows. Built again from
the same inputs it finds its compartment registered, stores nothing and returns the
same weights row and method. Events: ``build_method_bundle.fetching`` and
``build_method_bundle.storing`` every ten minutes while those last,
``build_method_bundle.inputs``, ``build_method_bundle.built`` and
``build_method_bundle.done``.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``method_code``
     - A code the runtime of this revision declares
       (:data:`protea.core.method_runtime.methods.DECLARED`).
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

Result fields
~~~~~~~~~~~~~

``method_id`` and ``method`` (its short name), ``model_weights_id``,
``bundle_sha256``, ``compartment``, ``bytes`` (the bundle's files together),
``inputs_manifest_sha256``, ``trained_on_annotation_set_id``, ``training_windows``,
and ``compartment_found`` (true when the compartment was already registered and
nothing was stored).


export_bundle_inputs
--------------------

Writes the inputs of a native set's image-run method, ready for ``build_method_bundle``
(ADR-D70). From the set, its method, its window and its receipt it reads, at the window's
t0, what the native operation read when it wrote the set, through the same functions,
writes the files the image-run method's bundle holds (:doc:`method-interface`), puts each
in the store under ``bundle-inputs/<native method>/<window>/<sha256>/<file>``, and returns
the payload ``build_method_bundle`` takes: the image-run code (the native code plus
``-container``), the window, the native method's recipe and each input with its
references. For term frequency the set's count table is the one input and nothing is
written; for own annotations it is each target's kept terms; for a homology transfer, what
the native operation gathers at the cut (the rule, the hits, the donors' states, the
sequences' lengths and self scores), with the set's donor policy and self exclusion. It
refuses a set whose recipe and receipt rebuild another method (another photo, table or
self scores than the ones it pinned), and one whose window's targets changed since it was
written. Each input names the photo the window opens on (``cut_photo:<uuid>``), which the
bundle's guard dates; a homology input also names its table and its self scores. It reads
nothing later than t0 and writes no set. A job on ``protea.training``. Event:
``export_bundle_inputs.done``.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``prediction_set_id``
     - A set written by a native method of rungs 0, 1, 2a or 2b whose image-run code the
       runtime of this revision declares.

Result fields
~~~~~~~~~~~~~

``native_method`` (the native method's short name), ``prediction_set_id``, and
``payload``: ``method_code``, ``evaluation_set_id``, ``recipe`` and ``inputs``, the
payload of ``build_method_bundle``.


compute_embedding_space_statistics
----------------------------------

Measures the space of an embedding configuration at a cut without labels: the
statistics every search-space transform reads (centre, standardise, whiten, or remove
the dominant directions; :mod:`protea.core.embedding_space.transforms`). A job on
``protea.training``.

The population is the photo's distinct member sequences with a vector under the
configuration, whatever the donor policy of a later search, so every breadth level of a
pool shares one geometry; its size ``n`` is recorded. The operation refuses before it
reads a shard unless the configuration and the photo exist, the configuration's latest
loaded bank (the one the search reads) covers the photo, the node names its bank folder
(``PROTEA_EMBEDDING_BANK_DIR``, the folder the search reads too) and the manifest there
hashes to the sha256 the store recorded for that bank. Each shard is checked against its
manifest's sha256 as it is read, and every member sequence must be in exactly one shard:
a sequence the bank lacks is a refusal, never a gap.

Two streaming passes in float64 (:mod:`protea.core.embedding_space.statistics`) read the
population's rows: the first counts them, sums them, histograms the float16 exponents of
the stored values and keeps a seeded sample; the second accumulates the cross-products of
the centred rows, their sum (the correction of the two-pass algorithm) and the fourth
moment of their norms, which gives Ledoit and Wolf's ``b2bar`` without a third pass. From
these it records:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Value
     - Meaning
   * - ``mean``, ``variances``
     - The mean vector and the per-dimension variances (the covariance is divided by
       ``n``, as Ledoit and Wolf's is).
   * - ``eigenvalues``, ``eigenvectors``
     - The eigendecomposition of the covariance, eigenvalues descending, each
       eigenvector's largest component positive.
   * - ``shrinkage``
     - Ledoit and Wolf's (2004) ``delta*``, the intensity that shrinks the covariance
       towards ``m I``, ``m = tr(S) / d``; ``whiten`` uses
       ``(1 - delta*) lambda + delta* m``.
   * - ``removed_directions``
     - ``D*``, the profile-likelihood scree elbow of Zhu and Ghodsi (2006) over the
       eigenvalues, which ``remove_dominant_directions`` removes; the
       ``broken_stick_count`` and the ``participation_ratio`` are recorded beside it.
   * - ``fixed_count``
     - ``floor(d / 100)``, the fixed count of the literal variant, with its share of the
       spectrum.
   * - ``nu16``
     - The float16 rounding variance of the stored values, the mean of
       ``ulp16(x)^2 / 12``, since a pool is stored in half precision.
   * - ``n_below_shrinkage``, ``n_below_storage``
     - The eigenvalues below ``delta* m`` and below ``nu16``: the counts the rule for a
       second whitening value reads, over every configuration.
   * - Diagnostics
     - On a seeded sample of the population, before and after each transform: the mean
       cosine over every pair, each dimension's contribution to it, the skewness of the
       10-occurrence (hubness) and the share of the leading direction.

Everything goes into one ``.npz`` in the store,
``embedding-space-statistics/<config>/<photo>/<sha256>.npz``, with a JSON document of
every recorded value inside it, and one ``embedding_space_statistics`` row names it by
URI and sha256 with the configuration, the photo, the bank, ``n``, ``d``, a description
derived from the values, the job and the code revision. A configuration and a photo have
one row: asking again is a no-op that returns it.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``embedding_config_id``
     - The configuration whose space is measured; its latest loaded bank must cover the
       photo.
   * - ``cut_photo_id``
     - The photo whose distinct member sequences are the population.


declare_photo_member_set
------------------------

Declares a set of one photo's members chosen by their admission flags, a
``photo_members`` query set: a breadth level of a donor pool, or the members a head is
trained on. A job on ``protea.jobs``.

A member's flags are the sets it entered the photo by (``truth``, ``superset``,
``curated``, ``neighbour``). The rule (:class:`protea.core.cut_photo.members.FlagRule`)
admits a member that carries at least one flag of ``any_of``, every flag of ``all_of``
and no flag of ``none_of``; the cumulative breadth levels are ``any_of [truth]``
(``experimental``), ``any_of [truth, superset]`` (``experimental-or-reviewed``) and
``any_of [truth, superset, curated]`` (``plus-curated-inference``), and every member
(``every-member``) is the photo itself, which needs no set. A member's admission route
is its first flag in the order truth, superset, curated, neighbour
(:func:`protea.core.cut_photo.members.admission_route`).

The entries are the chosen members with a sequence at the cut, each with the id of
that sequence; a member the rule chooses without one is counted and named, never
entered. One SELECT names the chosen members, and everything comes from it: the dry run
counts it, the artifact (the sorted accession list, one per line, whose sha256 is the
population digest) is aggregated from it by the database, and the entries are written
from it by one ``INSERT ... SELECT`` in the job's transaction, so the statements a run
issues do not grow with the members it declares. The list goes to the store under
``query-sets/photo-members/<photo>/<sha256>/accessions.txt``, and the description
names the photo, the rule in words, its breadth level, the sample, the counts by route
and the members without a sequence.

It refuses a rule no member can satisfy, every member without a sample, a sample as
large as the members the rule chooses, a rule that chooses no member with a sequence,
and a set the photo already holds with the same bytes (one photo and one set of bytes
are one set).

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``cut_photo_id``
     - The photo whose members are chosen.
   * - ``any_of``, ``all_of``, ``none_of``
     - The flag rule, each a list of ``truth``, ``superset``, ``curated`` and
       ``neighbour`` (empty by default).
   * - ``sample``
     - Optional, ``{"size": n, "seed": "..."}``: the first ``n`` chosen members with a
       sequence in ascending ``sha256(seed|photo|accession)``.
   * - ``dry_run``
     - Count, name and hash the set without writing anything.
   * - ``output_name``
     - The set's name, which gets the digest's first twelve characters.


declare_window_sample
---------------------

Declares a stratified sample of a window's targets, a ``window_sample`` query set of
the window: the targets a smaller window over the same identity scores
(``generate_evaluation_set`` restricted to it). A job on ``protea.jobs``.

The units are the window's benchmark pairs, a target in each aspect where it gained
terms, with its category in that aspect (its cell) read from the window's truth,
fetched and verified against the sha256 its row records, and its identity band and
length band (its stratum) read from the window's placement. The rule
``equal_cells_proportional_strata`` (:mod:`protea.core.sampling.window_sample`) gives
each of the nine cells ``units_per_cell`` units, or all of them when it has fewer; within
a cell, one unit to each nonempty stratum first (the largest first when the quota is
smaller than their number) and the rest in proportion to what each stratum holds beyond
it, by largest remainder; within a stratum, units are taken in ascending
``sha256(seed|window|accession)``. The targets are the union of the selected units'
proteins, and a target keeps every cell it has, so each cell's realised count is at or
above its quota.

The entries are the targets with their sequence at the window's opening cut; the
accession list and the allocation table (per cell and stratum: units, quota, selected,
realised) go to the store under ``query-sets/window-samples/<window>/<sha256>/``, and
the job result carries the table too. It refuses a window without a placement, a truth
with no recorded sha256, a term the pivot does not hold, a target the placement does
not, a target with no sequence at the opening cut, and a sample the window already
holds. ``dry_run`` returns the table and writes nothing, so a size is reached by dry runs
and only the last one is declared.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window whose targets are sampled; it must have a placement.
   * - ``units_per_cell``
     - The quota of each cell of category and aspect.
   * - ``seed``
     - The declared seed of the hash order.
   * - ``rule``
     - ``equal_cells_proportional_strata``.
   * - ``dry_run``
     - Draw and report without writing anything.
   * - ``output_name``
     - The set's name, which gets the digest's first twelve characters.


declare_operating_threshold
---------------------------

Declares a threshold per evaluator cell from one arm's raw evaluations on its fitting
windows (role ``training``), and registers it as ``operating_threshold`` weights. A job
on ``protea.evaluations``.

Per cell, the per-protein grids the evaluations stored (``per_protein_grid.parquet``,
the information-accretion weighted population) are pooled over the windows, each
(protein, window) one unit, and ``f_micro_w(tau) = 2 sum tp_w / (sum pred_w + sum
n_gt_w)`` is computed on the evaluator's grid; the declared threshold is its argmax,
the lowest threshold on ties (:func:`protea.core.operating_point.grid.pooled_threshold`).
On raw scores this is a transport diagnostic: F at it on the selection window shows how
a raw scale travels between windows. A reading's own threshold, on calibrated scores, is
declared by its fit, which pools its out-of-fold grids the same way.

The artifact is a JSON document, content-addressed under
``model-weights/operating_threshold/``: the declared block every reader reads (the grid
step and, per cell, ``tau`` and ``at_grid_edge``) and, per cell, the threshold's column,
``f_micro_w`` and half of it, the units pooled, the pooled curve and each window's own
threshold and value. The weights are registered as fitted on the t1 corpus of the window
that ends last, and their ``meta`` carries the document's ``declared_thresholds`` block
(per cell ``tau`` and ``at_grid_edge``). Asking again with the same results returns the
same weights.

It refuses before writing anything: a result read on a percentile scale, a window that is
not a fitting window, two results on one window, results evaluated on different grids or
under different evaluator options, and results that are not one arm at several windows,
judged by the one list of fields an arm may vary in across windows
(:mod:`protea.core.operating_point.window_fields`), naming the field. A result whose grid
is flat, the same masses at every threshold (an arm that scores every term 1), has no
threshold to declare and is refused as the grid loader refuses it.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``name``
     - The weights' name, a file-name stem.
   * - ``evaluation_result_ids``
     - The arm's raw results on its fitting windows, each window once.
   * - ``variant``
     - ``f_micro_w``, the metric whose argmax is declared.
   * - ``ties``
     - ``lowest_tau``.
   * - ``reading``
     - ``raw``; a percentile reading is refused.


read_operating_point
--------------------

Reads one evaluation result at the per-cell thresholds a weights row declares, and writes
one ``evaluation_operating_point`` row. A job on ``protea.evaluations``. The weights are
of a kind that declares per-cell thresholds (``operating_threshold``, ``regime_calibration``
or ``calibrated_maximum``), and their artifact is read only after its bytes hash to the
registered sha256. A regime calibration of several sources declares a block per source,
and a result is read at the block of the input label its set applied.

Per cell, the result's per-protein grid is read at the declared column with the
evaluator's own formulas (:func:`protea.core.operating_point.grid.metric_curves`): the
population in both weightings (``n``, ``n_w``); ``f_micro_w``, ``f_w``, the micro and
macro precisions and recalls, the coverage and S in both weightings; S's minimum in both
weightings with its threshold; the oracle maximum of ``f_micro_w`` and of ``f_w`` with its
threshold and edge, and the oracle threshold's distance from half the oracle value. A
declared threshold off the result's grid is refused, never snapped to a neighbour. Per
stratum inside each cell (the window's identity band by length band, from its
placement), the same numbers, read on the stratum's proteins at the cell's declared
threshold, with the stratum's size and the cell's edge flag, go to a parquet under
``operating-points/<result>/<weights>/``, named on the row by URI and sha256; a stratum
under ``min_population`` is flagged and never withheld.

On a window of LAFA's frame the row also records the 3 x 3 table of the t0 category
(:mod:`protea.core.t0_category`, what a method may key by) against the evaluator's
category over the window's benchmark pairs. A result and a weights row are read once:
asking again returns the row already written, and a declaration the first read did not
carry is refused.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_result_id``
     - The result read.
   * - ``declared_threshold_id``
     - The weights whose artifact declares the per-cell thresholds.
   * - ``axes``
     - ``category`` and ``aspect`` (the cell, always), and ``homology`` and ``length``
       for the strata. A strata axis needs the window's placement.
   * - ``min_population``
     - Strata below this many proteins are flagged (30 by default).
   * - ``ladder_declaration``
     - Optional: the rung of the literature ladder the reading belongs to, declared before
       the read (``rung``, ``variant``, ``label``, ``stack_version``;
       :mod:`protea.core.ladder_declaration`). Recorded in the job's payload and result; it
       changes nothing the reading computes.


fit_regime_calibration
----------------------

Fits a regime calibration (rung 7), or one arm's per-cell reading (rung 5: one source,
``strata: ["cell"]``), on the fitting windows, and registers ``regime_calibration``
weights. A job on ``protea.training``, of the embedding-reranker family.

Only windows of role ``training`` are read: their groundtruth (the gains of their
benchmark pairs, the partial-knowledge known terms), their terms of interest and their
t0 side. Each source's scores on each window's targets are made hierarchy-consistent, kept
on the window's benchmark pairs (the scoring rows) and, without the known terms, the terms
outside the terms of interest and the roots, fitted on (the fitting rows). Each row is keyed
by its calibration stratum (:mod:`protea.core.calibration.calibration_stratum`): the t0
category by aspect, the source, its channel, its best donor's admission route at the
window's photo (``no_donor`` for a source without donors) and its identity band (a
homology vote's best voter from its evidence; a neighbour's closest donor through the
cut's homology table; a target's placement for a source without donors; a row the
restoration added takes the donor of the descendant that raised it), as ``strata``
declares. The fold assignment is drawn by protein group over the instance's photos with
the declared seed (:mod:`protea.core.calibration.folds`) by every fit and checked against
the one the store keeps for the instance (named by the seed, the count and the photos'
manifests): a kept assignment that does not hash to its digest, or whose digest is not
the fresh draw's, is refused, and so is a photo without a manifest. Every input set is
certified by the leakage guard on its window, and every row it read beside its method
(its donor corpus, its donor set's photo, every photo its method pins) is dated by the
window's start; a source's sets at the fitting windows must be one arm
(:mod:`protea.core.operating_point.window_fields`); a lower level read through its
out-of-fold artifact must have been fitted on the same windows under the same
assignment.

Per source (:mod:`protea.core.calibration.regime`): for each outer fold, the merges are
chosen by a cross-validation inside the other folds (adjacent bands, then routes, then
channels, where a pooled isotonic map is no worse out of fold) and a map per final
stratum fitted on them scores the fold. A stratum without a positive or a negative row
in some outer fold's training folds (each taken whole: a fold's choice judges the four
folds its model trains on, the full choice every outer fold's) is then coarsened inside
its sub-source's cell, in the order of the design's section 3.10: merged with its
nearest band in the same channel and route (level ``forced_band``), else with every
stratum of its channel,
the routes pooled (``forced_route``), else with every stratum of its cell, the channels
pooled (``forced_channel``), each forced merge logged under its own level apart from the
Brier merges. Only a cell degenerate as one stratum takes the category step, joining the
same sub-source's whole cell in another category (no knowledge toward limited; limited
toward no knowledge, then partial; partial toward limited), and it is refused only when
no such cell exists in any direction it may take; a fold model that would be trained on no row is refused. The full maps
take their merges from a cross-validation over every fold. The out-of-fold calibrated scores are restored under each
window's ancestry, kept as the out-of-fold artifact (``window``, ``accession``, ``aspect``,
``term``, ``score``, ``fold``, ``source``), rendered and evaluated by the evaluator's own
code, and pooled per cell into the source's declared threshold.

The document records, per source, the declared block, the stratum tree before and after
the merges with rows, positives and proteins, the merges with the out-of-fold squared
errors behind them, the step functions, the Venn-Abers widths, the nested choices, the
feature coverage per window and the restoration counts; per window, the t0 category's
disagreement with the evaluator's and the benchmark pairs no source proposes for; and
each window's information-accretion set. The weights are registered as fitted on the
latest window's t1 corpus, once per content: the same calibration under another name is
the row already registered. The fitted method's code is fixed per weights kind with the
fit's content digest (``regime-calibration-<12 hex>``); it lives at the instance the
latest window ends at, names the fitting windows (role ``fit``) and pins its weights and
every lower level it read.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``name``
     - The weights' name (the fitted method's code is the kind with the content digest).
   * - ``fitting_windows``
     - The fitting windows (role ``training``).
   * - ``sources``
     - Each source: ``label``, ``kind`` (``own_annotations``, ``homology_vote``,
       ``nearest_neighbour``, ``prior``, ``own_annotations_ranked``, ``supervised_head``,
       ``count_map``), ``channel`` and ``fit_inputs`` (``prediction_sets``, one set per
       fitting window; or ``out_of_fold_weights_id`` with ``label_in_weights``).
   * - ``strata``
     - The stratum keys: ``cell`` always, and any of ``source``, ``channel``, ``route``,
       ``identity_band``.
   * - ``identity``
     - ``local`` (MMseqs2's ``fident``) or ``global`` (``nident / max(qlen, slen)``) for
       the identity band.
   * - ``calibrator``, ``merge``
     - ``isotonic``; ``adjacent_out_of_fold_brier``.
   * - ``folds``
     - ``count`` (5) and ``seed`` (``ladder-folds-1`` for instance 211).
   * - ``information_accretion_set_ids``
     - Per fitting window, the information-accretion set its out-of-fold grid is weighted
       by: computed on the window's own graph (its pivot) from a corpus dated at or
       before its start, or refused. The document records each set, and two candidates of
       a choice are comparable only under the same sets.


apply_regime_calibration
------------------------

Applies ``regime_calibration`` weights to a window: one calibrated set per source. A job on
``protea.training``, of the embedding-reranker family. The window is read through its
declared target set (a toy window's sample, a full window's ``evaluation_targets`` set; a
window without one is refused) and its t0 side only, never its groundtruth, its buckets or
its t1 annotation set. Each input set is read for every target and every aspect, keyed by
its calibration stratum as the fit keyed it, mapped by the full model's map, restored and
written as a compact set named by the fitted method, with ``evaluation_set_id``,
``input_identities``, ``input_sets`` and ``written_counts``. A channel, route or band
value no row of the fitting windows held is refused; a stratum combination the fit never
saw is mapped by the source's own map and counted. A set of another arm than the one the
source was fitted on is refused (its sets at the fitting windows and the set given are
held to one arm), as is a calibrated input not applied from the lower level the fit read
under its label, and a set the coverage guarantee wrote. The same calibration on the
same input and window again is a no-op. On one of the fit's own fitting windows the
apply is refused unless the payload declares it a check against the fit, which ``written_counts``
records; such a set is never scored there.

Payload fields: ``calibration_weights_id``, ``evaluation_set_id``, ``inputs`` (one set per
source of the fit, by its label) and ``fitting_window_check`` (false by default).


fit_calibrated_maximum
----------------------

Fits the identity gate (rung 8) on the fitting windows and registers
``calibrated_maximum`` weights. A job on ``protea.training``, of the embedding-reranker
family. Its sources are the sub-sources' calibrated probabilities, each read through the
out-of-fold artifact of the calibration adopted for it (``out_of_fold_weights_id`` and
``label_in_weights``), fitted on the same windows under the same fold assignment. The rule
(:mod:`protea.core.calibration.maximum`) is the recipe's ``calibrated_maximum`` (the
maximum over the sub-sources, its winner and runner-up recorded) or a literature
comparator: ``identity_weighted_mix`` (InterLabelGO+), ``homology_then_neighbour_cascade``
(Schutze et al.) or ``convex_mix_per_aspect`` (DeepGOPlus), which read one
``homology_vote`` and one ``nearest_neighbour`` source (the combination's
``labels_by_kind``). The combination is recalibrated per cell out of fold on the shared
folds, restored, kept as the out-of-fold artifact (its one source labelled
``calibrated_maximum``, never by the fit's name, so the same maximum under another name is
one weights row and one method) and pooled into the declared threshold per cell. The
document records the per-cell maps and their shift, the mix's alpha per fold, and per
cell the share of rows each sub-source wins (``winner_shares``) and is runner-up in
(``runner_up_shares``), with the share only one sub-source proposes
(``no_runner_up_shares``). The identity-weighted mix reads ``IDbar``, the mean of the
target's five largest global identities over its hits held by a donor at the homology
arm's level (a twin at 1), and the cascade the best e-value of the homology vote's best
voters.

Payload fields: ``name``, ``fitting_windows``, ``sub_sources`` (each declared as a source of
``fit_regime_calibration``'s ``sources``, through ``out_of_fold_weights_id``; the document
keeps them as ``recipe.sub_sources``), ``rule``, ``folds``, ``information_accretion_set_ids``.


apply_calibrated_maximum
------------------------

Applies ``calibrated_maximum`` weights to a window. A job on ``protea.training``, of the
embedding-reranker family. Its inputs are the sub-sources' calibrated sets on the window,
each applied from the calibration the fit read for it (its method pins those weights) under
the label the fit read; any other set, and a set the coverage guarantee wrote, is
refused. Every (target, term) a sub-source proposes is combined by the fit's rule,
recalibrated by the cell's map, restored and written as one compact set recording every
input. Payload fields: ``calibration_weights_id``, ``evaluation_set_id``, ``inputs`` and
``fitting_window_check``, as ``apply_regime_calibration``'s.


apply_coverage_guarantee
------------------------

The recipe's last step, rule ``raise_best_unknown_term_to_declared_threshold``
(:mod:`protea.core.calibration.guarantee`). A job on ``protea.training``, of the
embedding-reranker family. On a window's declared targets, read through its t0 side only,
each target's best term in each aspect (not a root, not in the protein's closed t0
experimental state, alive in the t0 graph) whose score, written with four decimals as the
evaluator reads it, is below its cell's declared threshold is raised to the smallest
four-decimal value the evaluator counts at that threshold and flagged ``forced``, its
ancestors raised with it; a target with no such term gets the reserve set's best eligible
term, flagged ``reserve``. Never to 1. A pair whose cell declares no threshold is counted
and left as it is. The delivered set holds every input row, the flags as its evidence
artifact and the counts overall and per cell; every adoption comparison reads arms
without it (nor any set computed from it), and its cost is its own comparison (role
``coverage_guarantee_cost``). It stays the last step: the thresholds are the final arm's
(``calibrated_maximum`` weights only, fitted on labels that end by the window's start),
the completed set must have been applied from them, and no apply reads a set it wrote.

Payload fields: ``prediction_set_id`` (the combined set), ``evaluation_set_id``,
``declared_threshold_id`` (the combined arm's weights), ``reserve_prediction_set_id`` (the
term frequency set) and ``rule``.


pick_on_fitting_windows
-----------------------

Picks among a choice's declared candidates on the fitting windows, the fitting-window
image of the adoption rule. A job on ``protea.jobs``. Its payload is the declaration, written
before anything is read: the ``choice`` (the label its confirmation declares, one of
:data:`protea.core.ladder_declaration.CHOICE_RUNGS`), ``candidates`` (each ``label``,
``weights_id`` and, for weights of several sources, ``label_in_weights``), the
``reference`` and the ``order``, reference first. Each candidate's image is its pooled
out-of-fold calibrated ``f_micro_w`` per cell, rendered to four decimals, read from its
weights; candidates fitted on other windows, under another fold assignment or another
information-accretion set per window are refused. Out on a loss of 0.01 or more in some
cell; then the most cells gaining 0.01 or more, the largest smallest gain and the
declared order; the reference stays when nothing gains
(:mod:`protea.core.operating_point.choice`). The table, the pick, the declaration and its
digest (``choice_digest``) are the job's result.

The calibration identity (``calibration_identity``) of a regime calibration of several
sources is picked once, on the out-of-fold image of rung 8's calibrated maximum fitted
under each identity: every candidate is a calibrated maximum whose sub-sources were all
calibrated under one identity, the candidates differ in that identity alone, and the
result records the rung-8 fit each image came from (``image_from``).

The pick is confirmed once by ``compare_paired_panels`` with the role
``choice_confirmation``, naming this job: on the selection window (role ``validation``),
the picked candidate's set against the reference's, each applied from its weights under
the label its image was read at, once per choice. Which comparisons count as a read of the selection window: every other
``compare_paired_panels`` job that is queued, running or done (QUEUED, RUNNING,
SUCCEEDED) whose ladder declaration has an adoption role (``against_reference``,
``choice_confirmation``, ``sub_source_calibration``, ``comparator``,
``against_previous_stack_version``). A confirmation is refused when one of them read the
same pair either way round (the same two declared-threshold weights or the same two
evaluation results), when another confirmation confirms the same choice on the same
selection window, or when another confirmation names a pick of the same declaration
(its ``choice_digest``, over the canonical declaration: the reference first, the other
candidates sorted, the declared order kept). Once a pair is confirmed, every later
comparison of an adoption role of it, either way round, is refused.



run_term_frequency
------------------

Scores every target of a window of LAFA's frame by how often each term is held at t0:
term frequency, the CAFA Naive, rung 0 of the literature ladder and a native method of
the explainable-units family. A job on ``protea.training``.

The population counted is the photo's members with an experimental row at the cut
(``experimental``), or those of them in its Swiss-Prot superset
(``reviewed_experimental``, LAFA's). Two variants (:mod:`protea.core.term_frequency`):

- ``lafa_direct``, LAFA's literal, as CAFA_forever runs democafa's ``naive.py
  --n_terms 1500`` on the unpropagated ``train_terms.tsv`` of ``retrieve_terms -sgc
  'Experimental,IC,TAS'``: the population's direct rows, NOT rows dropped without
  negating, each id named under t0's own ontology (an alternative id as its primary,
  an obsolete term as its replacement, a term not alive dropped), one row per protein,
  term and aspect; ``N_t / D_aspect``, the proteins with a row on the term over the
  proteins with any row in its aspect (the roots' own counts when all three roots
  carry rows, a refusal naming the aspects when only some do, where democafa stops);
  in an aspect with more than 500 terms, every score at or below the 500th largest is
  zero. Over the roots' counts a term held by more proteins than its root scores above
  1 in democafa, and the literal writes it as 1: a departure the set's ``branch``
  (``root_counts``) implies, and one no raw reading sees, since a score at or above 1 is
  above every threshold of the evaluator's grid (a reading calibrated per cell sees those
  terms tied at 1). It counts LAFA's population only;
- ``propagated``, the recipe's variant: every protein's closed state at t0 as LAFA's
  frame states it (each NOT term of t0 and everything under it out of the direct
  terms first), ``N_t / N_root`` with ``N_root`` the proteins holding a term in the
  aspect, roots out, and every term whose four-decimal rendering is at or above the
  evaluator grid's first element (0.01).

The same vector goes to every target: the window's declared target set when it has
one (a toy window's sample, or a full window's ``evaluation_targets`` set), which the
set names as its ``query_set_id``, and otherwise the proteins its truth scores, named
by their digest. The rows are compact (``prediction_score``, one row per target) and
every term id is checked against the window's t0 snapshot before one is written
(``protea.core.method_write.copy_scores``). The count table (every counted term, its
proteins, its aspect's denominator and its score) goes to the store as the set's
``evidence_artifact``; the branch taken, the denominators, the cap and the naming
counts are its ``written_counts``. The same method over the same window again is a
no-op.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, of LAFA's frame, opening on a loaded full photo.
   * - ``population``
     - ``reviewed_experimental`` or ``experimental``.
   * - ``variant``
     - ``lafa_direct`` (with ``reviewed_experimental`` only) or ``propagated``.


run_homology_transfer
---------------------

Scores the targets of a window of LAFA's frame from the donors their sequences hit in
the cut's homology table: rungs 2a and 2b of the literature ladder, a native method of
the explainable-units family. A job on ``protea.training``.

Each target sequence's hits are streamed from the store and verified against the
table's sha256; its twins (the members sharing its sequence under another accession,
which the table cannot hold) vote at identity 1 with the target's self-alignment bit
score (``homology_self_scores``), and a twin without one is left out of a vote and
counted. The donors behind a hit are the photo's members with that sequence, admitted
by the donor policy of the predict payloads: ``donor_set_id`` (a ``photo_members`` set
of this photo), ``evidence_channels`` (each row's channel at the cut, read with the
photo's channel table and the member's review state), ``evidence_codes`` and
``exclude_reference_prefixes``; ``reviewed_only`` and ``admitted_by_release`` are
refused, since neither says membership at the cut. The target's own accession leaves
(``self_exclusion`` ``accession``), and its twins with it under ``sequence``. A donor's
terms are its admitted rows as LAFA's frame states t0, its NOT terms of t0 and their
descendants out first, roots out, so the scores are consistent with the ontology.

The rules (:mod:`protea.core.homology.transfer`): ``top_hit_identity``, the largest
identity among the voters carrying a term (CAFA's and LAFA's BLAST baseline);
``bitscore_vote`` (S1), ``sum bits x I(t) / sum bits``; ``bitscore_identity_vote``
(S2), ``sum bits x ID x I(t) / sum bits x ID``. Identity is ``local`` (``fident``) or
``global`` (``nident / max(qlen, slen)``, ``nident = round(fident x alnlen)``, held to
the shorter sequence's length); a vote's
denominator sums every voter carrying an admitted term (``any_aspect``) or those
carrying one in the term's aspect (``same_aspect``); ``multiplicity`` counts every
donor accession or every donor sequence once; ``hit_cap`` reads the first hits by bit
score. The rule and its variants are the method's recipe; the donor policy and the
exclusion are written in the set's meta as a retrieval's receipt spells them. The rows
are compact and their term ids checked; the evidence of every row (the best voter, its
identity, alignment and bit score, the vote's numerator and denominator, the voters
and the target's total weight) is the set's ``evidence_artifact``, and what was read,
voted and left out its ``written_counts``. The same method over the same window, donors
and exclusion again is a no-op.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, of LAFA's frame, opening on a loaded full photo with a homology
       table (and, for a vote, its self scores).
   * - ``rule``
     - ``top_hit_identity``, ``bitscore_vote`` or ``bitscore_identity_vote``.
   * - ``identity``
     - ``local`` or ``global``, for the rules that read one.
   * - ``denominator``
     - ``any_aspect`` or ``same_aspect``, for the votes.
   * - ``multiplicity``
     - ``accession`` (the default) or ``sequence``, for the votes.
   * - ``hit_cap``
     - Optional, from 1 to 299: the table's search kept at most 300 hits a query.
   * - ``donor_policy``
     - The predict payloads' donor policy.
   * - ``self_exclusion``
     - ``accession`` (the default) or ``sequence``.


load_homology_self_scores
-------------------------

Declares the self-alignment bit scores of one homology table's queries, computed on
the cluster by forced self alignments (``protea.core.homology.self_scores``, run by
``deploy/cluster/homology_self_scores.sh``, which aligns the union of several tables'
queries once and writes one folder per cut). A job on ``protea.jobs``.

It refuses before writing anything unless the manifest hashes to the payload's sha256
and is ``complete`` (a sampled ``measurement`` never loads), the scores parquet hashes as
recorded and holds one positive finite bit score per query it scored, the counts
agree, the photo it names is the loaded full photo of its cut, that photo's homology
table has exactly the queries these scores were computed for (the sha256 of the bytes
the table's prepare pass wrote, and their count), and every scored sequence is a
superset sequence of the photo. Then it puts the scores and the manifest in the store
(``homology-self-scores/<cut>/<sha256>/``) and writes one ``homology_self_scores`` row,
derived from its table by a foreign key. A table has one row: the same manifest again
is a no-op and another is refused.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``scores_dir``
     - The cut's folder of the stage's output.
   * - ``manifest_sha256``
     - The sha256 of its ``self-scores.json``.


run_own_annotations
-------------------

Reads a window's targets from their own non-experimental annotations at t0
(democafa's ``goa_nonexp`` baseline, rung 1 of the literature ladder), a native method
of the explainable-units family. A job on ``protea.training``.

Each own row has its evidence channel at the cut, read with the photo's channel table
and the target's review state there. ``evidence_channels`` admits the rows of the
channels it lists among ``curated``, ``phylogenetic``, ``orthology_electronic``,
``reviewed_field_electronic`` and ``signature_electronic``; unset (or every one of
them) is the literal arm and every set written before the field, and the recipe arm
lists the first four, leaving the mirror channel out. A channel set is a method of its
own, whose code names its channels; a set whose short name (the code and the cut, on
either frame, at the mark) would pass ADR-D58's 64 characters is refused with the
payload, before anything runs: four sets of four channels. Whatever the filter, each
written term's explanation records the channels of the direct rows that imply it
(``channel_mask``, one bit per channel in the order of
``protea.core.cut_photo.channels.CHANNELS``), and the (protein, term, mask) record of
every row is the set's ``evidence_artifact``, so a set splits by channel without
running again; which rows are written and their scores do not depend on it. A window
that declares its target set is read on it and the set names it as its query set.

Payload fields
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - Meaning
   * - ``evaluation_set_id``
     - The window read, opening on a loaded full photo.
   * - ``evidence_channels``
     - Optional: the own channels admitted.


Registering a new operation
----------------------------

1. Create a module under ``protea/core/operations/``.
2. Define a payload class extending ``ProteaPayload``.
3. Implement the ``Operation`` protocol (``name`` attribute + ``execute``).
4. Add one row to ``CATALOG`` in ``protea/core/operation_catalog.py``: the class
   and the ``OperationSpec`` it declares (ADR-D60, decision 6). The registry
   refuses an operation without one.

   .. code-block:: python

      (MyOperation, OperationSpec(
          domain="method", kind="job", queue=queues.JOBS,
          purity="database", resource="cpu",
      )),

5. Route jobs to the queue the spec names by setting ``queue_name`` in the
   ``POST /jobs`` request body. The endpoint refuses with 422 any other queue
   (only the ``ping`` probe may go to any job queue), and any operation whose
   kind never gets a Job row (``message_stage``, ``write`` and ``file_stage``).
   A new queue name goes in ``protea/core/queues.py`` first.

No changes to ``BaseWorker``, the API, or the infrastructure layer are required.
