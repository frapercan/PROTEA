ADR-D72: The lexicon theme mass stored sparse: a sparsevec column of sequence_embedding, loaded as a bank and retrieved by its exact cosine
===========================================================================================================================================

:Status: Proposed (2026-12-05). The author chose the ``sparsevec`` column on
         2026-12-05, as recommended; the text waits for his reading.
:Date: 2026-12-05
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder), rung 12b: the laboratory's
        posterior-mass neighbours in the fusion line
:Depends on: ADR-D58 (short and long descriptors), ADR-D62 (the embedding bank),
             ADR-D63 (the lexicon bank), ADR-D67 (the literature ladder; decision 16,
             names), ADR-D68 (the public instance follows develop), ADR-D71 (the exact
             cosine path in the predict path)

Context: a few themes of 32,768, and no folding kept their cosine
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The lexicon theme mass is a label-free representation with no new model: the lexicon
(ADR-D63, trained on sequences alone) decodes a protein, and its mass pass gives the
share of the protein's length each of the lexicon's themes explains. Two proteins are
compared by the cosine of their masses. A lexicon has 32,768 themes, and a protein holds
few: 1 to 196 in lexico-93k's mass pass, 9.87 on average over its 2,523,987 sequences
(24,913,654 entries in all).

The platform's banks held one dense ``halfvec`` per sequence, so the first version of
this bank (PROTEA #1399, as first written) projected each mass onto a fixed width with a
random codebook. On the fitting windows the nearest donor's mean global identity was
0.4188 by the exact cosine of the masses, 0.4047 projected to 1,024 dimensions and 0.4056
to 2,048. On 2026-12-04 the author chose the exact cosine ("Coseno exacto"), and on
2026-12-05 he answered how to store it, as recommended: in a ``sparsevec`` column beside
the dense one ("Columna sparsevec"), loaded by the bank loader from the mass pass's
shards, streamed into a CSR as the learned codes are, and read by the method's sparse
cosine as it stands. ADR-D71 recorded the exact cosine path's second step, the
standardised residue words; this record is its third.

Decision
~~~~~~~~

1. **Two columns, one vector.** ``sequence_embedding`` gains a nullable
   ``sparse_embedding`` of type ``sparsevec`` (pgvector 0.7.0 or later: the indices and
   single-precision values of a vector's non-zero entries), and ``embedding`` becomes
   nullable. The check ``ck_sequence_embedding_one_vector``
   (``(embedding IS NULL) <> (sparse_embedding IS NULL)``) holds every row to exactly
   one of the two. ``embedding_dim`` keeps a row's dimension in both cases (the theme
   count for a sparse row).

2. **The configuration declares where its vectors are.** ``embedding_config`` gains
   ``vector_storage``, ``dense`` or ``sparse`` (the check
   ``ck_embedding_config_vector_storage``), NOT NULL with the server default ``dense``.
   It is not an identity field, so no configuration's id moves. The configuration
   endpoint holds each producer to the column it writes: a backend of
   ``SPARSE_STORAGE_BACKENDS`` (the lexicon theme mass alone) must state ``sparse``, and
   any other must state ``dense`` or nothing. A bank's manifest carries the same
   ``vector_storage`` (``dense`` when it names none), and ``load_embedding_bank``
   refuses a bank whose storage is not its configuration's.

3. **The migration rewrites no row.** Revision ``505c5f2ea47b``: the two columns are
   added nullable or with a constant default, ``embedding`` loses its NOT NULL (all
   three change the catalog alone), and the one-vector check is added NOT VALID, then
   validated, which reads the table's heap once and writes nothing; the values, out of
   line in its TOAST, are not read. Measured on the pinned image (PostgreSQL 18,
   pgvector 0.8.6) with a table of the development store's shape at a tenth of its rows
   (2,520,000 rows, 1.7 GB of heap, 6.3 GB in all), the upgrade took 0.22 to 0.24
   seconds, the downgrade 0.23 to 0.27. The upgrade reads the database's type first and
   stops, changing nothing, when ``sparsevec`` is missing; the downgrade refuses while a
   configuration declares sparse storage. Each direction first sets ``lock_timeout`` to ten
   seconds for its transaction: behind a lock held elsewhere (a transaction left open and
   idle, a ``pg_dump``, an autovacuum that prevents wraparound) the migration fails and
   rolls back with the revision unchanged, rather than wait with the table's every query
   queued behind it. The check is still validated in this migration.

4. **The bank holds the mass pass as it is.** ``python -m
   protea.core.lexicon_theme_mass`` writes, per population shard, ``md5``, ``themes``
   (int32, strictly ascending within a protein) and ``shares`` (float32, the mass pass's
   half-precision values converted exactly): no codebook, width or seed. One
   configuration per lexicon: its ``model_name`` is ``lexicon-theme-mass/<sha256>``, the
   sha256 of its declaration as canonical JSON (``lexicon_sha256``, the lexicon's sha256;
   ``theme_count``, 32,768; and ``mass``, the mass pass's definition). A protein without
   mass keeps a row with an empty vector, so the configuration covers the sequences every
   bank of its population covers. The manifest's block ``lexicon_theme_mass`` names the
   lexicon bank and the declaration, repeats the ``theme_count``, and counts the themes
   held (``themes_held``, ``most_themes_held``) and the proteins without mass
   (``without_mass``, ``without_mass_examples``). ``themes`` names only a protein's list of
   themes: the shards' column, as in the mass pass. #1399's refusals stay, in their order:
   before anything is written (the population, the lexicon bank's manifest and every mass
   shard), while a shard is written (a mass shard of other proteins, themes and shares
   that do not pair up, a theme outside the theme count, and, new, what a ``sparsevec``
   cannot hold: themes that do not ascend strictly, a share that is not positive and
   finite, more than 16,000 themes in one protein), and at the manifest (another lexicon
   bank, another declaration, another theme count).

5. **The loader writes a sparse bank into the sparse column, bit for bit.**
   ``load_embedding_bank`` keeps its provenance, descriptors and namesake rules (the
   producer's exemption of PROTEA #1404): the bank is named by its model, whose name
   carries the declaration's digest. It copies each shard in pgvector's binary form,
   whose indices count from zero as the shard's do (the text form counts from one) and
   whose values are single precision, so what the store returns equals the shards
   exactly. Before anything is written it refuses, by name, a shard holding a null among
   its themes or shares, which no binary row could carry.

6. **The predict path searches it through the exact cosine path.** ADR-D71's words path
   is generalised into one exact cosine path that takes a source of rows and its
   component (``predict_go_terms._exact_cosine``): the standardised words
   (``StandardisedSparseCosine``) or a configuration stored sparse
   (``predict_go_terms._stored_sparse``, ``SparseCosine``). The pool is the dense pool's
   donors in its order, each with its stored vector; the queries are the dense path's,
   each with its stored vector; both are read over a binary cursor and packed into a CSR
   with one index type (int32 while the entries fit). The search, the self exclusion,
   ``k``, the distance threshold, the tie order (by distance, then by the pool's order)
   and the result contract are the dense path's, and the steps after retrieval are
   ADR-D71's. A vector with no entry is a zero vector, at distance 1 from every protein;
   each batch counts its queries with one (``queries_with_an_empty_vector`` in its
   ``predict_go_terms_batch.stored_sparse`` event). A run of a sparse configuration
   refuses, before its set exists and by name, what an exact search does not run: a
   metric other than cosine, a ``faiss`` search, a declared search space and the v6
   features. Aspect-separated retrieval, refused as first written, runs since ADR-D73
   (decision 9): one exact search per aspect, among the donors that hold a term of it.

7. **Every other reader of the dense column refuses a sparse configuration by name**,
   before it reads a row (:mod:`protea.core.vector_storage`): the embedding space
   statistics, the exports of stored vectors (a gate bundle, a method's bundle inputs, a
   supervised head's training set and its application, the research dataset dumps, the
   frozen bundle export script), the readers that apply a fitted model to stored vectors
   (a learned encoder's source, the classifier's features and the two-tower classifier's,
   the ProtST text transfer), and the writer of the dense column (``compute_embeddings``).
   The readers of a bank's ``vector`` column on disk refuse a sparse bank from its
   manifest, with the same message (:mod:`protea.core.embedding_bank.vector_storage`, which
   imports the standard library alone, so a cluster node trains a head with it): the
   weighted cosine fusion's parts and a supervised head's training. The method runtime
   image reads no bank manifest: its bundles' vectors are exported by readers that refuse
   a sparse configuration first. The quick annotation path never picks a sparse
   configuration. The counts of rows (a configuration's coverage, the API's listings, the
   store's statistics) count a sparse configuration's rows as any other's.

Consequences
~~~~~~~~~~~~

- The theme mass is searched exactly: a window's reading with it is the cosine of the
  masses the lexicon gives, the same for every block size and worker count.
- The pool of a sparse configuration is kept in the process cache as a dense pool is,
  never on disk. Measured in review on lexico-93k's whole mass pass through
  ``stored_sparse_rows`` (2,523,987 proteins, 24,913,654 entries): the CSR takes
  199.7 MB and the list of accessions 196 MB; the process keeps 495 MB more after the
  build and peaks 725 MB above its start, in 11 seconds. At a cut's 1.1 to 1.5 million
  donors that is about 0.3 GB kept and 0.45 GB at the peak.
- The schema moves on every instance by the migration. On the development platform, at
  a pause, the API and every worker are stopped, the deploy step ``alembic upgrade head``
  runs it, and every unit starts again: a unit left running could hold a lock past the
  migration's ten seconds and fail it. On the public instance its follower (ADR-D68;
  agent-farm's ``protea-follow-develop-checks.py``, check ``migrations``) stops for two
  reasons, so the hop waits for the author's word: the migration touches
  ``sequence_embedding``, a table over 1 GiB, and runs SQL its audit cannot read, the
  ``sparsevec`` guard's ``op.get_context()`` and its two reads of the catalog. The
  audit also rates the downgrade unsafe (its count of the configurations stored sparse is
  SQL it cannot read), so a deploy that fails after the migration does not downgrade the
  schema by itself. That is harmless: the previous code runs on the new schema, since
  the server default fills ``vector_storage`` and a dense row satisfies the one-vector
  check.
- A reader that meets a sparse configuration and is not listed in decision 7 reads NULL
  vectors: a new reader of ``embedding`` has to call the guard or handle the sparse
  column.
- The fused retrieval (step 4) sums weighted exact cosines of its parts in one search;
  a stored sparse configuration enters it as one ``SparseCosine`` component over the
  same donors. Before it, a public protea-method entry that runs the steps after
  retrieval from given neighbours (or a ``pipeline.predict`` that takes retrieval
  components) is a pull request of its own.
- The author accepted the names this record adds on 2026-12-05 (ADR-D67, decision 16),
  with one rename: the theme count is ``theme_count``, in the declaration and in the
  manifest's block, so ``themes`` is only a protein's list of themes. They are the column
  ``sparse_embedding``, the configuration field ``vector_storage`` and its values, the two
  checks, the backend tag ``lexicon-theme-mass``, the declaration's keys
  (``lexicon_sha256``, ``theme_count``, ``mass``), the manifest's block
  ``lexicon_theme_mass`` and its keys (``name``, ``lexicon``, ``lexicon_sha256``,
  ``lexicon_bank_manifest_sha256``, ``declaration``, ``declaration_sha256``,
  ``theme_count``, ``themes_held``, ``most_themes_held``, ``without_mass``,
  ``without_mass_examples``), the shards' columns (``md5``, ``themes``, ``shares``), and
  the batch events and their keys.
