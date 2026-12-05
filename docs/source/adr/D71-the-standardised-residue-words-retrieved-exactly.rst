ADR-D71: The standardised residue words retrieved exactly: counted from the sequences at search time, standardised by a photo's statistics in the store
=======================================================================================================================================================

:Status: Proposed (2026-12-05). The author chose the exact cosine on 2026-12-04 and
         the three answers of the exact sparse retrieval's design on 2026-12-05, each
         as recommended; the text waits for his reading.
:Date: 2026-12-05
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder), rung 12b: the laboratory's
        word fingerprints in the fusion line
:Depends on: ADR-D59 (the corpus at a cut is a photo), ADR-D60 (the method contract
             and the revision seal), ADR-D62 (the embedding bank), ADR-D67 (the
             literature ladder; decision 10, picks on the fitting windows; decision
             16, names)

Context: no folding kept the exact cosine
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The laboratory's five-letter words are a label-free fingerprint with no model: a
protein's frequencies of its words of five consecutive residues of the 20 standard
amino acids (3,200,000 words), each word standardised by its mean and standard
deviation over a population, and the cosine of the standardised vectors. A word few
proteins hold weighs most, which is what finds near-identical relatives. The
laboratory computed that cosine exactly with sparse algebra.

The platform's banks hold one dense vector per sequence, so the first version of this
fingerprint (PROTEA #1401, as first written) folded the standardised vector by signed
feature hashing, as the residue word fingerprint folds the words of three. Its width
was picked label-free on the three fitting windows of the toy (160->194, 177->205,
194->211): the smallest width whose nearest donor keeps the exact cosine's mean global
identity within 0.002. None did. The exact standardised cosine gave 0.8085, the
folding 0.7779 at 1,024 dimensions, 0.7833 at 2,048 and 0.7876 at 4,096, and the
folding re-ranked over its 200 best candidates by the exact cosine 0.7995. The
near-identical band was kept at every width; the loss was below 90 % identity, where
a relative shares few words of five and the hashing's noise covers its cosine. The
lexicon theme mass, folded the same way (PROTEA #1399), missed its exact cosine too
(0.4188 exact, 0.4047 at 1,024 and 0.4056 at 2,048).

On 2026-12-04 the author chose the exact cosine for both ("Coseno exacto"): the method
needs its own sparse retrieval path. On 2026-12-05 he answered the three questions of
its design, each as recommended: the five-residue words are computed from the
sequences at search time, standardised with the photo's statistics stored once per
photo ("Calcular al buscar"); the theme mass is a ``sparsevec`` column ("Columna
sparsevec"); and a fused retrieval sums the weighted exact cosines of its parts
("Suma de cosenos exactos"). protea-method's exact sparse and fused cosine searches
(``protea_method.fused_cosine``, protea-method 4d47a66e) were the path's first step.
This record is its second, the five-residue words in the platform; the theme mass and
the fused retrieval are the third and the fourth.

Decision
~~~~~~~~

1. **No stored vector.** The standardised vector is dense, so it is never stored.
   The search counts each protein's words of five from its sequence into a row of
   frequencies over the population words (:mod:`protea.core.standardised_residue_words`),
   and ``StandardisedSparseCosine`` expands the cosine of the standardised rows into
   sparse products and two numbers per row, exactly
   (``z_q . z_r = F_q diag(w) F_r' - A_q - A_r + C``, ``w = 1 / sd^2``). A protein
   without any word the population holds (shorter than five residues, no word of the
   twenty, or only words no member holds) is a zero row, at distance 1 from every
   protein, so as a query it gets the first ``k`` donors of the pool's order: the
   answer a zero dense vector gets under the dense cosine, and the one the
   laboratory's exact search (its ``Exact`` class) measured for such proteins. Each
   batch counts its queries without any population word. The folded bank, its
   vectors pass, shards, manifest block and configuration are not built.

2. **The statistics are a store artifact of a photo, named by their sha256.** The
   population is the photo's member sequences, each distinct sequence once, in the
   order of their length and then their md5; a word's frequency is its count over
   the protein's words counted; over the population's n proteins its mean is the sum
   of its frequencies over n and its standard deviation
   ``sqrt(max(E[f^2] - mean^2, 0)) + 1e-6``, the laboratory's; only the words some
   population protein holds are kept, in the order of their codes
   (:mod:`protea.core.residue_word_statistics`). The operation
   ``compute_residue_word_statistics`` computes them from the photo's members in the
   store, streamed in the order of the population and summed in batches of 16,384
   proteins, each counted in slices of about four million residues, so a job on
   ``protea.jobs`` holds one batch and the sums, not the photo. The slices change no
   bit of the sums, and the sha256 is the one the file stage of PROTEA #1401 computed
   from the photo's files on the same population. The statistics and their record
   live under ``residue-word-statistics/<sha256>/``; reading them is refused unless
   they hash to their name. There is one definition of the statistics, the
   operation's: the file stage is not kept. No table and no migration.

3. **One configuration per statistics, so one per photo.** The backend tag
   ``standardised-residue-words`` is a producer in ``VALID_BACKENDS``, not in the
   leakage guard's ``FITTED_BACKENDS``: the statistics read no label. The
   configuration's ``model_name`` is ``standardised-residue-words/<sha256>``, the
   sha256 of its declaration as canonical JSON (the alphabet, the word length 5, the
   offset 1e-6, the statistics' sha256, and the photo's cut and manifest sha256),
   which the operation writes in the store under
   ``standardised-residue-words/<sha256>/declaration.json``. The configuration names
   its statistics through its declaration, without a table. The operation's result
   carries the body of ``POST /embeddings/configs`` that registers it, of kind
   ``pretrained`` and with no training release.

4. **The predict path routes the tag to a search of the sequences.** The pool is the
   donors the dense path admits (the annotation set's donors through the donor
   policy, its donor set, its reviewed-only and admitted-by-release filters, in one
   shared filter), each read as its sequence at the photo's cut, in the order of
   their accessions; the queries are the dense path's, read as their sequences. Both
   are counted over the statistics' population words, in their column order and by
   their frequency definition. The search is ``fused_unified_knn`` with the one
   standardised component: the same self exclusion, its margin and its drop, the same
   ``k`` and distance threshold, and the same lists, from which protea-method's own
   vote tally builds the candidates and the batch records the neighbourhoods. The
   pool's rows are counted once per process and kept in the process cache, never on
   disk; the search runs on the batch worker, four reference blocks at a time
   (``SEARCH_WORKERS``, a module constant: the platform's tuning has no setting for a
   unified search's workers). A batch's search time starts once its pool and its
   queries are counted, as a dense batch's starts once its pool and its vectors are
   loaded; its ``predict_go_terms_batch.residue_words`` event reports the counting
   apart: its queries, those without any population word
   (``queries_without_population_words``), whether it counted the pool and the
   counting's seconds.

   protea-method's exact search is imported by a words run, not when the predict
   path is imported (``_residue_words.exact_search``): a worker whose protea-method
   predates ``4d47a66e`` still imports the operation catalog and runs every other
   configuration, and refuses a words run, before its prediction set exists, naming
   the revision it needs.

5. **What a words run refuses, before its prediction set exists and in every batch.** A
   metric other than cosine, a ``faiss`` search, a declared search space and the v6
   features (both read vectors); an annotation set no photo loaded, and a photo other
   than the statistics' (each window is standardised on its own t0 photo); and a
   declaration or statistics that the store lacks or that do not hash to their name. The
   words are verified before a declared search space is read, so each of these options
   is refused by its own name: a words run with ``embedding_transform`` is never asked
   for that space's statistics. Aspect-separated retrieval, refused as first written,
   runs since ADR-D73 (decision 9): one exact search per aspect, among the donors that
   hold a term of it.
   The prediction set's receipt names the words it searched with
   (``standardised_residue_words``: the declaration's and the statistics' sha256,
   their photo and their counts), a key of the method's identity in the revision
   seal.

Consequences
~~~~~~~~~~~~

- A window's reading with the words is exact by construction, and the same for every
  block size and worker count (protea-method's contract). Its cost moves from a bank
  computed once to the search: counting the pool's words once per worker process,
  and, measured at the photo of cut 211, about 34 ns per (query, donor) pair on one
  thread and 19 ns on four.
- The statistics of each photo are computed once, by a job, before its configuration
  is registered; a window standardised on another photo needs that photo's statistics
  and its own configuration.
- The predict path holds the pool's rows in memory, 12 bytes per (protein, population
  word) entry, on the batch worker. At the photo of cut 211, loaded in a test database
  with every member with a sequence a donor, 1,530,979 donors took 8.6 GB, counted in
  65 seconds, and a batch of 1,024 queries over them 55 seconds.
- The fused retrieval (step 4) sums this component's cosine with others in one
  search: its configuration of parts and weights will name this configuration, and
  its pool will be the dense parts' donors read as sequences too.
- The steps after retrieval are protea-method's private functions today
  (``pipeline._build_row_context`` and ``pipeline._accumulate_votes``, and the search
  ``_knn_step.fused_unified_knn``). A words method applied outside the platform, in
  the method's runtime image (ADR-D70, decision 6), needs a public protea-method
  entry that runs them from given neighbours, or a ``pipeline.predict`` that takes
  retrieval components, with ``fused_unified_knn`` exported: a follow-up before the
  fused retrieval (step 4).
- The names this record adds were accepted by the author on 2026-12-05 and are
  recorded by the semantic model from its version 0.2.18 (ADR-D67, decision 16). The
  model's card ``residue_word_fingerprint`` is the folded words of three in a bank;
  the standardised words of five, counted at the search and stored nowhere, are a
  concept of their own, the card ``standardised_residue_words``, which
  ``compute_residue_word_statistics`` declares.
