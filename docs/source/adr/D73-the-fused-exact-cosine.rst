ADR-D73: The fused exact cosine: one configuration whose search adds its components' exact cosines by weight
============================================================================================================

:Status: Proposed (2026-12-05). The author chose the sum of exact cosines on 2026-12-05
         ("Suma de cosenos exactos"), as recommended; the text waits for his reading.
:Date: 2026-12-05
:Author: Francisco Miguel Perez Canales
:Phase: experimentation restart (the literature ladder), rung 12b: the fusion line
:Depends on: ADR-D67 (the literature ladder; decision 10, picks on the fitting windows;
             decision 16, names), ADR-D71 (the standardised residue words and the exact
             cosine path), ADR-D72 (configurations stored sparse)

Context: an exact sparse part cannot be one dense vector
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The fusion line of rung 12b joins representations by their cosines: Ankh base or the
carried encoder, the residue-triple fingerprint, the five-residue words and the lexicon
theme mass. The first two are dense banks. The words (ADR-D71) and the theme mass
(ADR-D72) are searched by their exact cosines, because no folding of either kept the
exact cosine's nearest donor on the fitting windows. The weighted cosine fusion
(:mod:`protea.core.weighted_cosine_fusion`) joins dense banks into one dense bank, so
its cosine is the weighted sum of the parts' cosines; it cannot hold an exact sparse
part, and the words have no stored vector at all.

On 2026-12-05 the author chose the third answer of the exact sparse retrieval's design
as recommended, "Suma de cosenos exactos": a fused retrieval that adds each component's
exact cosine with its weight, the weights picked by F on the fitting windows (decision 1
of 2026-12-04), the components and the weights being the configuration. protea-method
0.4.0 (``f29816af``) gives the search, ``fused_cosine.fused_unified_knn``, and the steps
after it, ``pipeline.predict_from_neighbours``, under public names.

Decision
~~~~~~~~

1. **One configuration per declaration.** A configuration of backend
   ``fused-exact-cosine`` stores no vector. Its ``model_name`` is
   ``fused-exact-cosine/<sha256 of its declaration>``, the declaration being canonical
   JSON and a newline: ``components`` and ``weights_pick``. Each component holds its
   ``kind``, its ``weight`` and what names it: ``dense`` and ``stored-sparse`` name a
   configuration by ``embedding_config_id``; ``standardised-residue-words`` names the
   words by their kind (``alphabet``, ``word_length``, ``standard_deviation_offset``).
   The components are ordered by kind and then by configuration id, and the fused sum
   adds them in that order. The declaration lives in the artifact store under its sha256
   (``fused-exact-cosine/<sha256>/declaration.json``); a reader refuses one that is
   missing, does not hash to its name or is not in canonical form.
   ``python -m protea.core.fused_exact_cosine`` writes one and prints the body of
   ``POST /embeddings/configs`` (kind ``pretrained``, no training release).

2. **The words are named by kind and resolved per photo.** A words configuration is one
   per photo, since each window is standardised on its own t0 photo. The search
   resolves the words configuration standardised on the run's photo (the words'
   declarations in the store, matched by the kind and by the photo's cut and manifest),
   and refuses none or more than one. So one fused configuration is one method on every
   window, as Ankh base is one configuration on every window: the weight pick reads it
   on the three fitting windows, and the reading at 211->227 reads the same one. Naming
   the photo's words configuration in the declaration would give one fused configuration
   per photo for the same weights. The receipt of every run names the words
   configuration, the statistics and the photo it resolved.

3. **The weights are declared, positive and normalised.** A weight is a positive finite
   number, and the weights sum to one within 1e-9, protea-method's tolerance: they are
   used as given and never rescaled, so a declaration whose weights do not sum to one is
   refused rather than normalised. A configuration is named once, the words are one
   component at most, and one component of weight one is a declaration (a corner of the
   weights' simplex).

4. **Nothing inside is fitted; the pick's labels are declared.** The backend is in
   ``VALID_BACKENDS`` and not in the leakage guard's ``FITTED_BACKENDS``. The weights,
   though, are picked by F on the fitting windows, which reads those windows' labels up
   to the last window's end. ``weights_pick`` is null for weights declared by hand, or
   the pick's record (``record_sha256``) and the last release whose labels the pick read
   (``last_release_read``). One reading, ``_evaluation_leakage.encoding_training_cut``,
   says whether an encoding is fitted and on which release: for a fused configuration it
   reads the declaration from the store and holds it as a configuration fitted on
   ``last_release_read``. The guard's refusal (``refuse_uncertifiable_encoding``) and
   the window summary's badge both read it, so they cannot disagree: picked through 211,
   a configuration is scored on 211->227, refused on 194->211 and shown contaminated
   there. A declaration the store lacks is refused and shows no verdict. A component
   whose backend is fitted (or whose kind is ``learned``) is refused, since the guard
   reads the fused configuration's declaration and not its components.

   **A declaration without a pick must not copy a pick's weights.** ``weights_pick``
   null says the weights read no label; weights read off a pick's grid, declared again
   with a null pick, would carry the pick's labels past the guard. The pick's own
   checks therefore run on configurations that read no label (the corners and points
   fixed before any grid result is seen), never on a twin of the picked one.

   The record's sha256 is checked for its form only in this revision: the pick's record
   (``fused-exact-cosine-weight-pick/<sha256>/record.json``) lands with the pick. When
   it lands, ``resolve`` and the guard verify it: that the store holds it, that it
   hashes to its name, and that ``last_release_read`` is at least the latest end of the
   windows it read.

5. **The search.** ``predict_go_terms`` routes the tag to the exact cosine path of
   ADR-D71 with one protea-method component per part: ``DenseCosine`` over the
   component's pool as the dense path reads it (the disk cache, the node's bank shards
   or the store, in half precision) and its queries' vectors as the dense path reads
   them; ``SparseCosine`` over a configuration stored sparse;
   ``StandardisedSparseCosine`` over the words of the run's photo, counted from the
   sequences. Then ``predict_from_neighbours`` with the votes' configuration, whose
   ``sequence_keys`` cover the queries and the donors, and the GO map the search
   returned. The self exclusion, ``k``, the distance threshold, the tie order (by fused
   distance, then by the pool's order) and the result contract are the dense path's.

6. **One pool, the same for every component.** The pool is the first dense
   component's (else the first stored sparse one's, else the words'): the donors the
   dense path admits for it, in its order. Under the feature coverage parity rule
   (PROTEA #1394) every component holds exactly those donors, both ways: before the set
   exists the coordinator writes the anchor's donors once and counts, in the store, for
   each other component the donors of the pool it has no row for and the admitted donors
   it holds that the pool lacks (the words: the photo's member sequences the pool's
   policy admits), and refuses the run on either, naming how many and the first; the
   batch checks both again as it reads. So every subset of the components (each corner
   of the weights' simplex) searches the same pool. The words are counted for the pool's
   donors only, so their rows are never copied. A dense component embedded in chunks is
   refused, since its chunks would collapse onto one donor. The queries are those with a
   row in every component (and a sequence, with the words); the others are reported as
   without vector.

7. **What a run refuses, by name, before its set exists and in every batch:** a
   metric other than cosine, ``faiss``, a declared search space and the v6 features; a
   declaration the store lacks, that does not hash to its name or whose bytes are not
   its canonical form; a component whose configuration is missing, is itself fused (this
   backend or ``weighted-cosine-fusion``), is fitted, is embedded in chunks, names the
   words by configuration, or is stored otherwise than its kind says; words with no
   configuration, or several, of the run's photo, or a run whose annotation set no photo
   loaded; a component whose donors are not the pool's (decision 6); and, before the set
   exists, pools that would not fit the batch worker: the coordinator estimates each
   component's rows (a dense one at 2 x d bytes per donor, the words at 12 bytes per
   word window of the pool's sequences, a stored sparse one at its stored rows' mean
   size), twice over for an aspect-separated run, and refuses an estimate above the
   share ``operation.exact_pool_memory_share`` (0.8) of
   ``operation.batch_worker_memory_gigabytes`` (44), naming it. A worker whose
   protea-method predates ``f29816af`` refuses a fused run naming it.

8. **The record.** The set's ``meta.fused_exact_cosine`` names the declaration's sha256,
   the weights' pick and every component resolved (kind, weight, configuration id and
   name, and the words' block of ADR-D71 for the words); it is a key of the method's
   identity in the revision seal. Each batch's
   ``predict_go_terms_batch.fused_exact_cosine`` event counts each component's queries
   with a zero vector (``queries_with_a_zero_vector``, by configuration id), whether it
   read the pool (``pool_read``) and the reading's seconds (``reading_seconds``); the
   pool's event, ``predict_go_terms_batch.fused_exact_cosine_pool``, gives its
   references, its megabytes and each component's.

9. **Aspect-separated retrieval, on every exact search.** The reference Ankh base
   reading (the ladder's rung 3) searches each GO aspect apart (``aspect_separated_knn``
   true) at ``k`` 1, and a single search over the whole pool loses there: the nearest
   donor often holds no term of an aspect, which then gets no prediction. Ankh base
   (``52f3d682``) at cut 160, Fmax weighted (coverage weighted), measured on the
   development platform on 2026-12-05:

   ============  ====================  ====================
   Cell          aspect-separated      one unified search
   ============  ====================  ====================
   NK:MFO        0.484 (1.0)           0.448 (0.75)
   LK:MFO        0.544 (0.997)         0.311 (0.38)
   LK:BPO        0.312 (1.0)           0.226 (0.57)
   ============  ====================  ====================

   So the exact cosine path, the fused search, the words and the theme mass alike, runs
   the dense path's aspect-separated retrieval: for each aspect, one
   ``fused_unified_knn`` over the pool's donors that hold a term of the aspect (a row
   the donor policy admits, positive, naming a term of that aspect, as the dense path's
   per-aspect banks are built), in the pool's order, with every component's rows of
   them; the same self exclusion (its margin measured on the aspect's donors), ``k`` and
   distance threshold; and the lists, keyed ``F``, ``P`` and ``C``, go to
   ``predict_from_neighbours`` with ``aspect_separated`` true. The aspects' donors are
   read once per process with the pool (one read of the admitted rows' accession and
   aspect), and an aspect's rows are copied from the pool's for each batch and let go
   after its search, so at most one aspect's copy sits beside the pool. protea-method's
   public search suffices, called once per aspect; it needs no change.

Consequences
~~~~~~~~~~~~

- A fused run's neighbours are the exact weighted sum of exact cosines: the same for
  every block size and worker count, and a fused configuration of one component of
  weight one returns that component's own exact path's rows exactly (the words, the
  theme mass). A dense component alone returns the dense path's rows within its float32
  arithmetic, since the dense path adds 1e-9 to each norm, unified or aspect by aspect:
  ranked by float32 distances, two donors nearer each other than that arithmetic's error
  can be listed in another order than the fused path's float64 distances list them. Every
  path reads a donor's annotations in one order, by term, evidence code and qualifier, so
  a vote shows the same row of its donor's term on the fused path as on the component's
  own.
- A zero row in one component adds 0 for that query, and its other components rank the
  donors.
- Memory on the batch worker is the sum of the components' pools, kept in the process
  cache: at the photo of cut 211 with Ankh base, the words and the theme mass, measured
  on copies of the development store's data: 10.64 GB of pools, 2,100 queries in 194
  seconds and a peak of 14.1 GB over one search; aspect by aspect, 648 seconds and a
  peak of 22.8 GB, the pools and one aspect's copy (the runbook's section).
- The weights are picked after this record's pull request merges: a grid on the
  weights' simplex, read by F on the three fitting windows from cached component
  similarities (the pull request's plan). The pick writes its record to the store, and
  its fused configuration declares it.
- The names this record adds were accepted by the author on 2026-12-06 and are recorded
  by the semantic model from its version 0.2.19 (ADR-D67, decision 16), on the card
  ``weighted_cosine_fusion``, whose review note asks whether the fused exact cosine
  takes a card of its own: the backend tag ``fused-exact-cosine``, the declaration's
  keys (``components``, ``weights_pick``, ``kind``, ``weight``, ``embedding_config_id``,
  ``alphabet``, ``word_length``, ``standard_deviation_offset``, ``record_sha256``,
  ``last_release_read``), the kinds (``dense``, ``stored-sparse``,
  ``standardised-residue-words``), the store folders ``fused-exact-cosine/`` and
  ``fused-exact-cosine-weight-pick/``, the receipt key ``fused_exact_cosine`` and its
  keys, the two batch events with their fields, the tuning fields
  ``operation.batch_worker_memory_gigabytes`` and ``operation.exact_pool_memory_share``,
  the code names, and the command line's three flags (``--component``,
  ``--pick-record-sha256``, ``--last-release-read``), accepted the same day after the
  list. The fused exact cosine adds no operation and no table, so it declares no
  concept.
