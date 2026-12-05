# Changelog

## Unreleased

### Behaviour changes

* **predict, representations:** the standardised residue words (ADR-D71, proposed; backend `standardised-residue-words`, in `VALID_BACKENDS` and not in `FITTED_BACKENDS`) are searched by their exact cosine inside `predict_go_terms`, from the sequences, with no bank and no stored vector. `compute_residue_word_statistics` (on `protea.jobs`, payload `cut_photo_id`) streams a photo's distinct member sequences from the store and writes their word statistics (each word of five residues: its holders, and the mean and standard deviation of its frequency, the laboratory's definition) and the configuration's declaration in the artifact store under their sha256, then returns the body of `POST /embeddings/configs` (`model_name` `standardised-residue-words/<sha256 of the declaration>`, one configuration per photo). A run with that configuration reads the donors the dense path admits and its queries as their sequences at the photo's cut, counts them into rows of frequencies over the statistics' population words and ranks them with protea-method's `StandardisedSparseCosine` (protea-method pinned at `4d47a66e`) through the same self exclusion, `k` and distance threshold. Before its prediction set exists it refuses aspect-separated retrieval, a metric other than cosine, `faiss`, a search space, the v6 features, an annotation set of a photo other than the statistics' and statistics or a declaration that the store lacks or that do not hash to their name. The words are verified before a declared search space is read, so a words run with `embedding_transform` is refused by that name. A query without any population word gets the first `k` donors of the pool at distance 1, as a zero dense vector does, and each batch's `predict_go_terms_batch.residue_words` event counts such queries (`queries_without_population_words`), with its counting time apart from the search's clock, which starts once the pool and the queries are counted. protea-method's exact search is imported by a words run, not at import: a worker whose protea-method predates `4d47a66e` still imports the operation catalog and runs every other configuration, and refuses a words run before its prediction set exists, naming that revision. The set's receipt names the words under `standardised_residue_words`, a key of the method's identity in the revision seal. `compute_residue_word_statistics` declares the standardised residue words, a concept of the semantic model of their own (`standardised_residue_words`, from v0.2.18). The dense paths are unchanged: their donor filters moved into one function that both pools read.
* **semantic model:** PROTEA pins the semantic model v0.2.18 (commit `4679f04f`, was v0.2.17 at `67682112`), which records the names of the standardised residue words and of the lexicon theme mass stored sparse, the latter on the embedding configuration's and the lexicon bank's cards, and holds the new concept `standardised_residue_words`. `compute_residue_word_statistics` declares it and leaves the allowance (`AWAITING_A_CONCEPT` and `PROPOSED_CONCEPTS` are empty again), so `GET /components` lists the operation under that concept. `components.json`, the web's model labels and `ladderStatus.json`'s `semanticModelVersion` name v0.2.18; no rung and no label of the five locales changes.
* **own encoder:** the segment encoder (`jepa-segments`) trains a declared variant (`--variant`, `protea.core.own_encoder.variants`; the cluster job's optional VARIANT argument). `segments`, the default, is the laboratory's arm, its weights byte-identical to the previous revision's and its records stating no variant. `segments-with-residues` adds to each segment's token a summary of its own residues (a residue embedding, three dilated convolutions that never cross into another segment, mean and max pooling; no protein language model, no structure, no label), hides one contiguous span of a segment's residues from the context side so every protein trains (a one-segment protein too), and reads a bank vector as the mean over all of a protein's segments in runs of 64; `segments-with-residues-and-spread` adds a variance hinge and a covariance penalty on each step's protein vectors and a target momentum that ends at 0.999. Every held-out point now also records a fixed probe's label-free statistics (vector spread, participation ratio, mean unit vector norm, repeated share); a bank's block says how its vectors were read and that they are not centred. The summary variants fine-tune a `segments-with-residues` encoder and read a protein through learned attention queries over its segments instead of the mean: in `segments-with-residues-learned-summary` the summary of a masked view predicts the target encoder's summary of the whole protein, with the variance hinge and the covariance penalty on the summaries; `segments-with-residues-learned-summary-and-homologous-pairs` adds a contrastive loss between the summaries of two sequences a sequence search paired, drawn evenly over five identity bands (the pairs prepared by `python -m protea.core.own_encoder.homologous_pairs`; sequence similarity only, no label); `segments-with-residues-learned-summary-and-homologous-pairs-full-weight` gives the pairs the summary's own weight (1.0 against 0.25) and may also continue a trained summary-and-pairs encoder, every weight loaded. `segments-with-residues-learned-summary-and-homologous-pairs-and-hard-negatives` continues a trained summary-and-pairs encoder, every weight loaded (it refuses to start without one), and adds hard negatives to the pairs' contrastive loss: for a side of a pair whose band starts at 0.5 (the search's local identity), sequences cut into exactly its theme sequence that no declared search joins to it or to the other side of any of its pairs of those bands, and whose global identity to each of them by the platform's alignment is below 0.3. They are mined label-free beforehand by `python -m protea.core.own_encoder.hard_negative_mining` over a declared member list with a further search's hits, and read with `--hard-negatives` or the cluster job's HARD_NEGATIVES_FILE argument after PAIR_BANK_DIR; a training refuses a file its record does not describe, or one mined by another rule or for another pairs file, other bands or another lexicon. Each such pair draws up to two of its sides' negatives, none twice, and every one joins the denominator of every row of the step, at the pairs' own temperature and weight; a step logs how many it drew and the mean cosine gap between a pair and its own negatives. The earlier variants train to the same weights as before.
* **embedding banks:** two label-free producers write an embedding bank on the processors of a machine with PROTEA installed, each under a backend tag in `VALID_BACKENDS` that only its banks carry (neither is in the leakage guard's `FITTED_BACKENDS`), after checking the bank folder's population against `prepare.json` (`protea.core.embedding_bank.build.checked_population`). The residue word fingerprint (`protea.core.residue_word_fingerprint`, backend `residue-word-fingerprint`): the counts of a protein's words of three consecutive residues of the 20 standard amino acids (8,000 words; a word with any other letter does not count), folded into 1,024 dimensions by signed feature hashing with seed 0 and scaled to unit length; a protein without any word, and one whose words cancel in the folding, has a zero vector, and the bank's block counts the two apart; one configuration per folding (`model_name` `residue-word-fingerprint/<sha256 of the folding table>`). The weighted cosine fusion (`protea.core.weighted_cosine_fusion`, backend `weighted-cosine-fusion`): the vectors of two or more complete banks of the same population, each scaled to unit length and then by the square root of its declared share (the shares sum to one) and joined, so the search's cosine is the shares' weighted sum of the parts' cosines; one configuration per declaration (`model_name` `weighted-cosine-fusion/<sha256 of the declaration>`). Before writing, it refuses a part whose manifest is not the named, complete one, lacks a shard of the population or has a shard file that does not hash as recorded, or whose backend is fitted; its shard and run records name the part shards and banks they read, and its manifest is refused when those are not the named ones. Each module's `configuration` is the body of the configuration create endpoint (kind `pretrained`, no training release), and `load_embedding_bank` describes both banks from their manifests' blocks (`residue_word_fingerprint`, `weighted_cosine_fusion`) instead of as a protein language model's, and refuses a fusion whose block names a fitted part. No migration: the tags are a Python vocabulary.
* **explorations:** an exploration's rules may name `adoption_rule` (`one_cell_at_effect_none_against`), and its verdict is then read under the author's adoption rule (ADR-D67, decision 9) over one comparison's nine cells as one simultaneous family: `against` when a cell resolves against the arm, `for` when one resolves for it with an estimated gain of at least 0.01 and none against, the new `below_effect` when cells resolve for it and none by 0.01, `equal` when every cell is a null with power to find 0.01, `underpowered` otherwise. Rules without the key keep the first version's verdict, so no stored exploration changes meaning. `method_gate` and `adoption_rule` are checked when the rules freeze (launch, amendment). The method layer holds a one-axis pair through `assert_gate`, the gate `compare_paired_panels` applies, so a pair of readings is held through the arms they read. The no-leak check accepts corpus membership declared by the photo that loaded an arm's annotation set (its donor set declared on the same photo) or by a photo its method pins, and dates each arm with the evaluation's own guard; a native method's arm no longer fails it. Under `operating_point: fixed` a deciding cell blocks only when a declared threshold is the grid's first or last element, and oracle maxima at an edge are reported; under any other operating point a flat grid's tie at the lowest threshold, which the comparison records, blocks nothing. A `validation` window grades `development`. The answer to the request that creates an exploration carries its `created` event.
* **embedding banks:** the bank of a protein language model whose configuration does not cut its sequences at the standard 1022 tokens carries its cut in its short name, after the model: `-full-length` when nothing is cut (`bank-ankh-base-full-length-cuts-160-177-194-205-211-227`), `-max-length-<n>` for any other cut. Two configurations of one model that differ in their cut therefore load as two banks over the same photos; the second was refused as the first's namesake (`another bank is already called ...`). Two that differ in another recipe field still get one name, and the second is still refused; the refusal now names the configuration that holds the name. Its long descriptor says `no truncation` instead of `max_length None`. Banks of the standard cut and the producers' banks (own encoder, residue word fingerprint, weighted cosine fusion) keep their names, and no stored bank is renamed.
* **workers:** the stale job reaper's startup line names the revision it loaded, as a consumer's does: `Stale job reaper started. revision=<sha> timeout=...`, with `TREE_HAS_MOVED_TO=<sha>` when the tree has moved since. The words before `revision=` are unchanged, so a check that waits for them still finds the line.
* **predict:** the reference pool admits a donor only through a positive (non-NOT) row that passes the donor policy's filters, as the per-aspect indices and the donation loader already did. Aspect-separated retrieval is unchanged, its candidate rows byte-identical; unified retrieval no longer admits a donor whose admitted rows are all NOT rows, which took a neighbour slot and donated nothing. **Unified runs made before this change are not reproduced by it.** The pool cache key's epoch moves from `e4` to `e5`, so no pool cached under the old admission is served.
* **predict, homology transfer:** every reader of a donor policy admits its rows through one definition (`protea.core.operations._donor_admission`). An empty `evidence_codes` list admits every code, as the predict path and the pool's cache key read it (the homology transfer admitted none), and an excluded reference prefix is read literally (the predict path read `_` and `%` in it as `LIKE` wildcards).
* **predict:** on a photo's run with a query set, the query side's taxa come from the photo's members at the cut (`cut_photo_member.taxon_id`), as the donors' already did, not from `protein.taxonomy_id` (today's entry, empty for a protein a photo inserted). **Runs with `compute_taxonomy` made before this change are not reproduced by it.**

### Schema

* **explorations:** the check `ck_exploration_verdict` lists `below_effect` (migration `c92e6c7507f4`, on `3c8f1a6d2b94`). The upgrade drops and recreates the check on `exploration` and reads or writes no row; the downgrade refuses while an exploration holds `below_effect`, and otherwise restores the check `b2f6c3d8e154` installed.
* **annotations:** `protein_go_annotation.evidence_channel` stores each row's evidence channel at the cut of the photo that loaded its set, written by `load_cut_photo` (and by `load_goa_annotations` when it writes into a photo's set), and a donor policy's `evidence_channels` read it as an equality once the photo's set carries every channel (`cut_photo.evidence_channels_stored_at`); until then they are computed as the rows are read, with the same rows admitted. The migration (`d45e334696f4`) is schema only: three nullable columns (`evidence_channel`, and `evidence_channels_stored_through` and `evidence_channels_stored_at` on `cut_photo`) and the check `ck_pga_evidence_channel` added NOT VALID, as Alembic operations with no SQL text and no data. The sets loaded before it are filled by the `store_evidence_channels` job (`protea.jobs`), set by set in committed batches by primary key, resumable and boundable per job, which then validates the check and builds `ix_pga_set_evidence_channel` concurrently. **Run it once after the deploy** (`POST /jobs` with `store_evidence_channels`); until it has, the readers compute the channels as before.

## [0.8.0](https://github.com/frapercan/PROTEA/compare/v0.7.2...v0.8.0) (2026-05-07)


### Features

* **eval:** surface IA-weighted Fmax + micro-Fmax in JSONB result ([#29](https://github.com/frapercan/PROTEA/issues/29)) ([32f5943](https://github.com/frapercan/PROTEA/commit/32f59435a2afd8a5ab4ff0dc56b13d0c9d2dad94))
* **scripts:** bootstrap_fmax_ci protein-level CI helper ([#30](https://github.com/frapercan/PROTEA/issues/30)) ([ac61fcb](https://github.com/frapercan/PROTEA/commit/ac61fcbac03240512835d83e7ce4d675caab7f09))
* **scripts:** cafaeval-parity propagation for bootstrap_fmax_ci ([#32](https://github.com/frapercan/PROTEA/issues/32)) ([26e4462](https://github.com/frapercan/PROTEA/commit/26e4462969d4fc8d2bf158c108ec88741eceb912))

## [0.7.2](https://github.com/frapercan/PROTEA/compare/v0.7.1...v0.7.2) (2026-05-07)


### Bug Fixes

* **lafa:** runtime deps + transformers pin + parquet zero-copy load ([#26](https://github.com/frapercan/PROTEA/issues/26)) ([6333877](https://github.com/frapercan/PROTEA/commit/6333877e8cd088fc7227bfbd861892e266e6afc0))

## [0.7.1](https://github.com/frapercan/PROTEA/compare/v0.7.0...v0.7.1) (2026-05-07)


### Bug Fixes

* **lafa:** container syspath fallback no IndexError ([#25](https://github.com/frapercan/PROTEA/issues/25)) ([8b8951b](https://github.com/frapercan/PROTEA/commit/8b8951b03b91499330585cb5ee0b8dd09fb981e0))
* **lafa:** exporter HalfVector + anc2vec path ([#23](https://github.com/frapercan/PROTEA/issues/23)) ([6717790](https://github.com/frapercan/PROTEA/commit/67177900fa6f5c9b0623afd26049c6dbd134142c))

## [0.7.0](https://github.com/frapercan/PROTEA/compare/v0.6.0...v0.7.0) (2026-05-07)


### Features

* **lafa:** multi-booster bundle for v18/v19 selective reranker ([#21](https://github.com/frapercan/PROTEA/issues/21)) ([60b3ea9](https://github.com/frapercan/PROTEA/commit/60b3ea948bbad2f1241cd85fdda78e3d70dffb25))


### Documentation

* **lafa:** F-LAFA.5 method card draft ([#20](https://github.com/frapercan/PROTEA/issues/20)) ([a515429](https://github.com/frapercan/PROTEA/commit/a515429b5417d8cc36be71eabfc142e942a0d988))

## [0.6.0](https://github.com/frapercan/PROTEA/compare/v0.5.0...v0.6.0) (2026-05-07)


### Features

* **lafa:** F-LAFA minimal viable container (frozen-data + reranker) ([#16](https://github.com/frapercan/PROTEA/issues/16)) ([ad051bc](https://github.com/frapercan/PROTEA/commit/ad051bcaa6eae18ca9a7183e98ca06f5ed607ab0))
* **lafa:** F-LAFA.1 frozen-data bundle exporter ([#17](https://github.com/frapercan/PROTEA/issues/17)) ([eafb8e4](https://github.com/frapercan/PROTEA/commit/eafb8e40f2bef7ab82cb5bc45d24f0a0a957de8b))
* **lafa:** F-LAFA.4 Dockerfile + GHA workflow for ghcr.io image ([#18](https://github.com/frapercan/PROTEA/issues/18)) ([e852dc7](https://github.com/frapercan/PROTEA/commit/e852dc7236ae0b4764b1e686248541827c3a6bef))

## [0.5.0](https://github.com/frapercan/PROTEA/compare/v0.4.0...v0.5.0) (2026-05-06)


### Features

* **anc2vec:** F2C.5.a shim protea.core.anc2vec_embeddings → protea_method.anc2vec ([e88ff12](https://github.com/frapercan/PROTEA/commit/e88ff1264107546770df7fe802a23288f212452c))
* F2C.5.a expand shims (pca_cache, knn_search, reranker pure helpers) ([2e151f9](https://github.com/frapercan/PROTEA/commit/2e151f9966f0fa240856d823beab0f4c646fd683))
* F2C.5.a feature_enricher shim with DB-load adapter (-353 LOC) ([547f2c5](https://github.com/frapercan/PROTEA/commit/547f2c577fbc9def2b42b2b9284b51312e17ef94))
* **F2C.5:** wire PROTEA to protea-method (anc2vec shim first) ([e4633b1](https://github.com/frapercan/PROTEA/commit/e4633b15f13a5e0dfd599d19496091ff471e39f4))

## [0.4.0](https://github.com/frapercan/PROTEA/compare/v0.3.0...v0.4.0) (2026-05-06)


### Features

* **api:** F2B.1-3 plugin registry endpoints ([a80ef8f](https://github.com/frapercan/PROTEA/commit/a80ef8f92eeb57a1dff283a90c617e0592bd1075))
* **benchmark:** expose K as a filter axis + align presets/labels in YAML ([7559899](https://github.com/frapercan/PROTEA/commit/755989932f45bee1c12b1def23d8c5bb4e3c857e))
* **boundary:** T1.8 column invariant on export + canonical sha on inference ([5019100](https://github.com/frapercan/PROTEA/commit/50191007d93cf903d497bf1a77d696f55ff23e30))
* **ci:** D29 release-please scaffolding ([2f01616](https://github.com/frapercan/PROTEA/commit/2f016161ffe198cf23011cd74777e7a516944972))
* **ci:** D29 release-please scaffolding (Conventional Commits driving version + CHANGELOG) ([a301a28](https://github.com/frapercan/PROTEA/commit/a301a28f4b74293e11729366df4cec00cfd1623c))
* **ci:** T0.4 add security workflow (pip-audit + bandit) ([780d3cf](https://github.com/frapercan/PROTEA/commit/780d3cf87d23e505c35ffad64b989e5c42423822))
* **config:** T-CONF.2 add APILimits category ([15bc87e](https://github.com/frapercan/PROTEA/commit/15bc87e276e14419965128071b64e55c954f7c9d))
* **config:** T-CONF.2 add OperationTuning category ([54a57f8](https://github.com/frapercan/PROTEA/commit/54a57f83132af2445593d698bdbd255b44a7dc1b))
* **config:** T-CONF.2 add WorkerTuning category ([ef13fac](https://github.com/frapercan/PROTEA/commit/ef13faccace54e141065aad6d4ae32b0d02d407c))
* **config:** T-CONF.2 skeleton - QueueTuning externalised ([efcdda5](https://github.com/frapercan/PROTEA/commit/efcdda54e5bd3bba3af767e4a4d497455956b253))
* consolidate refactor — protea-reranker-lab integration (phases 1-6) ([ace4c4a](https://github.com/frapercan/PROTEA/commit/ace4c4a10bc176f2491c11a052f16cdb85606cfd))
* **domain:** introduce Aspect enum (Replace Type Code with Class) ([a534c7d](https://github.com/frapercan/PROTEA/commit/a534c7d28ba9b1dfe774372c7239938c23e32340))
* **eval:** groundtruth URI on EvaluationSet + serialise eval workers ([9bc9823](https://github.com/frapercan/PROTEA/commit/9bc9823ab55b47f81a21d2b764cff9c9d0da0309))
* **lab:** integrate protea-reranker-lab — Dataset + ArtifactStore + decoupled training ([0e0b90a](https://github.com/frapercan/PROTEA/commit/0e0b90a1b57098185d895d3d9e601644cc42d7ea))
* **operation:** T0.2 introduce make_safe_emit wrapper ([3155bbd](https://github.com/frapercan/PROTEA/commit/3155bbda5a8b328fd874d143df70552b5f1555b4))
* **predict,scoring:** enable feature flags by default; raise IEA weight 0.3→0.8 ([131f357](https://github.com/frapercan/PROTEA/commit/131f35716aa61607c72dd94e4615582db6dd3e78))
* **predict:** ancestor expansion + chunked store_predictions ([b2f4600](https://github.com/frapercan/PROTEA/commit/b2f46005a7ee6e6229eaa6810121a98a515a8af7))
* **retry:** T0.3+T0.8 retry middleware + BaseWorker extract ([2973fcf](https://github.com/frapercan/PROTEA/commit/2973fcf9613f4db5a710865cd2dea6fc4dc5cdd4))
* **scoring:** add vote_fraction signal, redesign presets, add 409 coverage guard ([8803c5c](https://github.com/frapercan/PROTEA/commit/8803c5ced6acbe29f6c063ed324cd4926c67ae0f))
* **scripts:** T0.5 add smoke.sh end-to-end check ([ca25beb](https://github.com/frapercan/PROTEA/commit/ca25beba2cfe9f4683df40a5720fbbb4623e8155))
* **secrets:** D28 sops + age scaffolding ([b51091e](https://github.com/frapercan/PROTEA/commit/b51091e347dc6a983130dbc6ebbe5d4372275aaa))
* **secrets:** D28 sops + age scaffolding (config, schema template, runbook) ([15281d6](https://github.com/frapercan/PROTEA/commit/15281d628338dd68031f0ed31d2347ea39678dc7))
* **ui:** show test_fmax and best_iteration in reranker card ([e76635a](https://github.com/frapercan/PROTEA/commit/e76635a7986057572cb3414353e7647736f0da62))


### Bug Fixes

* **cafa-eval:** forward neighbor_vote_fraction to compute_score ([e6f0ab6](https://github.com/frapercan/PROTEA/commit/e6f0ab614bb26abb19082c968bddf6a2883b726e))
* **ci:** restore main to green after ~6 weeks of red ([ccecf8a](https://github.com/frapercan/PROTEA/commit/ccecf8a2fc8328714f707efa1c77679880ce8b20))
* **eval:** cafa eval — artifact_uri fallback + GT restriction ([a76d3cf](https://github.com/frapercan/PROTEA/commit/a76d3cf86c5ff05768fdc05f54215a3312e906f7))
* **eval:** persist + thread categorical-code maps from lab → predict() ([34ff468](https://github.com/frapercan/PROTEA/commit/34ff4685d669e2f2aa11abb01469e368fe8948b1))
* **perf:** list_prediction_sets — replace correlated subquery with GROUP BY ([5d89a88](https://github.com/frapercan/PROTEA/commit/5d89a8818e7f27c3511e96d44d2d1e365b3beb83))
* **queue:** increase publisher retry to 12 attempts (~4 min broker downtime) ([e299672](https://github.com/frapercan/PROTEA/commit/e2996720099ad1c5a2da4cbeb726f031c2551823))
* **reranker-models:** tolerate cross-instance FKs in /import ([ef9d45b](https://github.com/frapercan/PROTEA/commit/ef9d45b2e7bca79b67118c8d46cb4d1faa725064))
* **reranker:** key the in-process booster cache by URI, not schema_sha ([4631bdf](https://github.com/frapercan/PROTEA/commit/4631bdf1259db902e593366a90dd1932be84ad7f))
* **scoring:** reranker-metrics endpoint — DetachedInstance + reconciled mode ([ae497db](https://github.com/frapercan/PROTEA/commit/ae497db4ed701008cdb6507c9f443f4b2c23b097))
* **scoring:** wire ArtifactStore-backed boosters into rerank.tsv + metrics ([5db5301](https://github.com/frapercan/PROTEA/commit/5db53015d58f43b4ebd7e0bf917b6b68396afd10))
* **tests:** T0.1b clear preexisting BROKEN suite ([9ecc521](https://github.com/frapercan/PROTEA/commit/9ecc521e3a553675ebee1b18b7b1a1b964c393fe))
* **train_reranker:** filter rows by per-aspect cat membership before labelling ([223299c](https://github.com/frapercan/PROTEA/commit/223299cf6acd91e565531fdd52ac1a4e3e7e4f64))
* **train:** share PCA state with predict via cache ([26b4cc6](https://github.com/frapercan/PROTEA/commit/26b4cc6cc02e05335e4cd22316f2d25343b4bb5a))
* **workers:** raise reaper hard-timeout 6h→24h; add cross-scoring launcher ([ae1a925](https://github.com/frapercan/PROTEA/commit/ae1a925f18e2e1b455b0f1ddefbf0716e0516eea))


### Performance Improvements

* **annotations:** Flyweight string-intern qualifier + evidence_code ([53bbe5c](https://github.com/frapercan/PROTEA/commit/53bbe5c13136b70adfe8f4560ec23af02d192275))
* **predictions:** reduce STORE_CHUNK_SIZE 25k to 10k for broker memory pressure ([df73f6e](https://github.com/frapercan/PROTEA/commit/df73f6e4ed1cde75eba1e195343091072ddd9ecc))


### Documentation

* **adr:** add 30 strategic ADR stubs (D1-D30) covering master plan v3 ([7db0e0d](https://github.com/frapercan/PROTEA/commit/7db0e0d792048e13c9c27344f1d3a4ef1259633b))
* **adr:** add ADR-008 for cafaeval PK coverage fix ([81260be](https://github.com/frapercan/PROTEA/commit/81260be9770bcf5df8be70d25b8a76c369ff785a))
* **config:** T-CONF.1 hardcoded params inventory ([907f104](https://github.com/frapercan/PROTEA/commit/907f104352903e9aa690903bd0f110dd4cd33bdb))
* **config:** T-CONF.3 add Tuning settings section to configuration.rst ([cb24813](https://github.com/frapercan/PROTEA/commit/cb24813a4f276d69e2e9896cba46d91f618f3e7f))
* **core:** drop autodoc reference to deleted protea.core.reranking ([fc01d3f](https://github.com/frapercan/PROTEA/commit/fc01d3fea3c75f421e6b6eb7e1228488c6ee639e))
* Doc-T11 add "5 minutes to first job" section to README ([e9ae748](https://github.com/frapercan/PROTEA/commit/e9ae748b78d29569d44c729f190bd67750f3e3c2))
* Doc-T7 add top-level plugin author guide ([37379af](https://github.com/frapercan/PROTEA/commit/37379af1281404e5e581ab3106d26e20f867f7a2))
* **planning:** add lab decoupling plan ([5b3f19d](https://github.com/frapercan/PROTEA/commit/5b3f19de83af2efa03fc261194de0a9852a613cb))
* **reference:** Doc-T3 reference/core.rst cleanup + post-F1 modules ([cffe1c3](https://github.com/frapercan/PROTEA/commit/cffe1c39e0d5a399cd844cf574e8da31f7d3c366))
* sync narrative with code — queue routing, lab decoupling, IA URL ([9caf64d](https://github.com/frapercan/PROTEA/commit/9caf64d81ba80d24f2fa6f17aa033c5993148ff6))
