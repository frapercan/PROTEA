Technologies and what each does
===============================

The platform uses a small set of tools, each for the part of the work it does
best. This page says what each one is used for and why it was chosen. Versions
are the ones the records of 2026-11-29 and 2026-11-30 name: the cluster
environment (CPython 3.14.10) and the development node's environment (Python
3.12).

.. contents:: On this page
   :local:
   :depth: 1

Compute on cards
----------------

**PyTorch and Triton** (PyTorch 2.11.0 with CUDA 13.0 and Triton 3.6.0 on the
cluster; PyTorch 2.12.0 and Triton 3.7.0 on the development node).

- The lexicon decoder is a set of Triton kernels: the ungapped candidate filter,
  the forward pass in the max semiring with its traceback (the cut), and the
  forward pass in the sum semiring with its match counts (the theme mass). They
  were ported from the laboratory with the same sums in the same order, one
  Triton program per protein, so that the port could be checked number for
  number against the laboratory (:doc:`lexicon_decoder`).
- The segment encoder is a PyTorch transformer trained on a B200
  (:doc:`segment_encoder`).
- The exact neighbour search runs its float32 first pass on the development
  node's card when it needs less than half of the card's free memory, and on
  the CPU otherwise, with the same neighbours (:doc:`retrieval`).

**The protein language models** run through the ``protea-backends`` plugins
(transformers 4.48.1, tokenizers 0.21.4, the ``esm`` package 3.2.1), with model weights
pinned to a revision and read offline on the cluster. On the cluster they run a
padded pass of length-sorted batches; on the server, ``compute_embeddings``
routes each batch to the plugin's ``embed_chunks`` (:doc:`embedding_banks`).

**Cards.** NVIDIA B200 (179 GiB visible) on the cluster for the decoder, the
encoder and the embedding comparisons; A100-SXM4-40GB for the eight embedding
banks; the development node's GeForce RTX 3060 (12 GB, shared with production)
for parity checks and the search's first pass.

Sequence comparison
-------------------

**MMseqs2** (release 18-8cc5c, the binary pinned by its sha256) computes every
cut's homology table (``easy-search`` with its defaults, the members' sequences
against the bank of the photo), the self scores the homology vote divides by,
and the segment families (segment cores against segment cores). It is chosen for
sensitivity at protein-database scale on many cores, and because a pinned binary
reproduces its tables (:doc:`homology`).

**parasail** 1.3.4 aligns pairs of sequences: Needleman-Wunsch and
Smith-Waterman with traceback, striped over 32-bit vector lanes, with BLOSUM62
and gap penalties of 10 to open and 1 to extend. The identity strata and the
pair features read its output. It aligns with the processor's vector
instructions and returns the exact traceback, so a cached alignment is reused
as computed (:doc:`retrieval`).

Storage
-------

**PostgreSQL 18 with pgvector** is the store of record: proteins, cut photos and
their members, annotation sets and the shared annotation table, prediction sets,
evaluation results, jobs and their events. pgvector's ``halfvec`` holds the
vectors for queries, but no search runs in the database (ADR-001): reference
pools are searched in NumPy or PyTorch over files (:doc:`storage`).

**Apache Arrow and Parquet** (pyarrow 26.0.1 on the cluster, 23.0.1 on the
development node) carry everything a cluster stage writes without a database:
bank shards, cut and mass tables (with zstd), homology hits, per-protein grids
and persisted ground truth. Columnar, typed files can be checked by sha256 and
loaded in bulk (binary ``COPY`` into Postgres).

**MinIO** is the artifact store (S3 API): manifests, homology tables, lexicon
banks, model weights, method evidence and evaluation artifacts. Reads go
through fetches that verify the sha256 the store recorded.

Execution
---------

**RabbitMQ** 4.3.5 (through ``pika``) queues jobs; one worker consumes each
queue and runs one job at a time. Prediction batches publish their rows to a
write queue in chunks of 10,000, so writes overlap the next batch's search.

**systemd** runs every development worker as a unit with a memory ceiling, no
swap and a disk gate, inside one slice for the whole stack
(:doc:`approach`).

**Slurm** schedules the cluster stages (Picasso): single-card jobs of at most
two hours that resume where they stopped, with their accounting read back from
``sacct``. A cluster stage is a file stage: it reads and writes files only,
checks the digests of what it reads, records the digests of what it writes, and
prints its success line only when every step succeeded.

**NumPy and SciPy** do the work on processors: blocked float32 and float64
matrix products in the search, sparse matrices for count maps, isotonic
regression for calibration, and multinomial draws for the paired bootstrap.

**Streaming tools.** The UniRef50 stages stream the release's archive once,
filter its lines, compress with ``pigz`` and rank entries with ``blake2b``
(:doc:`uniref50_sample`).

Evaluation
----------

**cafaeval**, in the ``cafaeval-protea`` fork pinned at ``8eaff9bf``
(cafaeval-protea #29: the ontology parsed once and each prediction file read
once), scores every prediction set with LAFA's options (``fill`` propagation,
``cafa`` normalisation, 99 thresholds) and a per-protein sink. Its sparse
confusion kernel is cheap; its ``fill`` propagation allocates a dense matrix of
targets by terms, which sets the evaluator's memory (:doc:`evaluation`).

Serving
-------

**FastAPI** (0.135) serves the API; aggregate endpoints keep their answers in an
in-process cache. **Next.js** (16.1) renders the web instrument with server
components that read the API and revalidate every 300 s (:doc:`serving`).

What is available but not on these paths
----------------------------------------

FAISS is installed and remains a selectable search backend (the research
export's route still names it), but the literature ladder's prediction runs use
the default ``numpy`` backend of ``protea-contracts``, which in ``protea-method``
0.3.1 is the exact search in two passes. Approximate indexes are not used for
readings, because the temporal evaluation compares methods on exact neighbours.
The July pages that described FAISS and the earlier numpy backend are under
:doc:`history/index`.
