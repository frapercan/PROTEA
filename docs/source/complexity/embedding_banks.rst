The embedding banks
===================

The embedding bank of the photos (ADR-D62) holds one vector per distinct member
sequence of the six photos, for each of the eight protein language model
configurations of stage 1 (ADR-D48). It is computed on the cluster as a file
stage (``protea/core/embedding_bank/build.py``, ``deploy/cluster/embedding_bank.sh``)
and loaded into the development store.

.. contents:: On this page
   :local:
   :depth: 1

How the stage runs
------------------

**Prepare.** Every member sequence of the six photos once, by md5, in length
order: 2,523,987 sequences and 1,402,305,064 residues, the longest 35,478, in 157
shards of about 8,000,000 tokens (each sequence counted at most 1,024 tokens).

**Embed.** One configuration per job on one card, through the plugin's padded
pass: length-sorted batches whose rows times the longest row stay within 65,536
tokens, vectors in half precision in parquet, shards resumable. Every recipe
reads the last layer (``layer_indices`` ``[0]``), mean-pools the residues, cuts
sequences at 1,022 residues and uses no chunking.

**Compare.** Before the full runs, 2,000 sequences per configuration were
embedded both one by one and padded, on a B200, recording both speeds and the
difference between the two vectors.

**Manifest and load.** The manifest refuses a bank computed on mixed cards,
software or model revisions. The server loads each shard by a binary ``COPY``
into a temporary table, then one ``INSERT ... ON CONFLICT DO NOTHING``.

**Technologies.** The ``protea-backends`` plugins at ``2e9202b``
(``embed_chunks_padded``), transformers 4.48.1, tokenizers 0.21.4, the ``esm``
package 3.2.1, PyTorch 2.11.0 with CUDA 13.0; A100-SXM4-40GB cards for the banks and a
B200 for the comparison; weights pinned to a revision and read offline;
pgvector's ``halfvec`` in Postgres.

Cost model
----------

Per configuration, ``O(sum min(L, 1022) x parameters)`` for the dense layers
plus ``O(sum min(L, 1022)^2 x d x layers)`` for attention. Of the bank's
1,402,305,064 residues the models read 1,246,890,346, because of the cut at
1,022. A batch keeps every layer's hidden states (``output_hidden_states``):
about the token budget times ``d`` times the layers plus one, times 2 bytes. For
ESM-2 3B that is 37 x 65,536 x 2,560 x 2 bytes, about 12.4 GB of a 40 GB card
(inferred from the code).

Measured
--------

Hours and rates per configuration from the bank's vector shard records (A100;
rates count the residues of the whole sequences), and the comparison records
(B200, 2,000 sequences, 65,536-token budget):

.. list-table::
   :header-rows: 1
   :widths: 22 12 16 22 14 14

   * - Configuration
     - A100 hours
     - Residues per second
     - Padded against one by one (B200)
     - Speed-up
     - Smallest cosine
   * - ESM-2 150M
     - 4.37
     - 89,152
     - 158,687 against 25,154
     - 6.3x
     - 0.999993
   * - ESM C 600M
     - 5.11
     - 76,209
     - 148,832 against 8,861
     - 16.8x
     - 0.999889
   * - ESM-2 650M
     - 7.85
     - 49,591
     - 113,059 against 24,052
     - 4.7x
     - 0.999970
   * - Ankh base
     - 8.83
     - 44,115
     - 115,654 against 17,059
     - 6.8x
     - 0.999291
   * - Ankh large
     - 14.54
     - 26,795
     - 82,554 against 18,008
     - 4.6x
     - 0.997126
   * - ProtT5-XL
     - 17.31
     - 22,498
     - 83,480 against 26,201
     - 3.2x
     - 0.999995
   * - ESM-2 3B
     - 19.56
     - 19,915
     - 53,015 against 21,951
     - 2.4x
     - 0.999999
   * - ProstT5 (float32, per ADR-D48)
     - 32.70
     - 11,912
     - 39,246 against 21,893
     - 1.8x
     - 0.9999995

In all, 110.3 A100-hours. The author accepted the padded pass with these gaps
(ADR-D62). Loading took 625 s for Ankh base and 1,966 s for ProtT5-XL (2,523,987
rows each); shards travel from the cluster at about 12.4 MB/s. The lexicon
bank, much smaller, was fetched in 78 s and loaded in 40 s.

Inferred
--------

From the rates and the parameter counts, ESM-2 3B runs at about a third of the
A100's half-precision peak and ESM-2 150M under a tenth: the small models are
bound by kernel launches and host work, not by arithmetic.

Limits and levers
-----------------

- **Read the last layer only.** All eight recipes read layer 0, yet the padded
  pass keeps every layer's hidden states. Reading ``last_hidden_state`` alone
  frees memory for larger token budgets; pooling every row on the card and
  copying once per batch removes per-row reads. The 2,000-sequence comparison
  would be rerun before any new bank.
- **ProstT5** in half precision would halve its 32.7 hours but changes the
  ADR-D48 recipe, which keeps it in float32 by decision.
- **The server path.** ``compute_embeddings`` on the server routes each batch to
  the plugin's ``embed_chunks``; ADR-D62 records that this queue path runs one
  sequence per forward pass, which is why the photos' vectors are computed on
  the cluster.
- **Storage.** The vectors live twice, as 47.8 GB of shards on the development
  node and in Postgres (:doc:`storage`).
