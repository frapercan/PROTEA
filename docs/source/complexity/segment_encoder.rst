The segment encoder
===================

The segment encoder (``jepa-segments``, rung 12b of the literature ladder) is
the platform's own label-free encoder of protein segments
(``protea/core/own_encoder``). It reads a protein's cut as a short sequence of
tokens and is trained on a cluster card; each trained encoder becomes one
embedding configuration, named after the sha256 of its weights, and its vectors
are searched as a language model's are.

.. contents:: On this page
   :local:
   :depth: 1

How it runs
-----------

**Tokens.** Each lexicon segment becomes one token: its theme, its length in
log2 buckets and its order. A protein contributes at most 64 tokens; a longer
protein trains on a random run of 64 consecutive segments and is read on its
first 64.

**Model and objective.** A context encoder (6 layers, width 256, 8 heads,
pre-norm) that cannot attend to the 30 % of tokens hidden from it, a 3-layer
predictor, and a target encoder that follows the context encoder as a moving
average. The loss is the mean squared error against the layer-normed targets.
Training uses bf16 autocast, AdamW and a cosine schedule.

**Steps.** Each step draws proteins until 8,192 tokens (``tokens_per_batch``
65,536 divided by 8), from a generator seeded by the seed and the step number,
so a resumed job redraws the same batches. The corpus is read from the cut's
shards, checked against the bank's manifest.

**Vectors.** A sequence's vector is the target encoder's mean output over its
first 64 segments, computed in batches of at most 32,768 padded tokens and
stored in half precision.

**Technologies.** PyTorch's transformer encoder (scaled dot-product attention),
NumPy for the host-side draw, pyarrow, and resumable two-hour Slurm jobs on a
B200 that save their state on the termination signal, under a folder lock.

Cost model
----------

Per step, ``O(T x layers x d^2 + sum over proteins of n_p^2 x d)`` on the card,
with ``T`` = 8,192 tokens, ``n_p`` at most 64 tokens per protein and ``d`` = 256:
small for a B200. On the host, each step builds one item per drawn protein in
Python, about 1,400 to 2,700 of them. The corpus in memory is the sequences' md5
strings (about 4 to 5 GB for 53.6 M proteins) and three integer arrays over the
segments (about 2.7 GB); both are estimates. Every job start re-reads and
re-hashes the cut shards (5.2 GB so far). A sample read through the cut of a
parent population it is nested in (``--parent-bank``) pays the parent's read:
every job start re-reads the whole parent cut to keep the sample's rows, and
hashes and streams the parent's training list (1 GB for UniRef50 2022_03) to
check the nesting. Vectors cost ``O(sum over proteins of min(n_p, 64))`` plus
padding.

Measured
--------

- **The port is exact.** On the CPU, the platform's initial weights (13,148,160
  encoder and 2,697,984 predictor values), one step's draw and its loss equal
  the laboratory's on seeds 0, 1 and 7, difference 0.0 (records
  ``port-check-3ca1adc-seed{0,1,7}.json``).
- **The host draw.** A NumPy replica of one step's draw and collation takes 18
  to 37 ms per 8,192-token step on the development node (24 ms at four segments
  per protein when this chapter re-ran it), a host ceiling of a few hundred
  thousand tokens per second. This is a replica benchmark, not a measurement of
  training.
- **The B200 training rate has not been measured yet.** The pretraining
  runbook's first job records ``progress.tokens_per_second``.

Inferred
--------

The card's work for 8,192 tokens through the encoder, predictor and target is a
few milliseconds, so training is probably bound by the host's draw: the card
would wait for most of each step.

Limits and levers
-----------------

**Throughput.** Prefetching the next steps' draws in a worker process keeps the
batches identical, because each step's generator is seeded by the step. Fusing
the moving-average update into a few multi-tensor operations and counting tokens
on the host remove most per-step synchronisations. Sorting vector batches by
segment count would cut padding, but it changes the bf16 bytes, so the token
budget stays part of a bank's identity.

**Reproducibility.** The learning rate and the target's momentum advance with
the seconds the steps took, as in the laboratory: the same seed, corpus and plan
give other weights on another node or under another load, so an encoder cannot
be regenerated from its record. Declaring the plan in steps once a pilot has
measured steps per minute makes it a function of the step and keeps minutes
only as the job's limit. That departs from the laboratory's recipe; on
2026-11-30 the author decided it, together with a vectorised step construction,
before the long pretraining (:doc:`known_costs`).
