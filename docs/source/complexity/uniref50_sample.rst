The UniRef50 sample
===================

The segment encoder is pretrained on a declared sample of a UniRef50 release
older than the instance's cut (UniRef50 2022_03 for instance 211; ADR-D67,
decision 3). Two cluster stages produce that sample from the release's archive:
``uniref50_extract.sh`` and ``uniref50_prepare.sh``
(``protea/core/own_encoder/uniref50.py``).

.. contents:: On this page
   :local:
   :depth: 1

How the stages run
------------------

**Extract.** One streamed pass over the release's 16 archive parts (189.7 GB),
checking their md5 as it streams. An anchored line filter keeps each entry line
and its representative's sequence line, and nothing else, so no GO term enters
the sample. The output is compressed with ``pigz``, and the record carries its
sha256 and the count of lines by each kept prefix.

**Prepare.** Parse the entries, rank them by ``blake2b("<seed>:<accession>")``
(8 bytes, ties by accession), hold out the first 2,000 and train on the rest or
on a declared nested count, and write the population through the banks' shard
writer (:doc:`lexicon_bank`). The cyclic garbage collector is paused during
the pass.

**Technologies.** bash and Python on the cluster's CPU nodes, ``pigz`` 2.8,
``hashlib`` (blake2b, sha256), pyarrow, CPython 3.14.10.

Cost model
----------

The extract is linear in the archive's bytes, streamed with constant memory.
The prepare sorts ``M`` entries, ``O(M log M)``, and holds every kept entry as
Python objects, ``O(M)`` memory dominated by object overhead: its peak of
41.7 GB for 53.6 M entries is about 0.8 GB per million (inferred from the
measured peak).

Measured
--------

From the step log of 2026-11-29 and the stages' records:

- **Extract** (job 3871078): 920 s, the archive read at about 206 MB/s, peak
  131 MB; 10,371,625,831 bytes of kept lines; both line counts equal to
  53,625,855, the release's number of entries.
- **Prepare** (job 3871261): 22 minutes (ranking 363 s, split 546 s, writing
  1,308 s), peak 41.7 GB; 15,195,930,036 residues in 1,808 shards.
- **Nested sample** for ``lexico-final``'s comparison (job 3873533): 10,724,771
  training entries in 781 s, peak 18.3 GB.
- **The node matters.** The archive's read rate ranged from 26 to 230 MB/s
  across nodes (jobs 3870186 and 3674234).
- **The interpreter mattered more.** Under CPython 3.14.0 the stream decayed
  from 19,585 to 5,587 entries per second and the first job timed out after
  34.9 M entries (job 3871092): that release's cyclic garbage collector slows
  with the number of tracked objects (python/cpython#139951). With the
  collector paused, 20 M entries took 248 s instead of 4,576 s (#1327), and
  creating 8 M tuples took 1.3 s under CPython 3.14.10 against 43.9 s under
  3.14.0. The cluster environment moved to 3.14.10.

Limits and levers
-----------------

The prepare is bound by memory for Python objects, about 43 GB for UniRef50. A
larger release would need a columnar ranking (arrays of hashes and offsets in
Arrow or NumPy) or a two-pass external sort; both give the same order.
