ADR-D74: The knowledge presence store is a declared set, keyed by what it depends on
====================================================================================

:Status: Proposed (2026-12-15). The author decided the two questions this record
         answers on 2026-12-14, with the knowledge-state data model: a new record
         after ADR-D73 that adopts ADR-D56's principles, supersedes its tables and
         leaves ADR-D56 deferred until the cleanup (decision 6), and one row per
         snapshot with no annotation row and no ontology loaded for an intermediate
         snapshot (decision 8). The text waits for his reading.
:Date: 2026-12-15
:Author: Francisco Miguel Perez Canales
:Phase: the world model's data model, build step 9: the presence store on the platform
:Supersedes: ADR-D56, for the world model's tables; its principles are adopted here
:Depends on: ADR-D56 (the principles), ADR-D58 (every entity carries a short and a
             long descriptor), ADR-D59 (the corpus at a cut is a photo), ADR-D60
             (decision 4: file stages built on a cluster, loaded by their manifest)

Context: the world model reads every snapshot, and the platform declares photos
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The knowledge-state data model, which the author accepted on 2026-12-14, takes GAF
presence as the truth of the world model: every annotation key (accession, GO id as
written, evidence code, NOT, assigner after a declared alias table, electronic kind of
an IEA row) with one presence bit per snapshot, the members of every snapshot as runs,
and the snapshots themselves. The snapshots of a store are the loaded photos, the
points of the lookback lattice and the releases of the series: 117 of them for the
store of mark 211 with its back extension. The store is built on a cluster from truth
photos, by the code of ``protea.core.knowledge_presence``, as a file stage named by
its manifest's sha256 (``knowledge-presence/<mark>/<manifest sha256>/``).

The platform holds a photo per opening cut with its annotation rows and its
ontology. Loading every snapshot the same way would cost, by the data model's
estimate, about 4.1 GB of annotation rows per truth-only photo, on the order of
300 GB for the 76 intermediate ones, and an ontology per intermediate snapshot, for
rows no consumer reads from the database: the world model reads the store's files,
on the cluster for its own ontology axis. What the platform must hold is the declaration: which
store a run read, which snapshots it holds, from which sources, built by which code.

ADR-D56 asked the same of the transitions dataset of the single world model, and
answered with ten tables keyed by what each depends on. Its principles hold; its
tables served a model that is parked, and three of them were never written.

Decision
~~~~~~~~

1. **The principles of ADR-D56 are adopted.** Each record is keyed by what it
   depends on: a store by its manifest's sha256 and its content by the sha256 of its
   files, a snapshot by its store and its ordinal. The future is not representable
   by schema: a snapshot after its store's mark, a mark after the platform's mark,
   a pairing after its snapshot and a UniProt release at or after the ceiling are
   refused when the store is loaded, as they are when it is built. Closure is a
   declared field: the key rule and the member rule are columns of the store, and
   the alias table is named by its sha256.

2. **ADR-D56's tables are superseded for the world model.** The world model's
   tables are the two of this record; ADR-D56 stays deferred until the cleanup,
   when its record is retired with the rest of the single world model.

3. **A store is a declared set.** ``knowledge_presence_set`` holds one row per store:
   its descriptors (ADR-D58), its mark and the mark's photo (a foreign key to
   ``cut_photo``), the store's folder URI with the sha256 of its content files and
   the manifest's URI with its sha256, the key rule, the alias table's sha256 and the
   member rule, its counts (snapshots, presence keys, member runs), and its
   provenance: the loading job and the platform's code revision, the builder's
   revision and job, and the sha256 of every builder file. It is declared in
   ``scripts/check_sets.py`` and meets the four criteria of a set.

4. **One row per snapshot, intermediate included, and nothing else** (decision 8).
   ``knowledge_presence_snapshot`` holds the fields of the store's
   ``snapshots.parquet``: ordinal, release, GOA date, kind, member kind, GAF URL and
   sha256, photo manifest sha256, GO release and obo sha256, UniProt release, its
   publication and archive sha256, the pairing gaps in days, and the sha256 of the
   secondary-accession and protein-existence files; with each snapshot's photo rows
   and presence keys from the manifest. A snapshot of kind ``photo`` names its loaded
   ``cut_photo``, whose manifest sha256 must be the one the store was built from; a
   lattice point or a release of the series names none. No annotation row is
   written and no ontology is loaded for an intermediate snapshot: its obo file is
   recorded by its sha256 in the manifest and in its row.

5. **The store is the deploy's** (invariant 28). ``load_knowledge_presence`` compares
   the sha256 of every builder file the manifest records with the running revision's
   files and refuses the store when one differs or is missing: a store built by other
   code is rebuilt at the deploy revision, never loaded. It also refuses a folder
   that is not the manifest the payload names, a content file that does not hash as
   recorded, a refused store, another format, records that disagree with
   ``snapshots.parquet``, and a store whose photos are not the loaded ones. Every
   refusal comes before anything is written.

6. **The names wait for their release.** The two tables and the loader wait in the
   semantic model's allowance for ``knowledge_presence_store`` and
   ``knowledge_snapshot``, the concepts the data model names, which enter the model
   in the names release that follows the code; the pieces then declare them.

Consequences
~~~~~~~~~~~~

- The development database grows by two tables of a few hundred rows, and the
  artifact store by the stores' files (about 2.8 GB for the two the data model plans),
  instead of hundreds of GB of annotation rows and an ontology per intermediate
  snapshot.
- A run of the world model names the store it read by its row; the reader resolves
  the row to its folder and verifies the folder against the manifest sha256 the row
  holds. A store that was moved or changed is refused, never read.
- A rebuild of the same snapshots by another job is another store, with another
  manifest and the same content digest; the loader reports the stores it repeats.
- A change to any builder file makes every store it built unloadable at the new
  revision: stores are rebuilt with each deploy that changes the builder.
- Nothing is fitted or read on labels here: the loader declares what the cluster
  built and refuses what the marks forbid.
