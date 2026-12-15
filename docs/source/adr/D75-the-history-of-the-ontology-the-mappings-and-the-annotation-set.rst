ADR-D75: The history of the ontology, the mappings and the annotation set
=========================================================================

:Status: Proposed (2026-12-15). The author decided the questions this record answers
         with the addendum on the history of the ontology and of the annotation set:
         a new record citing ADR-D74 (decision B9, settled as decision 6 of the
         knowledge-state data model was), the relation kept out of the presence key in
         a side table (B7 (c)), and every side table delivered to the development
         platform with a disk check before each delivery (B8 (b)). The text waits for
         his reading.
:Date: 2026-12-15
:Author: Francisco Miguel Perez Canales
:Phase: the world model's data model, version 2: the declared sets and the record
:Depends on: ADR-D74 (the knowledge presence store is a declared set), ADR-D58 (every
             entity carries a short and a long descriptor), ADR-D59 (the corpus at a cut
             is a photo), ADR-D60 (file stages built on a cluster, loaded by their
             manifest)

Context: three more stores, built where the presence store is
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

ADR-D74 declared the knowledge presence store: GAF presence as the truth of the world
model, one bit per snapshot, built on a cluster and named by its manifest's sha256. Version
2 of the knowledge-state data model keeps what the presence store let slip. GO's ontology
changes between releases, and its mappings (``external2go``, the GO_REF catalogue) change
what an electronic row asserts; the UniProt entries change what is known of a protein
outside GO; and the instruments that observe the knowledge (curation, mappings, ontology
edits, format seams) leave transitions that are not changes of knowledge. Three stores hold
them, each built on the cluster from public sources and named by its manifest's sha256:

- the **ontology history store** (``protea.core.ontology_history``): every fact of the
  ontology and of GO's published mappings at every GO release paired with a snapshot, with
  one presence bit per release, the events of every step between two releases, the truth
  view checked per release, and the declared tables it read (the mapping-file renames, the
  GO_REF renumbering, the mapping-source changes and the ontology format seams), each copied
  into the store as a file whose sha256 its manifest records;
- the **protein facts store** (``protea.core.protein_facts``): the facts of every Swiss-Prot
  entry at every paired UniProt release, and those of the members outside Swiss-Prot seen
  through their own GAF rows;
- the **observation store** (``protea.core.observation_model``, its builder still to land):
  the transitions of a presence store attributed to the instrument that observed them,
  read with the events of an ontology history store.

The presence store itself gains, in its format 2, side tables keyed by the annotation key,
a photo companion per snapshot and an any-row record, and the join keys of its snapshots
into the two history stores (the addendum's section 4.4). None of this is loaded into the
database row by row: every reader runs on the stores' files. What the platform must hold
is again the declaration: which store a run read, of which mark, from which sources, built
by which code, and where the files are.

Decision
~~~~~~~~

1. **Each store is a declared set, one row per store.** ``ontology_history_set``,
   ``protein_facts_set`` and ``observation_set`` each meet the four criteria of
   ``scripts/check_sets.py`` and enter its ``EXPECTED`` table: a foreign key to the loaded
   photo of the store's mark (and, for an observation store, to the presence store it
   attributes and the ontology history store it read); ADR-D58's two descriptors, derived
   from the manifest; the store's folder by URI with the digest of its content files'
   record and the manifest by URI with its sha256, the folder's name; and the platform job
   with the loader's revision beside the builder's revision, files and cluster job. Each
   row records the store's format and bytes and its own counts; an ontology history row
   records the sha256 of every declared table the store copied.

2. **The stores are the deploy's** (invariant 28, as ADR-D74 decided for the presence
   store). Each loader compares the builder files the manifest records with the running
   revision's closure of the kind's builder, both ways and byte for byte, and refuses a
   store built by other code; the declared tables an ontology history store copied must
   be the running revision's files. Every refusal comes before anything is written. A
   store of the observation model is refused by every revision that does not hold its
   builder: it is rebuilt at the deploy revision, never loaded.

3. **Nothing after the mark.** A store's mark is at or before the platform's and is the
   loaded photo the row names. The ontology history loader refuses a release that pairs a
   snapshot after the mark, a release that pairs no snapshot, a release after the one that
   pairs the mark, and a loaded photo the store pairs with another GO release than its
   ontology's (by its date and, where the loaded ontology records its obo sha256, by the
   release's truth-view file: go-basic where the folder holds one, else go.obo). The protein facts
   loader refuses snapshots out of order or after the mark, a release paired after its
   snapshot, a UniProt release at or after the ceiling, a UniProt release no snapshot pairs
   (so every release it holds is checked), another build id, and photos that are not the
   loaded ones.

4. **A presence snapshot names what it was read from.** ``knowledge_presence_snapshot``
   gains the store's format; a snapshot of format 2 names its photo companion's manifest
   and its any-row record by sha256 (a check ties both to the format). A store of format 2
   built from a list that names the two history stores records, in ``snapshots.parquet``,
   each snapshot's ordinal on the GO axis of the ontology history store with its GO
   release's go.obo sha256 (``obo_sha256`` stays the truth view's file, go-basic where the
   folder holds one), and its ordinal on the UniProt axis of the protein facts store; its
   manifest and its build id name both stores. The builder verifies each link (the release
   that pairs the snapshot holds the very obo file it was built with, and the UniProt
   release and archive are the snapshot's), the loader declares the store only after both
   history stores, names them on its row by foreign key, and checks every ordinal and
   go.obo sha256 against their records again. A store that names neither carries no
   ordinal; the addendum's section 4.4 asks every version-2 store to be linked, so the
   loader declares an unlinked one as such (in its result and its row's description) and
   the job that builds a store that must be linked checks the list's two keys first. A view
   at an earlier mark that names the same stores records the same ordinals (invariant 7).
   An observation store is declared only with the ontology history store its presence
   store is linked to, at the same mark: attribution reads the instance's own GO axis.

5. **Every file goes to the development platform, with a disk check before each delivery**
   (decision B8 (b)). A loader puts the files the artifact store does not hold with the same
   bytes, and a reader fetches a store held on MinIO into a local copy once per manifest;
   before either writes a byte, the copies it would land are refused when they would leave
   less than the declared floor free on a disk (100 GiB unless the node declares another),
   which a row's recorded bytes make possible before the fetch.

6. **The names wait for their release.** The three tables and their loaders wait in the
   semantic model's allowance for the three concepts proposed for them,
   ``ontology_history_store``, ``protein_facts_store`` and ``observation_store``, which
   enter the model in one names release after the version-2 train, as ADR-D74's did.

Consequences
~~~~~~~~~~~~

- The development database grows by three tables of a few rows and two columns on the
  presence store's row and six on its snapshots; the artifact store grows by the stores'
  files (the addendum's sections 2.8, 3.4, 4.5 and 5.3 size them), each delivery
  refused when it would cross the disk floor.
- A run of the world model names every store it read by its row, and the presence row
  names the history stores its ordinals point into: a join between the three axes is a
  join of declared rows, never a guess from dates.
- A change to any builder file or declared table makes every store it built unloadable
  and unreadable at the new revision, as ADR-D74 states for the presence store: the
  version-2 stores are built at the revision that is deployed.
- The observation store's files and manifest keys are fixed here (the addendum's section
  6.5) before its builder lands; the landing that adds the builder keeps them or changes
  the loader with them.
- Nothing is fitted or read on labels here: the loaders declare what the cluster built and
  refuse what the marks forbid.
