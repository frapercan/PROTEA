"""The ontology history store: every fact of every paired GO release, and its mappings.

The knowledge presence store records what was asserted about each protein at each GOA
release; this store records the instrument those assertions were read with, the Gene
Ontology itself and GO's published mappings, at the GO release each snapshot pairs with
(the design addendum on the history of the ontology and of the annotation set, sections 2
and 3; decisions B3 (a) and B4). It serves two roles on one axis, the GO release:

* **truth**: the truth view of every release (:mod:`.truth`), the platform's own
  projection of go-basic where GO published one and of the full go.obo before it, checked
  against go-basic wherever both share a data-version;
* **signal**: every fact in its own form (:mod:`.facts`, :mod:`.obo`, :mod:`.obograph`),
  relation semantics included, the events of every GO step (:mod:`.events`), bursts of
  text-kind events and named bulk events (:mod:`.bursts`), the published mappings and the
  GO_REF catalogue (:mod:`.mappings`).

The store is a file stage ``ontology-history/<mark>/<manifest sha256>/`` built on a cluster
by ``deploy/cluster/ontology_history.sh`` (:mod:`.build`), never loaded into the database.
Every file read is dated by its folder and its own date (:mod:`.dating`); declared tables
are files with their sha256 in the manifest (:mod:`.declared`); readers test only the bits
at or before the release they read (:mod:`.read`), and a view at a cut equals a build at
that cut (:mod:`.view`).

The package imports the standard library and ``pyarrow`` only, so it runs on a compute
node with the builder code alone.
"""
