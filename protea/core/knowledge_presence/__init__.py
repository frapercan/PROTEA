"""The knowledge presence store: every annotation key's presence at every snapshot.

A store at mark ``m`` holds, for every key ever seen in the snapshots up to ``m`` (the
truth photos of the series and the lattice snapshots), one presence bit per snapshot,
with the members of every snapshot as runs, the snapshots themselves, the per-key row
support and the per-reference fan-out, under a manifest that hashes every file, every
source and every file of the builder (design sections 4 and 7.1). Dates enter nothing.

The modules, in the order a build reads them:

:mod:`.keys`
    the key (accession, GO id as written, code, ``NOT``, assigner, electronic kind) and
    its evidence group;
:mod:`.assigners`
    the declared assigner aliases (earliest-seen name canonical) and the continuity
    report;
:mod:`.ontology_files`
    a GO release read from its obo file, as the cluster reads it;
:mod:`.snapshots`
    the declared snapshot list resolved against each photo's manifest;
:mod:`.lattice`
    the three lookback snapshots of a cut, the declared bands and the eligible training
    snapshots;
:mod:`.spill`, :mod:`.reduce`, :mod:`.build`
    the passes: survey, spill by accession partition, reduce each partition, write;
:mod:`.manifest`
    the manifest, its sha256 as the folder's name, and the builder's files;
:mod:`.naming`, :mod:`.observation`, :mod:`.states`, :mod:`.events`, :mod:`.window`
    naming under one axis, the observation mask, closed states, the events of a pair
    on the cut axis and the gains of a pair in the window frame;
:mod:`.store`, :mod:`.read`
    a built store opened, and the reader over accession slices;
:mod:`.view`
    the instance views of a store, compared with builds at their cuts.

Nothing here imports the database layer: the store is built on the cluster
(``deploy/cluster/knowledge_presence.sh``) and read anywhere.
"""
