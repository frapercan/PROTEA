"""Protein facts per paired UniProt release (knowledge-state data model addendum, section 5).

What the paired release says about each protein of a snapshot, beside what GOA asserts
about it: entry and sequence versions, existence, keywords, EC numbers, locations,
signatures, pathways and reactions, lineage, hosts, interaction partners, literature and
feature keys, the structure-derived ones included as their own families (decisions B6 (a)
and B14 (b)).

- :mod:`.families` declares the families, their codes and what each reads;
- :mod:`.flat_file` reads them from a Swiss-Prot flat file, and :mod:`.release_table`
  writes one release's table, both run by the secondary-accession pass of a photo
  (:mod:`protea.core.cut_photo.secondaries`);
- :mod:`.seen_through_gaf` reads the facts of the members outside Swiss-Prot from their
  own GAF rows;
- :mod:`.sources`, :mod:`.passes`, :mod:`.store`, :mod:`.files` and :mod:`.build` build the
  store of a mark, ``protein-facts/<mark>/<manifest sha256>/``, on a cluster
  (``deploy/cluster/protein_facts.sh``);
- :mod:`.read` reads it at a snapshot, and :mod:`.view` checks its instance views.

Invariants: 43, every paired flat file reproduced
(``tests/test_protein_facts_reproduce_every_paired_release.py``); 44, prefix and instance
view on the UniProt axis
(``tests/test_protein_facts_prefix_and_instance_view_on_the_uniprot_axis.py``).

Standard library and ``pyarrow`` only.
"""
