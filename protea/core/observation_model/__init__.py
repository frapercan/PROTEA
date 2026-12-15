"""The observation model: what of each transition the world changed, and what the instrument.

The knowledge presence store records what was asserted about each protein at each GOA
release; the ontology history store records the Gene Ontology and its mappings at each
paired GO release. Between two snapshots, a gain or a loss can be a change of the world (a
new experiment, a retraction, a sequence revised) or of the instrument the world was read
with (an ontology edit, a mapping release, a format seam, a change of scope). This package
separates the two, deterministically and without fitting anything (the ontology and
annotation history addendum, section 6; decision B10 (a)):

* :mod:`.declared`: the instrument's declared history (rows I01 to I42, reporting only),
  the declared seams and the three declared arms of S12c, each with a canonical sha256;
* :mod:`.rules`: the attribution rule per transition, one primary class, flags and the
  bitmask of every rule that matches (6.2);
* :mod:`.inputs` and :mod:`.ontology_steps`: each event's inputs, read from the stores at or
  before its step's later snapshot (invariant 46);
* :mod:`.attribute`: the pass over every atomic step of an instance on its cut axis;
* :mod:`.graph_only`: the own-axis graph-only gains, each counted by the ontology event
  that caused it (invariant 33);
* :mod:`.instruments`: the instrument history measured per instance and each step's
  instrument state (6.1);
* :mod:`.seams`: the seam checks (6.3, invariant 47);
* :mod:`.tally`, :mod:`.reading`, :mod:`.files` and :mod:`.build`: the counts, one
  instance observed, the store's files and the cluster job's entry point.

Nothing here touches the scored truth: the evaluator's windows, the stored groundtruth and
invariant 9 are unchanged with and without an observation store (invariant 48). The
evidence group stays a signal: attribution reads it to choose the mechanism, and no class
or flag removes an event from the store, the population or the scored truth.

The package imports the standard library and ``pyarrow`` only, so it runs on a compute node
with the builder code alone.
"""
