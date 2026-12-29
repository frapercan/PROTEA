A withdrawn curated inference is a world event, named rather than left unattributed
===================================================================================

Status
------

Accepted. 2026-12-29, by the author's word on the class entering the vocabulary. He
asked, in the same breath, that the failure review list be attacked before any heavy
computation is launched, so the store is still not rebuilt in this change: every
vocabulary change the list forces rides in one rebuild rather than in two of twelve
hours each. :doc:`ADR-D78 </adr/D78-a-tier-move-is-a-different-grain>` is what it forced,
and it is what the tier gate named here as untouched turned out to be.

Context
-------

The observation model lists every event its rules fail to explain, per cell, before
any reading. That list was generated with the store and had never been read. Read on
``4ed61ca5`` (mark 211), it holds **4,681 cells** whose pairs sum *exactly* to the
declared totals on all four axes, so it is every failing cell and not a sample, and
the ``own_axis`` frame it does not cover turns out to have nothing to cover: those
2,607,986 pairs are all ``instrument:ontology``.

It resolves to three causes and a 0.37 % tail:

* **54.3 %** evidence tier events, which no rule reaches because every instrument
  rule is gated on ``event in _CHANGES``;
* **39.2 %** curated losses, 17,570,679 pairs, at every step of every axis;
* **6.2 %** signature-channel ``unresolved``, flagged ``sequence_unknown`` in 100 %
  of cases and **absent entirely** from the population every reading is read on,
  because that population has a known and unchanged sequence by construction.

The second is one phenomenon with one description, and the store already carries all
of it. ``cause`` is ``retraction`` in 99.97 %; **94.70 %** carry the
``bulk_retraction`` flag; each row names an assigner and an evidence code; three
model-organism databases carry 74.5 % of it (MGI 45.56 %, RGD 20.58 %, TAIR 8.31 %);
and the codes are exactly ``CURATED_CODES`` and nothing else, led by ISO 69.15 %, RCA
9.40 %, ISS 8.95 % and ISM 6.89 %. **No experimental code appears at all**, which the
platform states in its own words: curated inference is "never truth, none of them is
a measurement".

Rule 12 already gives a curated *gain* a world class, ``world:new_assertion``. Its
retraction had none, and fell to rule 15 in all 11,365 of its rows. That asymmetry is
an omission in the table, not a position anyone argued for.

What was measured before naming it
----------------------------------

A first reading of the joint counts said the truth channel emitted nothing for these
transitions in 100.00 % of cases, and concluded that the statement survived the
withdrawal. **That was an artefact of the filter**, which selected committees whose
family mask is exactly ``{unattributed}`` and so excluded by construction every
transition where the truth channel had also spoken.

So the events were re-derived with the deployed code, copying the loop of
``attribute.attributed_steps`` rather than reimplementing it: **251,480 curated
retraction losses** over releases 148, 175 and 205 on cut 211, six slices of 373.

* The truth channel is in the same committee **10.61 %** of the time, not 0 %.
* The term was **never in the truth set at either end in 86.81 %** of cases, left it
  at this step in 10.61 %, and sat in it at both ends in 2.56 %.
* **After the withdrawal no channel holds the term at all in 92.21 %** of cases.

The 10.61 % appears twice, independently: as the committee figure and as the
truth-set transition. The two paths also reconcile with the built store, where
withdrawals are 19.52 % of the training population's losses and ``unattributed+world``
committees are 2.29 % of them, against 10.61 % x 19.52 % = 2.07 % here, three steps
against eighty-five.

So the statement does **not** survive. It disappears, and in 86.8 % of cases no
measurement had ever corroborated it.

Decision
--------

Name it ``world:withdrawn_inference``, in the **world** family, given by rule 12
beside the curated gain it is the symmetric case of.

The world family, not the instrument one, because the asserted statement really did
go: nothing about the apparatus moved, a curator took a claim back. Naming it there
is what makes the change defensible, because it moves the instrument share by
**zero**: on the population every reading is read on, the instrument share of losses
is 81.15 % before and 81.15 % after, and on the training population 63.27 % both
times. A class that absorbed a residual into the instrument side would have been
worth less for being worth more.

Four choices inside that, each measured rather than preferred.

**Rule 12, not a new rule at the end.** A sixteenth rule before ``_otherwise`` would
renumber ``otherwise`` and make ``first_rule`` in the new store incomparable with the
old one for no gain. Rule 12 is the curated channel's own rule and already holds the
gain.

**Guarded on ``merges_known``, because rule 14 comes after it.** A loss whose merges
are unknown may be the merge rather than the withdrawal, and stays ``unresolved``. The
guard is in rule 12 itself since first match wins; a test fails if it is removed.

**``retraction`` only, not ``negation``.** A negation is an assertion added, not a
statement taken back, and its 4,759 pairs stay listed.

**A coarse step that CONTAINS a declared scope seam is left alone.** The end-to-end
scenario caught this, not a reading: its one unattributed event is the same curated loss
at a coarse step carrying ``seam_inside_step``, where rules 4 and 5 stand down precisely
because the step's changes cannot be told apart from the seam's. A withdrawal cannot be
claimed where a scope change would look identical, so the guard reads both the event's
flags and the step's. It costs **0 pairs** in the built store, whose four axes have only
atomic steps, so the flag appears nowhere in the table at all; it is there for the lattice
stores that do carry coarse steps.

What the platform holds
-----------------------

``protea.core.observation_model.shares``, because nothing in the platform read the
attribution tables at all: every figure taken from an observation store so far, the ones in
this record included, came from scripts written beside it, which is how three readings in a
row went wrong the same way. A ``Reading`` carries the population, the grain and the unit it
was read at, and two of them refuse to be added unless all three agree; a committee is read
apart into its families rather than matched as a string; a population the table does not
hold is a refusal rather than an empty reading, because a silent zero reads like an answer;
and the families are passed in from the manifest's own vocabulary rather than imported, so a
store is read with the words IT recorded and not the running revision's. Read through it,
``4ed61ca5`` gives back every figure above, by a path that shares no code with the scripts
that first produced them, and reports **0 cells** whose two grains disagree on either
population.

``protea.core.observation_model.rules``: the class in ``PRIMARY_CLASSES``, declared by
``RuleRow(12, ...)``, given by ``_curated``. ``FAMILIES`` is derived from
``PRIMARY_CLASSES``, so the world family needed no edit, which is what that derivation
was for.

``A99999`` of the end-to-end scenario now carries matching rules ``(4, 12, 15)`` where it
carried ``(4, 15)``: rule 4 still gives the class and the extra match is recorded rather
than hidden, which is what invariant 45 asks for.

Rules 2, 3, 4 and 7 still win where they match, which is 0.67 % of curated losses in
the built store (``instrument:ontology_rule`` 67,741 pairs, ``instrument:identity``
23,803, ``instrument:scope`` 20,643). Tests pin each of those, and the tier gate is
pinned as untouched: this change does not close that separate gap.

Consequences
------------

Projected onto the built store's own counts, losses:

.. list-table::
   :header-rows: 1

   * - population
     - instrument
     - world
     - unattributed
   * - reading, before
     - 81.15 %
     - 10.03 %
     - 8.82 %
   * - reading, after
     - 81.15 %
     - 18.71 %
     - **0.14 %**
   * - training, before
     - 63.27 %
     - 16.06 %
     - 19.65 %
   * - training, after
     - 63.27 %
     - 35.58 %
     - **0.12 %**

The failure review list loses 39.2 % of its pairs on the training population and
20.6 % on the reading one, where the tier gate dominates what is left.

**The store must be rebuilt, and is not rebuilt here.** ``rules.py`` is in the
builder closure, so invariant 28 refuses to load ``4ed61ca5`` against this revision:
it is rebuilt rather than reloaded, about twelve hours on the desktop. The figures
above are a projection over the existing counts, exact because the reclassified rows
are identified by columns the store already carries, and they are not a substitute for
the rebuild.

**What this does not do.** It does not distinguish the 86.8 % of withdrawals that
measurement never corroborated from the 2.6 % it did. That split needs the truth
group's state at both ends, which ``EventInputs`` does not hold and which the
assembler would have to fill. It is a refinement of this class, not a reason to delay
it, and the figures to judge it by are in this record.
