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
``4ed61ca5`` (mark 211), it holds **4,681 cells**, which is the sum of the four cuts'
lists and not one list of that size: 749 at cut 160, 1,057 at 177, 1,325 at 194 and
1,550 at 211, the later ones containing the earlier steps again. Their pairs sum
*exactly* to the declared totals at all four cuts, so it is every failing cell and not a
sample, and the ``own_axis`` frame it does not cover turns out to have nothing to cover:
those 2,607,986 pairs are all ``instrument:ontology``, one class and one cell, every one
of them a truth gain.

It resolves to three causes and a 0.37 % tail:

* **54.3 %** evidence tier events, which no rule reaches because every instrument
  rule is gated on ``event in _CHANGES``;
* **39.2 %** curated losses, 17,570,679 pairs, at every step of every axis;
* **6.2 %** signature-channel ``unresolved``, flagged ``sequence_unknown`` in 100 %
  of cases and **absent entirely** from the population every reading is read on,
  because that population has a known and unchanged sequence by construction.

The second is one phenomenon with one description, and the store already carries all
of it. ``cause`` is ``retraction`` in 99.97 %, 17,565,553 pairs over 11,116 rows, beside
4,759 pairs of ``negation`` and 367 of ``sequence_changed`` that this class does not
take; **94.70 %** carry the
``bulk_retraction`` flag; each row names an assigner and an evidence code; three
model-organism databases carry 74.5 % of it (MGI 45.56 %, RGD 20.58 %, TAIR 8.31 %);
and the codes are exactly ``CURATED_CODES`` and nothing else, led by ISO 69.15 %, RCA
9.40 %, ISS 8.95 % and ISM 6.89 %. **No experimental code appears at all**, which the
platform states in its own words: curated inference is "never truth, none of them is
a measurement". A removal in bulk is not by itself an error signal: the team that
maintains the Gene Ontology annotations inside UniProt, describing dated releases in
which large numbers of annotations went at once, states that such changes "do not
necessarily imply that previous annotations were incorrect" :cite:`huntley2014`. One
grain up the consortium obsoletes a term created from an article that was later
retracted, when no other evidence supports it :cite:`goconsortium2023`; there the
evidence behind the claim had failed.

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
  at this step in 10.61 %, sat in it at both ends in 2.56 %, and **entered it at the very
  step the curated channel withdrew it in 0.02 %**, 52 cases. That fourth cell is the
  only one where a measurement arrived to replace the inference, and it is named here
  because a table of three cells summing to 99.98 % reads like a table of all of them.
* **After the withdrawal no channel holds the term at all in 92.21 %** of cases.

**Those four shares are properties of this window and not rates.** Read wider, over ten
releases and forty slices rather than three and six, the same probe gives 245,022
withdrawals and moves every one of them: the committee share 10.61 % to **21.08 %**,
never-in-truth 86.81 % to 78.66 %, both-ends 2.56 % to 0.25 %, and held-by-nothing
92.21 % to **98.97 %**. The mixture is why. Per release the committee share runs from
0.18 % to 26.49 % on the six releases either probe reads more than a thousand of, and
release 175 alone carries 47.6 % of the reading above at 0.18 % while release 148 carries
42.4 % at 23.79 %: a pooled 10.61 % is the average of two releases that disagree by a
factor of 132, and release 175 appears in no other probe. Depth is not the driver, which
the same release read twice shows: release 148 moves 23.79 % to 24.03 % when its sample
nearly doubles from six slices to forty. The figures below are this window's, and the
record no longer offers them as the phenomenon's. The paragraph that followed this one
said the wider reading strengthened the share the decision rests on; the whole axis has
since been read and it does not, which the next paragraphs state.

**The whole axis has been read.** All 85 steps and all 373 slices of cut 211,
**4,848,574 curated retraction losses of the training population**, 6.17 hours, in a run a
power cut interrupted at slice 279 and a resume finished from its per-slice checkpoint. Every
figure in this paragraph and the four that follow it is the training population's, which this
record did not say when it first wrote them and which the reading below makes necessary.
Against the window above the committee share goes 10.61 % to **9.70 %**, never-in-truth
86.81 % to 82.08 %, both-ends 2.56 % to **7.82 %**, the fourth cell 0.02 % to **0.41 %**,
and held-by-nothing 92.21 % to **75.78 %**.

**That last move corrects this record's own amendment, which over-claimed.** The amendment
above named the three-release figures as properties of a window and then offered the
ten-release 98.97 % as a confirmation of the direction. The whole axis gives 75.78 %, so the
98.97 % was a property of ten releases exactly as the 92.21 % was a property of three, and
the share the decision rests on sits **sixteen points below the figure this record quotes
and twenty-three below the one offered to strengthen it**. A wider window is not a whole one,
and reading one as the other is the same mistake in a larger size.

**Read whole, the outcome has four cases and not two.** After a curated inference is
withdrawn:

.. list-table::
   :header-rows: 1
   :widths: 46 18 18 18

   * - what holds the term afterwards
     - pairs
     - share
     - reading
   * - nothing at all
     - 3,674,189
     - 75.78 %
     - the statement is gone
   * - ``no_data`` alone, which asserts nothing
     - 902
     - 0.02 %
     - the statement is gone
   * - automatic inference only
     - 774,541
     - 15.97 %
     - **the statement survives as inference**
   * - a measurement, with or without others
     - 398,942
     - 8.23 %
     - the statement was measured

The four sum to 4,848,574 exactly. The last arrives twice from tables that share no counter:
the truth set holds the term at the later end in 379,129 + 19,813 = 398,942, and ``truth`` is
among the holders afterwards in 398,942. So in about one withdrawal in twelve the statement
did not leave the world at all, because the curated channel dropped an inference a measurement
already carried. **This is the refinement this record defers below**, and the probe reaches it
even though the store does not, because the probe reads the truth group's state at both ends
while ``EventInputs`` does not carry it.

**The third case is a category and not a rounding of the other two, and the reason is this
thesis's own.** A term that only ``phylogenetic``, ``orthology_electronic``,
``signature_electronic`` or ``reviewed_field_electronic`` still asserts is a term the
annotation database still carries, so counting it as gone understates what a reader querying
that database would find. And what carries it is an automatic inference, so counting it as
held lets a prediction count as knowledge, which is the one equation this model exists to
refuse: ``CHANNELS`` separates ``truth`` from those four precisely because a measurement and
an inference are not the same event. Either collapse flatters or starves the same 774,541
pairs. The positive statement is shorter than both: **after this kind of withdrawal the
statement survives only as inference in 15.97 % of cases**, which is the state our own
predictions are in, and a reading that cannot name it cannot measure a prediction against a
database that contains predictions.

This does not reopen the class. A withdrawal whose term survives only as inference is still
the curated channel withdrawing its own inference, which is what the class names and why it
sits in the world family. What the four cases change is what a reader may conclude from the
class: the strong reading, that the statement went, holds for 75.80 % and not for the 91.77 %
that the first two cases plus the third would give, nor for the 92.21 % this record first
quoted from three releases.

**And the pooled share is a composition, not a rate.** Five releases carry 75.36 % of every
withdrawal on the axis: 148 with 33.89 % of the mass at a committee share of 24.01 %, 175 with
21.47 % at 0.25 %, 156 with 9.29 % at 0.42 %, 146 with 7.06 % at 0.16 %, and 205 with 3.65 %
at 5.67 %. Over the 83 releases carrying at least a thousand withdrawals the median is
**3.74 %** and the unweighted mean 5.90 %, against the mass-weighted 9.70 %. So *of all
curated withdrawals on this axis, 9.7 % coincide with a truth loss* is true, and *a curated
withdrawal coincides with a truth loss 9.7 % of the time* is false: the release in the middle
is at 3.74 %, and the spread runs from 0.16 % to 27.26 %. **One release carries three
quarters of the level as well as a third of the mass**: remove 148 and the committee share of
the remaining 3,205,424 withdrawals is **2.3566 %**, below the median of its own releases. This
probe names a step by the release it starts at, so 148 is the step from GOA 2015-11-10 to GOA
2015-12-08, which the built store indexes by its later end as 149; read as the end it would
name the wrong month. The 9.70 % is that release and a
background of about two and a third per cent.

**These shares have stopped moving, and that is checkable rather than assumed.** Over the
closing forty slices the committee share travelled 0.72 points, never-in-truth 0.37,
both-ends 0.84 and held-by-nothing 1.93. The last is the widest and is the one to re-read
first if the axis is ever extended. The series behind these numbers is
``cargas/observation-probes/committee-the-whole-axis-20270102T052154.jsonl``, one record per
slice, and ``scripts/analysis/whether_a_share_has_settled.py`` reads it.

**Every figure above answers for the training population, and the reading population
answers differently.** The probe that wrote them discarded the population the measurement
contract states its figures on, which each event it read already carried. It now counts each
withdrawal into the populations it belongs to and a second whole-axis pass of 2027-01-02,
``cargas/observation-probes/committee-both-populations-20270102T132938.jsonl``, reports both.
That pass reproduces the one above **exactly on all 373 slices and all five counters it
writes**, so the reading population is added beside the training one and nothing about the
training one moved.

.. list-table:: What is left after a curated inference is withdrawn, by population
   :header-rows: 1
   :widths: 40 30 30

   * - after the withdrawal
     - training, of 4,848,574
     - reading, of 1,400,703
   * - nothing at all
     - 3,674,189 (75.78 %)
     - 568,321 (40.57 %)
   * - ``no_data`` alone, which asserts nothing
     - 902 (0.02 %)
     - 470 (0.03 %)
   * - automatic inference only
     - 774,541 (15.97 %)
     - 534,927 (38.19 %)
   * - a measurement: the truth channel holds it
     - 398,942 (8.23 %)
     - 296,985 (21.20 %)

The committee share is **9.70 %** on the training population and **1.40 %** on the reading one,
and the truth channel holds the term at both ends in 7.82 % against 20.14 %. Both columns sum
to their own total exactly and the fourth row of each reconciles with the truth-set table
through a counter the two do not share. They are not summed, neither is a share of the other,
and neither corrects the other: they answer different questions about protein sets that overlap
and are not nested.

**The reading population's committee share is the one figure here that no release dominates.**
Release 148 is 4,402 withdrawals of the reading population against its 1,643,150 at risk, 0.27 %
of its at-risk size where the axis as a whole is 28.89 %, so removing it moves the reading
population's share from 1.4049 % to 1.3961 %, a hundredth of a point, against the training
population's fall from 9.6964 % to 2.3566 %. Release 138 does the same at smaller scale, 16.54 %
committee at 6.08 % presence. The two together are 35.46 % of the training mass and 0.65 % of
the reading mass. Over the closing forty slices the reading population's committee share
travelled **0.15 points**, the steadiest figure this record carries; its other three shares
travelled 1.02, 0.81 and 2.37, comparable to the training population's 0.37, 0.84 and 1.93, and
at slice 163 of the same run they were still travelling 14.62, 16.69 and 7.69, which is why
nothing was said about them until the pass closed.

**Release 148 is an ordinary step by every declared instrument measure, which rules out the
obvious explanation.** ``step_instrument_state.parquet`` records what the instrument did at each
step, and the step the probe calls 148 carries 166 named blocks against a median of 182 over the
85 steps of instance 211, 11 bulk retractions, 15 ontology bulk changes and 3 mapping bulk
changes. It is not among the six steps with the most named blocks, which that table indexes by
their later end as 211, 180, 205, 181, 192 and 140, the probe's 210, 179, 204, 180, 191 and 139.
Whatever concentrates a third of the axis's curated withdrawals there, it is not a declared
instrument event of that step.

**The built store concentrates the same step, by a different grain and a different code path.**
``attribution_joint_counts.parquet`` counts transitions rather than pairs and all losses rather
than curated withdrawals, and on instance 211's cut axis it makes that step the densest of the
85: 3,019,170 loss transitions of the training population, 10.98 % of the axis, against
245,673 of the reading population, **8.14 %** where the axis as a whole is 64.49 %. Two tables
built by different code, counting different things, agree that this step is both the largest and
the one the reading population is least present in.

Why it is an outlier in both directions at once is still not known. Diagnosing it wants a pass
that keeps the assigner, the evidence code and the taxon, which this probe does not.

The 10.61 % appears twice, independently: as the committee figure and as the
truth-set transition. The built store agrees with both, but the two shares it gives are
read at different grains and the word "of them" this record used for them was wrong.
Withdrawals are **19.52 %** of the training population's losses: 17,565,553 curated
retraction loss pairs that no rule explains, out of 89,970,088 loss pairs, at the channel
grain over ``attribution_counts.parquet``. ``unattributed+world`` committees are
**2.29 %**: 1,979,099 of 86,515,576 loss transitions, at the transition grain over
``attribution_joint_counts.parquet``. The second is not a share of the first's
denominator, so 10.61 % x 19.52 % = 2.07 % is not commensurable with 2.29 % and the
0.22-point gap between them was read across a grain boundary. Brought to one denominator
the gap is 0.13 points either way: 2.20 % against 2.07 % on loss pairs, or 2.29 % against
10.61 % x 20.30 % = 2.15 % on loss transitions. Nor can the withdrawal set be named at the
transition grain at all, because ``attribution_joint_counts.parquet`` carries no ``group``,
``cause`` or ``primary_class`` column, so the two factors of that product cannot be brought
to one grain in this store by any reading. What survives the correction is what the
comparison was for: the direction and the order of magnitude, three steps against
eighty-five. The arithmetic itself it cannot settle, and this record no longer claims it
does.

So the statement does **not** survive, in every reading of it taken so far. It goes
unreplaced in 92.21 % of this window and 98.97 % of the wider one, and in 86.8 % of cases
here no measurement had ever corroborated it. It is not gone in all of them: the 52 cases
of the fourth cell are a withdrawal a measurement arrived to replace, which is a
withdrawal working as it should and not a failure of the class.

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

Rules 2, 3, 4 and 7 still win where they match: **112,480 of 17,683,159 pairs, 0.64 %**,
with ``instrument:ontology_rule`` 67,746 pairs, ``instrument:identity`` 24,091 and
``instrument:scope`` 20,643. That is counted by ``primary_class`` over the rows of
``attribution_counts.parquet`` whose ``frame`` is ``cut_axis`` rather than ``own_axis``, the
column's only two values, whose ``population`` is ``at_risk``, the training population, and
whose ``group`` is ``curated`` and ``event`` is ``loss``, and the pairs are summed over the
four values of ``instance``, which are the cut points 160, 177, 194 and 211 and not four
axes, so a step inside more than one cut is counted once per cut. Every clause of that
filter earns its place. Pairs and not proteins, because the table holds a ``proteins`` count
per row and no accession at all: one class's rows span steps, aspects and causes, the same
step returns at every later cut, and ``instrument:scope`` shows what that does, 250, 250,
249 and 246 proteins for the single step 140 to 141 at cuts 160, 177, 194 and 211. Summing
that column bounds the distinct proteins from above and does not count them, and the store
carries nothing a distinct count could be derived from.
Rule 2 wins none of these, every ``instrument:ontology`` pair in this store being a truth
gain on the own axis; on the reading population only rule 7 fires at all, 20,494 pairs of
4,715,293, 0.43 %; and counted by cause rather than by class the same rules give 67,741
and 23,803, which leave out the 5 ontology-rule pairs whose ``cause`` is ``negation`` and
the 288 identity pairs whose cause is ``protein_left``. A class is not its largest cause.
``instrument:ontology_rule`` is the ontology's own history explaining the loss, a taxon
constraint added to the term or a ``gocheck_do_not_annotate`` subset, and taxon
constraints are formalised and checked in order to find the annotations that violate them
:cite:`deegan2010`.

No test asserts any of those counts, and none should: a measured figure is derived from
the store rather than pinned. What the tests pin is the order. One synthetic curated
retraction per rule, each asserting both the class and the ``first_rule`` that gave it,
holds rule 2 ahead of rule 12 on a loss whose ``cause`` is ``ontology``, rule 3 on
``protein_merged``, rule 4 on a scope step whose membership also went, and rule 7 on a
loss carrying an ontology rule event. The tier gate is pinned the same way and as
untouched, a curated ``evidence_upgrade`` or ``evidence_downgrade`` still resolving to
``statement:tier_move``: this change does not close that separate gap. It is a gap and
not a verdict on the ordering it would have to read. ``TIER`` has five levels: truth above
curated above phylogenetic above the three electronic groups, which share one level, above
``no_data``, the channel :doc:`ADR-D79 </adr/D79-an-absence-of-data-is-a-statement>` names.
That order is a modelling choice and not a measured fact: the assumption that experimental
annotations are of higher quality than electronic ones "has yet to be empirically
demonstrated" :cite:`gaudetprimer2017`, and for the non-experimental curated codes alone
(RCA, ISS, TAS, NAS, IC) a published measurement runs the other way, reliability 0.52 for
electronic against 0.33 for those :cite:`skunca2012`.

Consequences
------------

Projected onto the built store's own counts, losses. Every family the table holds is a
column, so each row sums to 100 %: ``unresolved`` is a family too, and a row of three
shares that sums to 98.98 % reads like a point gone missing rather than like a fourth
column left out. It is empty on the reading population because the signature channel's
``unresolved`` is absent there by construction, which is the same fact the 6.2 % above
reports.

.. list-table::
   :header-rows: 1

   * - population
     - instrument
     - world
     - unresolved
     - unattributed
   * - reading, before
     - 81.15 %
     - 10.03 %
     - none
     - 8.82 %
   * - reading, after
     - 81.15 %
     - 18.71 %
     - none
     - **0.14 %**
   * - training, before
     - 63.27 %
     - 16.06 %
     - 1.03 %
     - 19.65 %
   * - training, after
     - 63.27 %
     - 35.58 %
     - 1.03 %
     - **0.12 %**

The failure review list loses 39.2 % of its pairs on the training population and
20.6 % on the reading one, where the tier gate dominates what is left.

**The projection was checked against the store built from this decision, and all twelve
shares are exact.** Read with ``shares.classes_per_channel`` over ``af2ce3b0``, whose
vocabulary carries this class, the loss pairs give 81.1497 %, 18.7069 % and 0.1434 % on
the reading population and 63.2689 %, 35.5800 %, 1.0269 % and 0.1242 % on the training
one, each to the digits quoted above, against a denominator that did not move: 54,057,447
and 89,970,088 loss pairs in the store before and the store after. The instrument share
is exact in the strongest sense available, the same integer and not the same percentage,
43,867,433 and 56,923,049 pairs in both, so "it moves the instrument share by zero" is a
count and not a rounding.

**The store must be rebuilt, and is not rebuilt here.** ``rules.py`` is in the
builder closure, so invariant 28 refuses to load ``4ed61ca5`` against this revision:
it is rebuilt rather than reloaded, about twelve hours on the desktop. The figures
above are a projection over the existing counts, exact because the reclassified rows
are identified by columns the store already carries, and they are not a substitute for
the rebuild.

**What this does not do.** It does not distinguish the withdrawals that measurement never
corroborated from the ones it did. That split needs the truth group's state at both ends,
which ``EventInputs`` does not hold and which the assembler would have to fill. It is a
refinement of this class, not a reason to delay it, and the figures to judge it by are in
this record.

**Its size is now measured, which it was not when this was written.** The class still does
not carry the split, but the probe does, because it reads the truth state at both ends
directly. On the whole axis a measurement holds the term after the withdrawal in **8.23 %**
of 4,848,574 cases, 398,942 of them, against the 2.56 % this paragraph first quoted from a
three-release window. So the refinement is worth about one withdrawal in twelve rather than
one in thirty-nine, and an assembler that fills the truth state at both ends would separate
398,942 cases rather than the roughly 124,000 that the window's share projects onto the
same axis.
