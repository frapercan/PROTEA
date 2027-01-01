A tier move is a different grain, named rather than left unattributed
====================================================================

Status
------

Accepted. 2026-12-30, by the author's word on the class, given after the pre-flight below
was reported to him. He had approved ADR-D77 and asked, in the same breath, that the
failure review list be attacked before any heavy computation was launched; this record is
what attacking it found, and both vocabularies go into one build rather than two.

Context
-------

With ADR-D77 taking the curated withdrawals out of the failure review list, **54.3 % of it
is one gate**: ``evidence_upgrade`` and ``evidence_downgrade``, which no instrument rule
reaches because every one of them is gated on ``event in _CHANGES`` = {gain, loss}. The
built store ``4ed61ca5`` puts them at **42,294,856 pairs over the four axes**, 24,329,103
on the training population and 17,965,753 on the reading one, **100 % ``unattributed`` and
100 % rule 15**, with no exception on either count. 70 % are upgrades.

A tier move is emitted when a statement is held at both ends while the highest tier
supporting it changes (tiers: truth, curated, phylogenetic, electronic, no data). The
obvious reading is that a rule is missing. It is not what the store says.

What the measurement found
--------------------------

**They are at a different grain from every other row of the table.**
``knowledge_presence.events.tier_events`` is called once per protein, *outside* the
per-channel loop, and labels its row with the statement's best channel at the later end
rather than with the channel that observed the change. The joint table settles it with no
room for interpretation: ``channels`` is **1 for all 42,294,856** of them, where a gain
transition draws up to six. One row per (protein, term), never a committee.

**The cause is always on another row.** A tier move means some channel's closed set for
that term changed, and ``group_events`` emits a gain or a loss per channel, so the move
should already be reported and attributed elsewhere in the same step. Probed with the
deployed code, copying the loop of ``attribute.attributed_steps`` rather than
reimplementing it, over the **six densest and the six sparsest steps** of the axis and six
slices, **31,458 tier moves**:

* **99.97 %** have a gain or a loss of the same (protein, term) at the same step, emitted
  by the very channel whose tier moved;
* **99.95 %** have one that the rules explain, naming a cause;
* 0.02 % (5 cases) have one that is itself unattributed or unresolved, which is another
  gap's residue and not this one's;
* 0.03 % (10 cases) have none at all.

The two ends of the density distribution were probed on purpose. Reading only the dense
steps would have been the same mistake this record's predecessor had to withdraw twice: a
subset described as the whole. The dense steps give 99.98 % and the sparse ones 99.48 %.

**Every one of the 10 is one phenomenon.** All are upgrades to truth, and the term is
always ``GO:0003674``, ``GO:0005488`` or ``GO:0005515`` and nothing else, which is exactly
``Graph.binding`` = the ancestors of ``GO:0005515``. A gain is emitted from
``target_state``, which applies the platform truth's binding rule (decision 21) and drops a
propagated binding-only molecular-function term; ``tier_events`` reads the raw closed set
and does not. The residue is that inconsistency between the two, in full, with nothing left
over.

**Read wider, the shape holds and one word of it does not.** The probe was run again on
2027-01-01 at revision ``3a0db0f1``, over ten releases and forty accession-ordered slices:
72,759 tier moves against the 31,458 above. Every one of them is still given
``statement:tier_move`` by rule 1. 99.95 % still have the presence change emitted by the very
channel whose tier moved, four have it from another channel, 99.90 % have one the rules
explain, and 30 stand alone. Those 30 are still one phenomenon and the one named above: every
term inside ``Graph.binding``, every aspect molecular function, every case an upgrade. But
three of them end at ``phylogenetic`` and not at truth, so "all are upgrades to truth"
describes the probe above rather than the phenomenon, and whatever drops the propagated
binding-only term is applied on more than the truth side. The smaller probe's figures hold to
two digits and not to three, which is what a prefix of the accession order buys and what it
does not.

Decision
--------

Name them ``statement:tier_move``, in a **statement** family of its own, given by **rule
1**.

**A family of its own, because the row is not a verdict on a cause.** The cause of a tier
move is whatever the gain or loss on the other row was given, and a rule cannot read it
from here: :class:`EventInputs` holds one event and never its neighbours. A class that
guessed instrument or world would be stating a cause this row does not carry. The family
says what the row is instead, so a reading that splits instrument from world gets a third
bucket that is neither rather than a share it was never entitled to. ``FAMILIES`` is
derived from ``PRIMARY_CLASSES``, so the new family appears with the class and nothing
declares it twice.

**Rule 1, and no renumbering.** Rule 1 already held ``censored``, the other event kind
whose row carries no verdict: a channel unobserved at both ends says nothing about the
term, and a tier move says it at another grain. One rule for both costs rule 1 its name,
which becomes ``event_kind``, and it is the only rule that decides on the kind of event
alone. The alternative, a sixteenth rule before ``otherwise``, would move ``otherwise``
from 15 to 16, and **rule 15 is the number every reading of the review list so far cites**,
in the diary and in ADR-D77. ADR-D77 declined that renumbering for a smaller reason; the
reason here is larger.

**It does not close the inconsistency it found.** The 10 cases are a real disagreement
between ``tier_events`` and ``group_events`` about the binding rule, and this record names
it rather than fixing it: the fix belongs where decision 21 is applied, not in the
attribution rules, and it is worth 10 cases in 31,458.

What the platform holds
-----------------------

``protea.core.observation_model.rules``: ``statement:tier_move`` in ``PRIMARY_CLASSES``,
``_TIER_MOVES`` beside ``_CHANGES``, and ``RuleRow(1, "event_kind", ("censored",
"statement:tier_move"), _event_kind)``.

``protea.core.observation_model.shares`` gains the grain this record found, because the
reader of ADR-D77 could not have caught it: ``attribution_counts`` holds two grains in one
file, and no column of it distinguishes them. So ``statement`` is a grain beside
``channel`` and ``transition``; ``classes_per_channel`` **refuses** a tier move and names
``tier_moves`` instead; ``tier_moves`` refuses a channel event the other way; and a
:class:`Reading` of statements cannot be added to one of channel verdicts, since the unit
differs as well as the grain. ``STATEMENT_GRAIN_EVENTS`` is named rather than derived, and
a test says so: an event added at this grain has to be added to that set too, and only a
table of their own removes the need for it.

``channels_per_transition`` now returns a fourth number, **the cells whose agreement is
trivial**: a cell every one of whose transitions drew exactly one channel agrees whenever
``pairs == transitions``, which the statement-grain rows satisfy by construction. On
``4ed61ca5`` that is **2,503 cells of the reading population and 3,109 of the training
one**, against 0 disagreeing. The check reports its own strength rather than counting those
as checks passed, which is what the earlier "0 cells disagree" quietly did.

What the tests had to say
-------------------------

Two end-to-end tests failed on the first whole run, and neither was an expectation to
refresh without thinking.

**The manifest's rule table is pinned, and it caught the rename.**
``test_the_rule_order_effect_is_reported`` holds rule 1's recorded row literally. It is
updated, and the last rule is now pinned beside it, so a future change that renumbers
``otherwise`` fails a test that says why that number matters.

**The scenario has nothing left to review.** With the curated retraction named by ADR-D77
and the tier moves named here, the end-to-end scenario's ``unattributed_pairs`` and
``unresolved_pairs`` are both **0**, where the test asserted one was positive. That is the
result and not a defect: every event kind the scenario exercises is now named. But an empty
list agreeing with an empty table proves only that both are empty, so the review list's own
mechanism is tested with content of its own instead, on a flicker, which matches no rule of
the table and never will. Four event kinds can still reach the list (a flicker, a
relation-class change outside a format seam, a truth loss with no cause and a ``no_data``
gain), so invariant 45 is not left vacuous by this change.

Consequences
------------

The review list loses the whole of this gate. The projection is exact, since the
reclassified rows are identified by the ``event``, ``group`` and ``cause`` columns the
store already carries, and taken with ADR-D77 it is most of the list:

.. list-table::
   :header-rows: 1

   * - population
     - tier moves
     - of all its ``unattributed`` pairs
     - review list before
     - after both records
   * - reading (``swissprot_same_sequence``)
     - 17,965,753
     - 78.9 %
     - 22,783,922
     - **127,244 (0.56 %)**
   * - training (``at_risk``)
     - 24,329,103
     - 57.8 %
     - 44,828,618
     - **2,933,962 (6.54 %)**

What is left is not a diffuse residue either. On the reading population **90.3 % of it is
the ``no_data`` channel** (73,658 losses and 41,288 gains). The remaining 12,298 are two
things and not one: 8,424 relation-class changes, and **3,874 curated losses whose cause is
``negation``**, a curated statement withdrawn because it was negated rather than because an
uncorroborated inference was dropped. ADR-D77's rule does not claim that cause, and this
record does not either, so those pairs stay on the list under a name of their own rather
than under this gate. On the training population **94.1 % is the signature-channel
``unresolved``**
flagged ``sequence_unknown``, which the reading of 2026-12-29 characterised as an
acquisition gap and which that population does not have at all, having a known and
unchanged sequence by construction.

**The gain and loss shares do not move at all**, on either population or either grain,
because a tier move is neither: the figures of ADR-D77 and of the instrument share stand
untouched, and that is the test this change had to pass.

**The store must be rebuilt, and is not rebuilt here**, for the same reason ADR-D77 gives:
``rules.py`` is in the builder closure. Both vocabulary changes ride in one build of about
twelve hours rather than in two.

**The projection was checked against the store built from this record, and both figures are
exact.** ``af2ce3b0``, built at revision ``4c732eee`` with this record's vocabulary and
ADR-D77's, reports a review list of 127,244 channel verdicts on the reading population and
2,933,962 on the training one, to the unit. The gain and loss pairs are unchanged from
``4ed61ca5`` in all four population-and-direction cells, which is the test this change had to
pass. The grain this record found also reached the review record itself, which was reporting
the tier moves as channel verdicts and dividing every class of a cell by an ``n`` that counted
neither grain; it now reports the two as separate cells, and at cut 211 on the training
population the channel grain holds 69,849,651 verdicts and the statement grain 7,814,689,
summing to the 77,664,340 rows the one file holds.
