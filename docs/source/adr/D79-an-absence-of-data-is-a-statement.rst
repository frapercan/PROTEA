An absence of data is a statement, and its channel had no rule
==============================================================

Status
------

Accepted. 2026-12-30, by the author's word. He approved attacking the ``no_data`` remainder
and asked first whether its losses coincide with real gains elsewhere in the step; the
measurement below says they do not, and that the question was the wrong one. Asked to
choose between one class in the **statement** family and two in **world**, he left the
choice to the recommendation, which is the two in **world** for the reason given under
Decision.

Context
-------

With ADR-D77 and ADR-D78 in force the failure review list fell from 44,828,618 pairs to
**2,933,962**, and what remains is two clean strata rather than a diffuse tail. On the
training population 94.1 % is ``unresolved`` on the signature channel, every row flagged
``sequence_unknown``: a domain match cannot be compared when the sequence at one end is
unknown, so that is the honest verdict and not a gap, and the channel does not appear at
all among the reading population's remainder. On the **reading population, 90.3 % of what
is left is one channel**: ``no_data``, 114,946 pairs of the 127,244, 73,658 losses against
41,290 gains.

``NO_DATA_CODE = "ND"`` is the one evidence code that reports an absence: a curator stating
that no biological data is available for an aspect. No rule reached any of them, and the
reason is structural rather than an oversight. Every channel has a rule of its own, and the
rule that hands out ``world:new_assertion`` and ``world:retraction`` opens with
``if x.group != "truth": return None``. The values a rule needs were already on the rows:
**``origin`` is ``new_assertion`` on 100 % of those gains and ``cause`` is ``retraction``
on 100 % of those losses**. ``no_data`` was simply the one channel that was never given a
rule.

What the measurement found
--------------------------

Probed with the deployed code over twenty steps in three density bands, **2,520 ND gains
and losses**, with the loop of ``attribute.attributed_steps`` copied rather than
reimplemented and each population tallied separately.

**Every ND statement sits on an aspect root.** 2,520 of 2,520, on ``GO:0005575``,
``GO:0008150`` or ``GO:0003674``, and not one on any other term.

**The co-location question has a negative answer, and it was the wrong question.** Only
5.08 % of ND losses have a gain of the same (protein, term) on a channel that measures
(2.63 % on the reading population), and 94.9 % have nothing anywhere in the aspect. The
reason is that the root does not move: the signature of case after case is ``t0
['no_data', X] | t1 [X]``. ND is one channel's hold on a root that several channels hold at
once, so withdrawing it leaves the root in place and there is no gain to find, because the
knowledge was already there. An ND gain's signature is ``t0 [] | t1 ['no_data']``: the
aspect entering with nothing known.

**What the root is left with decides what ND means**, and the honest answer is that it
depends on the step. Reading population, by band, with the band's share of the ND pairs:

.. list-table::
   :header-rows: 1
   :widths: 34 16 16 16 18

   * - What becomes of the aspect root
     - Ten densest, 57.8 %
     - Next ten, 15.1 %
     - Ten of the tail, 3.5 %
     - Weighted, 76.4 %
   * - ND beside a prediction alone
     - 76.1 %
     - 35.4 %
     - 64.8 %
     - **67.5 %**
   * - ND beside a measurement or a curated inference
     - 9.6 %
     - 32.7 %
     - 14.3 %
     - **14.4 %**
   * - the root's presence genuinely changes
     - 14.3 %
     - 32.0 %
     - 21.0 %
     - **18.1 %**

ND beside a prediction alone contradicts nothing: a prediction is not biological data, so a
curator declaring none while InterPro or an orthologue predicts something is being exact.
**ND added beside a measurement, the one direction GO's own rule forbids, is 1 case in
2,520.** The curators keep that rule.

The three bands were measured on purpose and they do not agree. The densest steps are
campaigns: 36.4 % of ND losses carry ``bulk_retraction`` and 30.2 % of gains carry
``campaign_block``. Outside a campaign the channel looks different, with about a third of
its events a real change of the root's presence. **Quoting the densest band's 76.1 % as the
figure would have been a conditional described as a whole**, which is the error this
project has made three times. 23.6 % of the ND pairs are in steps that were not measured.

Decision
--------

Name them ``world:no_data_declared`` for the gain and ``world:no_data_withdrawn`` for the
loss, both given by **rule 13**, which already read the channel that records a measurement
and now also reads the channel that records that there is none. The rule is renamed
``measurement_or_its_absence`` for what it does; its earlier classes are a subset of its
present ones, so a reading of an older store that cites rule 13 cites a rule that was
widened and never narrowed.

**Rule 13 and not a sixteenth rule**, so ``otherwise`` keeps the number **15** that every
reading of the review list so far cites. A store built before this record and a store built
after it can still be compared on that number.

**The ``world`` family and not ``statement``.** ``statement`` exists for a row at a
different grain, which is the whole of what ADR-D78 names: a tier move is one row per
(protein, term) rather than one per channel. **ND rows are per channel like any gain or
loss**, so putting them in ``statement`` would blur the one distinction that record was
written to hold. ``world`` is where the curation record's own acts already live, and the
rows say so themselves with ``new_assertion`` and ``retraction``.

**The class names the row and claims nothing about the knowledge.** In 18.1 % of these
events the root's presence does change, and no rule can tell which, because
:class:`~protea.core.observation_model.rules.EventInputs` holds one event and never what
the pair's other channels hold. That is the same limit ADR-D78 recorded, and it is stated
here rather than worked around.

What the platform holds
-----------------------

``PRIMARY_CLASSES`` is **24**, the families stay **six**, and ``RULES`` stays **15** rows
numbered 1 to 15. ``_no_data`` is gated on the channel and on the same ``origin`` and
``cause`` the rows carry, and it keeps the truth channel's own guard: **a gain no origin
explains still falls to the review list** rather than being hidden as world knowledge.

What the tests had to say
-------------------------

``tests/test_the_no_data_channel_is_a_statement_about_data.py`` pins the two classes, their
family, rule 13's widening, and that ``otherwise`` is still the fifteenth of fifteen rules.
It also pins what must not move: the truth and curated channels keep their classes and
their rule numbers, a tier move carrying ``no_data`` as the statement's best channel is
still named for its grain by rule 1, a censored ND event is still censored, and no other
channel and no other event is ever given these classes.

Confirmed on real data at the revision this record lands on: of the ND gains and losses the
probe reached, **100 % are now named by rule 13** and none falls to rule 15.

Consequences
------------

The failure review list loses the ``no_data`` channel: **114,946 pairs of the reading
population's 127,244, which is 90.3 %, and 155,820 of the training population's**. What is
left on the reading population after this record is about 12,298 pairs, the curated, truth
and phylogenetic remainders and the relation-class changes.

Nothing about the instrument shares moves. These rows were never gains or losses of
knowledge in the sense the shares count, and the measured 18.1 % that do change the root's
presence keep their gain or loss row on the channel that reports it; what is named here is
the ND row itself.

**What this record does not do.** It does not separate the 18.1 % from the rest, because no
rule can see the difference, and it does not claim the curators contradict themselves: they
do not, at 1 case in 2,520. The next question, if the project wants it, is whether an ND
withdrawal beside a surviving root should be read as a correction of the curation record
rather than an event of the world at all, and that needs the other channels' state, which
would be a change to what the rules are given and not a new class.
