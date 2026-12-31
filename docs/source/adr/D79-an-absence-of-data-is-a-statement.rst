An absence of data is a statement, and its channel had no rule
==============================================================

Status
------

Accepted. 2026-12-30, by the author's word. He approved attacking the ``no_data``
remainder and asked first whether its losses coincide with real gains elsewhere in the
step; the measurement below answers that once per band and once per population, six
figures in all and no two alike, and does not measure what makes them differ. What it
finds in all six cells is that the root the ND statement sits on stays held by another
channel in more than four ND losses in five. Asked to choose between one class in the
**statement** family and two in **world**, he left the choice to the recommendation, which
is the two in **world** for the reason given under Decision.

Context
-------

With ADR-D77 and ADR-D78 in force the failure review list on the training population fell
from 44,828,618 pairs to **2,933,962**, and what remains is two clean strata rather than a
diffuse tail. Those two figures are not read the same way, and a reader reproducing them
has to know which is which. The before figure is a built store's own: in store
``6fb1fd24``, at revision ``428d0f86``, the training population's ``unattributed`` pairs
on the cut axis summed over the store's four cut instances 160, 177, 194 and 211 are
42,067,247 and its ``unresolved`` are 2,761,371, which together are the 44,828,618, and
the same filter on the reading population gives 22,783,922 with no ``unresolved`` row at
all. The after figures, 2,933,962 and the reading population's 127,244, are a projection,
and **no built store carries them**: they are what the rules ADR-D77 and ADR-D78 landed
give when applied to a store built before those rules, a projection that is exact because
the rows they reclassify are identified by columns the store already holds. Asked of that
store's own columns they come back as the before figures instead. On that population 94.1
% of the remainder is ``unresolved`` on the signature channel, 2,761,371 pairs of the
2,933,962, every row flagged ``sequence_unknown``: a domain match cannot be compared when
the sequence at one end is unknown, so that is the honest verdict and not a gap, and the
channel does not appear at all among the reading population's remainder. On the **reading
population, 90.3 % of what is left is one channel**: ``no_data``, 114,946 pairs of the
127,244. Those 114,946 are the store's own count, on the cut axis over the same four cut
instances: 73,658 losses and 41,288 gains and nothing else.

``NO_DATA_CODE = "ND"`` is the one evidence code that reports an absence: a curator
stating that no biological data is available for an aspect, which is a dated statement
about a search rather than a claim about the protein. The reference every ND annotation
cites says exactly that: a direct annotation to one of the three roots records that
curators found no data supporting a more specific term, in the literature or by sequence
similarity, as of the date of the annotation :cite:`goref15`. The consortium calls ND a
code for curation status rather than for a method, and names annotating to a root as the
way curation status is now shown :cite:`gowikind,gofaq`, with the annotation made at the
root of the aspect that is unknown :cite:`gaudetprimer2017`. Nor is a root annotation the
absence of an assertion: what it asserts of the protein is the trivially true thing, that
it has some function :cite:`gaudetpitfalls2017`.

No rule reached any of these ND rows, and the reason is structural rather than an
oversight. Every channel has a rule of its own, and the rule that hands out
``world:new_assertion`` and ``world:retraction`` opens with
``if x.group != "truth": return None``. The values a rule needs were already on the rows:
on the reading population **``origin`` is ``new_assertion`` on 100 % of the 41,288 gains
and ``cause`` is ``retraction`` on 100 % of the 73,658 losses**. The channel carries two
further gains there, whose ``origin`` is ``merged_in`` and which rule 3 already names
``instrument:identity``, so they were never on the review list and are not in the 114,946.
``no_data`` was simply the one channel that was never given a rule.

What the measurement found
--------------------------

Probed with the deployed code over thirty steps, ten in each of three density bands, and
to three different depths: 30 of the 373 protein slices in the densest band, 40 in the
middle band and 60 in the tail band, which the band logs state in their first line.
**Those slices are not a sample.** The probe cuts the accession list
``counts.ever_at_risk`` returns, which that function sorts, into slices of ``SLICE_SIZE``,
2,000 accessions each, and reads them from slice 0 upward, so each band reads the
accession-ordered **first** 30, 40 or 60 of the 373. The three protein sets are nested
prefixes of one another, the first 30 inside the first 40 inside the first 60, and every
accession named in the five probe logs begins ``A0``, ``A1`` or ``A2``. Every band figure
below is therefore over a prefix of the accession order, at one of three depths and over
one of three sets of ten steps, and two bands differ in both at once: a difference between
two of them is not a difference between independent samples. Where this record does set one
band's figure beside another's, that comparison carries the same limit. The loop of
``attribute.attributed_steps`` was copied rather than reimplemented, and each population
was tallied separately, which is why the probe has no single headline count: it reached
**1,012 ND gains and losses on the reading population and 1,508 on the training
population**. The two populations are not nested and this project never sums them, so the
2,520 of their union, which this record first published as the probe's size, is a figure
at no population and is used nowhere below.

**ND sits on an aspect root, and the exact figure depends on which grain is counted.** Over
the probe's events it is 1,012 of 1,012 on the reading population and 1,508 of 1,508 on the
training population, on ``GO:0005575``, ``GO:0008150`` or ``GO:0003674``, with no other term
in either tally. The whole series was then censused at the grain of the key rather than of the
event, because a key is an identity and an event is a transition and the two are never the
same count: the presence store holds **96,269 ND keys over the series' 86 snapshots, which run
from release 118 to release 211 and do not cover every release number in that span, on 9
distinct GO terms, of which 96,263 are on one of the three roots. That is 99.9938 %**, and
none of the 96,269 is negated.

The restriction is the consortium's own and is stated in both directions, ND only at the
roots and the roots only with ND, with status *implemented*, type *filter* and fail mode
*hard*; its reference implementation encodes it as an exact biconditional over the three
root identifiers, with no exemption :cite:`gorule11,ontobioqc`. That filter acts on the
consortium's own released product and the restriction is not an invariant of what groups
submit: the current release's own rule-violation report still counts live violations of
that rule in seven submitted datasets :cite:`gorulereport`, and an archived per-group
report from 2018 counts 60 of the converse direction, aspect roots carrying ``ISS``
:cite:`pamgoreport2018`. Our series reads UniProt-GOA's whole-database annotation file,
which is not that product, so a complete census can find a remainder. GOA published that
file under two names and the series reads both: ``gene_association.goa_uniprot.<n>.gz``
for the 38 snapshots at releases 118 to 155, and ``goa_uniprot_all.gaf.<n>.gz`` for the 48
at releases 156 to 211, as the declared release list
``deploy/cluster/release_lists/instance_211/release_series_with_back_extension.tsv``
records release by release. The census finds six keys of the 96,269, the 0.0062 % the
roots do not hold:

.. list-table:: The six ND keys of 96,269 that are not on an aspect root
   :header-rows: 1
   :widths: 13 33 24 16 14

   * - Protein
     - Term carrying ND
     - Assigner
     - Releases
     - Snapshots
   * - ``P37127``
     - ``GO:0009987``, cellular process
     - ``EcoliWiki``
     - 118 to 123
     - 6
   * - ``Q8I568``
     - ``GO:0003746``, translation elongation factor activity
     - ``GeneDB_Pfalciparum``
     - 118 to 156
     - 39
   * - ``Q8I568``
     - ``GO:0006412``, translation
     - ``GOC``
     - 127 only
     - 1
   * - ``Q8I568``
     - ``GO:0006414``, translational elongation
     - ``GOC``
     - 118 to 132
     - 15
   * - ``Q8IIS0``
     - ``GO:0019478``, D-amino acid catabolic process
     - ``GeneDB_Pfalciparum``
     - 133 to 156
     - 24
   * - ``Q9N5Z3``
     - ``GO:0030424``, axon
     - ``WormBase``
     - 118 to 123
     - 6

Reviewed case by case, as every reading in this project ends. The six keys sit on four
proteins, three of the six on one of them, and every presence window above is contiguous,
so none of the six leaves and returns. ``P37127`` carries ND on the molecular function and
the cellular component root in those same six releases and no ND key on the biological
process root; what it carries in that aspect is ``GO:0009987``, which the ontology of the
series' last snapshot makes a direct child of that root. What is measured there is the
co-presence of three ND keys in the same six releases and one parent-child edge, and
nothing further: why ``EcoliWiki`` wrote the child rather than the root is not in the
measurement. The three on ``Q8I568`` are the opposite case, ordinary function terms rather
than near-root ones, the same elongation-factor story told three times from two groups,
while that protein's root ND key covers only releases 118 to 120. ``Q8IIS0`` and
``Q9N5Z3`` are a single key each. None of the six identifiers is an alternate identifier
of a root, so no unresolved merge explains any of them: the roots' alternates are
``GO:0005554``, ``GO:0008372``, ``GO:0000004``, ``GO:0007582`` and ``GO:0044699``
:cite:`gobasicobo`, and the six terms are named and checked here under the ontology of the
series' last snapshot, ``obo_sha256`` ``91eae63f06163aea``, GO release 2022-07-01.

They also stop. The two that last longest are ``Q8I568`` / ``GO:0003746`` and ``Q8IIS0`` /
``GO:0019478``, rows two and five of the table rather than its last two rows: both are
present at release 156 and absent from 157 on, and **over releases 157 to 211, which is
the series' last 47 consecutive snapshots, the census is 72,272 keys of 72,272 on a root,
with no exception at all**. Why they stop was not measured, so this record gives the dates
and not a cause. One candidate is available and unmeasured, and the two boundaries are one
release apart: the file name changes between releases 155 and 156, 156 being the first GOA
published under the name ``goa_uniprot_all.gaf``, while the last two keys are present at
156 and absent from 157 on. Four of the six live wholly under the older
``gene_association.goa_uniprot`` name; the other two survive the name change by one full
release and then go. This record does not claim the change of file is what ends them. A
later reading could test it, by reading the rows of releases 155 and 156 under both names
and asking whether anything else about the six changes at the same boundary.

**Whether an ND loss has a gain of the same (protein, term) on a channel that measures**,
counted over the ND losses of each band and each population, with the n the band logs
report. Each cell is that band's prefix of the accession order over that band's ten steps,
so no two cells are drawn from independent sets:

.. list-table:: An ND loss with a gain of the same (protein, term) on a channel that measures
   :header-rows: 1
   :widths: 28 24 24 24

   * - Population
     - Ten densest, 30 slices
     - Next ten, 40 slices
     - Ten of the tail, 60 slices
   * - reading (``swissprot_same_sequence``)
     - 5.1 % (20 of 394)
     - 47.5 % (56 of 118)
     - 54.4 % (37 of 68)
   * - training (``at_risk``)
     - 8.5 % (47 of 553)
     - 57.1 % (145 of 254)
     - 37.1 % (86 of 232)

This record first read a negative answer out of the first column alone, as "5.08 % of ND
losses, 2.63 % on the reading population". Both of those are the densest band by itself,
both were taken over all ND events rather than over the ND losses the sentence named, and
the 5.08 % is the training population while the 2.63 % beside it is the reading one. The
three bands do not support that answer, and they do not support a conditional one either.
A previous revision of this record concluded that a co-located gain is rare when the step
is a campaign and common when it is not. **That conclusion is withdrawn**: the next ten
steps' co-location is 47.5 % while that band carries ``bulk_retraction`` on 84.8 % of its
loss pairs and ``campaign_block`` on 88.1 % of its gains, as the shares below give band by
band. What the measurement supports is the six figures in the table,
each on its own band's prefix and its own population, and their cause was not measured. At
the aspect grain, on the reading population's ND losses, 94.9 % of the densest band's have
nothing anywhere in the aspect (374 of 394), 51.7 % in the middle band (61 of 118) and
45.6 % in the tail (31 of 68).

One figure is above four in five in all six cells. After an ND loss the root the ND
statement sat on is still held by some other channel in 84.5 % of the reading population's
densest-band losses (333 of 394), 82.2 % of the middle band's (97 of 118) and 95.6 % of
the tail's (65 of 68), and in 81.6 %, 83.1 % and 91.4 % of the training population's. The
signature of those cases is ``t0 ['no_data', X] | t1 [X]``: ND is one channel's hold on a
root that several channels can hold at once, so in them the ND row goes while the root's
presence stays, whatever another channel did to the same term at the same step. An ND
gain's signature is ``t0 [] | t1 ['no_data']``: the aspect entering with nothing known.

**What the root is left with when an ND row arrives or goes**, on the reading population
and band by band, with 760 events in the ten densest steps, 147 in the next ten and 105 in
the ten of the tail. Each band's share in the header is its ten steps' share of that
population's 114,946 ND gain and loss pairs, on the cut axis over the store's four cut
instances, so the three together, 76.4 %, are the share of the channel's pairs those
thirty steps **hold** and not a share the probe read. Those weights are four-cut sums
while the probe reads cut 211 alone, so the weighted column is a four-cut weighting of
cut-211 readings and mixes the two filters:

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

ND beside a prediction alone contradicts nothing: a prediction is not biological data, so
a curator declaring none while InterPro or an orthologue predicts something is being
exact. **In 14.4 % of these events the root is held by a measurement or a curated
inference**, which is the weighted row above: the reading population's 1,012 probed
events, weighted by the three bands' four-cut shares. At cut 211 those same thirty steps
hold 26,681 of that population's ND pairs, so the 1,012 events the probe read there are
about 4 % of them, and the steps the probe did not cover are not measured at all. No rule
read for this record forbids ND sharing an aspect with such an annotation. What was read
is GORULE:0000011, GORULE:0000054, the deprecated GORULE:0000048, the reference
implementation in ``ontobio``'s quality-control module and the current release's
rule-violation report; no prohibition was located in any of them, and the rule set was not
read entire. The only live rule on the subject, GORULE:0000054, is type *report* with fail
mode *soft* and status *approved*, carries no implementations field at all, its body never
restates the restriction its own title states, the reference implementation holds no class
for it, and it has no row at all in the current release's rule-violation report, so the
co-occurrence is nowhere enforced and nowhere counted
:cite:`gorule54,ontobioqc,gorulereport`. The deprecated predecessor it replaced asked for
such cases to be reviewed rather than treating them as violations, and checked manual
annotations only :cite:`gorule48`. In one situation the consortium prescribes the
co-occurrence outright: a NOT-qualified annotation should be accompanied by a positive
one, and when nothing else is known that positive one is ND on the aspect root
:cite:`gowikind`. A curation-community forum post, which is not formal documentation, adds
that some groups keep a root annotation beside an electronic or sequence-based one on
purpose :cite:`allianceroots2024`. What is rare in our measurement is one direction of it:
**an ND row arriving at a step where a measurement already holds the root is 1 of the
reading population's 1,012 probed events and 5 of the training population's 1,508.**
Numerator and denominator are in the same population in both. The 1 case in 2,520 this
record first published took its numerator from the reading population and its denominator
from the union of the two, so it read as 0.04 % where the reading population's own rate is
0.10 % and the training population's is 0.33 %.

The three bands were measured on purpose and their figures differ. The built store's own
block flags, read on the reading population, cut axis, over the four cut instances, give
all three bands: ``bulk_retraction`` is set on 92.9 % of the ten densest steps' ND loss
pairs (34,972 of 37,664) and ``campaign_block`` on 97.6 % of their gains (28,077 of
28,755); on the next ten, 84.8 % of the losses (11,554 of 13,628) and 88.1 % of the gains
(3,315 of 3,764); on the tail ten, 41.1 % of the losses (1,367 of 3,327) and 69.4 % of the
gains (458 of 660). The 36.4 % and 30.2 % this record first gave for those two flags are
withdrawn: no filter of that store reproduces either, and the figures above are what it
does hold. Those shares do not account for the table. The next ten, flagged at 84.8 % and
88.1 %, co-locate at 47.5 %, beside the tail ten's 54.4 % at 41.1 % and 69.4 %; and on the
training population the highest co-location of the three, 57.1 %, is the next ten's. What
makes the bands differ was not measured, and this record does not name a cause. **Quoting
the densest band's 76.1 % as the figure would have been a conditional described as a
whole**, which is the error this project has made three times, and which the co-location
sentence this record first published made a fourth. 23.6 % of the reading population's ND
pairs are in steps that were not measured.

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
events the root's presence does change, on the reading population's 1,012 probed events
weighted by the three bands' four-cut shares, and no rule can tell which, because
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

Confirmed on real data at the revision this record lands on, and per population. Every ND
gain and loss the probe reached was unattributed by rule 15 before this record, 1,012 of
1,012 on the reading population and 1,508 of 1,508 on the training population, which is
what the band logs tally line by line. After it, rule 13 names every ND gain whose
``origin`` is ``new_assertion`` and every ND loss whose ``cause`` is ``retraction``: **on
the reading population that is 114,946 of the channel's 114,948 gains and losses**, the
two exceptions being the ``merged_in`` gains rule 3 already named, and on the training
population it is all but the 332 the Consequences section counts, of which 105 sit at cut
211 in steps the probe's bands cover.

Consequences
------------

The failure review list loses the ``no_data`` channel's gains and losses: on the reading
population **114,946 pairs of 127,244, which is 90.3 %**, and on the training population
**155,488**. Both figures are what rule 13 names, and on the training population that is not
the whole channel, nor the whole of the channel's share of the review list. The channel holds
**155,829** gains and losses there, 49,241 gains and 106,588 losses on the cut axis summed
over the store's four cut instances. Nine of those gains have ``origin`` ``merged_in`` and
rule 3 already named them ``instrument:identity``, exactly as the two of the reading
population's that the Context paragraph above sets aside, so 155,820 of the channel were on
the review list. Of those, 332 are ND losses whose ``cause`` is ``sequence_changed``, which
the rule's loss arm does not reach because it is gated on ``retraction``, so they stay.
155,829 less 9 less 332 is the 155,488. What is left on the reading population after this
record is 12,298 pairs, the curated, truth and phylogenetic remainders and the relation-class
changes.

Nothing about the instrument shares moves. These rows were never gains or losses of
knowledge in the sense the shares count, and the 18.1 % that do change the root's
presence, measured on the reading population's 1,012 probed events and weighted as the
table above states, keep their gain or loss row on the channel that reports it; what is
named here is the ND row itself.

**What this record does not do.** It does not separate the 18.1 % from the rest, because
no rule can see the difference, and it does not read ND beside a measurement as the
curators contradicting themselves. No rule read for this record forbids that pairing: the
live rule on the subject is unimplemented and has no row in the current release's
rule-violation report :cite:`gorule54`, its deprecated predecessor asked for such cases to
be reviewed rather than treating them as violations :cite:`gorule48`, and the
co-occurrence the consortium prescribes is ND beside a NOT-qualified annotation, which is
a different pairing :cite:`gowikind`. The direction that would be surprising, ND arriving
where a measurement already holds the root, is 1 of the 1,012 events probed on the reading
population and 5 of the 1,508 on the training population. The next question, if the
project wants it, is whether an ND withdrawal beside a surviving root should be read as a
correction of the curation record rather than an event of the world at all, and that needs
the other channels' state, which would be a change to what the rules are given and not a
new class.
