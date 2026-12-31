Related work
============

This thesis measures a knowledge record, and the measurement rather than a new
predictor is its contribution. The literature it answers to therefore falls into
five bodies of work that have so far evolved largely apart: how the Gene Ontology
records evidence, and what a curator's statement that no data is available means
inside that system; how the annotation record changes from one release to the
next, what has been published about the causes of that change, and where each
partial precursor stops; automated Gene Ontology term prediction from sequence,
together with the evaluation methodology built for a reference record that is
itself incomplete; protein language models as general-purpose feature extractors,
which is where this project's own representation work sits and where it is
measured as a negative; and the workflow, provenance and reproducibility practice
that lets a stated number be traced back to the artefact it came from.

Each section below states what its literature settles and where it stops. The
section `What the literature does not contain`_ collects the gaps this thesis
addresses and names, for each one, the nearest published work and the exact
point at which that work stops, so that a reader can check the claim rather
than take it on trust. The measurement sections come first because the
measurement is the spine of the thesis; the engineering sections that opened
this chapter in earlier drafts are unchanged and now follow the science they
serve.

The evidence codes, and what a statement of no data means
---------------------------------------------------------

Every Gene Ontology annotation carries an evidence code. The consortium's guide
groups the codes into six categories, experimental, phylogenetic, computational
analysis, author statement, curator statement and electronic, and states that the
electronic ones are those not manually reviewed :cite:`goevidencecodes`. The same
guide states no quality ordering between the categories, and it lists the no-data
code ``ND`` as a bare name with no description, deferring to a wiki page for what
it means.

That page is where the meaning is: it calls the code one that indicates curation
status rather than a method :cite:`gowikind`. The reference every such annotation
must cite says the same thing from the consortium's reference collection. An
annotation made direct to an aspect root records that curators found no data
supporting a more specific term, neither in the literature nor by sequence
similarity, as of the date of the annotation :cite:`goref15`. It is a dated
statement about a search, not a statement about the protein. The consortium's
frequently asked questions put the device in its history: the retired "unknown"
terms "did not represent actual biological entities but instead represented
annotation status", which is now indicated by annotating to the root nodes
:cite:`gofaq`. Gaudet and Dessimoz give the semantics from the other side, that a
root annotation is not the absence of an assertion but the trivially true one
:cite:`gaudetpitfalls2017`, and the consortium's primer draws the distinction the
code depends on, between a gene that is unannotated and a gene that is
uncharacterised :cite:`gaudetprimer2017`.

Where the code may sit is not this project's convention either. It is
GORULE:0000011, whose own metadata declares it type *filter*, ``fail_mode``
*hard* and status *implemented*, and which states both directions: the no-data
code only at an aspect root, and an aspect root only with the no-data code
:cite:`gorule11`. The implementation that the rule's metadata names encodes it as
an exact biconditional over the three root terms, fails hard, and grants no
exemption to the phylogenetic annotation pipeline :cite:`ontobioqc`. The three
root stanzas of ``go-basic.obo`` carry the same semantics in a comment field,
inside the very artefact this project already parses, and each carries alternate
identifiers that have to be resolved before a term counts as a root at all
:cite:`gobasicobo`.

Two qualifications matter to anything measured on released files. First, the
rule describes the released product rather than what curators submit. The
current release's rule-violation report still carries live GORULE:0000011
violations in seven submitted datasets, and an archived per-group report from
2018 contains 60 errors of aspect-root terms carrying a sequence-similarity
code, beside 24,315 warnings that a no-data annotation at a root cites a
reference the checker does not accept :cite:`gorulereport,pamgoreport2018`.
Second, no rule read for this chapter forbids a no-data annotation beside a
measurement in the same aspect. What was read on that point is GORULE:0000011,
GORULE:0000054, the deprecated GORULE:0000048, the reference implementation in
``ontobio``'s quality-control module and the current release's rule-violation
report; no prohibition was located in any of them, and the rule set was not
read entire. The only live rule on that subject, GORULE:0000054, is type
*report*, ``fail_mode`` *soft* and status *approved*, with its implementations
field absent entirely, a body that never restates the restriction its own
title names, and no row in the current release's violation report, which names
neither it nor its predecessor anywhere, so the co-occurrence is neither
counted nor triaged: *report* is the rule's type field and not an activity the
release pipeline performs on it :cite:`gorule54,gorulereport`. Its deprecated
predecessor framed the same situation as something that "should be reviewed"
and checked manual annotations only :cite:`gorule48`. The consortium's own page
goes further and positively prescribes a no-data annotation at the root beside
a negatively qualified annotation in the same aspect :cite:`gowikind`, while a
curation forum of the Alliance of Genome Resources records that some groups
deliberately retain root annotations where electronic or sequence-based
annotations exist :cite:`allianceroots2024`. That forum post is the weakest
source cited in this chapter, a community thread rather than documentation or a
reviewed paper, and it appears only beside the wiki page it agrees with.

The codes also carry a tempting ordering that the literature does not support.
The consortium's primer states plainly that the assumption that experimental
annotations are of higher quality than electronic ones "has yet to be empirically
demonstrated" :cite:`gaudetprimer2017`, and the pitfalls paper adds that
"Evidence codes are informative but cannot directly be used to exclude
low-confidence data" :cite:`gaudetpitfalls2017`. The nearest systematic
measurement reports a reliability of 0.52 for electronic annotations against 0.33
for the curated codes that are not experimental, which is to say RCA, ISS, TAS,
NAS and IC :cite:`skunca2012`. It never compared electronic against experimental
annotations, so it leaves "experimental beats electronic" untouched while running
against any ordering that places the non-experimental part of the curated tier
above the electronic one. What is documented about the codes is provenance rather
than quality: the phylogenetic codes come from the annotation pipeline of the
Reference Genome Project, where curators record where a function was gained and
lost on a tree, and that work itself calls one of them a subclass of inference
from sequence similarity :cite:`gaudet2011paint`. The evidence that curation level
tracks error rate is strongest one level away from the codes, between sequence
databases: manually curated Swiss-Prot showed an error level close to zero for
most of 37 enzyme families where bulk databases averaged between 5 % and 63 %
:cite:`schnoes2009`, which is a statement about databases and not a licence for
any claim about evidence codes.

How the annotation record changes between releases
--------------------------------------------------

The consortium publishes both the change and its scale. Over the three years to
the 2026 database issue, 768 terms were added and 4,173 were removed
(obsoleted), and the same paper states that annotations "are regularly reviewed
and may be updated or removed from the knowledgebase when ontology terms are
revised" and "when annotations are invalidated by new experimental evidence",
with the instruction that users "should always cite the release version"
:cite:`goconsortium2026`. A correction to that article has since been published
and is cited here beside it :cite:`goconsortium2026correction`; its text was
not read for this chapter, so the counts above stand as the article first
published them. The 2023 paper gives the withdrawal policy in the same voice:
terms created from articles that have been retracted, and for which no other
supporting evidence exists, are obsoleted, with GO:0047193 as the worked
example, beside per-release counts of added, obsoleted and merged terms and a
net decrease of over 800 Biological Process terms in two years
:cite:`goconsortium2023`. The consortium also publishes its own
release-to-release difference: the release-statistics directory of the release
read here, 2026-06-19, ships ``go-ontology-changes.tsv`` and
``go-annotation-changes.tsv``, so the count of what changed is public for that
release :cite:`goreleasestats`. That one release is what was checked, and
nothing is claimed here about the rest of the series. The releases themselves
are archived and addressable from 2004-03-01 onward, which is what makes a
release series measurable at all :cite:`gorelease`.

Measurements of that movement exist. Across monthly releases 1 to 103, November
2001 to November 2011, 3 % of human genes were not most semantically similar to
themselves between consecutive editions and 20 % did not match themselves after
two years :cite:`gillis2013`; the record's own identity moves, and the
restriction to human genes travels with the figure. Jacobson and colleagues
coined "annotation churn" for the removal and replacement of annotations for the
same term, and built a historical database of the ontology and its annotations
back to 2001 for nine organisms :cite:`jacobson2018`. The only published
per-release-pair magnitudes come from a workshop paper that measured six
consecutive pairs at 18.73, 11.23, 13.03, 10.79, 12.82 and 16.80 % change, with
annotation counts rising from 441,062 in January 2015 to 616,308 in December
2021 and one pair, June to July 2016, in which 89,743 annotations were removed
against 260 added, matching the documented removal of annotations for unreviewed
proteins :cite:`chen2024`. Two caveats belong with those numbers: the venue is a
small workshop that accepted seven of nine submissions, and the series the paper
reads has a gap at July 2017. Reading successive releases as the instrument is
itself a borrowed method rather than an invention of this thesis: the
reliability estimates quoted in the previous section were obtained exactly that
way, by holding an annotation from one release against the record at a later one
:cite:`skunca2012`.

Version repositories are prior art for the artefact rather than for the method.
One holds about 560 versions of 16 life-science ontologies back to 2002, with
semi-automatic migration of out-dated annotations :cite:`onex2009`; it measures
no downstream effect, so no claim about the stability of a downstream result
rests on it. The historical database behind the churn work is the other
:cite:`jacobson2018`. This project's presence and history stores stand next to
both (:doc:`ADR-D74 </adr/D74-the-knowledge-presence-store-is-a-declared-set>`,
:doc:`ADR-D75 </adr/D75-the-history-of-the-ontology-the-mappings-and-the-annotation-set>`).

Whether a release difference changes a conclusion is contested, and the honest
position is the disagreement rather than either side of it. Over a decade of
annual ontology versions, 104 multi-cohort disease analyses covering 92 diseases
and over 23,000 samples showed low consistency between enrichment results
obtained with early and with recent versions, with the recommendation that
"Publications should document the exact GO and annotation version used"
:cite:`tomczak2018`. Against that, an earlier study found that term-enrichment
results "tend to be surprisingly stable despite changes in ontology and
annotation", on two hit lists, and noted that past changes are non-uniformly
distributed over the branches of the ontology :cite:`gross2012`. The churn work
sits between them with a calibrated comparison: against a null built from
unrelated hit lists, 53 % of 2,573 hit lists were more similar than 95 % of null
trials, 71 % among recent lists, 55 % in the middle and 38 % among the oldest
:cite:`jacobson2018`, and that work also records in print that the contrary
stability finding rests on an analysis of two hit lists. This thesis takes Gross
and colleagues as the standing counterweight to any claim that a release
difference must matter downstream, and keeps that limit attached to it.

Four partial precursors to a taxonomy of causes
-----------------------------------------------

Nobody has published a taxonomy of the causes of change between releases of an
annotation database. Four works come close, and each stops at a point worth
naming.

Huntley and colleagues come nearest, walking through dated bulk changes in one
annotation record with their numbers: about 2,500 annotations to GO:0006351 lost
when an inter-ontology link was removed; about 125,000 automatic annotations
were omitted from release 119 when Ensembl Plants suspended annotation while
taxon constraints were being introduced; about 15,000 zebrafish manual
annotations lost to a mapping-file update in release 104; and about 20,000 rat
manual annotations in release 100 :cite:`huntley2014`. The paper also supplies
the sentence this thesis leans on whenever it reports a loss, that such changes
"do not necessarily imply that previous annotations were incorrect", and the
warning that "no single annotation file can be considered as definitive". What
it does not supply is a closed classification. The episodes are worked examples,
the taxon-constraint case and the two identifier-mapping cases stay separate
stories rather than named classes, and no line is drawn between a change of the
apparatus and a change of knowledge.

Sangrador-Vegas and colleagues come closest to a classification, with four cases:
member-database updates, new and changed sequences, increased knowledge, and
modifications to the ontology. They state in print that a removal is not an error
signal, and they work one event through, the move from PANTHER 9.0 to 10.0, in
which 522 InterPro2GO annotations were lost, 76,430 proteins were affected and
178,926 Gene Ontology annotations disappeared :cite:`sangradorvegas2016`. The
scope is the limit: the classification covers InterPro2GO annotations, one
electronic pipeline, not the annotation record as a whole.

Leonelli and colleagues give five circumstances that warrant a change: anomalies
within the ontology, expansion of its scope, divergence in terminology across
communities, new discoveries, and extension of the relation set
:cite:`leonelli2011`. It is a taxonomy of ontology change, it is never applied to
the annotation record, and it quantifies nothing.

Hartung and colleagues give the fourth, an invertible diff between two ontology
versions in which basic operations, insert, update and delete, are rolled up into
complex ones such as merge, split and changes of entire subgraphs, evaluated on
the Gene Ontology and the NCI Thesaurus :cite:`contodiff2013`. These are kinds of
edit rather than causes of an edit, which is exactly the gap this thesis fills:
knowing that a term was merged does not say whether a curator learned something or
a pipeline was rerun.

One critique belongs here rather than in a defence later. Pernisch and colleagues
weight five measures of ontology change by their effect on the materialisation
rather than by event count, over nine biomedical ontologies, and conclude that
changes to class inheritance carry most of the impact while the others only
marginally touch it :cite:`pernisch2021`. A taxonomy that counts events is not a
taxonomy weighted by consequence, and the attribution this thesis builds counts
events.

Telling a change of the instrument from a change of knowledge
-------------------------------------------------------------

The distinction this thesis measures has been named in print, and acted on,
without being quantified. The closest methodological precedent names one change
technical and neutralises it, writing that "Since this is a technical issue that
does not advance our understanding of knowledge gain over time ... we set all
negative information content gain values to zero", and it freezes the apparatus,
holding one December 2022 graph and one set of term frequencies fixed so that the
record can move while the measuring instrument does not :cite:`phan2025`. A second
work states the mechanism on the instrument side, that temporal fluctuations in
electronic annotation counts "may reflect changes in automated pipelines,
curation policies, or upstream mappings", and notes that obsolete terms are
retained to preserve historical context :cite:`pitarch2026`. Neither quantifies
how much of a release difference either side accounts for.

Named apparatus events with stated measurement consequences exist one at a time.
A 2019 reorganisation of the Cellular Component branch removed broad part terms
and modularised the branch, which "disrupts similarity metrics that rely solely on
hierarchical proximity", and that is the ground on which its authors argue for
version-aware models :cite:`valverde2025`. On the protein axis, one pipeline
removed 50 million UniProtKB records belonging to 14,856 redundant bacterial
proteomes at release 2015_04, about half of the knowledgebase at the time, with
the removed sequences still reachable through the UniProt Archive
:cite:`bursteinas2016`, and the consortium behind that resource announces the
continuation in its own voice: ongoing production changes "to limit the sequences
available in UniProtKB to high-quality, non-redundant reference proteomes", which
"will initially result in a drop in the number of unreviewed entries"
:cite:`uniprot2025`. The Gene Ontology Consortium's frequently asked questions
name three further mechanisms by which a count moves while no biology moves:
electronic annotations more than a year old are removed, the reference proteome
restriction limits what is counted at all, and the annotation files were
reorganised in June 2026 :cite:`gofaq`. Ontology rules are a fourth mechanism.
Taxon-based constraints were formalised and checked from 2010, with 443
``only_in_taxon`` constraints in January of that year, and were used to detect and
remove annotations that could not be right :cite:`deegan2010`; that paper reports
no count of annotations moved or removed, and none should be attached to it.

Identifier change is an instrument event in the same sense, and the published
measurement of it is one database away from the record studied here. Protein
identifications are "reported and stored using an unstable reference system:
protein identifiers"; 20 % of submitted entries of the International Protein
Index were deleted after two years while virtually all UniProtKB entries remained
active or were replaced; and the cross-reference service reported 10 % more
deletions than a logical mapping algorithm, so the mapping method itself changes
the apparent loss :cite:`griss2011`. The scope is the International Protein Index,
not UniProt accessions inside a Gene Ontology annotation series, and it must not
be read as a measurement of the latter.

What makes any of this attributable at all is per-annotation provenance. A
classification of record error into sequence-based, metadata and propagation
errors judges the propagation class, "caused by the inappropriate reuse of
information from one record to create the content of another", to carry the
greatest impact, and observes that "there is often no information about the
provenance of propagated annotations recorded in most sequence databases"
:cite:`goudey2022`. The annotation record measured here is the favourable case,
because every row names an assigner, an evidence code and a reference, which is
what lets a cause be named instead of guessed.

What the literature does not contain
------------------------------------

The literature sweep behind this chapter looked for each of the following and
found nothing. Each gap is stated with the nearest published work and the exact
point at which that work stops, so that the claim can be checked rather than
taken on trust, and where the nearest work does part of the job the part it does
is named.

**No taxonomy of the causes of change between releases of an annotation
database.** The four nearest works are the ones above: dated worked examples
without a closed classification :cite:`huntley2014`; a genuine four-case
classification restricted to one electronic pipeline
:cite:`sangradorvegas2016`; five circumstances for ontology change that are never
applied to the annotation record :cite:`leonelli2011`; and an enumeration of
structural edit operations, which are kinds of edit rather than causes
:cite:`contodiff2013`.

**Nobody attributes every change to a named cause.** The consortium publishes a
count of what changed in the release read here :cite:`goreleasestats`, and a
workshop paper publishes the magnitude of six release-to-release differences
:cite:`chen2024`, neither of them attributing the individual changes. The
attribution that does exist is episodic, a named cause for a selected bulk event
:cite:`huntley2014,sangradorvegas2016`.

**No quantified split of release-to-release change into a technical share and a
knowledge share.** The nearest work names a single change technical and sets its
contribution to zero :cite:`phan2025`; the next nearest names the mechanism,
saying that fluctuations may reflect pipeline, policy or mapping change, without
giving a share :cite:`pitarch2026`. No figure of the form "x per cent of this
release difference is apparatus" was located for any annotation database.

**No published count or time series of no-data annotations.** The code is defined
:cite:`goref15,gowikind` and its placement is ruled on and enforced
:cite:`gorule11,ontobioqc`, but no located work counts such annotations or
follows them across releases. The named-cause frame never discusses the code
:cite:`huntley2014`, and the churn work never examines it :cite:`jacobson2018`.

**No published retraction rate for Gene Ontology annotations.** The consortium
states the policy and gives one worked example of a term obsoleted because the
article behind it was retracted, beside counts of added, obsoleted and merged
terms :cite:`goconsortium2023`. Those counts are of terms, not of annotations,
and no annotation-level rate was located.

**No systematic census of removal campaigns.** What exists is episodes: four
dated bulk changes in one annotation record :cite:`huntley2014`, one
proteome-redundancy pipeline :cite:`bursteinas2016`, one release pair in which
89,743 annotations went :cite:`chen2024`. The archive that would let a census be
taken is public :cite:`gorelease`, and nobody has taken it.

**No study of accession instability's effect on an annotation time series.** The
published measurement of identifier instability is on the International Protein
Index :cite:`griss2011`, and the proteomics literature it belongs to measures
identifier mapping rather than annotation history. Changes to the scope of the
protein record are documented by their owners
:cite:`bursteinas2016,uniprot2025`, but not as a cause of apparent annotation
change in a series.

**No study of annotation-file format-version change as a cause of apparent
change.** No located work treats a move between versions of the Gene Association
Format, or from it to the Gene Product Association Data format, as something that
can make a record look different without any annotation having changed. The
nearest statements in the literature are the general one that upstream mappings
and pipelines move :cite:`pitarch2026` and the consortium's note that its
annotation files were reorganised in June 2026 :cite:`gofaq`.

**No study of the date-restamping hazard.** No located work examines what a
measurement reads when a release re-dates annotations that it has not otherwise
changed, although re-dated rows are present in the annotation files this project
reads.

**Nothing on pre-registering a deterministic computation.** The pre-registration
literature addresses studies with sampling or simulation variation; no located
work argues that a recomputation with no sampling variation at all needs a
pre-registered plan. This thesis pre-registers its readings for a different
reason, the freedom to choose a filter after seeing the number, and it states that
reason rather than borrowing a norm it cannot cite.

**No published specification of staleness detection from a manifest hash.**
Provenance has a standing model :cite:`provdm2013` and a manifest format
:cite:`rocrate2022`, its capture and query are a surveyed subfield
:cite:`freire2008`, content addressing detects that a reference has drifted or
died :cite:`elliott2020`, and functional package management pins the build
environment :cite:`guix2015`. None of them defines, or evaluates, the test this
project runs: that a stored content hash together with a code revision tells you
a recorded number is out of date with respect to its inputs.

Two reporting practices in this thesis are also unsupported as published norms,
and are therefore stated as the project's own. No located source prescribes
reporting every evaluation cell with its own n; the literature supports metric
plurality :cite:`weber2019` and shows that aggregating heterogeneous Gene Ontology
data can invert a conclusion :cite:`gaudetpitfalls2017`, which is an argument by
analogy and not a reporting rule. And no located work argues for an independent
check of a computational figure by a path that shares no code with the one that
produced it; the nearest published ask is that journals run a reproducibility
check before publication :cite:`stodden2016`.

Automated GO term prediction
----------------------------

The Critical Assessment of Functional Annotation (CAFA) challenges
:cite:`cafa2013,cafa2019,cafa2023` have established the reference benchmark
for automated GO term prediction: given a set of target proteins whose
experimental annotations are known at time ``t1`` but not at time ``t0``,
methods submit scored (protein, GO term) predictions and are evaluated
against the ``t1 - t0`` delta using Information Accretion (IA) weighting.

Published methods span three families:

- **Homology-based transfer.** BLAST-style search against a reference set,
  followed by annotation transfer through sequence identity thresholds. The
  canonical open-source tools are **Pannzer2** :cite:`pannzer2018`,
  **InterProScan** :cite:`interproscan2014` (domain-level signatures), and
  **eggNOG-mapper** :cite:`eggnog2021` (orthology groups).
- **Embedding-based transfer.** Replace BLAST similarity with cosine
  distance in the embedding space of a protein language model, then transfer
  annotations from nearest neighbours. **DeepGOPlus** :cite:`deepgoplus2020`
  combines a CNN over sequence with DIAMOND hits; **SPROF-GO**
  :cite:`sprofgo2023` uses ProtT5 embeddings and a learned aggregator.
- **Deep-learning classifiers.** End-to-end networks that predict per-GO-term
  probabilities directly from sequence or embeddings, e.g. **GoFormer** and
  related transformer-based models.

PROTEA falls into the embedding-based family but makes three deliberate
choices that distinguish it from prior work. First, KNN search is performed
in Python (numpy or FAISS :cite:`faiss2021`) rather than in the database, a
design decision motivated by the observed latency and memory behaviour of
pgvector on 500 000+ vectors (see :doc:`/adr/001-knn-without-pgvector`). Second, the reference
set is *frozen at t0* by construction; the ingestion pipeline records the
``OntologySnapshot`` OBO version and the ``AnnotationSet`` source version of
every reference annotation, so that a prediction produced today is exactly
reproducible against the same references tomorrow. Third, the LightGBM
re-ranker (trained offline in ``protea-reranker-lab`` and registered into
PROTEA via ``POST /reranker-models/import``) operates on hand-engineered
features on top of KNN results (Needleman-Wunsch and Smith-Waterman
alignment metrics via
``parasail`` :cite:`parasail2016`, taxonomic distance via ``ete3``
:cite:`ete32016`, and neighbour-aggregate signals) rather than on raw
embeddings, keeping the training signal interpretable.

Evaluating a prediction against an incomplete record
----------------------------------------------------

The community assessment of functional annotation defines the strata a result is
read in. No-knowledge targets are proteins with no experimental annotation in any
aspect at the earlier time point; limited-knowledge targets carry experimental
annotation in one or two aspects and are benchmarked only in the aspect where
there was nothing; the weighting is information content, the negative binary
logarithm of the conditional probability of a term given its parents; and a
result can be read in a full or in a partial evaluation mode :cite:`cafa2016`.
The split is no longer two-way. The fifth round adds a partial-knowledge
stratum for proteins whose annotations were already present and incomplete, and
reports per aspect that performance on it drops by 55.6 % for biological
process, 47.8 % for cellular component and 59.7 % for molecular function
against the no-knowledge stratum, and by 62.0, 47.7 and 54.6 % against the
limited-knowledge one :cite:`cafa2026`. That round scores with
information-accretion-weighted precision, recall and Fmax beside Smin; which of
those the quoted drops are in is not settled by the text read for this chapter,
so they are quoted as drops between strata with no measure attached to them.
The report is a preprint and is read as one. The direction was measured a
decade earlier under three evaluation protocols, where "predicting novel
annotations for previously annotated proteins is a harder problem than
predicting annotations for uncharacterized proteins" :cite:`kahanda2015`, so
the stratum is older than its name.

Aspects are not pooled, and a measure moves when its reference moves. The
handbook chapter states both, that "different methods should be ranked separately
with respect to how well they perform in Molecular Function, Biological Process,
or the Cellular Component ontologies", and that "two methods may score differently
in their Smin when the reference database changes over time"
:cite:`friedberg2017`.

A post-cut label set is itself incomplete, which bounds what a temporal holdout
can say. A reference set "can confirm predictions ... but ... cannot falsify"
them, so precision measured against it is a lower bound, and in a simulation over
successive annotation releases 14.7 % of the predictions initially deemed false
positives were later confirmed :cite:`dessimoz2013`. The analytical treatment of
when a time-based evaluation underestimates or overestimates true accuracy, as
experimental annotations accrue, is given by Jiang and colleagues
:cite:`jiang2014`. Negative evidence, which would close the open world, is
scarce: fewer than 2.5 % of experimentally annotated proteins carry a negatively
qualified annotation, and the usual definition of a false positive "has not fully
accounted for the open world assumption" :cite:`negatives2020`. The open world is
also where a root annotation gets its force, since absence of evidence of a
function does not imply absence of the function :cite:`gaudetpitfalls2017`.

The choice of measure is not innocent either. Across 37 evaluation metrics
compared on an artificial dilution series the metrics "differ drastically",
some failing to separate signal levels and others giving "erroneously high
scores to the false positive data sets", and the root problem named is "the
lack of methods to benchmark the metrics themselves" :cite:`plyusnin2019`.
Information content computed from an annotation corpus inherits that corpus,
since it is counted from the frequencies of term occurrences in it, and the
annotations that make up such a corpus "may be unbalanced in their distribution
across the DAG" of the ontology, a drawback the source names as biting hardest
for organisms whose annotation is sparse :cite:`mazandu2014`. That is why this
project treats information content as an artefact of the corpus it was counted
on, pinned by ontology snapshot, annotation set and evidence regime, rather
than as an attribute of the ontology
(:doc:`ADR-D46 </adr/D46-information-accretion-as-tracked-artifact>`).

Information-theoretic evaluation with ``cafaeval``
--------------------------------------------------

A recurring source of confusion in the GO prediction literature is the
difference between *naive* Fmax (averaged over predictions, independent of
term specificity) and the CAFA *weighted* Fmax that uses Information
Accretion :cite:`ia2013` to down-weight trivially correct predictions of root
or near-root terms. The open-source ``cafaeval`` package :cite:`cafaeval2023`
is the reference implementation of the CAFA scoring protocol, including IA
propagation, NK/LK/PK partitioning, and per-namespace Fmax reporting.

PROTEA delegates scoring entirely to ``cafaeval``: the ``evaluate_prediction_set``
operation writes CAFA-format TSVs, invokes ``cafaeval`` as a subprocess, and
parses the resulting per-namespace metrics into an ``EvaluationResult`` row.
This design decision avoids the temptation of reimplementing the scoring
logic: any bug in IA computation would invalidate every reported number, and
the literature has already converged on a single trusted implementation. See
:doc:`architecture/evaluation` for the full protocol.

Reporting a measured figure against a null
------------------------------------------

The standard the headline figures in this thesis are held to is set down here
as a standard the thesis is audited against rather than as a property it
asserts of itself: a headline figure is to be reported against a null that
preserves the marginals and destroys only the correspondence being claimed, and
a second measure is to be reported beside the first wherever one measure alone
would flatter the result. The literature is unambiguous that the
practice is necessary rather than ornamental. A benchmark's comparison set
should include a simple baseline and widely used methods; "Null comparisons can
be constructed by randomizing group labels such that datasets do not contain
any true signal, which can provide information on error rates", with the caveat
that such comparisons can be confounded; and "Focusing on a single metric can
give an incomplete view" :cite:`weber2019`. The canonical demonstration is a
trivial predictor that works: "knowledge of the degree of multifunctionality
alone can produce astonishingly strong performance when used as a predictor of
gene function", across mouse, human and yeast and across methods and metrics,
which makes a computational control required rather than optional
:cite:`gillis2011`. The measured case where a baseline lost to its own null
comes from the same line of work: "most prediction algorithms struggle to beat
BLAST", informative predictions are made "at a rate of at best 15%", only three
algorithms beat a prevalence control on biological process, and the similarity
search itself scored below that null on the challenge score, 0.19 against 0.31
:cite:`gilliscafa2013`. The null built from unrelated hit lists in the churn
work is borrowed here for its method rather than for its headline
:cite:`jacobson2018`.

Protein language models
-----------------------

The embedding backends supported by PROTEA are all publicly released,
pre-trained protein language models:

- **ProtT5** :cite:`prottrans2022`. Encoder/decoder transformer trained on
  UniRef50 with a T5 denoising objective. The ``prot_t5_xl_uniref50`` checkpoint
  produces 1024-dimensional residue embeddings, which are mean-pooled to one
  vector per sequence in the default PROTEA configuration.
- **ESM-2** :cite:`esm2_2023`. Decoder-only transformer from Meta AI trained
  on UniRef50 with a masked-language-modelling objective. Checkpoints of
  35 M, 150 M, 650 M, 3 B, and 15 B parameters are available; PROTEA
  benchmarks use the 650 M ``esm2_t33_650M_UR50D`` variant.
- **ESM-C** :cite:`esmc2024`. Compressed ESM family released by EvolutionaryScale
  in 2024. The 300 M checkpoint produces 960-dimensional embeddings at a
  fraction of the inference cost of ESM-2 650 M while preserving most of the
  downstream task performance. ESM-C was the default backend of PROTEA's
  earlier benchmarks because of this favourable cost/accuracy trade-off.
- **Ankh.** Encoder/decoder T5-style protein model from
  ElnaggarLab, available as ``ankh-base`` and ``ankh-large`` checkpoints.
  Loaded via the same ``T5EncoderModel`` path as ProtT5, but the backend
  forces ``bfloat16`` on CUDA (FP16 overflows to ``NaN``) and tokenises
  char-by-char with ``is_split_into_words=True`` because Ankh's
  SentencePiece vocabulary maps literal spaces to ``<unk>``; the
  ``<AA2fold>`` prefix is never injected. Ankh base drives every rung of
  the literature ladder, and the eight models are read under its recipe at
  one rung (:doc:`ADR-D67 </adr/D67-the-literature-ladder>`).

All four backends are wrapped by a single ``EmbeddingConfig`` row that
records the model checkpoint, layer selection, pooling strategy, and any
post-processing (L2 normalisation). This discipline is necessary for
reproducibility: a prediction run annotated with ``embedding_config_id`` can
always be replayed against the exact same model weights and pooling recipe.

Workflow systems for bioinformatics
-----------------------------------

General-purpose workflow engines such as Galaxy :cite:`galaxy2018`,
Snakemake :cite:`snakemake2012`, and Nextflow :cite:`nextflow2017` provide
reproducible pipeline execution, DAG-style task scheduling, and containerised
tool encapsulation. They target the *"compose existing tools"* workflow
pattern: each step wraps a CLI executable, inputs and outputs are files on
disk, and provenance is captured by pinning container digests.

This pattern is poorly suited to PROTEA's domain for three reasons. First,
UniProt ingestion and GO annotation are not one-shot file conversions: they
are stateful, long-running, partial-progress-tolerant processes that must
survive broker disconnects and resume without re-downloading. Second,
embedding computation and KNN prediction operate on shared in-memory state
(the reference cache) that cannot be serialised to files between steps
without prohibitive I/O overhead. Third, the consumers of the output are
interactive users through an HTTP API, not batch scripts; they need
sub-second status queries, structured event timelines, and the ability to
cancel in-flight jobs.

PROTEA is therefore architected as an application with an internal job queue,
not as a pipeline expressed in a DSL. The design draws on the *job queue*
pattern familiar from web applications (Celery, Sidekiq, RQ), adapted to the
scientific computing setting through a strict separation between domain
operations and infrastructure (see :doc:`architecture/system_overview`).

The PIS and FANTASIA precursors
-------------------------------

The **Protein Information System** (PIS) and **FANTASIA** codebases were
developed at CBBIO as end-to-end systems for protein data management and
functional annotation transfer. PIS established the ingestion side: a
PostgreSQL schema, a RabbitMQ-backed job queue, and Python workers that
paginate the UniProt REST API. FANTASIA extended this with GPU embedding
computation and KNN-based annotation transfer using ProtT5 and ESM models.

Both systems proved that the pipeline was tractable at UniProtKB/Swiss-Prot
scale (500 000+ reviewed proteins), but share a structural weakness: each
worker conflates a database session, the AMQP channel, orchestration logic,
and domain code in a single class. The consequences are well-known from
enterprise software :cite:`fowler2002patterns`: unit-testable pieces are hard
to isolate, new operations inherit boilerplate from an unrelated base class,
and partial failures (a broker reconnect mid-job) leave jobs in ambiguous
states because state transitions and business logic share the same session.
PROTEA is an explicit response: it keeps the data model, the queue topology,
and the empirical lessons from PIS/FANTASIA, but rebuilds the execution layer
around an ``Operation`` protocol that is pure domain logic and testable with
a mocked session.

Reproducibility, provenance and the practice this project borrows
-----------------------------------------------------------------

Naming the release a number was read from is the consortium's own instruction:
users should "state the release date and/or version number of the data,
preferably both", and a tool should report the release date and a digital object
identifier along with its results :cite:`gocitationpolicy`, a norm the 2026
database paper repeats :cite:`goconsortium2026`. It is also almost never
followed. Of 235 analyses in 186 articles, 18 reported the version of the gene set
library and 68 the software version, and 95 % of over-representation analyses did
not implement or describe an appropriate background :cite:`wijesooriya2022`.

The practice this project borrows is older and broader than this field.
Reproducibility is proposed as a minimum standard for judging a scientific claim
when full independent replication is not possible, on a spectrum from publication
alone to linked and executable code and data :cite:`peng2011`; access to the
computational steps taken to process data and generate findings is held to be as
important as access to the data themselves :cite:`stodden2016`; and the ten simple
rules give the standard an operational form, with rule 4 versioning every script,
rule 5 recording intermediate results, and rule 9, "Connect Textual Statements to
Underlying Results", which is the rule that the defects found in this project's
own records had broken :cite:`sandve2013`. The community norms name the same two
ingredients, globally unique and persistent identifiers and detailed provenance,
extended explicitly to algorithms, tools and workflows :cite:`fair2016`; they are
cited here as the norm this thesis appeals to and never as evidence that anything
drifts.

The machinery is standing art, which is why recording which code produced which
artefact is not presented here as an invention. Provenance has a standing
recommendation defining it as a record of the entities, activities and agents
involved in producing a piece of data, with derivations between entities
:cite:`provdm2013`; a manifest format packages "all the items that contributed to
a research outcome, including their identifiers, provenance, relations and
annotations" :cite:`rocrate2022`; capturing, storing and querying provenance for
computational tasks is a surveyed subfield with working systems
:cite:`freire2008`; and functional package management exists because users "have
no guarantee that they will be able to reproduce results at a later point in time,
even on the same system" :cite:`guix2015`. Content addressing supplies the other
half, with a measurement behind it: across registered dataset locations, between
5 % and 70 % were intermittently or consistently unresponsive, between 0 % and
66 % produced unstable content, and between 20 % and 75 % were one or the other,
which is why a provenance record pairs a location, a date and a content identifier
:cite:`elliott2020`.

Recording the command is not enough, because the command stops running. Of more
than 9,000 R files from more than 2,000 replication datasets re-executed in a
clean environment, "74% of R files failed to complete without error in the initial
execution, while 56% failed when code cleaning was applied" :cite:`trisovic2022`.
The claim must not be stretched either: a fully reproducible analysis can still
reach a wrong conclusion, so the argument is for preventing bad analyses and not
only for auditing them afterwards :cite:`leekpeng2015`.

The specific hazard this project guards against, a figure in prose that does not
reconcile with the computation behind it, has published analogues in two
directions, neither of them the same thing. Across more than 250,000 p-values from
eight psychology journals between 1985 and 2013, half of the papers using
significance tests contained at least one value inconsistent with its own test
statistic and degrees of freedom, and one in eight contained a grossly
inconsistent one :cite:`nuijten2016`; that is internal arithmetic inconsistency
rather than a number copied wrongly into prose. In this field the analogue is
tool-generated corruption: of 35,175 supplementary spreadsheets screened from 18
journals, 987 files from 704 published articles carried gene name errors, about
one fifth of the papers with gene lists :cite:`ziemann2016`. Both are reasons why
this thesis requires a stated number to be regenerated from the store it came
from, with its population and its filter beside it, rather than typed.

Positioning PROTEA
------------------

Against this backdrop, the contribution of this thesis is the **measurement**.
It is not a new prediction algorithm, and it is no longer the platform either:
the platform is the instrument that makes the measurement repeatable, and an
instrument is not a result. What the literature leaves open is an unattributed
record. A count of what changed is published by the consortium itself for the
release read here :cite:`goreleasestats`, the cause of each individual change
is not, and no work quantifies how much of a release difference is apparatus
rather than knowledge :cite:`phan2025,pitarch2026`. This thesis names the
causes, and attributes to one of them every transition between two releases of
the annotation record that its rules reach, on a declared population, at a
declared grain, with the rule that produced the attribution recorded on the
row, and it keeps the classes in which the apparatus moved apart from the
classes in which a curator added or withdrew a claim. Those two families turn
this chapter into a vocabulary: the apparatus events the literature documents
one at a time, a mapping change, an ontology rule, a change of scope, an
identifier change, a format seam, become classes that a row can carry, and the
curator's own acts, including the statement that no data is available, become
classes of their own
(:doc:`ADR-D77 </adr/D77-a-withdrawn-curated-inference-is-a-world-event>`,
:doc:`ADR-D78 </adr/D78-a-tier-move-is-a-different-grain>`,
:doc:`ADR-D79 </adr/D79-an-absence-of-data-is-a-statement>`).

What the rules do not reach is neither hidden nor set to zero. The events no rule
explains stay on a review list that the model generates per cell before any
reading, with its own n, and the three records above report what is left on that
list and on which population. Publishing that remainder is as much of the
contribution as the attribution is, because the alternatives in print are to
remove the difficulty or to leave it undivided: the closest methodological
precedent sets the negative information-content gain, which is annotation loss,
to zero as a technical issue that does not advance understanding of knowledge
gain :cite:`phan2025`, and the churn work names two sources for a change,
annotation curation and change in the structure or content of the ontology
itself, without splitting any individual change between them
:cite:`jacobson2018`. A review list is a weaker thing to publish than a closed
table, and a truer one.

The second half of the contribution is the discipline those numbers are read
under, stated as a standard the thesis is audited against rather than as a
property it asserts of itself: a population and a grain declared beside a
figure, a null for a headline figure, more than one measure where one would
flatter, aspects and strata that are never pooled, and a chain from each stated
number back to the artefact it came from. The literature supplies the nulls,
the metric plurality, the per-aspect reporting and the chain back to the
artefact :cite:`weber2019,plyusnin2019,friedberg2017,sandve2013,peng2011`, and
measures how rarely they are met :cite:`wijesooriya2022,trisovic2022`. The
standard does not certify itself: the records that land beside this chapter
were read against it by a check that shared no code with the measurement, and
were corrected where a figure stood without its population, its grain or its
filter. What the literature does not supply at all is any of this applied to a
record that is itself the object of study, which is where reproducibility
practice stops being hygiene and becomes the measurement's correctness
condition: an unhashed input, a missing null or a figure quoted without its
population is then a defect in the central claim rather than a detail.

The three architectural invariants, typed operations, a two-session job
lifecycle, and versioned reference data, serve that end. They are what lets an
embedding-based predictor be benchmarked against external tools (Pannzer2,
InterProScan, eggNOG-mapper) under a *fair* temporal holdout, with reference
annotations frozen at ``t0``, ground truth computed from ``t1 - t0``, and every
data source tagged with an immutable version. The literature ladder measures what
each published method adds under that discipline, rung by rung
(:doc:`ADR-D67 </adr/D67-the-literature-ladder>`).

This project's own learned representation enters the thesis as a measured
negative, with its instrument check attached. The encoder was shown not to be
broken before the negative was written, so the negative is about the method: under
a supervised head on byte-identical training inputs it scores below the head built
on a published language model, and what it adds to the ordered champion is a
fraction of what that head adds. Reported that way it is evidence, which is worth
more than a hopeful line would have been. The earlier data-leakage analysis of the
external tools (:doc:`/historical/pre-v227`) and the ablations of the sealed
board's pipeline (:doc:`/ablation`) are part of the platform's history.
