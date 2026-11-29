ADR-D65: The explainable sources of a cut: segment families and count maps, built from what the cut knows
==========================================================================================================

:Status: Proposed (2026-11-17). Step 5 of the replication plan the author
         approved that day ("Sigamos tus recomendaciones"): the
         explainable-units family, rebuilt from zero inside the platform. This
         record covers its first two sources, the count map (rung 12a of
         ADR-D67) and the segment families it reads. Homology transfer and the
         combination of sources are rungs 2a, 2b and 7 to 11 of ADR-D67; the
         fingerprints are parked as recorded research (the author,
         2026-11-29); a species source waits for a dated taxonomy per cut.
         Amended 2026-11-29 to agree with ADR-D67 and develop.
:Date: 2026-11-17
:Author: Francisco Miguel Perez Canales
:Phase: platform refactor, phase 5 (methods), explainable-units family
:Depends on: ADR-D59 (the photo of a cut), ADR-D61 (the homology table, its
             pinned MMseqs2), ADR-D63 (the lexicon bank), ADR-D64 (fitting inside
             the platform)

Context: the explainable-units family reads GO from its own units by counting
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The laboratory's explainable line names a protein by the units the lexicon cuts
it into, and reads each unit into GO by counting the annotated proteins that
carry it. Its two steps on 211->227 were these (laboratory numbers, set aside
by ADR-D64 as targets, kept here as a guide):

- **The count map over themes** (card 1): for unit u and term t,
  ``p(u, t) = (K_u(t) + m * pi(t)) / (N_u + m)``, where N_u counts the donors
  whose sequence has a segment of u, K_u(t) those whose closed state holds t,
  pi(t) is the aspect's base rate and m one strength per aspect. With
  ``lexico-93k``'s themes it gave 0.2786.
- **The count map over segment families** (card 2): segments linked by residue
  homology across themes with MMseqs2, grouped and joined by profiles, with no
  label and no Pfam. With ``lexico-93k``'s segment families at the permissive
  scope it gave 0.3417, the explainable-units family's best single source.

The lexicon bank (ADR-D63) gives every member sequence of the photos its
segments and columns. Nothing in the platform turns them into segment families
or reads them into GO.

Decision
~~~~~~~~

**1. A source is a function of one cut.** For a window t0 -> t1, every source
is built at t0 from the photo of t0 and from nothing later:

- its donors are the photo's ``truth`` members (142,514 at 211);
- a donor's state is its truth-channel rows of GOA t0 closed under the photo's
  ontology, with its NOT terms;
- its targets are the window's declared target set (its toy sample or its
  evaluation targets), read from the query set that declares it and never from
  the window's truth (ADR-D67, decision 12); a window that declares none gives
  the proteins its truth scores.

The source cuts are the opening cuts of an instance's windows: 160, 177, 194
and 211 for instance 211; 160, 177, 194, 211 and 227 for instance 227. Cut 205
only ends a window.

**2. The segment families of a cut are a file stage on the cluster** (ADR-D61's
pattern). For one cut and one lexicon, on CPU, with the segment families of both
scopes:

- *Inputs:* the lexicon bank's cut shards, the donors' md5s and the md5s of the
  superset members that are not donors (484,157 members at 211).
- *Cores:* a segment's residues minus every insert run longer than its own
  number of match residues.
- *Searches:* ADR-D61's pinned MMseqs2 (18-8cc5c, the laboratory's own
  version): donor cores all against all, their reversed cores as decoys, and
  the other cores against the donor cores. Sensitivity 7.5, at most 1,000
  targets per query, E-value 0.1.
- *Decoys:* every core of a decoy component of more than 10 cores is masked.
- *Links:* both coverages at least 0.5. The strict scope keeps E times the
  donor cores below 8.6e-5; the permissive scope keeps E below 32,768 over the
  donor cores. A link that covers only one side is a partial link.
- *Groups:* a greedy set cover over the links; every member links to its
  representative directly, so nothing chains.
- *Segment families:* a profile per group, searched against the
  representatives and against the reversed representatives; two groups join
  when the profile finds the other's representative within the scope. The
  profile step's E-value starts at the scope's and is lowered until at most
  three reversed representatives are found.
- *Clans:* components of the segment families joined by partial links. They
  are reported, not used as units.
- *Targets:* a non-donor segment takes the segment family of its best link to a
  donor core.

The outputs are ``segments.parquet`` (md5, start, end, theme, core length,
donor, index), one ``families-<scope>.parquet`` per scope (each segment with its
group, family, clan and mask) and the manifest ``segment-families.json``.
``load_segment_families`` verifies them against the lexicon bank and the photo
and declares them in a ``segment_families`` table; the files go to the artifact
store. No label is read. The population is chosen by the cut's truth
membership, and the row says so.

**3. The count map of a cut is a fit on** ``protea.training`` **(CPU).**

- *Units:* the lexicon's themes, or the segment families of one scope (strict
  or permissive).
- *Counts:* per aspect, N_u, K_u(t) and pi(t), over the donors.
- *Strength:* m, one per aspect, fitted on the donors alone by the bits of
  leaving each donor's exclusion group out of its own units (golden search on
  log m). The window's targets never enter it.
- *Exclusion:* what a reading leaves out of a target's units, and the fit out
  of each donor's own, by the run's ``exclusion``: ``accession``, the protein's
  own accession only, so a twin under another accession stays a donor (the
  platform's retrieval rule, ADR-D67 decision 5, and the recipe's), or
  ``sequence``, the donors that share its md5 (itself, its merged aliases and
  its identical twins), the laboratory's rule. The laboratory's near-identical
  components are not kept: they moved its map by +0.0002 on 211->227.
- *Storage:* the map (K, N, pi and m per unit and term) is a weight file of a
  new kind, ``count_map``, registered with the annotation set it counted.

**4. The reading writes predictions with their witness.**

- A target's score for t is the largest p over its units, floored at pi(t).
- Its NOT terms at t0 and their descendants are taken out, and so are the
  roots.
- The ``top`` best terms per target and aspect are kept (100 by default), or,
  with ``top`` null, every term at or above the evaluator's first grid
  threshold (the grid floor), which is the recipe's reading.
- Every row keeps its witness (the unit, K and N after the exclusion) as its
  ``prediction_explanation``.

The prediction set belongs to a ``method`` of the explainable-units family
(ADR-D64), one per variant.

**5. The first source replicated is the theme map.** It needs no MMseqs2 and
checks the reading, the explanations and the evaluator end to end. The segment
family maps follow. The variant the recipe reads is a choice among declared
candidates (ADR-D67, decision 10): the reference is ``lexico-93k``'s segment
families at the permissive scope; the candidates are its strict scope, its
themes and ``lexico-final``'s segment families at the permissive scope, picked
on the fitting windows and confirmed once on 211->227.

Consequences
~~~~~~~~~~~~

- Every cut has its own segment families. A protein can belong to different
  segment families at 194 and at 211, because the donors changed. That is the
  point: instance 211 sees nothing after 211.
- The segment families cost MMseqs2 runs on the cluster: per cut, about half a
  million donor cores against themselves and about one million other cores
  (1,067,454 at 211 with ``lexico-93k``) against them. A pilot measures one cut
  before the rest run.
- Half of the cores are shorter than 25 residues and rarely link, so many
  segments stay without a segment family. The laboratory measured this; the
  theme units cover them.
- The maps are fits, so they wait for the author's word (ADR-D64, decision 6).

Alternatives considered
~~~~~~~~~~~~~~~~~~~~~~~

- **One set of segment families over all six photos.** Membership after t0 is
  information after t0. Rejected.
- **Segment families over UniRef at scale** (the laboratory's card 6,
  discovery). Parked: it changes the population, not the method.
- **The laboratory's near-identical components for the exclusion.** The
  policies differed by +0.0002 on the map. The md5 group is exact and needs no
  component table, and it is kept.
