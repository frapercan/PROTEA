"""Evidence tokens: the records behind a window's candidate rows, one token per record.

The copy-refine-generate reader (rung 11b, ADR-D69 decision 1) reads every column the trees
over the sources read (rung 11a) and, besides, the records behind those columns as tokens:

- **neighbour tokens**: the closest donor behind each nearest-neighbour sub-source's row (the
  donor the trees' donor columns read), one token per row of the donor's t0 photo at the
  row's term, with the donor's rank and cosine distance in the query's retrieval and its
  admission route and identity band;
- **homology tokens**: each homology-vote sub-source's evidence row, the best voter of a
  (target, term), with its local and global identity, bits, e-value and twin flag, the
  protein's total vote weight and the voters carrying the term, and the voter's route and band;
- **own tokens**: each of the protein's own t0 rows, one per (protein, term, channel).

The other donors a neighbour set's ledger names for a row (the trees read none of them)
are the extra ``retrieval_depth_donors``, tokens of the same columns. A nearest-neighbour
sub-source whose source is not one of the trees' donor sources (an own-encoder, residue-word
or theme-mass neighbour) has no donor any trees column reads: its ledger donors are the
extra ``other_neighbour_donors``, never ``same_as_trees``.

Every token carries its GO term and its evidence channel (``evidence_channel``, the channel
of :mod:`protea.core.cut_photo.channels`). Evidence codes are a signal, never a filter
(the author's rule of 2026-12-10): the tokens keep every annotation of every evidence
channel, and the column ``behind_the_score`` marks the rows the sub-source's score was
computed from (the donor rows its retrieval admitted, the own rows of the channels its
own sub-sources read, every evidence row of a homology vote).

A token is linked to a candidate when the candidate is its GO term or one of its ancestors
under the window's ancestry, the closure the restored source scores carry
(:mod:`protea.core.evidence_tokens.links`). Every column of the trees' export but the
information accretion is recomputed from the tokens and the scores by the trees' own
functions (:mod:`protea.core.evidence_tokens.recompute`), the test that the reader's
information is the trees'.

Every file of an export carries its class (:data:`FILE_CLASSES`): ``same_as_trees`` for the
records behind the trees' columns, ``extra:<name>`` for each declared extra (:data:`EXTRAS`).
A reader configuration reads only its own classes.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Final

#: Where an export's files live in the store: ``evidence-tokens/<window>/<mode>/<sha256>/``.
PREFIX: Final[str] = "evidence-tokens"
#: The export's manifest, whose sha256 names the export.
MANIFEST: Final[str] = "manifest.json"
#: The parity tables of the export's inputs, as :mod:`protea.core.input_coverage` writes them.
COVERAGE: Final[str] = "coverage.json"

#: A fitting window's export (labels only for the expanded rows) or the read window's (no truth).
MODES: Final[tuple[str, ...]] = ("fit", "apply")

#: The class of the records behind the trees' columns.
SAME_AS_TREES: Final[str] = "same_as_trees"

#: The declared extras an export may write, in the order the reader's comparisons read them.
EXTRAS: Final[tuple[str, ...]] = (
    "known_state",
    "own_nonexperimental_summary",
    "donor_detail",
    "pair_alignments",
    "retrieval_depth_donors",
    "world_source",
    "candidate_expansion",
    "other_neighbour_donors",
)


def extra_class(name: str) -> str:
    """The class of an extra's files: ``extra:<name>``."""
    if name not in EXTRAS:
        raise ValueError(f"{name!r} is not an extra; the extras are {list(EXTRAS)}")
    return f"extra:{name}"


#: The candidate rows: keys, the protein's t0 category and placement band.
CANDIDATES: Final[str] = "candidates.parquet"
#: Each sub-source's calibrated probability and raw score on the candidates it proposes.
SUB_SOURCE_SCORES: Final[str] = "sub_source_scores.parquet"
NEIGHBOUR_TOKENS: Final[str] = "neighbour_tokens.parquet"
HOMOLOGY_TOKENS: Final[str] = "homology_tokens.parquet"
OWN_TOKENS: Final[str] = "own_tokens.parquet"
#: The donors a neighbour set's ledger names beyond each row's closest, as neighbour tokens.
RETRIEVAL_DEPTH_DONORS: Final[str] = "retrieval_depth_donors.parquet"
#: Every ledger donor of the nearest-neighbour sub-sources whose donors no trees column reads
#: (a source outside the trees' donor sources), as neighbour tokens.
OTHER_NEIGHBOUR_DONORS: Final[str] = "other_neighbour_donors.parquet"
KNOWN_TERMS: Final[str] = "known_terms.parquet"
OWN_SUMMARY: Final[str] = "own_summary.parquet"
DONOR_DETAIL: Final[str] = "donor_detail.parquet"
PAIR_ALIGNMENTS: Final[str] = "pair_alignments.parquet"
WORLD_SOURCE: Final[str] = "world_source.parquet"
EXPANDED_ROWS: Final[str] = "expanded_rows.parquet"

#: Each data file's class, and the extra that writes it (None for the trees' records).
FILE_CLASSES: Final = MappingProxyType(
    {
        CANDIDATES: SAME_AS_TREES,
        SUB_SOURCE_SCORES: SAME_AS_TREES,
        NEIGHBOUR_TOKENS: SAME_AS_TREES,
        HOMOLOGY_TOKENS: SAME_AS_TREES,
        OWN_TOKENS: SAME_AS_TREES,
        KNOWN_TERMS: extra_class("known_state"),
        OWN_SUMMARY: extra_class("own_nonexperimental_summary"),
        DONOR_DETAIL: extra_class("donor_detail"),
        PAIR_ALIGNMENTS: extra_class("pair_alignments"),
        RETRIEVAL_DEPTH_DONORS: extra_class("retrieval_depth_donors"),
        WORLD_SOURCE: extra_class("world_source"),
        EXPANDED_ROWS: extra_class("candidate_expansion"),
        OTHER_NEIGHBOUR_DONORS: extra_class("other_neighbour_donors"),
    }
)

#: The token files, whose ``behind_the_score`` column marks the rows a score was computed from.
TOKEN_FILES: Final[tuple[str, ...]] = (
    NEIGHBOUR_TOKENS,
    HOMOLOGY_TOKENS,
    OWN_TOKENS,
    RETRIEVAL_DEPTH_DONORS,
    OTHER_NEIGHBOUR_DONORS,
)


def files_of(extras: tuple[str, ...]) -> tuple[str, ...]:
    """The data files an export with ``extras`` writes, in :data:`FILE_CLASSES`' order."""
    wanted = {SAME_AS_TREES, *(extra_class(name) for name in extras)}
    return tuple(name for name, kind in FILE_CLASSES.items() if kind in wanted)


__all__ = [
    "CANDIDATES",
    "COVERAGE",
    "DONOR_DETAIL",
    "EXPANDED_ROWS",
    "EXTRAS",
    "FILE_CLASSES",
    "HOMOLOGY_TOKENS",
    "KNOWN_TERMS",
    "MANIFEST",
    "MODES",
    "NEIGHBOUR_TOKENS",
    "OWN_SUMMARY",
    "OTHER_NEIGHBOUR_DONORS",
    "OWN_TOKENS",
    "PAIR_ALIGNMENTS",
    "PREFIX",
    "RETRIEVAL_DEPTH_DONORS",
    "SAME_AS_TREES",
    "SUB_SOURCE_SCORES",
    "TOKEN_FILES",
    "WORLD_SOURCE",
    "extra_class",
    "files_of",
]
