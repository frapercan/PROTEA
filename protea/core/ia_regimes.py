"""Evidence regimes for Information Accretion corpora.

IA is not a property of an ontology. It is estimated from term frequencies over
an annotation corpus, so an IA table is identified by FOUR axes:

    (ontology_snapshot, annotation_set, evidence_regime, cohort)

The fourth, :data:`IA_COHORTS`, says which proteins of the corpus count.

The third axis is the one that is easiest to lose and the most expensive to get
wrong. Measured on the v226 pivot (``releases/2025-03-16``) against the GOA
v226 corpus, which is 89.8 percent IEA:

    IA (all evidence)                     max 18.956   mean 3.261
    IA (experimental_evidence_codes)      max 15.943   mean 2.681
    IA_cafa6.tsv                          max 15.880   mean 2.647

    experimental_evidence_codes vs IA_cafa6   mean abs diff 0.0918   pearson r 0.9924
    all evidence vs IA_cafa6                  mean abs diff 0.8081   pearson r 0.9495

Restricting to the scored evidence regime moves the table 8.8x closer to the
reference. An IA computed over all evidence mostly measures how ubiquitous
electronic annotation is, which is not the quantity CAFA weights by.

A regime name is stored on the artifact alongside the RESOLVED code list, so a
table produced today keeps its meaning even if a regime definition is later
revised.

The regimes are named by their content: ``experimental_evidence_codes`` was
called ``lafa``, after the reference that scores on it, and
``strict_experimental`` was called ``experimental``, until 2026-11-30. A table
computed before stores its earlier name, which reads as the current one
(:func:`regime_name`, :data:`protea.core.earlier_names.EVIDENCE_REGIMES`).
"""

from __future__ import annotations

from types import MappingProxyType

from protea.core import earlier_names

# The thirteen experimental evidence codes: experimental, high-throughput
# experimental, plus IC and TAS, the set LAFA scores on. This is the regime to use
# for board-comparable IA.
EXPERIMENTAL_EVIDENCE_CODES: tuple[str, ...] = (
    "EXP",
    "IDA",
    "IPI",
    "IMP",
    "IGI",
    "IEP",
    "HTP",
    "HDA",
    "HMP",
    "HGI",
    "HEP",
    "IC",
    "TAS",
)

# The strict experimental six, without the high-throughput variants and
# without the curator-inference codes.
STRICT_EXPERIMENTAL_EVIDENCE: tuple[str, ...] = (
    "EXP",
    "IDA",
    "IPI",
    "IMP",
    "IGI",
    "IEP",
)

# ``None`` means no evidence predicate at all: every annotation in the set.
EVIDENCE_REGIMES: MappingProxyType[str, tuple[str, ...] | None] = MappingProxyType(
    {
        "experimental_evidence_codes": EXPERIMENTAL_EVIDENCE_CODES,
        "strict_experimental": STRICT_EXPERIMENTAL_EVIDENCE,
        "all": None,
    }
)

#: Which proteins of the corpus count. ``every_protein`` is what every stored
#: table did. ``swissprot`` keeps the Swiss-Prot list of the UniProt release
#: paired with the corpus's cut photo, which is the cohort LAFA computes its
#: information accretion over: its workflow filters each GAF to that list before
#: anything else (``protea.core.own_graph_frame``).
IA_COHORTS: tuple[str, ...] = ("every_protein", "swissprot")

#: The default is deliberately the board-comparable one. An IA table computed
#: over all evidence is a valid object but answers a different question, so it
#: has to be asked for by name.
DEFAULT_REGIME = "experimental_evidence_codes"


def regime_name(name: str) -> str:
    """A regime under its current name; an earlier name resolves to it."""
    return earlier_names.current(earlier_names.EVIDENCE_REGIMES, name)


def regime_spellings(name: str) -> tuple[str, ...]:
    """Every name a stored table of the regime ``name`` may hold, the current one first."""
    return earlier_names.spellings(earlier_names.EVIDENCE_REGIMES, name)


def resolve_regime(name: str) -> tuple[str, ...] | None:
    """Resolve a regime name, current or earlier, to its evidence code tuple.

    Returns ``None`` for the unrestricted regime. Raises ``ValueError`` for an
    unknown name rather than falling back to a default: silently widening the
    corpus is exactly the failure this module exists to prevent.
    """
    current = regime_name(name)
    if current not in EVIDENCE_REGIMES:
        raise ValueError(
            f"unknown evidence regime {name!r}; known regimes: {sorted(EVIDENCE_REGIMES)}"
        )
    return EVIDENCE_REGIMES[current]
