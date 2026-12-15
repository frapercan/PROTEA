"""The fact families a protein facts store holds, and what each reads.

A protein fact is ``(accession, family, value)``: something the paired UniProt release
says about an entry, as written there (knowledge-state data model addendum, section
5.2). The families are declared here once, each with the ``uint8`` code the store's
files hold, so a reader names a family the way the store does and a new family never
renumbers an old one.

**Read from the Swiss-Prot flat file** (:mod:`protea.core.protein_facts.flat_file`):

- ``entry_version`` and ``sequence_version`` (``DT``): the version numbers; the dates
  are provenance only, a version change between releases is the signal;
- ``protein_existence`` (``PE``): the level, 1 to 5;
- ``keyword`` (``KW``): the keyword as written;
- ``ec_number`` (``DE`` ``EC=``): the EC number as written;
- ``subcellular_location`` (``CC SUBCELLULAR LOCATION``): each location as written,
  its evidence, its note and an old layout's qualifier (``(By similarity)``,
  ``(Probable)``, ``(Potential)``) left out;
- ``interpro`` and ``pfam`` (``DR``): the InterPro id; the Pfam id with its hit count,
  as ``PF00069;1``;
- ``signature`` (``DR``): ``<database>:<id>`` of the other signature databases,
  :data:`SIGNATURE_DATABASES`, a renamed database under its successor's name
  (:data:`SIGNATURE_DATABASE_SUCCESSORS`: a TIGRFAMs id is written ``NCBIfam:TIGR00001``
  before the rename as after it);
- ``pathway`` (``DR Reactome``, ``DR UniPathway``) and ``reaction`` (the Rhea ids of
  ``CC CATALYTIC ACTIVITY``, as ``RHEA:<n>``);
- ``organism``, ``taxon`` and ``lineage`` (``OS``, ``OX``, ``OC``): the organism as
  written, its NCBI taxon id and the lineage UniProt wrote at that release;
- ``virus_host`` (``OH``): the host's NCBI taxon id;
- ``interaction_partner`` (``CC INTERACTION``): the partner's accession (an isoform or a
  chain read as its entry; ``Self`` as the entry's own accession);
- ``literature`` (``RX``): the PubMed id;
- ``feature_key`` (``FT``): the set of feature keys, no positions and no names;
- ``secondary_structure_key`` (``FT HELIX``, ``STRAND``, ``TURN``) and
  ``structure_classification`` (``DR Gene3D``, ``DR SUPFAM``): the facts the flat file
  derives from solved structures, included as their own families by the author's
  decision B14 (b) so a reader can leave them out. A Gene3D id is written without the
  ``G3DSA:`` prefix the old layouts gave it (``Gene3D:1.10.510.10``). No PDB file is read, and the ``DR``
  lines that name structures (PDB, PDBsum and the like) are not read either.

Not read: every other ``DR`` database (``DR GO`` among them: GOA holds those
annotations), every other ``CC`` topic (free text; the text arm is parked) and the
sequence.

**Read from a member's own GAF rows** (:mod:`protea.core.protein_facts.seen_through_gaf`):
a member outside Swiss-Prot has no flat-file entry, so the store reads the with/from
column of its own rows at the snapshot, under decision B6 (a). Each with/from entry whose
database :data:`WITH_FROM_FAMILIES` lists is a fact of that family, flagged as seen
through the GAF by the table it is stored in; ``annotation_rule`` (UniRule and ARBA) has
no flat-file counterpart. A keyword and a location are written there by their ids
(``KW-0067``, ``SL-0039``), not by their names as the flat file writes them, and a Pfam id
without the hit count the flat file gives it. An entry of another database is not read,
but it is counted: each snapshot records its unread entries per database
(``with_from_unread``), so a database missing from :data:`WITH_FROM_FAMILIES` shows there
rather than only as a higher mask rate. ``PANTHER`` entries (the tree nodes ``PTN...`` of
phylogenetic inference rows) are among those counted, not read: they name the node an
annotation was inferred from, not the family signatures (``PTHR...``) the flat file writes.

Standard library only.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Final

#: Every family, by its code in the store's files. A code is never reused.
FAMILIES: Final[MappingProxyType[int, str]] = MappingProxyType(
    {
        1: "entry_version",
        2: "sequence_version",
        3: "protein_existence",
        4: "keyword",
        5: "ec_number",
        6: "subcellular_location",
        7: "interpro",
        8: "pfam",
        9: "signature",
        10: "pathway",
        11: "reaction",
        12: "organism",
        13: "taxon",
        14: "lineage",
        15: "virus_host",
        16: "interaction_partner",
        17: "literature",
        18: "feature_key",
        19: "secondary_structure_key",
        20: "structure_classification",
        21: "annotation_rule",
    }
)
#: The code of each family, by its name.
CODES: Final[MappingProxyType[str, int]] = MappingProxyType(
    {name: code for code, name in FAMILIES.items()}
)

ENTRY_VERSION: Final[int] = CODES["entry_version"]
SEQUENCE_VERSION: Final[int] = CODES["sequence_version"]
PROTEIN_EXISTENCE: Final[int] = CODES["protein_existence"]
KEYWORD: Final[int] = CODES["keyword"]
EC_NUMBER: Final[int] = CODES["ec_number"]
SUBCELLULAR_LOCATION: Final[int] = CODES["subcellular_location"]
INTERPRO: Final[int] = CODES["interpro"]
PFAM: Final[int] = CODES["pfam"]
SIGNATURE: Final[int] = CODES["signature"]
PATHWAY: Final[int] = CODES["pathway"]
REACTION: Final[int] = CODES["reaction"]
ORGANISM: Final[int] = CODES["organism"]
TAXON: Final[int] = CODES["taxon"]
LINEAGE: Final[int] = CODES["lineage"]
VIRUS_HOST: Final[int] = CODES["virus_host"]
INTERACTION_PARTNER: Final[int] = CODES["interaction_partner"]
LITERATURE: Final[int] = CODES["literature"]
FEATURE_KEY: Final[int] = CODES["feature_key"]
SECONDARY_STRUCTURE_KEY: Final[int] = CODES["secondary_structure_key"]
STRUCTURE_CLASSIFICATION: Final[int] = CODES["structure_classification"]
ANNOTATION_RULE: Final[int] = CODES["annotation_rule"]

#: The ``DR`` databases read as ``signature`` facts: the sequence signatures InterPro
#: integrates, beside InterPro and Pfam, which have their own families.
SIGNATURE_DATABASES: Final[frozenset[str]] = frozenset(
    {
        "CDD",
        "HAMAP",
        "NCBIfam",
        "PANTHER",
        "PIRSF",
        "PRINTS",
        "ProDom",
        "PROSITE",
        "SFLD",
        "SMART",
        "TIGRFAMs",
    }
)
#: A signature database renamed or absorbed, by its successor: its ids are written under
#: the successor's name, so the rename is no transition. NCBIfam took the TIGRFAMs models
#: in with their ids (``TIGR00001``).
SIGNATURE_DATABASE_SUCCESSORS: Final[MappingProxyType[str, str]] = MappingProxyType(
    {"TIGRFAMs": "NCBIfam"}
)
#: The ``DR`` databases read as ``pathway`` facts.
PATHWAY_DATABASES: Final[frozenset[str]] = frozenset({"Reactome", "UniPathway"})
#: The ``DR`` databases read as ``structure_classification`` facts (decision B14 (b)).
STRUCTURE_CLASSIFICATION_DATABASES: Final[frozenset[str]] = frozenset({"Gene3D", "SUPFAM"})
#: The feature keys read as ``secondary_structure_key`` facts (decision B14 (b)).
SECONDARY_STRUCTURE_KEYS: Final[frozenset[str]] = frozenset({"HELIX", "STRAND", "TURN"})

#: The with/from databases of a GAF row read as facts of a member outside Swiss-Prot: each
#: database with its family and the database name its value is written under, as the flat
#: file writes that family's values (``HAMAP:MF_00001``, ``PROSITE:PS00001`` and
#: ``NCBIfam:TIGR00001`` as its ``signature`` facts), or ``None`` when the value is the id
#: alone (``IPR000001``, as its ``interpro`` facts). A database a GAF spells otherwise
#: (``Prosite``, ``JCVI_TIGRFAMS`` on sequence-model rows) is written under the flat file's
#: name.
WITH_FROM_FAMILIES: Final[MappingProxyType[str, tuple[int, str | None]]] = MappingProxyType(
    {
        "InterPro": (INTERPRO, None),
        "Pfam": (PFAM, None),
        "HAMAP": (SIGNATURE, "HAMAP"),
        "Prosite": (SIGNATURE, "PROSITE"),
        "JCVI_TIGRFAMS": (SIGNATURE, "NCBIfam"),
        "UniRule": (ANNOTATION_RULE, "UniRule"),
        "ARBA": (ANNOTATION_RULE, "ARBA"),
        "UniProtKB-KW": (KEYWORD, None),
        "UniProtKB-SubCell": (SUBCELLULAR_LOCATION, None),
        "EC": (EC_NUMBER, None),
        "UniPathway": (PATHWAY, "UniPathway"),
        "RHEA": (REACTION, "RHEA"),
        "Rhea": (REACTION, None),
    }
)


def family_name(code: int) -> str:
    """The name of a family code; an unknown code is refused."""
    try:
        return FAMILIES[code]
    except KeyError:
        raise ValueError(f"{code} is not a protein fact family") from None


def with_from_fact(entry: str) -> tuple[int, str] | None:
    """The fact one with/from entry of a GAF row names, or ``None`` when it names none.

    ``InterPro:IPR000001`` gives ``(interpro, "IPR000001")``, ``HAMAP:MF_00001`` gives
    ``(signature, "HAMAP:MF_00001")``, ``JCVI_TIGRFAMS:TIGR00001`` gives
    ``(signature, "NCBIfam:TIGR00001")``, and ``RHEA:10000`` and ``Rhea:RHEA:10000`` both
    give ``(reaction, "RHEA:10000")``; a UniProtKB accession, a GO id or an empty entry gives
    nothing.
    """
    database, colon, identifier = entry.strip().partition(":")
    if not colon or not identifier:
        return None
    declared = WITH_FROM_FAMILIES.get(database)
    if declared is None:
        return None
    family, written_under = declared
    return family, f"{written_under}:{identifier}" if written_under else identifier


__all__ = [
    "ANNOTATION_RULE",
    "CODES",
    "EC_NUMBER",
    "ENTRY_VERSION",
    "FAMILIES",
    "FEATURE_KEY",
    "INTERACTION_PARTNER",
    "INTERPRO",
    "KEYWORD",
    "LINEAGE",
    "LITERATURE",
    "ORGANISM",
    "PATHWAY",
    "PATHWAY_DATABASES",
    "PFAM",
    "PROTEIN_EXISTENCE",
    "REACTION",
    "SECONDARY_STRUCTURE_KEY",
    "SECONDARY_STRUCTURE_KEYS",
    "SEQUENCE_VERSION",
    "SIGNATURE",
    "SIGNATURE_DATABASES",
    "SIGNATURE_DATABASE_SUCCESSORS",
    "STRUCTURE_CLASSIFICATION",
    "STRUCTURE_CLASSIFICATION_DATABASES",
    "SUBCELLULAR_LOCATION",
    "TAXON",
    "VIRUS_HOST",
    "WITH_FROM_FAMILIES",
    "family_name",
    "with_from_fact",
]
