"""The protein facts of a Swiss-Prot flat file, family by family (addendum 5.2).

Each family reads what the addendum lists, in the old layouts and the current ones; the
structure-derived families are kept apart (decision B14 (b)); PDB, GO, EMBL and free text
are never read; a GAF row's with/from entries name the facts of a member outside
Swiss-Prot (decision B6 (a)).
"""

from __future__ import annotations

import io
from collections import Counter

import pyarrow as pa
import pytest

from protea.core.protein_facts import families as fam
from protea.core.protein_facts.families import family_name, with_from_fact
from protea.core.protein_facts.flat_file import iter_flat_file_entries
from protea.core.protein_facts.seen_through_gaf import facts_of_rows
from tests.helpers.protein_facts_photos import (
    A0,
    P1,
    P1_NEW,
    P1_NEW_FAMILIES,
    P1_OLD,
    P1_OLD_FAMILIES,
    R6,
    small_entry,
)


def _facts(text: str) -> list[tuple[str, str]]:
    (entry,) = list(iter_flat_file_entries(io.BytesIO(text.encode())))
    return [(family_name(code), value) for code, value in entry.facts]


def _by_family(facts: list[tuple[str, str]]) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for family, value in facts:
        found.setdefault(family, []).append(value)
    return found


class TestTheOldLayout:
    def test_every_family_counts_as_written_by_hand(self) -> None:
        assert dict(Counter(family for family, _ in _facts(P1_OLD))) == P1_OLD_FAMILIES

    def test_each_family_keeps_its_value_as_written(self) -> None:
        found = _by_family(_facts(P1_OLD))
        assert found["entry_version"] == ["150"] and found["sequence_version"] == ["1"]
        assert found["keyword"] == ["3D-structure", "ATP-binding", "Kinase", "Transferase"]
        assert found["subcellular_location"] == ["Cytoplasm", "Nucleus"]
        assert found["pfam"] == ["PF00069;1"]
        # A TIGRFAMs id is written under NCBIfam, its successor.
        assert found["signature"] == ["NCBIfam:TIGR00001", "PROSITE:PS50011", "SMART:SM00220"]
        assert found["pathway"] == ["Reactome:R-HSA-0000001", "UniPathway:UPA00001"]
        assert found["lineage"] == [
            "Eukaryota; Metazoa; Chordata; Craniata; Vertebrata; Euteleostomi; Mammalia; "
            "Primates; Hominidae; Homo"
        ]
        assert found["organism"] == ["Homo sapiens (Human)"]
        # Self is the entry's own accession; a partner's gene name is not read; a
        # cross-species partner is read as any other.
        assert found["interaction_partner"] == ["P0C6X7", "P11111", "Q22222"]
        assert found["literature"] == ["1000001", "1000002"]
        assert found["feature_key"] == ["BINDING", "CHAIN", "DOMAIN"]

    def test_the_structure_derived_facts_are_families_of_their_own(self) -> None:
        found = _by_family(_facts(P1_OLD))
        assert found["secondary_structure_key"] == ["HELIX", "STRAND"]
        # The old G3DSA: prefix is left out, as the current layout leaves it out.
        assert found["structure_classification"] == ["Gene3D:1.10.510.10", "SUPFAM:SSF56112"]

    def test_pdb_go_embl_and_free_text_are_never_read(self) -> None:
        values = " ".join(value for _, value in _facts(P1_OLD))
        for absent in ("1ABC", "GO:0004674", "X00001", "Phosphorylates", "stress"):
            assert absent not in values


class TestTheCurrentLayout:
    def test_every_family_counts_as_written_by_hand(self) -> None:
        assert dict(Counter(family for family, _ in _facts(P1_NEW))) == P1_NEW_FAMILIES

    def test_evidence_isoforms_and_wrapped_lines_are_read_through(self) -> None:
        found = _by_family(_facts(P1_NEW))
        assert found["keyword"] == ["ATP-binding", "Kinase", "Transferase"]
        assert found["ec_number"] == ["2.7.11.1"] and found["taxon"] == ["9606"]
        assert found["subcellular_location"] == [
            "Cell membrane; Single-pass membrane protein",
            "Cytoplasm",
        ]
        # The entry's own side comes first and is not the partner; the partner's isoform
        # and a chain (PRO_0000449623 [P0DTD1]) read as their entries, a Xeno item is skipped.
        assert found["interaction_partner"] == ["O33333", "P0DTD1", "P11111", "Q9BYF1"]
        assert found["signature"] == ["NCBIfam:TIGR00001", "PANTHER:PTHR24345"]
        # A Rhea compound is no reaction.
        assert found["reaction"] == ["RHEA:17989"]
        assert found["feature_key"] == ["CHAIN", "DOMAIN"]
        assert found["secondary_structure_key"] == ["TURN"]
        assert found["pfam"] == ["PF00069;2"]

    def test_a_host_and_a_small_entry(self) -> None:
        found = _by_family(_facts(small_entry("O33333", 7, "Repeat", host=True)))
        assert found["virus_host"] == ["9606"] and found["taxon"] == ["10090"]
        assert found["protein_existence"] == ["2"] and found["keyword"] == ["Repeat"]


def _minimal(*lines: str) -> str:
    return "\n".join(["ID   ONE_HUMAN   Reviewed;   10 AA.", "AC   P11111;", *lines, "//"]) + "\n"


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (
            "CC   -!- SUBCELLULAR LOCATION: Cell membrane; Multi-pass membrane protein "
            "(Potential). Nucleus (By similarity). Cytoplasm (Probable).",
            "CC   -!- SUBCELLULAR LOCATION: Cell membrane {ECO:0000255}; Multi-pass membrane "
            "protein {ECO:0000255}. Nucleus {ECO:0000250}. Cytoplasm {ECO:0000305}.",
        ),
        ("DR   Gene3D; G3DSA:1.10.510.10; -; 1.", "DR   Gene3D; 1.10.510.10; -; 1."),
        ("DR   TIGRFAMs; TIGR00001; TIGR00001; 1.", "DR   NCBIfam; TIGR00001; TIGR00001; 1."),
        (
            "CC   -!- INTERACTION:\nCC       P0C6X7:rep (xeno); NbExp=1; IntAct=EBI-1, EBI-9;",
            "CC   -!- INTERACTION:\nCC       P11111; P0C6X7: rep; Xeno; NbExp=1; IntAct=EBI-1, "
            "EBI-9;",
        ),
    ],
    ids=["location-qualifier", "gene3d-prefix", "tigrfams-rename", "cross-species-partner"],
)
def test_a_layout_change_is_no_transition(old: str, new: str) -> None:
    """The same fact written in the old layout and in the current one reads as one value."""
    assert _facts(_minimal(old)) == _facts(_minimal(new)) != []


def test_an_entry_lists_its_accessions_primary_first() -> None:
    (entry,) = list(iter_flat_file_entries(io.BytesIO(P1_OLD.encode())))
    assert (entry.accessions, entry.existence) == (["P11111", "Q99999"], "1")
    assert entry.facts == sorted(set(entry.facts))


@pytest.mark.parametrize(
    ("entry", "fact"),
    [
        ("InterPro:IPR000001", (fam.INTERPRO, "IPR000001")),
        ("HAMAP:MF_00001", (fam.SIGNATURE, "HAMAP:MF_00001")),
        ("UniRule:UR000000001", (fam.ANNOTATION_RULE, "UniRule:UR000000001")),
        ("ARBA:ARBA00000001", (fam.ANNOTATION_RULE, "ARBA:ARBA00000001")),
        ("UniProtKB-KW:KW-0067", (fam.KEYWORD, "KW-0067")),
        ("UniProtKB-SubCell:SL-0039", (fam.SUBCELLULAR_LOCATION, "SL-0039")),
        ("EC:2.7.11.1", (fam.EC_NUMBER, "2.7.11.1")),
        ("UniPathway:UPA00031", (fam.PATHWAY, "UniPathway:UPA00031")),
        ("RHEA:10000", (fam.REACTION, "RHEA:10000")),
        ("Pfam:PF00069", (fam.PFAM, "PF00069")),
        ("Prosite:PS50011", (fam.SIGNATURE, "PROSITE:PS50011")),
        ("JCVI_TIGRFAMS:TIGR00001", (fam.SIGNATURE, "NCBIfam:TIGR00001")),
        ("Rhea:RHEA:10000", (fam.REACTION, "RHEA:10000")),
        ("UniProtKB:P12345", None),
        ("GO:0005515", None),
        ("Ensembl:ENSG1", None),
        ("", None),
        ("InterPro:", None),
    ],
)
def test_a_with_from_entry_names_a_fact_or_none(entry: str, fact: tuple[int, str] | None) -> None:
    assert with_from_fact(entry) == fact


def test_the_with_from_entries_no_family_reads_are_counted_by_database() -> None:
    rows = pa.table(
        {
            "accession": [A0, A0, A0, P1, R6],
            "with_from": [
                "InterPro:IPR000001|UniProtKB:P11111",
                "PANTHER:PTN000000001|UniProtKB:P22222,",
                "",
                "Ensembl:ENSG1",
                "GO:0005515|InterPro:",
            ],
        }
    )
    unread: Counter[str] = Counter()
    facts = facts_of_rows(rows, pa.array([A0, R6]), unread)
    assert facts.to_pylist() == [{"accession": A0, "family": fam.INTERPRO, "value": "IPR000001"}]
    # P11111 is not outside Swiss-Prot: its rows are neither read nor counted.
    assert unread == {"UniProtKB": 2, "PANTHER": 1, "GO": 1, "InterPro": 1}


def test_a_family_code_is_never_reused_and_an_unknown_one_is_refused() -> None:
    assert len(set(fam.FAMILIES.values())) == len(fam.FAMILIES)
    assert all(0 < code < 256 for code in fam.FAMILIES)
    with pytest.raises(ValueError, match="not a protein fact family"):
        family_name(0)
