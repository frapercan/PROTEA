"""The key of the knowledge presence store, read from a photo's rows."""

from __future__ import annotations

import pyarrow as pa
import pytest

from protea.core.knowledge_presence.keys import (
    CODES,
    ELECTRONIC_KINDS,
    KeyRefused,
    evidence_group,
    go_id_text,
    go_number,
    key_table,
    kind_of_reference,
)


def test_a_go_id_is_kept_as_written() -> None:
    assert go_number("GO:0005515") == 5515
    assert go_id_text(5515) == "GO:0005515"
    with pytest.raises(KeyRefused):
        go_number("GO:5515")


def test_an_electronic_reference_names_its_kind() -> None:
    assert ELECTRONIC_KINDS[kind_of_reference("GO_REF:0000002")] == "signature"
    assert ELECTRONIC_KINDS[kind_of_reference("GO_REF:0000107")] == "orthology"
    assert ELECTRONIC_KINDS[kind_of_reference("GO_REF:", "UniProtKB-KW:KW-0472")] == "field"
    with pytest.raises(KeyRefused):
        kind_of_reference("GO_REF:9999999")


def test_a_field_translation_moves_group_with_review() -> None:
    field = ELECTRONIC_KINDS.index("field")
    assert evidence_group("IEA", field, reviewed=True) == "reviewed_field_electronic"
    assert evidence_group("IEA", field, reviewed=False) == "signature_electronic"
    assert evidence_group("IDA", 0, reviewed=False) == "truth"
    assert evidence_group("IBA", 0, reviewed=True) == "phylogenetic"
    with pytest.raises(KeyRefused):
        evidence_group("IEA", 0, reviewed=True)


def test_a_row_becomes_its_key() -> None:
    batch = pa.table(
        {
            "accession": ["P1", "P1", "P2"],
            "go_id": ["GO:0006412", "GO:0006412", "GO:0005634"],
            "qualifier": ["NOT|enables", "enables", "located_in"],
            "code": ["IDA", "IDA", "IEA"],
            "reference": ["PMID:1", "PMID:1", "GO_REF:0000107"],
            "with_from": ["", "", "Ensembl:ENSG1"],
            "assigned_by": ["AspGD", "UniProt", "Ensembl"],
            "taxon": ["taxon:9606|taxon:562", "taxon:9606", "taxon:10090"],
            "channel": ["truth", "truth", "orthology_electronic"],
        }
    )
    keys = key_table(batch, {"AspGD": "ASPGD"}).to_pylist()
    assert [k["negated"] for k in keys] == [True, False, False]
    assert [k["assigner"] for k in keys] == ["ASPGD", "UniProt", "Ensembl"]
    assert [CODES[k["code"]] for k in keys] == ["IDA", "IDA", "IEA"]
    assert [k["electronic_kind"] for k in keys] == [0, 0, ELECTRONIC_KINDS.index("orthology")]
    assert [k["taxon"] for k in keys] == [9606, 9606, 10090]
    assert [k["go_id"] for k in keys] == [6412, 6412, 5634]
