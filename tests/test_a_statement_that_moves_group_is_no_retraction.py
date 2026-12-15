"""A statement that only moves evidence group is no retraction (section 5.4).

A field translation (``IEA`` with ``GO_REF:0000043``) of an entry outside Swiss-Prot is in
the signature group; once the entry is in Swiss-Prot the same key is in the reviewed field
group. The loss in the first group is ``group_change`` (every key that supported it is
still there and another group holds the term) and the gain in the second is
``group_upgrade``. An entry that leaves Swiss-Prot keeps the decision 26 cause
``protein_left`` and its gain is ``group_downgrade``. A term named by other keys at both
ends is ``recoded``. The later snapshot has no secondary accessions, so every event and
count says ``merges_known_t1`` false (decision 5 (b)).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from protea.core.knowledge_presence import read
from protea.core.knowledge_presence.events import LOSS_CAUSES
from protea.core.knowledge_presence.ontology_files import read_end_ontology
from tests.helpers.presence_photos import PhotoSpec, build_from, write_snapshot_list

ENTERS, LEAVES, RECODED = "P66661", "P66662", "P66663"
COMPONENT = {"GO:0005575", "GO:0005622", "GO:0005634"}


def _field(accession: str) -> tuple[str, ...]:
    return (accession, "GO:0005634", "", "IEA", "GO_REF:0000043", "UniProtKB-KW:KW-0539", "UniProt")


def _experimental(accession: str, term: str = "GO:0006412", code: str = "IDA") -> tuple[str, ...]:
    return (accession, term, "", code, "PMID:1", "", "UniProt")


def _store(tmp_path: Path) -> read.Store:
    common = [_experimental(ENTERS), _field(ENTERS), _experimental(LEAVES), _field(LEAVES)]
    specs = [
        PhotoSpec(
            160,
            date(2016, 11, 1),
            [*common, _experimental(RECODED, "GO:0003824")],
            swissprot={LEAVES: "b" * 32, RECODED: "c" * 32},
            secondaries=[],
        ),
        PhotoSpec(
            172,
            date(2017, 11, 22),
            [*common, _experimental(RECODED, "GO:0003824", "IMP")],
            swissprot={ENTERS: "a" * 32, RECODED: "c" * 32},
        ),
    ]
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 172, specs))
    assert manifest["status"] == "complete"
    return read.open_store(folder)


def test_a_statement_that_moves_group_is_no_retraction(tmp_path: Path) -> None:
    store = _store(tmp_path)
    axis = read_end_ontology(tmp_path / "obo" / "172.obo")
    events = read.transition(store, 160, 172, [ENTERS, LEAVES, RECODED], axis).events
    found = {(e["accession"], e["group"], e["event"], e["origin"] or e["cause"]) for e in events}
    assert LOSS_CAUSES.index("group_change") < LOSS_CAUSES.index("retraction")
    entered = {e["term"] for e in events if e["accession"] == ENTERS and e["event"] == "loss"}
    assert entered == COMPONENT
    assert (ENTERS, "signature_electronic", "loss", "group_change") in found
    assert (ENTERS, "reviewed_field_electronic", "gain", "group_upgrade") in found
    assert (LEAVES, "reviewed_field_electronic", "loss", "protein_left") in found
    assert (LEAVES, "signature_electronic", "gain", "group_downgrade") in found
    assert not any(e["cause"] == "retraction" for e in events)
    recoded = [e for e in events if e["event"] == "recoded"]
    assert [(e["accession"], e["term"]) for e in recoded] == [(RECODED, "GO:0003824")]
    assert recoded[0]["swissprot_same_sequence"] is True
    assert all(e["swissprot_same_sequence"] is False for e in events if e["accession"] == ENTERS)


def test_a_step_without_secondaries_says_its_merges_are_unknown(tmp_path: Path) -> None:
    store = _store(tmp_path)
    axis = read_end_ontology(tmp_path / "obo" / "172.obo")
    assert [s.merges_known for s in store.snapshots] == [True, False]
    events = read.transition(store, 160, 172, [ENTERS, LEAVES, RECODED], axis).events
    assert events and all(e["merges_known_t1"] is False for e in events)
    rows = read.counts(store, [ENTERS, LEAVES, RECODED], axis)["rows"]
    assert rows and {row["merges_known_t1"] for row in rows} == {False}
    assert {row["horizon_band"] for row in rows} == {"within_two_years"}
