"""The dates the world model's rebuilt past reads under ``earliest_annotation_dates``.

:mod:`protea.core.world_model.earliest_dates` on a small ontology: a refresh-dated source's
rows are undated; every other row takes the earliest date the same row carries in the photos
before the cut; a date never moves later. The export reads these rows on Postgres in
``test_world_model_training_set_on_postgres.py``.
"""

from __future__ import annotations

from datetime import date

from protea.core._end_ontology import EndOntology
from protea.core.world_model.cut_states import DatedRow, cut_states, earlier_date
from protea.core.world_model.earliest_dates import (
    EARLIEST_ANNOTATION_DATES,
    REFRESH_DATED_ASSIGNERS,
    dated_rows,
    earliest_dates,
    row_key,
)

F_ROOT, BINDING, KINASE = "GO:0003674", "GO:0005488", "GO:0016301"
P_ROOT, PHOSPHORYLATION = "GO:0008150", "GO:0016310"
#: An old id of the kinase term, which the cut names by its alt_id.
OLD_KINASE = "GO:0000999"
ONTOLOGY = EndOntology(
    live={F_ROOT: "F", BINDING: "F", KINASE: "F", P_ROOT: "P", PHOSPHORYLATION: "P"},
    parents={
        BINDING: frozenset({F_ROOT}),
        KINASE: frozenset({F_ROOT}),
        PHOSPHORYLATION: frozenset({P_ROOT}),
    },
    alt_ids={OLD_KINASE: KINASE},
    replaced_by={},
)
#: The cut's date and the rebuilt past's last date, three years before.
CUT_DATE = date(2022, 9, 16)
LAST = earlier_date(CUT_DATE, 1096)


def test_the_rule_names_and_the_refresh_dated_source() -> None:
    assert EARLIEST_ANNOTATION_DATES == "earliest_annotation_dates"
    assert REFRESH_DATED_ASSIGNERS == frozenset({"IntAct"})
    assert LAST == "20190916"


def test_a_key_names_the_term_as_the_cut_does_and_reads_the_code_as_the_states_do() -> None:
    assert row_key(ONTOLOGY, "P1", OLD_KINASE, "IDA", "UniProt") == ("P1", KINASE, "IDA", "UniProt")
    assert row_key(ONTOLOGY, "P1", KINASE, "ECO:0000314", "") == ("P1", KINASE, "IDA", None)
    assert row_key(ONTOLOGY, "P1", "GO:0001234", "IDA", "UniProt") is None


def test_the_earliest_date_of_each_row_in_the_photos_before_the_cut() -> None:
    earlier = [
        ("P1", KINASE, "IDA", "UniProt", "20180101"),
        ("P1", OLD_KINASE, "IDA", "UniProt", "20160101"),
        ("P1", KINASE, "IDA", "UniProt", None),
        ("P1", KINASE, "IMP", "UniProt", "20100101"),
        ("P1", "GO:0001234", "IDA", "UniProt", "20000101"),
    ]
    found, read = earliest_dates(ONTOLOGY, earlier)
    assert found == {
        ("P1", KINASE, "IDA", "UniProt"): "20160101",
        ("P1", KINASE, "IMP", "UniProt"): "20100101",
    }
    assert read == 3


def test_a_refresh_dated_source_is_undated_and_every_other_row_takes_its_earliest_date() -> None:
    earliest = {
        ("P1", KINASE, "IDA", "UniProt"): "20160101",
        ("P2", BINDING, "IPI", "IntAct"): "20150101",
        ("P3", PHOSPHORYLATION, "IMP", "MGI"): "20210101",
        ("P6", KINASE, "IDA", "UniProt"): "20210101",
    }
    rows = [
        ("P1", KINASE, "IDA", "20220101", False, "UniProt"),
        ("P2", BINDING, "IPI", "20220910", False, "IntAct"),
        ("P3", PHOSPHORYLATION, "IMP", "20200101", False, "MGI"),
        ("P4", KINASE, "IDA", "20220101", False, "UniProt"),
        ("P1", BINDING, "IMP", "20220101", True, "UniProt"),
        ("P5", KINASE, "IDA", None, False, "UniProt"),
        ("P6", KINASE, "IDA", "", False, "UniProt"),
    ]
    dated, counts = dated_rows(ONTOLOGY, rows, earliest)
    assert dated == [
        ("P1", KINASE, "IDA", "20160101", False),
        ("P2", BINDING, "IPI", None, False),
        # An earlier photo's later date does not move a date.
        ("P3", PHOSPHORYLATION, "IMP", "20200101", False),
        ("P4", KINASE, "IDA", "20220101", False),
        ("P1", BINDING, "IMP", "20220101", True),
        ("P5", KINASE, "IDA", None, False),
        # A row without a date stays undated, whatever an earlier photo dates it: the rebuilt
        # past counts it earlier already.
        ("P6", KINASE, "IDA", None, False),
    ]
    assert counts == {"refresh_dated_rows": 1, "rows_dated_earlier": 1}


def test_the_rule_only_takes_pseudo_gains_away() -> None:
    """The same rows rebuilt under each rule: what the earliest dates hold earlier was a
    pseudo-gain under the rows' own dates, and nothing becomes one."""
    rows = [
        ("P1", KINASE, "IDA", "20220101", False, "UniProt"),
        ("P2", BINDING, "IPI", "20220910", False, "IntAct"),
        ("P3", PHOSPHORYLATION, "IMP", "20210101", False, "MGI"),
        # Undated at the cut, dated after the past's last date in an earlier photo.
        ("P4", KINASE, "IDA", None, False, "UniProt"),
    ]
    earliest = {
        ("P1", KINASE, "IDA", "UniProt"): "20160101",
        ("P4", KINASE, "IDA", "UniProt"): "20210101",
    }

    def gains(dated: list[tuple[str, str, str, str | None, bool]]) -> dict[str, frozenset[str]]:
        states = cut_states(ONTOLOGY, [DatedRow(a, g, c, d) for a, g, c, d, _ in dated], {}, LAST)
        return {p: states.closed[p] - states.earlier.get(p, frozenset()) for p in states.closed}

    own = gains([(a, g, c, d, n) for a, g, c, d, n, _ in rows])
    earliest_rule = gains(dated_rows(ONTOLOGY, rows, earliest)[0])
    assert own["P1"] == {F_ROOT, KINASE} and own["P2"] == {F_ROOT, BINDING}
    assert earliest_rule["P1"] == frozenset() and earliest_rule["P2"] == frozenset()
    assert own["P3"] == earliest_rule["P3"] == {P_ROOT, PHOSPHORYLATION}
    assert own["P4"] == earliest_rule["P4"] == frozenset()
    assert all(earliest_rule[p] <= own[p] for p in own)
