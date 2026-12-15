"""An ``IEA`` key's reference is left out of ``references.parquet`` only where its electronic
kind and with/from prefixes decide it at that snapshot (ontology and annotation history,
section 4.5, whose assumption is checked per snapshot instead of assumed).

At 160 two GO_REFs of the same kind (``field``) share the with/from prefix ``EC``, so the
assumption fails there: both references are kept for that snapshot and the manifest names
the (snapshot, kind, prefixes). At 172 every ``field`` row with ``EC`` writes one GO_REF, and
the signature rows one GO_REF throughout, so no ``IEA`` reference is stored for them: the
per-snapshot counts in ``snapshots[].sides`` decode them.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq

from protea.core.knowledge_presence import read, side_read
from tests.helpers.presence_companions import with_companions
from tests.helpers.presence_photos import (
    SCENARIO_DATES,
    PhotoSpec,
    build_from,
    write_snapshot_list,
)

SWISSPROT = {"P11111": "a" * 32, "Q22222": "b" * 32, "O33333": "c" * 32}
EC, SIGNATURE = "GO:0003824", "GO:0005634"


def _specs() -> list[PhotoSpec]:
    def rows(second_reference: str) -> list[tuple[str, ...]]:
        return [
            ("P11111", EC, "", "IEA", "GO_REF:0000003", "EC:1.1.1.1", "UniProt"),
            ("Q22222", EC, "", "IEA", second_reference, "EC:1.1.1.2", "UniProt"),
            ("O33333", SIGNATURE, "", "IEA", "GO_REF:0000002", "InterPro:IPR000001", "InterPro"),
            ("P11111", "GO:0005515", "", "IDA", "PMID:1", "", "UniProt"),
        ]

    return [
        PhotoSpec(160, SCENARIO_DATES[160], rows("GO_REF:0000041"), swissprot=SWISSPROT),
        PhotoSpec(172, SCENARIO_DATES[172], rows("GO_REF:0000003"), swissprot=SWISSPROT),
    ]


def _references(store: read.Store, release: int, accession: str, go_id: str) -> list[str]:
    state = side_read.side_state(store, release, [accession])
    (key,) = [k for k in state[accession]["keys"] if k["go_id"] == go_id]
    return list(key["reference"])


def test_electronic_references_are_kept_where_their_kind_does_not_decide(
    tmp_path: Path,
) -> None:
    listed = with_companions(write_snapshot_list(tmp_path, 172, _specs()), _specs())
    folder, manifest = build_from(tmp_path, listed)
    assert manifest["status"] == "complete"
    assert manifest["electronic_references_kept"] == [
        {
            "release": 160,
            "electronic_kind": "field",
            "with_from_prefixes": "EC",
            "references": ["GO_REF:0000003", "GO_REF:0000041"],
        }
    ]
    counted = [record["sides"]["electronic_references"] for record in manifest["snapshots"]]
    assert counted[0] == [
        {
            "electronic_kind": "field",
            "with_from_prefixes": "EC",
            "reference": "GO_REF:0000003",
            "rows": 1,
        },
        {
            "electronic_kind": "field",
            "with_from_prefixes": "EC",
            "reference": "GO_REF:0000041",
            "rows": 1,
        },
        {
            "electronic_kind": "signature",
            "with_from_prefixes": "InterPro",
            "reference": "GO_REF:0000002",
            "rows": 1,
        },
    ]
    assert counted[1][0] == {
        "electronic_kind": "field",
        "with_from_prefixes": "EC",
        "reference": "GO_REF:0000003",
        "rows": 2,
    }
    store = read.open_store(folder)
    # Kept at 160, where field and EC do not decide; left to the counts at 172.
    assert _references(store, 160, "Q22222", EC) == ["GO_REF:0000041"]
    assert _references(store, 172, "Q22222", EC) == []
    assert _references(store, 160, "P11111", EC) == ["GO_REF:0000003"]
    assert _references(store, 172, "P11111", EC) == []
    # The signature's GO_REF is decided at every snapshot: never stored.
    assert _references(store, 160, "O33333", SIGNATURE) == []
    # A key that is not IEA keeps its reference everywhere.
    assert _references(store, 172, "P11111", "GO:0005515") == ["PMID:1"]
    stored = pq.read_table(folder / "references.parquet").column("reference").to_pylist()
    assert sorted(stored) == ["GO_REF:0000003", "GO_REF:0000041", "PMID:1"]
