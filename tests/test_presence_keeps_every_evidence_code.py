"""Invariant 2 (the store's half): every evidence code kept.

A photo holding one row of every code the photo's channel table knows gives one key per
code: the evidence code is a signal, never a filter.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from protea.core.cut_photo.formats import KNOWN_CODES
from protea.core.knowledge_presence.keys import CODES
from tests.helpers.presence_photos import PhotoSpec, build_from, write_snapshot_list

REFERENCES = {"IEA": ("GO_REF:0000002", "InterPro:IPR000001"), "ND": ("GO_REF:0000015", "")}


def test_presence_keeps_every_evidence_code(tmp_path: Path) -> None:
    rows = [
        ("P11111", "GO:0006412", "", code, *REFERENCES.get(code, ("PMID:1", "")), "UniProt")
        for code in sorted(KNOWN_CODES)
    ]
    spec = PhotoSpec(160, date(2016, 11, 1), rows, swissprot={"P11111": "a" * 32})
    folder, manifest = build_from(tmp_path, write_snapshot_list(tmp_path, 160, [spec]))
    codes = {
        CODES[k]
        for k in pq.read_table(folder / "keys.parquet", columns=["code"]).column("code").to_pylist()
    }
    assert codes == set(KNOWN_CODES)
    assert manifest["snapshots"][0]["keys_by_code"] == dict.fromkeys(sorted(KNOWN_CODES), 1)
