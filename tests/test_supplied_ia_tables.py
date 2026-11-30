"""A supplied IA table pinned by content is read only when its bytes are that table.

The CAFA 6 table is no longer in the repository, so every test here works on a small
synthetic stand-in: a few GO lines written to ``tmp_path``, whose sha256 is put in
the registry in place of the real pin.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from protea.core import supplied_ia_tables as supplied
from protea.core.band_registry import BANDS, ia_token
from protea.core.operations._evaluation_artifacts import resolve_ia_file
from protea.core.operations.predict_go_terms import _ia_feature as ia_feature

STAND_IN = "IA_stand_in.tsv"
LINES = "GO:0000001\t0.5\nGO:0000002\t1.25\nGO:0003674\t0.0\n"


def _emit(*_args: object, **_kwargs: object) -> None:
    return None


def _write(folder: Path, name: str, text: str = LINES) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def _pin(monkeypatch: pytest.MonkeyPatch, sha256: str) -> None:
    table = supplied.SuppliedIaTable(sha256=sha256, lines=3, source="the stand-in", history="none")
    monkeypatch.setattr(supplied, "SUPPLIED_IA_TABLES", {STAND_IN: table})


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class TestTheCheck:
    def test_a_copy_with_the_pinned_bytes_is_accepted(self, tmp_path, monkeypatch) -> None:
        copy = _write(tmp_path, STAND_IN)
        _pin(monkeypatch, _sha256(copy))
        assert supplied.verify_supplied_ia_table(str(copy), str(copy)) == _sha256(copy)

    def test_a_copy_with_other_bytes_is_refused(self, tmp_path, monkeypatch) -> None:
        _pin(monkeypatch, _sha256(_write(tmp_path, "expected.tsv")))
        copy = _write(tmp_path, STAND_IN, LINES.replace("1.25", "1.26"))
        with pytest.raises(supplied.SuppliedIaTableMismatch, match="not to its pin"):
            supplied.verify_supplied_ia_table(str(copy), str(copy))

    def test_the_source_names_the_table_not_the_copy(self, tmp_path, monkeypatch) -> None:
        """A downloaded copy is called ia.tsv; the URL it came from says what it is."""
        _pin(monkeypatch, "0" * 64)
        copy = _write(tmp_path, "ia.tsv")
        with pytest.raises(supplied.SuppliedIaTableMismatch):
            supplied.verify_supplied_ia_table(str(copy), f"s3://bucket/tables/{STAND_IN}")

    def test_a_table_without_a_pin_is_left_alone(self, tmp_path, monkeypatch) -> None:
        _pin(monkeypatch, "0" * 64)
        copy = _write(tmp_path, "IA.tsv")
        assert supplied.verify_supplied_ia_table(str(copy), str(copy)) is None

    def test_a_missing_copy_is_left_to_the_reader_that_opens_it(
        self, tmp_path, monkeypatch
    ) -> None:
        _pin(monkeypatch, "0" * 64)
        assert supplied.verify_supplied_ia_table(str(tmp_path / STAND_IN), STAND_IN) is None


class TestThePin:
    def test_the_published_table_is_pinned_by_a_sha256(self) -> None:
        table = supplied.SUPPLIED_IA_TABLES["IA_cafa6.tsv"]
        assert len(table.sha256) == 64
        assert int(table.sha256, 16) >= 0
        assert table.lines > 0

    def test_every_pinned_name_is_a_supplied_table_a_band_accepts(self) -> None:
        accepted = {token for band in BANDS.values() for token in band.ia_tokens}
        assert set(supplied.SUPPLIED_IA_TABLES) <= accepted
        assert ia_token("/operator/copies/IA_cafa6.tsv") in supplied.SUPPLIED_IA_TABLES

    def test_the_repository_no_longer_ships_the_table(self) -> None:
        root = Path(__file__).resolve().parents[1]
        assert not (root / "data" / "benchmarks" / "IA_cafa6.tsv").exists()


class TestTheReaders:
    def test_the_evaluation_refuses_a_payload_table_with_other_bytes(
        self, tmp_path, monkeypatch
    ) -> None:
        _pin(monkeypatch, "0" * 64)
        copy = _write(tmp_path, STAND_IN)
        snapshot = MagicMock(ia_url=None)
        with pytest.raises(supplied.SuppliedIaTableMismatch):
            resolve_ia_file(str(tmp_path), snapshot, str(copy), _emit)

    def test_the_evaluation_reports_the_sha256_it_checked(self, tmp_path, monkeypatch) -> None:
        copy = _write(tmp_path, STAND_IN)
        _pin(monkeypatch, _sha256(copy))
        emit = MagicMock()
        assert resolve_ia_file(str(tmp_path), MagicMock(ia_url=None), str(copy), emit) == str(copy)
        resolved = [
            c for c in emit.call_args_list if c[0][0] == "evaluate_prediction_set.ia_resolved"
        ]
        assert resolved[0][0][2] == {"ia_path": str(copy), "content_sha256": _sha256(copy)}

    def test_the_prediction_feature_refuses_a_table_with_other_bytes(
        self, tmp_path, monkeypatch
    ) -> None:
        _pin(monkeypatch, "0" * 64)
        copy = _write(tmp_path, STAND_IN)
        monkeypatch.setenv("PROTEA_IA_FEATURE_PATH", str(copy))
        ia_feature._cached_ia_map.cache_clear()
        with pytest.raises(supplied.SuppliedIaTableMismatch):
            ia_feature._load_ia_feature_map(MagicMock(), MagicMock(), None, _emit)

    def test_the_prediction_feature_reads_a_table_with_the_pinned_bytes(
        self, tmp_path, monkeypatch
    ) -> None:
        copy = _write(tmp_path, STAND_IN)
        _pin(monkeypatch, _sha256(copy))
        monkeypatch.setenv("PROTEA_IA_FEATURE_PATH", str(copy))
        ia_feature._cached_ia_map.cache_clear()
        out = ia_feature._load_ia_feature_map(MagicMock(), MagicMock(), None, _emit)
        assert out == {"GO:0000001": 0.5, "GO:0000002": 1.25, "GO:0003674": 0.0}
        ia_feature._cached_ia_map.cache_clear()
