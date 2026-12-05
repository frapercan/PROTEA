"""The lexicon theme mass: its declaration, its configuration, its sparse bank and its load.

A small photo is written on disk the way the photo builder writes it and its population
prepared by the embedding bank's own pass. A lexicon bank of that population is then written
by the lexicon bank's own stage, with a decoder replaced by one whose theme mass of a sequence
depends on that sequence alone, so the stage runs here without a card. The theme mass's bank is
written from it on the processors: its shards hold the mass pass's themes and shares exactly,
and it is checked the way the platform's loader checks a bank (the manifest, the shards, the
recipe the configuration's id derives from, the storage, and the descriptors it is stored
under). Every refusal is covered: before anything is written, while a shard is written, and at
the manifest. The loader refuses a shard holding a null, and the readers of a bank's ``vector``
column (the weighted cosine fusion, a supervised head's training) refuse the sparse bank by
name. With Postgres, the platform loads it into ``sparse_embedding`` and reads back the shards'
entries bit for bit.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from protea.core import lexicon_theme_mass as mass
from protea.core import weighted_cosine_fusion as fusion
from protea.core._evaluation_leakage import FITTED_BACKENDS
from protea.core.embedding_bank.build import prepare_pass
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record
from protea.core.lexicon import decode, model
from protea.core.lexicon_bank import build as lexicon_bank
from protea.core.lexicon_theme_mass import ThemeMassRefused
from protea.core.operations import load_embedding_bank as loader
from protea.core.own_encoder.model import THEMES as SEGMENT_ENCODER_THEMES
from protea.infrastructure.orm.models.embedding.embedding_config import (
    LEXICON_THEME_MASS_BACKEND,
    SPARSE_STORAGE_BACKENDS,
    VALID_BACKENDS,
)
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from protea.services.embeddings_service import InvalidEmbeddingConfigError
from tests.test_load_cut_photo import pg_session  # noqa: F401  (the Postgres fixture)
from tests.test_residue_word_fingerprint import SEQUENCES, _bank

#: The sha256 of lexico-93k's checkpoint, the ladder's reference lexicon.
LEXICO_93K = "9de26aa2bd7b475de542f354bbcb2458dc28947ba910f21e9fbee806a0bbf2dd"
#: The sha256 of lexico-93k's declaration (its theme count, 32,768, and the mass pass's
#: definition). Pinned: another definition of a share would name another configuration.
DECLARATION_OF_LEXICO_93K = "33220b70211124d7ec6f1de61f9faff168091437554798628a71c0c20c4648dd"
#: The small lexicon of the bank tests: its file, its name and its theme count.
WEIGHTS = b"weights"
LEXICON_SHA = hashlib.sha256(WEIGHTS).hexdigest()
NAME = "lexico-test"
THEME_COUNT = 64
#: A sequence the fake decoder gives no mass.
WITHOUT_MASS = SEQUENCES["Q01"]


def _md5(sequence: str) -> str:
    return hashlib.md5(sequence.encode()).hexdigest()


def _mass_of(sequence: str) -> tuple[np.ndarray, np.ndarray]:
    """A theme mass that depends on the sequence alone: one to four themes, half-precision shares."""
    if sequence == WITHOUT_MASS:
        return np.zeros(0, np.int32), np.zeros(0, np.float16)
    digest = hashlib.sha256(sequence.encode()).digest()
    themes = sorted({digest[1 + i] % THEME_COUNT for i in range(1 + digest[0] % 4)})
    # Shares that half precision holds and single precision would round otherwise than a
    # decimal: what the exact conversion has to keep.
    shares = [(1 + digest[10 + i]) / 257 for i in range(len(themes))]
    return np.array(themes, np.int32), np.array(shares, np.float16)


@pytest.fixture
def fake_decoder(monkeypatch: pytest.MonkeyPatch) -> None:
    def cut(lex: Any, seqs: list[str], device: str, budget: Any) -> list[dict]:
        return [
            {
                "segments": [(0, len(s), len(s) % 5)],
                "columns": np.arange(len(s), dtype=np.int16),
                "best_bits": float(len(s)),
            }
            for s in seqs
        ]

    def theme_mass(lex: Any, seqs: list[str], device: str, budget: Any) -> list[tuple]:
        return [_mass_of(s) for s in seqs]

    monkeypatch.setattr(decode, "cut", cut)
    monkeypatch.setattr(decode, "theme_mass", theme_mass)
    monkeypatch.setattr(model, "load_lexicon", lambda path, device: object())


def _lexicon_bank(bank: Path, root: Path) -> str:
    """The lexicon bank of the folder's population, written by its own stage; its manifest's sha256."""
    lexicon = root / "lexico.pt"
    lexicon.write_bytes(WEIGHTS)
    for name in ("cut", "mass"):
        run = {
            "pass": name,
            "lexicon": str(lexicon),
            "lexicon_sha256": LEXICON_SHA,
            "first": 0,
            "last": 999,
            "device": "cpu",
            "run_id": f"{name}-1",
            "stop_after": None,
        }
        lexicon_bank.decode_pass(bank, NAME, run)
    parity = root / "parity.json"
    parity.write_text(json.dumps({"mass": {"proteins": 300, "rows_over_1e-3": 0}}))
    record = {"sha256": LEXICON_SHA, "parity": parity}
    assert lexicon_bank.manifest_pass(bank, NAME, record, "rev")["status"] == "complete"
    return file_sha256(lexicon_bank.lexicon_dir(bank, NAME) / "lexicon-bank.json")


def _banks(root: Path) -> tuple[Path, str]:
    bank = _bank(root)
    return bank, _lexicon_bank(bank, root)


def _run(bank: Path, sha: str, *extra: str) -> int:
    return mass.main(
        [
            "--bank",
            str(bank),
            "--lexicon-bank",
            NAME,
            "--lexicon-bank-sha256",
            sha,
            "--theme-count",
            str(THEME_COUNT),
            "--run-id",
            "job-1",
            "--revision",
            "r",
            *extra,
        ]
    )


def _config() -> str:
    return str(mass.configuration_id(LEXICON_SHA, THEME_COUNT))


def _rewrite(path: Path, change: Callable[[dict[str, Any]], object]) -> str:
    """Change a JSON record in place; the sha256 of the file it becomes."""
    record = read_record(path)
    change(record)
    path.write_text(json.dumps(record))
    return file_sha256(path)


def _lexicon_manifest(bank: Path) -> Path:
    return lexicon_bank.lexicon_dir(bank, NAME) / "lexicon-bank.json"


def _nothing_written(bank: Path) -> bool:
    out = bank / "vectors" / _config()
    return not out.exists() or not any(out.glob("shard-*"))


def _mass_shard_path(bank: Path, shard: int) -> Path:
    return lexicon_bank.lexicon_dir(bank, NAME) / "mass" / f"shard-{shard:05d}.parquet"


def _lists(rows: list[list[Any]], dtype: Any) -> pa.ListArray:
    """Rows of values as a list column of ``dtype`` (half precision included, from numpy)."""
    offsets = np.cumsum([0, *(len(row) for row in rows)]).astype(np.int32)
    flat = np.array([value for row in rows for value in row], dtype=dtype)
    return pa.ListArray.from_arrays(pa.array(offsets), pa.array(flat))


def _tamper_mass_shard(bank: Path, shard: int, change: Callable[[list, list], None]) -> str:
    """Rewrite one mass shard's lists through ``change`` and record its new sha256; the manifest's."""
    path = _mass_shard_path(bank, shard)
    table = pq.read_table(path)
    themes = table.column("themes").to_pylist()
    shares = [[float(v) for v in row] for row in table.column("shares").to_pylist()]
    change(themes, shares)
    rewritten = table.set_column(
        table.schema.get_field_index("themes"), "themes", _lists(themes, np.int32)
    ).set_column(table.schema.get_field_index("shares"), "shares", _lists(shares, np.float16))
    pq.write_table(rewritten, path)
    changed = file_sha256(path)

    def recorded(manifest: dict[str, Any]) -> None:
        manifest["passes"]["mass"]["shards"][shard]["sha256"] = changed

    return _rewrite(_lexicon_manifest(bank), recorded)


def _holding_two_themes(themes: list) -> int:
    """The index of the first protein of a shard that holds two themes or more."""
    return next(i for i, held in enumerate(themes) if len(held) >= 2)


class TestTheConfiguration:
    def test_the_configuration_is_named_after_its_declaration(self) -> None:
        declared = mass.declaration(LEXICON_SHA, THEME_COUNT)
        assert declared == {
            "lexicon_sha256": LEXICON_SHA,
            "theme_count": THEME_COUNT,
            "mass": mass.MASS_DEFINITION,
        }
        canonical = json.dumps(declared, sort_keys=True, separators=(",", ":")) + "\n"
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        assert mass.declaration_sha256(declared) == digest
        recipe = mass.configuration_recipe(digest)
        assert recipe["model_name"] == f"lexicon-theme-mass/{digest}"
        assert recipe["model_backend"] == LEXICON_THEME_MASS_BACKEND == mass.BACKEND
        assert derive_embedding_config_id(recipe) == mass.configuration_id(LEXICON_SHA, THEME_COUNT)

    def test_one_configuration_per_lexicon_and_theme_count(self) -> None:
        ids = {
            mass.configuration_id(LEXICON_SHA, THEME_COUNT),
            mass.configuration_id(LEXICO_93K, THEME_COUNT),
            mass.configuration_id(LEXICON_SHA, THEME_COUNT + 1),
        }
        assert len(ids) == 3
        assert mass.configuration_id(LEXICON_SHA.upper(), THEME_COUNT) == mass.configuration_id(
            LEXICON_SHA, THEME_COUNT
        )

    def test_lexico_93ks_declaration_hashes_as_pinned(self) -> None:
        declared = mass.declaration(LEXICO_93K)
        assert declared["theme_count"] == mass.THEME_COUNT == SEGMENT_ENCODER_THEMES == 32_768
        assert mass.declaration_sha256(declared) == DECLARATION_OF_LEXICO_93K

    def test_a_declaration_needs_a_lexicon_and_a_theme(self) -> None:
        with pytest.raises(ValueError, match="is not the sha256 of a lexicon"):
            mass.declaration("lexico-93k")
        with pytest.raises(ValueError, match="at least one theme"):
            mass.declaration(LEXICON_SHA, 0)
        with pytest.raises(ValueError, match="a declaration of a lexicon theme mass"):
            mass.model_name("not a digest")

    def test_the_tag_is_a_producer_stored_sparse_and_not_a_fitted_one(self) -> None:
        assert mass.BACKEND in VALID_BACKENDS
        assert SPARSE_STORAGE_BACKENDS == {mass.BACKEND}
        assert mass.BACKEND not in FITTED_BACKENDS

    def test_the_body_passes_the_configuration_endpoints_validation(self) -> None:
        body = mass.configuration(LEXICO_93K)
        validated = validate_embedding_config_body(body)
        assert validated["kind"] == "pretrained"
        assert validated["vector_storage"] == "sparse"
        assert validated["trained_on_annotation_set_id"] is None
        assert derive_embedding_config_id(validated) == mass.configuration_id(LEXICO_93K)
        assert DECLARATION_OF_LEXICO_93K in body["description"]
        assert LEXICO_93K in body["description"]
        assert body["display_name"] == "lexicon theme mass of lexicon 9de26aa2bd7b, 32,768 themes"

    def test_the_endpoint_holds_each_producer_to_the_column_it_writes(self) -> None:
        body = mass.configuration(LEXICO_93K)
        for storage, wanted in (("dense", "must be 'sparse'"), ("folded", "must be one of")):
            with pytest.raises(InvalidEmbeddingConfigError, match=wanted):
                validate_embedding_config_body({**body, "vector_storage": storage})
        dense = {key: value for key, value in body.items() if key != "vector_storage"}
        with pytest.raises(InvalidEmbeddingConfigError, match="vector_storage must be 'sparse'"):
            validate_embedding_config_body(dense)
        plm = {
            "model_name": "facebook/esm2_t6_8M_UR50D",
            "model_backend": "esm",
            "layer_indices": [0],
            "layer_agg": "mean",
            "pooling": "mean",
        }
        assert validate_embedding_config_body(plm)["vector_storage"] == "dense"
        with pytest.raises(InvalidEmbeddingConfigError, match="must be 'dense' for model_backend"):
            validate_embedding_config_body({**plm, "vector_storage": "sparse"})


class TestTheBank:
    def test_the_bank_is_one_the_loader_reads(self, tmp_path: Path, fake_decoder: None) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        config = _config()
        manifest = read_record(bank / f"bank-{config}.json")
        assert manifest["status"] == "complete", manifest["refusals"]
        assert manifest["config_id"] == config and manifest["dim"] == THEME_COUNT
        digest = mass.declaration_sha256(mass.declaration(LEXICON_SHA, THEME_COUNT))
        assert manifest["model_revision"] == digest
        assert manifest["vector_storage"] == "sparse" == loader.vector_storage_of(manifest)
        assert manifest["card"] == "cpu" and manifest["token_budgets"] == []
        block = manifest[mass.BLOCK]
        assert set(block) == set(mass.BLOCK_KEYS)
        assert block["lexicon"] == NAME and block["lexicon_sha256"] == LEXICON_SHA
        assert block["lexicon_bank_manifest_sha256"] == sha
        assert block["declaration"] == mass.declaration(LEXICON_SHA, THEME_COUNT)
        assert block["declaration_sha256"] == digest and block["theme_count"] == THEME_COUNT
        held = [len(_mass_of(s)[0]) for s in SEQUENCES.values()]
        assert block["themes_held"] == sum(held) and block["most_themes_held"] == max(held)
        assert block["without_mass"] == 1
        assert block["without_mass_examples"] == [_md5(WITHOUT_MASS)]
        assert len(manifest["shards"]) > 1
        out = bank / "vectors" / config
        assert read_record(out / "runs" / "job-1.json")["lexicon_bank"] == {
            "name": NAME,
            "manifest_sha256": sha,
        }
        recorded = read_record(_lexicon_manifest(bank))["passes"]["mass"]["shards"]
        for shard in manifest["shards"]:
            record = read_record(out / f"shard-{shard['shard']:05d}.json")
            assert record["mass_shard_sha256"] == recorded[shard["shard"]]["sha256"]
        manifest_sha = file_sha256(bank / f"bank-{config}.json")
        assert loader.read_bank_manifest(bank, config, manifest_sha)["sequences"] == len(SEQUENCES)
        loader.check_shards(bank, manifest)
        short, long = loader.descriptors(manifest)
        assert short == f"bank-lexicon-theme-mass-{digest[:12]}-cuts-211"
        assert f"lexicon {NAME}" in long and "64 themes" in long and "stored sparse" in long
        assert "1 sequences without mass have a vector with no entry" in long

    def test_the_shards_hold_the_mass_pass_exactly(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        by_md5 = {_md5(s): s for s in SEQUENCES.values()}
        rows = 0
        for path in sorted((bank / "vectors" / _config()).glob("shard-*.parquet")):
            table = pq.read_table(path)
            assert table.schema.field("themes").type == pa.list_(pa.int32())
            assert table.schema.field("shares").type == pa.list_(pa.float32())
            passed = pq.read_table(_mass_shard_path(bank, int(path.stem[-5:])))
            assert table.column("md5").to_pylist() == passed.column("md5").to_pylist()
            for md5, themes, shares, pass_shares in zip(
                table.column("md5").to_pylist(),
                table.column("themes").to_pylist(),
                table.column("shares").to_pylist(),
                passed.column("shares").to_pylist(),
                strict=True,
            ):
                held, expected = _mass_of(by_md5[md5])
                assert themes == held.tolist()
                # Bit for bit: each single-precision share is the half-precision one.
                found = np.array(shares, dtype=np.float32)
                assert found.tobytes() == expected.astype(np.float32).tobytes()
                assert (
                    found.tobytes()
                    == np.array(pass_shares, np.float16).astype(np.float32).tobytes()
                )
                rows += 1
        assert rows == len(SEQUENCES)

    def test_a_pilot_range_leaves_the_manifest_for_the_last_job(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha, "--first", "0", "--last", "0") == 0
        assert not (bank / f"bank-{_config()}.json").exists()
        assert _run(bank, sha) == 0
        manifest = read_record(bank / f"bank-{_config()}.json")
        assert manifest["status"] == "complete"
        assert manifest["runs"] == ["job-1"]

    def test_a_rerun_resumes_and_a_finished_bank_stays_as_it_was(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        out = bank / "vectors" / _config()
        before = file_sha256(out / "shard-00000.parquet")
        (out / "shard-00001.json").unlink()
        assert _run(bank, sha) == 0
        assert file_sha256(out / "shard-00000.parquet") == before
        assert read_record(bank / f"bank-{_config()}.json")["status"] == "complete"


class TestTheRefusalsBeforeAnythingIsWritten:
    def test_a_lexicon_bank_that_is_not_the_named_manifest(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, _ = _banks(tmp_path)
        assert _run(bank, "0" * 64) == 2
        assert "lexicon-bank.json is missing or does not hash" in capsys.readouterr().err
        assert _run(bank, "a manifest") == 2
        assert "is not the sha256 of a lexicon bank manifest" in capsys.readouterr().err
        assert _nothing_written(bank)

    def test_a_lexicon_bank_that_is_incomplete_or_of_another_population_or_photos(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, _ = _banks(tmp_path)
        path = _lexicon_manifest(bank)
        recorded = path.read_text()
        changes: dict[str, Callable[[dict[str, Any]], object]] = {
            "is not the complete lexicon bank": lambda m: m.update(status="refused"),
            "covers another population": lambda m: m.update(sequences_parquet_sha256="0" * 64),
            "covers other photos": lambda m: m["photos"][0].update(manifest_sha256="0" * 64),
            "does not hold the shards of shards.json": lambda m: m["passes"]["mass"][
                "shards"
            ].pop(),
            "does not name its lexicon's sha256": lambda m: m.update(lexicon_sha256="lexico"),
        }
        for reason, change in changes.items():
            path.write_text(recorded)
            with pytest.raises(ThemeMassRefused, match=reason):
                mass.lexicon_bank_manifest(bank, NAME, _rewrite(path, change))
        assert _nothing_written(bank)

    def test_a_lexicon_bank_without_its_mass_pass(self, tmp_path: Path, fake_decoder: None) -> None:
        bank, _ = _banks(tmp_path)
        changed = _rewrite(_lexicon_manifest(bank), lambda m: m["passes"].pop("mass"))
        with pytest.raises(ThemeMassRefused, match="does not hold the shards of shards.json"):
            mass.lexicon_bank_manifest(bank, NAME, changed)

    def test_a_mass_shard_that_changed_or_is_missing(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, sha = _banks(tmp_path)
        shard = _mass_shard_path(bank, 1)
        original = shard.read_bytes()
        shard.write_bytes(original + b"\n")
        assert _run(bank, sha) == 2
        assert "shard-00001.parquet is missing or does not hash as recorded" in (
            capsys.readouterr().err
        )
        shard.unlink()
        assert _run(bank, sha) == 2
        assert _nothing_written(bank)
        shard.write_bytes(original)
        assert _run(bank, sha) == 0

    def test_a_population_that_changed(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, sha = _banks(tmp_path)
        recorded = (bank / "prepare.json").read_text()
        _rewrite(bank / "prepare.json", lambda p: p.update(sequences_parquet_sha256="0" * 64))
        assert _run(bank, sha) == 2
        assert "sequences.parquet is missing or does not hash" in capsys.readouterr().err
        (bank / "prepare.json").write_text(recorded)
        (bank / "shards.json").unlink()
        assert _run(bank, sha) == 2
        assert "shards.json is missing" in capsys.readouterr().err
        assert _nothing_written(bank)


class TestTheRefusalsWhileAShardIsWritten:
    def test_a_mass_shard_of_other_proteins(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, _ = _banks(tmp_path)
        path = _mass_shard_path(bank, 0)
        table = pq.read_table(path)
        assert table.num_rows > 1
        pq.write_table(table.take(list(range(table.num_rows))[::-1]), path)
        changed = file_sha256(path)

        def recorded(manifest: dict[str, Any]) -> None:
            manifest["passes"]["mass"]["shards"][0]["sha256"] = changed

        assert _run(bank, _rewrite(_lexicon_manifest(bank), recorded)) == 2
        assert "mass shard 0 of lexico-test is not the population's" in capsys.readouterr().err
        assert _nothing_written(bank)

    def test_a_theme_outside_the_theme_count(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha, "--theme-count", "8") == 2
        assert "names a theme outside 0..7" in capsys.readouterr().err

    def test_themes_and_shares_that_do_not_pair_up(
        self, tmp_path: Path, fake_decoder: None, capsys: pytest.CaptureFixture[str]
    ) -> None:
        bank, _ = _banks(tmp_path)

        def one_share_short(themes: list, shares: list) -> None:
            shares[_holding_two_themes(themes)].pop()

        assert _run(bank, _tamper_mass_shard(bank, 0, one_share_short)) == 2
        assert "themes and shares that do not pair up" in capsys.readouterr().err
        assert _nothing_written(bank)

    @pytest.mark.parametrize(
        ("change", "reason"),
        [
            (lambda t, s, i: t[i].reverse(), "themes that do not ascend strictly"),
            (lambda t, s, i: t[i].__setitem__(1, t[i][0]), "themes that do not ascend strictly"),
            (lambda t, s, i: s[i].__setitem__(0, 0.0), "a share that is not positive and finite"),
            (lambda t, s, i: s[i].__setitem__(0, -0.5), "a share that is not positive and finite"),
            (
                lambda t, s, i: s[i].__setitem__(0, float("nan")),
                "a share that is not positive and finite",
            ),
            (
                lambda t, s, i: s[i].__setitem__(0, float("inf")),
                "a share that is not positive and finite",
            ),
        ],
        ids=["descending", "repeated", "zero", "negative", "not-a-number", "infinite"],
    )
    def test_what_a_sparse_row_cannot_hold(
        self,
        tmp_path: Path,
        fake_decoder: None,
        capsys: pytest.CaptureFixture[str],
        change: Callable[[list, list, int], None],
        reason: str,
    ) -> None:
        bank, _ = _banks(tmp_path)
        named: list[int] = []

        def tamper(themes: list, shares: list) -> None:
            index = _holding_two_themes(themes)
            change(themes, shares, index)
            named.append(index)

        sha = _tamper_mass_shard(bank, 0, tamper)
        md5 = pq.read_table(_mass_shard_path(bank, 0)).column("md5").to_pylist()[named[0]]
        assert _run(bank, sha) == 2
        said = capsys.readouterr().err
        assert f"mass shard 0 holds {reason}" in said and f"the first in protein {md5}" in said
        assert _nothing_written(bank)

    def test_more_themes_than_a_sparse_row_stores(
        self, tmp_path: Path, fake_decoder: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bank, sha = _banks(tmp_path)
        monkeypatch.setattr(mass, "MOST_THEMES", 1)
        with pytest.raises(ThemeMassRefused, match="themes, more than the 1 a sparse row stores"):
            mass.masses_pass(mass.ThemeMassRun(bank, NAME, sha, 0, 99, THEME_COUNT))
        assert _nothing_written(bank)


class TestTheRefusalsAtTheManifest:
    def test_a_shard_written_from_another_lexicon_bank(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        # The same mass shards under a rewritten manifest: a rerun skips the shards already
        # written, and the manifest names the lexicon bank they read.
        recorded = _lexicon_manifest(bank).read_text()
        rewritten = _rewrite(_lexicon_manifest(bank), lambda m: m.update(revision="r2"))
        assert _run(bank, rewritten) == 3
        manifest = read_record(bank / f"bank-{_config()}.json")
        assert manifest["status"] == "refused"
        assert "a run read another lexicon bank than the named one" in manifest["refusals"]
        # Under the named manifest again, one shard whose record names another mass shard.
        _lexicon_manifest(bank).write_text(recorded)
        run = mass.ThemeMassRun(bank, NAME, sha, 0, 99, THEME_COUNT)
        assert mass.manifest_pass(run, "r")["status"] == "complete"
        out = bank / "vectors" / _config()
        _rewrite(out / "shard-00000.json", lambda r: r.update(mass_shard_sha256="0" * 64))
        reasons = " ".join(mass.manifest_pass(run, "r")["refusals"])
        assert "1 shards were not written from the named lexicon bank's mass shards" in reasons
        assert "(the first: shard 0)" in reasons

    def test_shards_of_another_declaration_or_theme_count(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        out = bank / "vectors" / _config()
        _rewrite(out / "runs" / "job-1.json", lambda run: run.update(model_revision="0" * 64))
        _rewrite(out / "shard-00000.json", lambda record: record.update(dim=63))
        run = mass.ThemeMassRun(bank, NAME, sha, 0, 99, THEME_COUNT)
        manifest = mass.manifest_pass(run, "r")
        assert manifest["status"] == "refused"
        reasons = " ".join(manifest["refusals"])
        assert "the shards were written under another declaration" in reasons
        assert "a shard's masses do not range over 64 themes" in reasons


class TestTheLoadersChecks:
    def test_a_sparse_banks_shards_must_hold_its_columns(
        self, tmp_path: Path, fake_decoder: None
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        manifest = read_record(bank / f"bank-{_config()}.json")
        loader.check_shards(bank, manifest)
        with pytest.raises(loader.EmbeddingBankRefused, match="of a dense bank"):
            loader.check_shards(bank, {**manifest, "vector_storage": "dense"})
        path = bank / "vectors" / _config() / "shard-00000.parquet"
        table = pq.read_table(path)
        themes = table.column("themes").cast(pa.list_(pa.int64()))
        pq.write_table(table.set_column(1, "themes", themes), path)
        recorded = {**manifest["shards"][0], "sha256": file_sha256(path)}
        tampered = {**manifest, "shards": [recorded, *manifest["shards"][1:]]}
        with pytest.raises(loader.EmbeddingBankRefused, match="of a sparse bank of 64 dimensions"):
            loader.check_shards(bank, tampered)

    @pytest.mark.parametrize(
        ("column", "said"),
        [("themes", "a row whose themes are null"), ("shares", "a null among a row's shares")],
        ids=["a-null-list", "a-null-entry"],
    )
    def test_a_sparse_shard_holding_a_null_is_refused_by_name(
        self, tmp_path: Path, fake_decoder: None, column: str, said: str
    ) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        manifest = read_record(bank / f"bank-{_config()}.json")
        path = bank / "vectors" / _config() / "shard-00000.parquet"
        table = pq.read_table(path)
        rows = table.column(column).to_pylist()
        held = next(i for i, row in enumerate(rows) if row)
        # A null list of themes; or one share null, the row's lengths still paired.
        rows[held] = None if column == "themes" else [None, *rows[held][1:]]
        index = table.schema.get_field_index(column)
        kind = table.schema.field(column).type
        pq.write_table(table.set_column(index, column, pa.array(rows, kind)), path)
        recorded = {**manifest["shards"][0], "sha256": file_sha256(path)}
        tampered = {**manifest, "shards": [recorded, *manifest["shards"][1:]]}
        with pytest.raises(loader.EmbeddingBankRefused, match=f"shard-00000.parquet holds {said}"):
            loader.check_shards(bank, tampered)

    def test_a_vector_keeps_the_entries_it_is_given_and_their_order(self) -> None:
        vector = loader.sparse_vector(
            8, np.array([5, 1], np.int32), np.array([0.25, 1 / 3], np.float32)
        )
        assert vector.dimensions() == 8 and vector.indices() == [5, 1]
        assert (
            np.array(vector.values(), np.float32).tobytes()
            == np.array([0.25, 1 / 3], np.float32).tobytes()
        )
        empty = loader.sparse_vector(8, np.zeros(0, np.int32), np.zeros(0, np.float32))
        assert (empty.dimensions(), empty.indices(), empty.values()) == (8, [], [])


class TestTheReadersOfABanksVectorColumn:
    """A reader of a bank's ``vector`` column refuses the sparse bank by name, from its manifest."""

    @staticmethod
    def _refusal(said: str, reader: str, bank: Path) -> None:
        recipe = read_record(bank / f"bank-{_config()}.json")["recipe"]
        assert said.startswith(f"{reader} reads dense vectors, and embedding configuration")
        assert _config() in said and recipe["model_name"] in said and "sparse_embedding" in said

    def test_the_weighted_cosine_fusion(self, tmp_path: Path, fake_decoder: None) -> None:
        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        manifest = file_sha256(bank / f"bank-{_config()}.json")
        dense = "5a1e0000-0000-0000-0000-000000000072"
        run = fusion.FusionRun(
            bank,
            (fusion.Part(_config(), 0.5), fusion.Part(dense, 0.5)),
            (manifest, "0" * 64),
        )
        with pytest.raises(fusion.FusionRefused) as refused:
            fusion.part_manifests(run)
        self._refusal(str(refused.value), fusion.FUSION_READER, bank)

    def test_a_supervised_heads_training(self, tmp_path: Path, fake_decoder: None) -> None:
        from protea.core.heads import train
        from protea.core.heads.files import HeadInputsRefused

        bank, sha = _banks(tmp_path)
        assert _run(bank, sha) == 0
        manifest = file_sha256(bank / f"bank-{_config()}.json")
        named = {
            "embedding": {
                "embedding_config_id": _config(),
                "bank": {"manifest_sha256": manifest, "dim": THEME_COUNT},
            }
        }
        with pytest.raises(HeadInputsRefused) as refused:
            train.bank_vectors(bank, named, [_md5(SEQUENCES["P01"])])
        self._refusal(str(refused.value), train.TRAINING_READER, bank)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("indices", "values"),
    [
        ([1, 3], [0.5, 0.0]),
        ([3, 1], [0.5, 0.25]),
        ([1, 1], [0.5, 0.25]),
        ([1, 8], [0.5, 0.25]),
        ([1, 3], [0.5, float("nan")]),
        ([1, 3], [0.5, float("inf")]),
    ],
    ids=["zero", "descending", "repeated", "out-of-range", "not-a-number", "infinite"],
)
def test_the_server_refuses_a_binary_row_a_sparse_vector_cannot_hold(
    pg_session: Session,  # noqa: F811
    indices: list[int],
    values: list[float],
) -> None:
    """The loader's binary copy sends a shard's entries as they are, so the server refuses
    a malformed row instead of loading it otherwise than it was written."""
    import psycopg
    from pgvector.psycopg import register_vector

    raw = pg_session.connection().connection.driver_connection
    register_vector(raw)
    vector = loader.sparse_vector(8, np.array(indices, np.int32), np.array(values, np.float32))
    assert vector.indices() == indices
    with pytest.raises(psycopg.Error), raw.cursor() as cur:
        cur.execute("CREATE TEMP TABLE probe (v sparsevec NOT NULL) ON COMMIT DROP")
        with cur.copy("COPY probe (v) FROM STDIN (FORMAT BINARY)") as copy:
            copy.set_types(["sparsevec"])
            copy.write_row((vector,))
    pg_session.rollback()


def _stored_entries(session: Session, config: Any) -> dict[str, tuple[bytes, bytes, int]]:
    """Each stored row's indices and values as bytes, and its dimension, by md5, read in binary."""
    from pgvector.psycopg import register_vector

    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
    from protea.infrastructure.orm.models.sequence.sequence import Sequence

    raw = session.connection().connection.driver_connection
    register_vector(raw)
    query = (
        select(Sequence.sequence_hash, SequenceEmbedding.sparse_embedding)
        .join(SequenceEmbedding, SequenceEmbedding.sequence_id == Sequence.id)
        .where(SequenceEmbedding.embedding_config_id == config)
    )
    compiled = query.compile(dialect=session.get_bind().dialect)
    found: dict[str, tuple[bytes, bytes, int]] = {}
    with raw.cursor(binary=True) as cur:
        cur.execute(str(compiled), compiled.params)
        for md5, vector in cur:
            indices = np.array(vector.indices(), np.int32).tobytes()
            values = np.array(vector.values(), np.float32).tobytes()
            found[str(md5)] = (indices, values, int(vector.dimensions()))
    return found


@pytest.mark.integration
def test_the_platform_loads_the_theme_mass_into_the_sparse_column_bit_for_bit(
    pg_session: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_decoder: None,
) -> None:
    from protea.infrastructure.orm.models.embedding.embedding_bank import EmbeddingBank
    from protea.infrastructure.orm.models.embedding.embedding_config import EmbeddingConfig
    from protea.infrastructure.orm.models.embedding.sequence_embedding import SequenceEmbedding
    from tests.test_load_cut_photo import _load, build_photo

    monkeypatch.setattr(
        loader, "store_manifest", lambda _d, cfg, sha: f"memory://{loader.bank_key_for(cfg, sha)}"
    )
    photo, photo_sha = build_photo(tmp_path)
    _load(pg_session, photo, photo_sha)
    bank = tmp_path / "bank"
    prepare_pass([photo], bank, 8)
    sha = _lexicon_bank(bank, tmp_path)
    assert _run(bank, sha) == 0
    config = mass.configuration_id(LEXICON_SHA, THEME_COUNT)
    pg_session.add(
        EmbeddingConfig(
            **validate_embedding_config_body(mass.configuration(LEXICON_SHA, THEME_COUNT))
        )
    )
    pg_session.commit()
    payload = {
        "bank_dir": str(bank),
        "embedding_config_id": str(config),
        "manifest_sha256": file_sha256(bank / f"bank-{config}.json"),
    }
    result = loader.LoadEmbeddingBankOperation().execute(
        pg_session, payload, emit=lambda *a, **k: None
    )
    pg_session.commit()
    row = pg_session.execute(
        select(EmbeddingBank).where(EmbeddingBank.embedding_config_id == config)
    ).scalar_one()
    assert row.status == "loaded" and row.dim == THEME_COUNT
    assert row.short_name.startswith("bank-lexicon-theme-mass-")
    assert result.result["rows_inserted"] == row.sequences
    dense = pg_session.execute(
        select(func.count(SequenceEmbedding.id)).where(
            SequenceEmbedding.embedding_config_id == config,
            SequenceEmbedding.embedding.is_not(None),
        )
    ).scalar_one()
    assert dense == 0

    expected: dict[str, tuple[bytes, bytes, int]] = {}
    for path in sorted((bank / "vectors" / str(config)).glob("shard-*.parquet")):
        table = pq.read_table(path)
        for md5, themes, shares in zip(
            table.column("md5").to_pylist(),
            table.column("themes").to_pylist(),
            table.column("shares").to_pylist(),
            strict=True,
        ):
            expected[md5] = (
                np.array(themes, np.int32).tobytes(),
                np.array(shares, np.float32).tobytes(),
                THEME_COUNT,
            )
    assert len(expected) == row.sequences
    assert _stored_entries(pg_session, config) == expected

    # A configuration that stores its vectors otherwise than the bank refuses the load.
    stored = pg_session.get(EmbeddingConfig, config)
    stored.vector_storage = "dense"
    pg_session.commit()
    with pytest.raises(loader.EmbeddingBankRefused, match="stores its vectors dense, and the"):
        loader.checked_config(pg_session, read_record(bank / f"bank-{config}.json"))
