"""The weighted cosine fusion: its declaration, its configuration and its bank.

The parts are two residue word fingerprints of the same small population (two foldings, so
two configurations), each a complete bank written by its own module. The fusion's bank is
then written beside them and checked the way the platform's loader checks a bank, and its
vectors against the parts' stored vectors. With Postgres, the platform loads a fingerprint
and a fusion under the configurations their bodies register.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from protea.core import residue_word_fingerprint as fingerprint
from protea.core import weighted_cosine_fusion as fusion
from protea.core._evaluation_leakage import FITTED_BACKENDS
from protea.core.embedding_bank.build import prepare_pass
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record
from protea.core.operations import load_embedding_bank as loader
from protea.core.weighted_cosine_fusion import FusionRefused, Part
from protea.infrastructure.orm.models.embedding.embedding_config import (
    VALID_BACKENDS,
    WEIGHTED_COSINE_FUSION_BACKEND,
)
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from tests.test_load_cut_photo import pg_session  # noqa: F401  (the Postgres fixture)
from tests.test_residue_word_fingerprint import SEQUENCES, _bank, _words

FIRST = str(fingerprint.configuration_id(64, 0))
SECOND = str(fingerprint.configuration_id(32, 1))
PARTS = (Part(FIRST, 0.25), Part(SECOND, 0.75))


def _vectors(bank: Path, config: str) -> dict[str, np.ndarray]:
    """Every stored vector of a bank, by md5, as float32."""
    found = {}
    for path in sorted((bank / "vectors" / config).glob("shard-*.parquet")):
        table = pq.read_table(path)
        flat = table.column("vector").combine_chunks().flatten().to_numpy()
        rows = flat.reshape(table.num_rows, -1).astype(np.float32)
        found.update(zip(table.column("md5").to_pylist(), rows, strict=True))
    return found


def _parts_bank(root: Path) -> tuple[Path, list[str]]:
    """A bank folder with both parts' complete banks, and their manifests' sha256."""
    bank = _bank(root)
    shas = []
    for width, seed in ((64, 0), (32, 1)):
        argv = ["--bank", str(bank), "--width", str(width), "--seed", str(seed)]
        assert fingerprint.main([*argv, "--run-id", "job-1", "--revision", "r"]) == 0
        shas.append(file_sha256(bank / f"bank-{fingerprint.configuration_id(width, seed)}.json"))
    return bank, shas


def _fuse(bank: Path, shas: list[str], shares: tuple[str, str] = ("0.25", "0.75")) -> int:
    return fusion.main(
        [
            "--bank",
            str(bank),
            "--part",
            FIRST,
            shares[0],
            shas[0],
            "--part",
            SECOND,
            shares[1],
            shas[1],
            "--run-id",
            "job-2",
            "--revision",
            "r",
        ]
    )


class TestTheDeclaration:
    def test_a_fusion_needs_two_distinct_parts_with_positive_shares_summing_to_one(
        self,
    ) -> None:
        refused = {
            "two configurations at least": [Part(FIRST, 1.0)],
            "appears twice": [Part(FIRST, 0.5), Part(FIRST.upper(), 0.5)],
            "not a positive number": [Part(FIRST, 0.0), Part(SECOND, 1.0)],
            "not to one": [Part(FIRST, 0.25), Part(SECOND, 0.5)],
            "not a configuration id": [Part("variant-4", 0.25), Part(SECOND, 0.75)],
            "not a number": [Part(FIRST, "a quarter"), Part(SECOND, 0.75)],  # type: ignore[arg-type]
        }
        for reason, parts in refused.items():
            with pytest.raises(FusionRefused, match=reason):
                fusion.checked_parts(parts)
        with pytest.raises(FusionRefused, match="not a positive number"):
            fusion.checked_parts([Part(FIRST, float("nan")), Part(SECOND, 0.75)])

    def test_the_declaration_spells_its_ids_and_keeps_its_order(self) -> None:
        upper = (Part(FIRST.upper(), 0.25), Part(SECOND, 0.75))
        assert fusion.declaration(upper) == fusion.declaration(PARTS)
        assert fusion.declaration_sha256(upper) == fusion.declaration_sha256(PARTS)
        swapped = (Part(SECOND, 0.75), Part(FIRST, 0.25))
        assert fusion.declaration_sha256(swapped) != fusion.declaration_sha256(PARTS)
        other = (Part(FIRST, 0.5), Part(SECOND, 0.5))
        assert fusion.declaration_sha256(other) != fusion.declaration_sha256(PARTS)

    def test_the_configuration_is_named_after_its_declaration(self) -> None:
        recipe = fusion.configuration_recipe(PARTS)
        assert recipe["model_name"] == f"weighted-cosine-fusion/{fusion.declaration_sha256(PARTS)}"
        assert recipe["model_backend"] == WEIGHTED_COSINE_FUSION_BACKEND
        assert derive_embedding_config_id(recipe) == fusion.configuration_id(PARTS)

    def test_the_tag_is_a_producer_the_platform_accepts_and_not_a_fitted_one(self) -> None:
        assert fusion.BACKEND in VALID_BACKENDS
        assert fusion.BACKEND not in FITTED_BACKENDS

    def test_the_body_passes_the_configuration_endpoints_validation(self) -> None:
        body = fusion.configuration(PARTS, ["fingerprint 64", "fingerprint 32"])
        validated = validate_embedding_config_body(body)
        assert validated["kind"] == "pretrained"
        assert validated["trained_on_annotation_set_id"] is None
        assert derive_embedding_config_id(validated) == fusion.configuration_id(PARTS)
        assert body["display_name"] == (
            "weighted cosine fusion of fingerprint 64 (0.25) and fingerprint 32 (0.75)"
        )
        assert FIRST in body["description"] and SECOND in body["description"]
        with pytest.raises(FusionRefused, match="1 names for 2 parts"):
            fusion.configuration(PARTS, ["fingerprint 64"])


class TestTheFusion:
    def test_the_fused_cosine_is_the_shares_weighted_sum_of_the_parts_cosines(self) -> None:
        rng = np.random.default_rng(0)
        first, second = rng.normal(size=(30, 16)), rng.normal(size=(30, 8)) * 5
        fused = fusion.fuse([first, second], [0.25, 0.75])
        assert fused.dtype == np.float32 and fused.shape == (30, 24)
        assert np.allclose(np.linalg.norm(fused, axis=1), 1.0, atol=1e-6)

        def cosine(a: np.ndarray) -> np.ndarray:
            unit = a / np.linalg.norm(a, axis=1, keepdims=True)
            return unit @ unit.T

        expected = 0.25 * cosine(first) + 0.75 * cosine(second)
        assert np.allclose(cosine(fused), expected, atol=1e-6)
        assert np.allclose(fused @ fused.T, expected, atol=1e-6)

    def test_a_zero_part_stays_zero_and_shortens_its_row(self) -> None:
        first, second = np.ones((2, 4)), np.ones((2, 3))
        second[1] = 0.0
        fused = fusion.fuse([first, second], [0.25, 0.75])
        assert np.all(fused[1, 4:] == 0.0)
        assert np.isclose(np.linalg.norm(fused[1]), 0.5)

    def test_parts_of_other_rows_are_refused(self) -> None:
        with pytest.raises(FusionRefused, match="different numbers of rows"):
            fusion.fuse([np.ones((2, 4)), np.ones((3, 4))], [0.5, 0.5])


class TestTheBank:
    def test_the_bank_is_one_the_loader_reads(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        assert _fuse(bank, shas) == 0
        config = fusion.configuration_id(PARTS)
        manifest = read_record(bank / f"bank-{config}.json")
        assert manifest["status"] == "complete", manifest["refusals"]
        assert manifest["config_id"] == str(config) and manifest["dim"] == 96
        assert manifest["model_revision"] == fusion.declaration_sha256(PARTS)
        assert manifest["card"] == "cpu" and manifest["token_budgets"] == []
        block = manifest[fusion.BLOCK]
        assert set(block) == set(fusion.BLOCK_KEYS)
        assert [p["embedding_config_id"] for p in block["parts"]] == [FIRST, SECOND]
        assert [p["bank_manifest_sha256"] for p in block["parts"]] == shas
        assert all(set(p) == set(fusion.PART_KEYS) for p in block["parts"])
        wordless = sum(1 for sequence in SEQUENCES.values() if not _words(sequence))
        assert block["rows_with_a_zero_part"] == wordless == 3
        sha = file_sha256(bank / f"bank-{config}.json")
        assert loader.read_bank_manifest(bank, config, sha)["sequences"] == len(SEQUENCES)
        loader.check_shards(bank, manifest)
        short, long = loader.descriptors(manifest)
        assert short == f"bank-weighted-cosine-fusion-{manifest['model_revision'][:12]}-cuts-211"
        assert "at share 0.25" in long and "at share 0.75" in long and "96 dimensions" in long
        assert "3 rows have a zero part" in long

    def test_each_vector_is_the_fusion_of_the_parts_stored_vectors(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        assert _fuse(bank, shas) == 0
        first, second = _vectors(bank, FIRST), _vectors(bank, SECOND)
        fused = _vectors(bank, str(fusion.configuration_id(PARTS)))
        assert list(fused) == list(first) == list(second)  # the population's order
        md5s = list(fused)
        expected = fusion.fuse(
            [np.stack([first[m] for m in md5s]), np.stack([second[m] for m in md5s])],
            [0.25, 0.75],
        ).astype(np.float16)
        assert np.array_equal(np.stack([fused[m] for m in md5s]).astype(np.float16), expected)

    def test_a_part_that_is_not_the_named_manifest_is_refused_before_anything_is_written(
        self, tmp_path: Path
    ) -> None:
        bank, shas = _parts_bank(tmp_path)
        assert _fuse(bank, [shas[0], "0" * 64]) == 2
        assert _fuse(bank, [shas[0], "a manifest"]) == 2
        assert not (bank / "vectors" / str(fusion.configuration_id(PARTS))).exists()

    def test_a_fitted_part_is_refused(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        path = bank / f"bank-{SECOND}.json"
        manifest = read_record(path)
        manifest["recipe"]["model_backend"] = "learned-code"
        path.write_text(json.dumps(manifest))
        assert _fuse(bank, [shas[0], file_sha256(path)]) == 2
        with pytest.raises(FusionRefused, match="is fitted"):
            fusion.part_manifests(fusion.FusionRun(bank, PARTS, (shas[0], file_sha256(path))))

    def test_a_part_of_another_population_is_refused(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        path = bank / f"bank-{SECOND}.json"
        manifest = read_record(path)
        manifest["sequences_parquet_sha256"] = "0" * 64
        path.write_text(json.dumps(manifest))
        with pytest.raises(FusionRefused, match="another population"):
            fusion.part_manifests(fusion.FusionRun(bank, PARTS, (shas[0], file_sha256(path))))

    def test_a_part_shard_that_changed_is_refused(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        shard = bank / "vectors" / SECOND / "shard-00001.parquet"
        shard.write_bytes(shard.read_bytes() + b"\n")
        with pytest.raises(FusionRefused, match="does not hash as its manifest recorded"):
            fusion.fusion_pass(fusion.FusionRun(bank, PARTS, tuple(shas)))

    def test_shares_that_do_not_sum_to_one_are_refused(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        assert _fuse(bank, shas, ("0.25", "0.5")) == 2
        assert _fuse(bank, shas, ("a quarter", "0.75")) == 2

    def test_a_rerun_resumes_and_a_finished_bank_stays_as_it_was(self, tmp_path: Path) -> None:
        bank, shas = _parts_bank(tmp_path)
        assert _fuse(bank, shas) == 0
        config = fusion.configuration_id(PARTS)
        before = file_sha256(bank / "vectors" / str(config) / "shard-00000.parquet")
        (bank / "vectors" / str(config) / "shard-00002.json").unlink()
        assert _fuse(bank, shas) == 0
        assert file_sha256(bank / "vectors" / str(config) / "shard-00000.parquet") == before
        assert read_record(bank / f"bank-{config}.json")["status"] == "complete"
        assert uuid.UUID(read_record(bank / f"bank-{config}.json")["config_id"]) == config


def test_the_platform_loads_the_fingerprint_and_the_fusion_under_their_configurations(
    pg_session: Session,  # noqa: F811
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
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
    shas = []
    for width, seed in ((64, 0), (32, 1)):
        argv = ["--bank", str(bank), "--width", str(width), "--seed", str(seed)]
        assert fingerprint.main([*argv, "--run-id", "job-1", "--revision", "r"]) == 0
        shas.append(file_sha256(bank / f"bank-{fingerprint.configuration_id(width, seed)}.json"))
    assert _fuse(bank, shas) == 0
    bodies = {
        fingerprint.configuration_id(64, 0): fingerprint.configuration(64, 0),
        fusion.configuration_id(PARTS): fusion.configuration(PARTS, ["first", "second"]),
    }
    for body in bodies.values():
        pg_session.add(EmbeddingConfig(**validate_embedding_config_body(body)))
    pg_session.commit()
    for config in bodies:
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
        assert row.status == "loaded"
        assert row.short_name.startswith(("bank-residue-word-fingerprint-", "bank-weighted-"))
        assert result.result["rows_inserted"] == row.sequences
        count = pg_session.execute(
            select(func.count(SequenceEmbedding.id)).where(
                SequenceEmbedding.embedding_config_id == config
            )
        ).scalar_one()
        assert count == row.sequences
