"""The fused exact cosine's declaration, its configuration and the leakage guard's reading of its weights (ADR-D73).

Without a database: the declaration's canonical order and every refusal it makes, its sha256
and the store's round trip, the body of ``POST /embeddings/configs`` the endpoint accepts, the
command that writes a declaration and names its stored components by the names a database
holds, and the guard holding picked weights to the last release their pick read. The search
itself, and the read of the names, are tested on Postgres (``test_fused_exact_cosine_search``).
"""

from __future__ import annotations

import hashlib
import json
import math
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

from protea.core import _evaluation_leakage as leakage
from protea.core import fused_exact_cosine as fused
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.leakage_guard import Frame, LeakageRefusal, check_training_cut
from protea.core.residue_word_statistics import canonical_json
from protea.infrastructure.orm.models.embedding.embedding_config import (
    VALID_BACKENDS,
    EmbeddingConfig,
)
from protea.infrastructure.storage.local import LocalFsArtifactStore
from protea.services._embeddings_validation_helpers import validate_embedding_config_body
from protea.services._window_summary import read_verdict

DENSE_ID = "52f3d682-73fd-5c6b-aac0-dd060c3bb800"
MASS_ID = "048a7cd9-aa0d-5742-b881-e913d48003d9"
PICK = {"record_sha256": hashlib.sha256(b"a pick").hexdigest(), "last_release_read": 211}


def _three(weights: tuple[float, float, float] = (0.5, 0.3, 0.2)) -> list[dict[str, Any]]:
    dense, words, mass = weights
    return [
        fused.component(fused.STORED_SPARSE, mass, MASS_ID),
        fused.component(fused.WORDS, words),
        fused.component(fused.DENSE, dense, DENSE_ID),
    ]


@pytest.fixture()
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalFsArtifactStore:
    found = LocalFsArtifactStore(tmp_path / "store")
    monkeypatch.setattr(fused, "_store", lambda: found)
    return found


#: The names the database holds for the two stored components.
NAMES = {
    DENSE_ID: "ElnaggarLab/ankh-base",
    MASS_ID: f"lexicon-theme-mass/{hashlib.sha256(b'a mass').hexdigest()}",
}


class _Database:
    """A session on a database whose ``embedding_config`` holds ``names``: a read returns them.

    The query itself, by primary key, is read on Postgres (``test_fused_exact_cosine_search``).
    """

    def __init__(self, names: dict[str, str]) -> None:
        self.names = names

    def __enter__(self) -> _Database:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, _statement: Any) -> list[tuple[uuid.UUID, str]]:
        return [(uuid.UUID(config_id), name) for config_id, name in self.names.items()]


@pytest.fixture()
def database(monkeypatch: pytest.MonkeyPatch) -> _Database:
    found = _Database(dict(NAMES))
    monkeypatch.setattr(fused, "_database", lambda: found)
    return found


class TestTheDeclaration:
    def test_the_components_take_a_canonical_order_whatever_the_order_given(self) -> None:
        declared = fused.declaration(_three())
        again = fused.declaration(list(reversed(_three())))

        assert declared == again
        assert [part["kind"] for part in declared["components"]] == [
            fused.DENSE,
            fused.WORDS,
            fused.STORED_SPARSE,
        ]
        assert fused.declaration_sha256(declared) == fused.declaration_sha256(again)
        assert declared["weights_pick"] is None

    def test_each_kind_holds_its_keys_and_the_words_their_kind(self) -> None:
        declared = fused.declaration(_three(), PICK)

        for part in declared["components"]:
            assert tuple(sorted(part)) == tuple(sorted(fused.COMPONENT_KEYS[part["kind"]]))
        words = declared["components"][1]
        assert (words["alphabet"], words["word_length"]) == ("ACDEFGHIKLMNPQRSTVWY", 5)
        assert words["standard_deviation_offset"] == 1e-6
        assert tuple(sorted(declared)) == fused.DECLARATION_KEYS
        assert tuple(sorted(declared["weights_pick"])) == tuple(sorted(fused.WEIGHTS_PICK_KEYS))
        assert fused.weights_release(declared) == 211
        assert fused.weights_release(fused.declaration(_three())) is None

    def test_the_sha256_is_the_canonical_json_and_a_newline(self) -> None:
        declared = fused.declaration(_three())
        blob = (json.dumps(declared, sort_keys=True, separators=(",", ":")) + "\n").encode()

        assert fused.declaration_sha256(declared) == hashlib.sha256(blob).hexdigest()
        digest = fused.declaration_sha256(declared)
        assert fused.model_name(digest) == f"fused-exact-cosine/{digest}"
        assert fused.declaration_key(digest) == f"fused-exact-cosine/{digest}/declaration.json"

    def test_one_component_of_weight_one_is_a_declaration(self) -> None:
        declared = fused.declaration([fused.component(fused.WORDS, 1)])

        assert declared["components"][0]["weight"] == 1.0

    @pytest.mark.parametrize("weight", [0, -0.25, math.nan, math.inf, True, "0.5", None])
    def test_a_weight_that_is_not_positive_and_finite_is_refused(self, weight: Any) -> None:
        with pytest.raises(fused.FusedDeclarationRefused, match="a weight is"):
            fused.component(fused.DENSE, weight, DENSE_ID)

    def test_weights_that_do_not_sum_to_one_are_refused_not_rescaled(self) -> None:
        with pytest.raises(fused.FusedDeclarationRefused, match="never rescaled"):
            fused.declaration(_three((0.5, 0.3, 0.3)))
        within = fused.declaration(_three((0.5, 0.3, 0.2 + 5e-10)))
        assert within["components"][2]["weight"] == 0.2 + 5e-10

    @pytest.mark.parametrize(
        ("components", "message"),
        [
            ([], "at least one component"),
            (
                [
                    fused.component(fused.DENSE, 0.5, DENSE_ID),
                    fused.component(fused.DENSE, 0.5, DENSE_ID),
                ],
                "named twice",
            ),
            (
                [
                    fused.component(fused.DENSE, 0.5, DENSE_ID),
                    fused.component(fused.STORED_SPARSE, 0.5, DENSE_ID),
                ],
                "named twice",
            ),
            (
                [fused.component(fused.WORDS, 0.5), fused.component(fused.WORDS, 0.5)],
                "one component at most",
            ),
            ([{"kind": "folded", "weight": 1.0}], "kind is one of"),
            ([{"kind": fused.DENSE, "weight": 1.0}], "holds the keys"),
            (
                [{**fused.component(fused.WORDS, 1.0), "word_length": 3}],
                "standardised residue words are",
            ),
        ],
        ids=[
            "empty",
            "a-configuration-twice",
            "one-configuration-of-two-kinds",
            "two-words",
            "unknown-kind",
            "missing-key",
            "other-words",
        ],
    )
    def test_a_declaration_that_names_no_fused_cosine_is_refused(
        self, components: list[dict[str, Any]], message: str
    ) -> None:
        with pytest.raises(fused.FusedDeclarationRefused, match=message):
            fused.declaration(components)

    def test_the_words_are_named_by_kind_and_a_stored_component_by_id(self) -> None:
        with pytest.raises(fused.FusedDeclarationRefused, match="named by kind"):
            fused.component(fused.WORDS, 1.0, DENSE_ID)
        with pytest.raises(fused.FusedDeclarationRefused, match="by id"):
            fused.component(fused.DENSE, 1.0, "ankh base")

    @pytest.mark.parametrize(
        ("pick", "message"),
        [
            ({"record_sha256": "abc", "last_release_read": 211}, "is not the sha256"),
            ({**PICK, "last_release_read": 0}, "release ordinal"),
            ({**PICK, "last_release_read": True}, "release ordinal"),
            ({"record_sha256": PICK["record_sha256"]}, "holds the keys"),
        ],
        ids=["record", "release-zero", "release-bool", "keys"],
    )
    def test_a_weight_pick_that_names_no_record_or_release_is_refused(
        self, pick: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(fused.FusedDeclarationRefused, match=message):
            fused.declaration(_three(), pick)


class TestTheConfiguration:
    def test_the_tag_is_a_valid_backend_and_not_a_fitted_one(self) -> None:
        assert fused.BACKEND in VALID_BACKENDS
        assert fused.BACKEND not in leakage.FITTED_BACKENDS

    def test_the_body_registers_a_pretrained_configuration_without_a_cut(self) -> None:
        declared = fused.declaration(_three(), PICK)
        digest = fused.declaration_sha256(declared)
        body = fused.configuration(declared, {DENSE_ID: "ElnaggarLab/ankh-base"})

        accepted = validate_embedding_config_body(body)
        assert accepted["kind"] == "pretrained"
        assert accepted["trained_on_annotation_set_id"] is None
        assert accepted["model_backend"] == fused.BACKEND
        assert accepted["model_name"] == fused.model_name(digest)
        assert fused.configuration_id(digest) == derive_embedding_config_id(
            fused.configuration_recipe(digest)
        )
        assert "ElnaggarLab/ankh-base" in body["description"]
        assert "release 211" in body["description"] and digest in body["description"]
        assert body["description"].isascii()

    def test_the_store_round_trip_verifies_the_name_and_the_form(
        self, store: LocalFsArtifactStore
    ) -> None:
        declared = fused.declaration(_three(), PICK)
        digest = fused.write_declaration(store, declared)

        assert digest == fused.declaration_sha256(declared)
        assert store.get(fused.declaration_key(digest)) == canonical_json(declared)
        assert fused.resolve(store, fused.model_name(digest)) == (digest, declared)

    def test_the_store_refuses_a_declaration_it_lacks_or_that_was_changed(
        self, store: LocalFsArtifactStore
    ) -> None:
        declared = fused.declaration(_three())
        digest = fused.declaration_sha256(declared)
        with pytest.raises(fused.FusedDeclarationRefused, match="holds no declaration"):
            fused.resolve(store, fused.model_name(digest))
        store.put(fused.declaration_key(digest), canonical_json(fused.declaration(_three(), PICK)))
        with pytest.raises(fused.FusedDeclarationRefused, match="does not hash to its name"):
            fused.resolve(store, fused.model_name(digest))
        with pytest.raises(fused.FusedDeclarationRefused, match="is not a configuration of"):
            fused.resolve(store, f"standardised-residue-words/{digest}")

    def test_a_declaration_not_in_canonical_form_is_neither_written_nor_read(
        self, store: LocalFsArtifactStore
    ) -> None:
        declared = fused.declaration(_three())
        shuffled = {**declared, "components": list(reversed(declared["components"]))}
        with pytest.raises(fused.FusedDeclarationRefused, match="canonical form"):
            fused.write_declaration(store, shuffled)
        blob = canonical_json(shuffled)
        digest = hashlib.sha256(blob).hexdigest()
        store.put(fused.declaration_key(digest), blob)
        with pytest.raises(fused.FusedDeclarationRefused, match="canonical form"):
            fused.read_declaration(store, digest)

    def test_another_spelling_of_a_canonical_declaration_is_not_read(
        self, store: LocalFsArtifactStore
    ) -> None:
        """Equal values, other bytes: spaced, keys unsorted, a weight of 1 written as an integer.

        Each parses to the canonical declaration and would name a second configuration.
        """
        declared = fused.declaration([fused.component(fused.DENSE, 1.0, DENSE_ID)])
        spellings = [
            (json.dumps(declared, sort_keys=True) + "\n").encode(),
            (json.dumps(declared, separators=(",", ":")) + "\n").encode(),
            canonical_json(declared).replace(b'"weight":1.0', b'"weight":1'),
        ]
        for blob in spellings:
            assert blob != canonical_json(declared) and json.loads(blob) == declared
            digest = hashlib.sha256(blob).hexdigest()
            store.put(fused.declaration_key(digest), blob)
            with pytest.raises(fused.FusedDeclarationRefused, match="canonical form"):
                fused.read_declaration(store, digest)

    def test_the_command_writes_the_declaration_and_prints_its_body(
        self,
        store: LocalFsArtifactStore,
        database: _Database,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        argv = [
            "--component",
            f"dense=0.5@{DENSE_ID}",
            "--component",
            "standardised-residue-words=0.3",
            "--component",
            f"stored-sparse=0.2@{MASS_ID}",
            "--pick-record-sha256",
            PICK["record_sha256"],
            "--last-release-read",
            "211",
        ]
        assert fused.main(argv) == 0
        printed = json.loads(capsys.readouterr().out)
        declared = fused.declaration(_three(), PICK)
        assert printed["declaration_sha256"] == fused.declaration_sha256(declared)
        assert fused.read_declaration(store, printed["declaration_sha256"]) == declared
        validate_embedding_config_body(printed["configuration"])

        assert fused.main(["--component", f"dense=0.5@{DENSE_ID}"]) == 2
        assert "never rescaled" in capsys.readouterr().err

    def test_the_command_names_each_stored_component_by_the_name_the_database_holds(
        self,
        store: LocalFsArtifactStore,
        database: _Database,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        third = "0.3333333333333333"
        argv = [
            "--component",
            f"dense={third}@{DENSE_ID}",
            "--component",
            f"stored-sparse={third}@{MASS_ID}",
            "--component",
            f"standardised-residue-words={third}",
        ]
        assert fused.main(argv) == 0
        described = json.loads(capsys.readouterr().out)["configuration"]["description"]
        assert f"{third} x dense configuration {DENSE_ID} (ElnaggarLab/ankh-base)" in described
        assert f"{third} x stored-sparse configuration {MASS_ID} ({NAMES[MASS_ID]})" in described
        assert "unnamed" not in described

        # Only a component whose configuration the database does not hold has no name to give.
        del database.names[MASS_ID]
        assert fused.main(argv) == 0
        described = json.loads(capsys.readouterr().out)["configuration"]["description"]
        assert f"stored-sparse configuration {MASS_ID} (unnamed)" in described
        assert described.count("unnamed") == 1 and "(ElnaggarLab/ankh-base)" in described

    def test_nothing_is_written_when_the_names_cannot_be_read(
        self, store: LocalFsArtifactStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Unreachable(_Database):
            def execute(self, _statement: Any) -> list[tuple[uuid.UUID, str]]:
                raise ConnectionError("the database cannot be reached")

        monkeypatch.setattr(fused, "_database", lambda: Unreachable({}))
        with pytest.raises(ConnectionError):
            fused.main(["--component", f"dense=1@{DENSE_ID}"])
        declared = fused.declaration([fused.component(fused.DENSE, 1.0, DENSE_ID)])
        assert not store.exists(fused.declaration_key(fused.declaration_sha256(declared)))

    def test_the_words_alone_read_no_name(self) -> None:
        declared = fused.declaration([fused.component(fused.WORDS, 1.0)])
        assert fused.stored_names(_Database(dict(NAMES)), declared) == {}


def _certify(config: EmbeddingConfig, frame: Frame) -> None:
    """The guard's check of an encoding, through the reading the window summary shares."""
    cut = leakage.encoding_training_cut(config.model_backend, config.model_name, None)
    check_training_cut(
        fitted=cut.fitted, training_release=cut.training_release, frame=frame, name=cut.name
    )


def _badge(config: EmbeddingConfig, frame: Frame) -> tuple[str | None, int | None]:
    """The window summary's verdict for an arm of this configuration."""
    row = {"backend": config.model_backend, "model": config.model_name, "config_release": None}
    return read_verdict(row, frame)


class TestTheLeakageGuard:
    """Weights picked by F read their fitting windows' labels; the guard holds them to that release."""

    @staticmethod
    def _config(store: LocalFsArtifactStore, pick: dict[str, Any] | None) -> EmbeddingConfig:
        digest = fused.write_declaration(store, fused.declaration(_three(), pick))
        return EmbeddingConfig(model_name=fused.model_name(digest), model_backend=fused.BACKEND)

    def test_picked_weights_are_refused_on_a_frame_that_starts_before_their_release(
        self, store: LocalFsArtifactStore
    ) -> None:
        config = self._config(store, PICK)
        _certify(config, Frame(start=211, end=227))
        _certify(config, Frame(start=227, end=230))
        with pytest.raises(LeakageRefusal, match="fitted on release 211, later than the 194"):
            _certify(config, Frame(start=194, end=211))

    def test_weights_declared_by_hand_read_no_label(self, store: LocalFsArtifactStore) -> None:
        config = self._config(store, None)
        _certify(config, Frame(start=160, end=177))
        assert _badge(config, Frame(start=160, end=177)) == ("not_fitted", None)

    def test_the_window_summary_badge_says_what_the_refusal_says(
        self, store: LocalFsArtifactStore
    ) -> None:
        """One reading for both: a picked configuration is fitted at 211 on the page too."""
        config = self._config(store, PICK)
        assert _badge(config, Frame(start=211, end=227)) == ("clean", 211)
        assert _badge(config, Frame(start=194, end=211)) == ("contaminated", 211)

    def test_a_declaration_the_store_lacks_cannot_be_certified(
        self, store: LocalFsArtifactStore
    ) -> None:
        digest = fused.declaration_sha256(fused.declaration(_three(), PICK))
        config = EmbeddingConfig(model_name=fused.model_name(digest), model_backend=fused.BACKEND)
        with pytest.raises(LeakageRefusal, match="cannot be certified"):
            _certify(config, Frame(start=211, end=227))
        assert _badge(config, Frame(start=211, end=227)) == (None, None)

    def test_any_other_configuration_is_read_by_its_backend_alone(
        self, store: LocalFsArtifactStore
    ) -> None:
        config = EmbeddingConfig(model_name="ElnaggarLab/ankh-base", model_backend="ankh")
        _certify(config, Frame(start=160, end=177))
        cut = leakage.encoding_training_cut("learned-code", "codes", 211)
        assert (cut.fitted, cut.training_release) == (True, 211)


def test_a_worker_whose_protea_method_predates_the_public_names_refuses_a_fused_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from protea.core.operations.predict_go_terms import _exact_cosine as exact
    from protea.core.operations.predict_go_terms import _fused_cosine as fused_path

    monkeypatch.setitem(sys.modules, "protea_method.fused_cosine", None)
    config = EmbeddingConfig(model_name=f"{fused.BACKEND}/{'0' * 64}", model_backend=fused.BACKEND)
    config.id = uuid.uuid4()
    with pytest.raises(RuntimeError) as refused:
        fused_path.fused_search(None, None, config)  # type: ignore[arg-type]
    said = str(refused.value)
    assert "a fused exact cosine (fused-exact-cosine)" in said
    assert f"protea-method {exact.PROTEA_METHOD_NEEDED} or later" in said
