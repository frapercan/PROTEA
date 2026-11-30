"""The sparse search image's backbone: fetched at run time, every file checked by sha256.

The image no longer carries Ankh base's weights (CC BY-NC-SA 4.0). These tests replace
the pinned files with small synthetic stand-ins and their own sha256, so nothing here
touches the network or the real two-gigabyte checkpoint.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from apps.lafa_sparse_knn import backbone
from apps.lafa_sparse_knn.backbone import (
    BackboneMissing,
    BackboneRefused,
    ensure_backbone,
    hub_snapshot,
    own_folder,
)

STAND_INS = {
    "config.json": b'{"model_type": "t5"}',
    "pytorch_model.bin": b"weights",
    "special_tokens_map.json": b"{}",
    "tokenizer.json": b'{"model": {}}',
    "tokenizer_config.json": b"{}",
}


@pytest.fixture()
def pinned(monkeypatch: pytest.MonkeyPatch) -> dict[str, bytes]:
    """Pin the stand-ins' sha256 in place of the real checkpoint's."""
    pins = {name: hashlib.sha256(data).hexdigest() for name, data in STAND_INS.items()}
    monkeypatch.setattr(backbone, "FILES", pins)
    return STAND_INS


class _Source:
    """A fetcher that serves the stand-ins and records what it was asked for."""

    def __init__(self, overrides: dict[str, bytes] | None = None, fail: bool = False) -> None:
        self.overrides = overrides or {}
        self.fail = fail
        self.urls: list[str] = []

    def __call__(self, url: str, path: Path) -> None:
        self.urls.append(url)
        if self.fail:
            raise OSError("no network")
        name = url.rsplit("/", 1)[1]
        path.write_bytes(self.overrides.get(name, STAND_INS[name]))


def _seed(folder: Path, files: dict[str, bytes]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (folder / name).write_bytes(data)


def test_absent_files_are_fetched_from_the_pinned_commit(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    source = _Source()
    folder = ensure_backbone(backbone.REPO_ID, tmp_path, source)
    assert folder == own_folder(tmp_path)
    assert sorted(p.name for p in folder.iterdir()) == sorted(pinned)
    assert all(f"/{backbone.REPO_ID}/resolve/{backbone.REVISION}/" in url for url in source.urls)
    assert all(url.startswith("https://huggingface.co/") for url in source.urls)


def test_a_second_run_fetches_nothing(tmp_path: Path, pinned: dict[str, bytes]) -> None:
    ensure_backbone(backbone.REPO_ID, tmp_path, _Source())
    again = _Source(fail=True)
    assert ensure_backbone(backbone.REPO_ID, tmp_path, again) == own_folder(tmp_path)
    assert again.urls == []


def test_a_seeded_hub_cache_is_used_when_it_holds_every_file(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    _seed(hub_snapshot(tmp_path), pinned)
    source = _Source(fail=True)
    assert ensure_backbone(backbone.REPO_ID, tmp_path, source) == hub_snapshot(tmp_path)
    assert source.urls == []


def test_a_fetched_file_that_does_not_hash_to_its_pin_is_refused_and_deleted(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    source = _Source(overrides={"pytorch_model.bin": b"other weights"})
    with pytest.raises(BackboneRefused, match="pytorch_model.bin"):
        ensure_backbone(backbone.REPO_ID, tmp_path, source)
    assert not (own_folder(tmp_path) / "pytorch_model.bin").exists()


def test_a_cached_file_that_does_not_hash_to_its_pin_is_refused(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    _seed(own_folder(tmp_path), {**pinned, "tokenizer.json": b"edited"})
    with pytest.raises(BackboneRefused, match="tokenizer.json"):
        ensure_backbone(backbone.REPO_ID, tmp_path, _Source())


def test_a_seeded_hub_file_that_does_not_hash_to_its_pin_is_refused(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    _seed(hub_snapshot(tmp_path), {**pinned, "config.json": b"{}"})
    with pytest.raises(BackboneRefused, match="config.json"):
        ensure_backbone(backbone.REPO_ID, tmp_path, _Source())


def test_absent_files_without_a_network_are_reported_as_missing(
    tmp_path: Path, pinned: dict[str, bytes]
) -> None:
    with pytest.raises(BackboneMissing, match="hf download"):
        ensure_backbone(backbone.REPO_ID, tmp_path, _Source(fail=True))


def test_another_backbone_is_refused(tmp_path: Path, pinned: dict[str, bytes]) -> None:
    with pytest.raises(BackboneRefused, match="ElnaggarLab/ankh-large"):
        ensure_backbone("ElnaggarLab/ankh-large", tmp_path, _Source())


def test_the_pins_name_every_file_the_backend_loads() -> None:
    """config, weights and the three tokenizer files, each with a sha256 of 64 hex digits."""
    assert set(backbone.FILES) == set(STAND_INS)
    assert all(len(pin) == 64 and int(pin, 16) >= 0 for pin in backbone.FILES.values())
    assert len(backbone.REVISION) == 40
