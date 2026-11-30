"""The backbone of protea-sparse-knn: fetched at run time and checked against pinned sha256.

Ankh base is licensed under the Creative Commons Attribution-NonCommercial-ShareAlike
4.0 International licence, so the image does not carry its weights. The driver asks
this module for the backbone before it loads it, and loads it from the folder the
module returns, never by its name on the Hub.

Where the files come from, in order:

1. a Hugging Face cache seeded beforehand (``hf download ElnaggarLab/ankh-base``, the
   ``/hf-cache`` mount): its snapshot of the pinned commit, used only when it holds
   every pinned file;
2. this module's own folder in the same cache,
   ``backbones/ElnaggarLab--ankh-base/<commit>/``, where a file that is absent is
   fetched from the official repository, https://huggingface.co/ElnaggarLab/ankh-base,
   at the pinned commit.

Every file is checked against the sha256 pinned below before anything loads it. A file
that does not hash to its pin is refused, never loaded, and a fetched file that does
not is deleted. The pins were read from the repository at the pinned commit: the
weights' sha256 is their Git LFS object id, and the four small files were hashed after
download.

The driver turns :class:`BackboneMissing` into exit code 70 (the files are absent and
cannot be fetched) and :class:`BackboneRefused` into exit code 71 (a file does not
hash to its pin, or the bundle names another backbone).
"""

from __future__ import annotations

import hashlib
import os
import urllib.request
from collections.abc import Callable
from pathlib import Path

REPO_ID = "ElnaggarLab/ankh-base"
REVISION = "d99cb6b966530dfc2ae96bc69d9255c2a07308b0"
SOURCE = "https://huggingface.co/{repo}/resolve/{revision}/{name}"

#: Every file the backend loads, with the sha256 it must hash to.
FILES: dict[str, str] = {
    "config.json": "6cc1a8c7056b14591f7b23a7c01a64a3b62be7eab7a898aa306128926a84ce84",
    "pytorch_model.bin": "9b2a886374f0ff4a893f4e7a989deed76bb2458c8998bd5202ea8e97d92ddcc3",
    "special_tokens_map.json": "c8995d2f8037fe3a8cfdef30475365e1c314c417880b75abaf8296e3c05d42d6",
    "tokenizer.json": "b4533f607d9fd665f2d9d94b0cf71870a6fc2fc2ae7cbd516d0e43a9efb406fd",
    "tokenizer_config.json": "e51582e899d935a3e03cc0a99c0d7996a68bd6670dda6970ba60b7d9f022fa90",
}

LICENCE = "CC-BY-NC-SA-4.0"
ATTRIBUTION = (
    "Ankh base (ElnaggarLab/ankh-base), Elnaggar et al., Ankh: Optimized Protein Language "
    "Model Unlocks General-Purpose Modelling, arXiv:2301.06568, 2023; licensed under the "
    "Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International licence "
    "(https://creativecommons.org/licenses/by-nc-sa/4.0/). Results derived from it are "
    "for non-commercial research."
)

_BLOCK = 1 << 20

#: Fetches one URL into one path; the default reads the official repository.
Fetcher = Callable[[str, Path], None]


class BackboneMissing(RuntimeError):
    """The pinned files are absent and cannot be fetched."""


class BackboneRefused(RuntimeError):
    """A file does not hash to its pin, or the bundle names another backbone."""


def file_sha256(path: Path) -> str:
    """The sha256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(_BLOCK), b""):
            digest.update(block)
    return digest.hexdigest()


def hub_snapshot(cache: Path) -> Path:
    """The pinned commit's snapshot in a Hugging Face cache rooted at ``cache``."""
    return cache / "hub" / f"models--{REPO_ID.replace('/', '--')}" / "snapshots" / REVISION


def own_folder(cache: Path) -> Path:
    """The folder this module fetches into."""
    return cache / "backbones" / REPO_ID.replace("/", "--") / REVISION


def _refuse_unless_pinned(path: Path, name: str) -> None:
    found = file_sha256(path)
    if found != FILES[name]:
        raise BackboneRefused(
            f"{path} hashes to {found}, not to the pinned {FILES[name]}; "
            "delete it and run again to fetch the pinned file"
        )


def fetch_from_source(url: str, path: Path) -> None:
    """Download ``url`` to ``path`` through a temporary name."""
    part = path.with_name(path.name + ".part")
    try:
        with urllib.request.urlopen(url, timeout=60) as response, part.open("wb") as out:
            for block in iter(lambda: response.read(_BLOCK), b""):
                out.write(block)
        part.replace(path)
    finally:
        part.unlink(missing_ok=True)


def _fetch_pinned(folder: Path, name: str, fetch: Fetcher) -> None:
    path = folder / name
    url = SOURCE.format(repo=REPO_ID, revision=REVISION, name=name)
    try:
        folder.mkdir(parents=True, exist_ok=True)
        fetch(url, path)
    except OSError as exc:
        raise BackboneMissing(
            f"{name} of {REPO_ID} is not in {folder} and could not be fetched from {url}: "
            f"{exc}. Run once with network and a writable cache mounted at that path, "
            f"or seed the cache with: hf download {REPO_ID} --revision {REVISION}"
        ) from exc
    try:
        _refuse_unless_pinned(path, name)
    except BackboneRefused:
        path.unlink(missing_ok=True)
        raise


def ensure_backbone(
    model_name: str, cache: Path | None = None, fetch: Fetcher | None = None
) -> Path:
    """The folder holding every pinned file of the backbone, each checked against its pin.

    Parameters
    ----------
    model_name : str
        The backbone the bundle's recipe names; only the pinned one is accepted.
    cache : Path, optional
        The cache root; ``$HF_HOME``, else ``/hf-cache``.
    fetch : callable, optional
        Fetches one URL into one path; the default downloads from the official
        repository.
    """
    if model_name != REPO_ID:
        raise BackboneRefused(
            f"this image pins the backbone {REPO_ID}; the bundle names {model_name}"
        )
    root = cache if cache is not None else Path(os.environ.get("HF_HOME") or "/hf-cache")
    seeded = hub_snapshot(root)
    if all((seeded / name).is_file() for name in FILES):
        for name in FILES:
            _refuse_unless_pinned(seeded / name, name)
        return seeded
    folder = own_folder(root)
    for name in FILES:
        path = folder / name
        if path.is_file():
            _refuse_unless_pinned(path, name)
        else:
            _fetch_pinned(folder, name, fetch or fetch_from_source)
    return folder
