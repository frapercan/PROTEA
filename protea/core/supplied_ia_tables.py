"""Information accretion tables supplied from outside the platform, pinned by sha256.

The band registry names a supplied table by its file name
(:func:`protea.core.band_registry.ia_token`): the name says which table a run means,
not that the bytes it reads are that table. A table pinned here is accepted only when
its bytes hash to its pin, wherever they were fetched from: an HTTP(S) URL, an
``s3://`` URI of the artifact store, or a local path. Both readers check it on the
local copy they are about to use, the evaluation (``resolve_ia_file``) and the
prediction feature (``predict_go_terms._ia_feature``).

``IA_cafa6.tsv``, band ``v226``'s information accretion, is the table of the CAFA 6
challenge. The platform does not ship it: it comes from the challenge's files on
Kaggle, which need a sign-in, and the conditions attached to those files could not be
read without one. No public URL serves it, so the operator keeps a copy and points the
ontology snapshot's ``ia_url`` (or a run's ``ia_file``) at its local path or at its
``s3://`` URI; the check refuses any other bytes under that name. The repository's
history keeps the copy it used to ship, unchanged from the commit that added it.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from protea.core.band_registry import ia_token
from protea.core.file_stage import file_sha256

__all__ = [
    "SUPPLIED_IA_TABLES",
    "SuppliedIaTable",
    "SuppliedIaTableMismatch",
    "verify_supplied_ia_table",
]


@dataclass(frozen=True)
class SuppliedIaTable:
    """A supplied table: the sha256 of its bytes, its size, and where it comes from."""

    sha256: str
    lines: int
    source: str
    history: str


#: The supplied tables pinned by content, by the file name that names them.
SUPPLIED_IA_TABLES: dict[str, SuppliedIaTable] = {
    "IA_cafa6.tsv": SuppliedIaTable(
        sha256="e5421386844b537dc400840d467ada7ec21215d79cc2c9d47af67d83ed15535d",
        lines=40122,
        source=(
            "the CAFA 6 challenge's information accretion table, from the challenge's "
            "files on Kaggle (a sign-in is needed; no public URL serves it)"
        ),
        history="git show b7b36a14:data/benchmarks/IA_cafa6.tsv",
    ),
}


class SuppliedIaTableMismatch(ValueError):
    """A supplied table whose bytes do not hash to its pin."""


def verify_supplied_ia_table(path: str, ref: str | None) -> str | None:
    """Check the local copy of a fetched IA table against its pin.

    ``ref`` is where the table came from (a URL, an ``s3://`` URI or a path), whose
    file name says which supplied table it is: a downloaded copy is always called
    ``ia.tsv``, so the copy's own name says nothing. ``path`` is the copy.

    Returns the sha256 checked, or ``None`` when the table has no pin or the copy does
    not exist, which the reader that opens it reports on its own. Raises
    :class:`SuppliedIaTableMismatch` when a pinned table's bytes hash to anything else.
    """
    token = ia_token(ref)
    pinned = SUPPLIED_IA_TABLES.get(token) if token else None
    if pinned is None or not os.path.isfile(path):
        return None
    digest = file_sha256(Path(path))
    if digest != pinned.sha256:
        raise SuppliedIaTableMismatch(
            f"{token} from {ref} hashes to {digest}, not to its pin {pinned.sha256}. "
            f"Only {pinned.source} is accepted under that name; give the path or "
            f"s3:// URI of that table (the repository's history keeps a copy: "
            f"{pinned.history})."
        )
    return digest
