"""The GO term codes of one snapshot and one source: their file, and their matrix on an axis.

One file per opening cut's ontology snapshot and ``term_code_source`` (ADR-D69, decision 3):
``python -m protea.core.term_codes.build`` writes it on the cluster, ``load_term_codes``
registers it as a weights row (kind ``term_ontology_vectors`` for the two sources read from
the ontology, ``term_text_vectors`` for the text), and a method reads it back with
:func:`read_term_codes`. It is an ``.npz`` read with ``allow_pickle=False``, whose bytes
depend on its arrays alone:

- ``document``: the record as sorted JSON: ``format_version``, the identity the builder
  gives (:data:`IDENTITY_KEYS`), ``live_terms``, ``zero_vector_count`` and the whitening's
  record under ``whitening``;
- ``go_ids``: the snapshot's live GO terms, strictly ascending: the cut's GO-id axis;
- ``vectors``: the source's raw vectors, float32, a zero row where it gives none;
- ``mean``, ``projection`` and ``eigenvalues``: the whitening
  (:mod:`protea.core.term_codes.whitening`).

**A zero row** is a term to which the source gives no code. ``covered`` is False there and is
the only test to use; the row never entered the whitening's fit, and every matrix keeps it at
zero instead of whitening a zero vector (the laboratory's rule: uncovered terms stay 0). A
covered row of a code matrix has unit length.

**The axis.** :func:`term_code_matrix` returns the codes on the GO-id axis the caller names,
aligned by GO id: the file's own ``go_ids``, or another order of the same terms, such as a
training export's table of the cut's live terms. A GO id the snapshot does not hold live
(obsolete, merged into another id, unknown) is refused, naming the count, unless
``allow_outside`` is set: then its row is zero and counted in ``outside``.

numpy and the standard library, beside the whitening; nothing here reads the database.
"""

from __future__ import annotations

import io
import json
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any

import numpy as np

from protea.core.term_codes.whitening import (
    TermCodeWhitening,
    apply_term_code_whitening,
    covered_rows,
    fit_term_code_whitening,
)

__all__ = [
    "ARRAYS",
    "FORMAT_VERSION",
    "IDENTITY_KEYS",
    "TERM_CODE_SOURCES",
    "WEIGHTS_KIND_OF_SOURCE",
    "TermCodeMatrix",
    "TermCodes",
    "TermCodesRefused",
    "build_term_codes",
    "joined_term_code_matrix",
    "raw_term_code_matrix",
    "read_term_codes",
    "term_code_matrix",
    "term_codes_bytes",
]

#: The label-free sources of GO term codes, the ``term_code_source`` values: the relations
#: of the GO release (the reference), their typed relational profile, and the text of each
#: term's name and definition through the admitted encoder.
TERM_CODE_SOURCES: tuple[str, ...] = ("ontology", "typed_relation_profile", "text")
#: The weights kind each source registers under.
WEIGHTS_KIND_OF_SOURCE: dict[str, str] = {
    "ontology": "term_ontology_vectors",
    "typed_relation_profile": "term_ontology_vectors",
    "text": "term_text_vectors",
}
#: The layout this revision writes and reads; a reader refuses another.
FORMAT_VERSION = 1
#: The arrays of a file.
ARRAYS: tuple[str, ...] = ("document", "go_ids", "vectors", "mean", "projection", "eigenvalues")
#: What the builder states about a file: its source and cut, the snapshot's ``data-version``
#: and archived OBO, how the raw vectors were made, and the code that made them.
IDENTITY_KEYS: frozenset[str] = frozenset(
    {
        "term_code_source",
        "cut_release",
        "obo_version",
        "archived_obo_sha256",
        "construction",
        "code_revision",
    }
)


class TermCodesRefused(ValueError):
    """A term-codes file, or an axis, that a reader will not take, with the reason."""


@dataclass(frozen=True, eq=False)
class TermCodes:
    """One snapshot's GO term codes from one source, as their file holds them."""

    document: dict[str, Any]
    go_ids: tuple[str, ...]
    vectors: np.ndarray
    whitening: TermCodeWhitening

    @property
    def source(self) -> str:
        """The ``term_code_source``."""
        return str(self.document["term_code_source"])

    @property
    def cut_release(self) -> int:
        return int(self.document["cut_release"])

    @property
    def dimension(self) -> int:
        """``K``, the width of a code."""
        return self.whitening.dimension

    @cached_property
    def covered(self) -> np.ndarray:
        """``(n,)`` bool: the terms the source gives a vector."""
        return covered_rows(self.vectors)

    @cached_property
    def codes(self) -> np.ndarray:
        """``(n, K)`` float32 codes on the file's own axis, zero where not covered."""
        out = np.zeros((len(self.go_ids), self.dimension), dtype=np.float32)
        out[self.covered] = apply_term_code_whitening(self.whitening, self.vectors[self.covered])
        return out

    @cached_property
    def positions(self) -> dict[str, int]:
        """Each GO id's row."""
        return {go_id: row for row, go_id in enumerate(self.go_ids)}


@dataclass(frozen=True, eq=False)
class TermCodeMatrix:
    """Codes on a caller's GO-id axis.

    ``codes`` is ``(len(go_ids), dimension)`` float32 and ``covered`` ``(len(go_ids),)`` bool;
    ``sources`` and ``whitening_records`` name each block of a matrix, in order (one block
    unless joined); ``outside`` counts the GO ids the snapshot does not hold live, each a
    zero row.
    """

    go_ids: tuple[str, ...]
    codes: np.ndarray
    covered: np.ndarray
    dimension: int
    sources: tuple[str, ...]
    whitening_records: tuple[dict[str, Any], ...]
    outside: int


# The file --------------------------------------------------------------------------------


def _refuse_another_identity(identity: Mapping[str, Any]) -> None:
    keys = set(identity)
    if keys != IDENTITY_KEYS:
        raise TermCodesRefused(
            f"a term-codes identity names {sorted(IDENTITY_KEYS)}; this one lacks "
            f"{sorted(IDENTITY_KEYS - keys)} and adds {sorted(keys - IDENTITY_KEYS)}"
        )
    invalid = sorted(key for key in keys if not _holds_a_value(key, identity[key]))
    if invalid:
        raise TermCodesRefused(
            f"a term-codes identity holds null or mistyped values for {invalid}: the cut is "
            "an integer, the construction a mapping, the others non-empty text"
        )
    if identity["term_code_source"] not in TERM_CODE_SOURCES:
        raise TermCodesRefused(
            f"unknown term_code_source {identity['term_code_source']!r}; the sources are "
            f"{list(TERM_CODE_SOURCES)}"
        )


def _holds_a_value(key: str, value: Any) -> bool:
    """Whether an identity value is of its key's kind: never null, never empty text."""
    if key == "cut_release":
        return isinstance(value, int) and not isinstance(value, bool)
    if key == "construction":
        return isinstance(value, dict)
    return isinstance(value, str) and bool(value)


def _refuse_another_axis(go_ids: Sequence[str], vectors: np.ndarray) -> None:
    ordered = np.asarray(go_ids, dtype=np.str_)
    if len(ordered) and not bool(np.all(ordered[1:] > ordered[:-1])):
        raise TermCodesRefused("the GO ids of a term-codes file must be strictly ascending")
    if vectors.ndim != 2 or vectors.shape[0] != len(ordered) or vectors.dtype != np.float32:
        raise TermCodesRefused(
            f"the raw vectors must be float32 with one row per GO id ({len(ordered)}), "
            f"not {vectors.dtype} of shape {vectors.shape}"
        )


def build_term_codes(
    identity: Mapping[str, Any], go_ids: Sequence[str], vectors: np.ndarray
) -> TermCodes:
    """A snapshot's term codes from one source: the whitening fitted on its covered rows.

    ``identity`` holds exactly :data:`IDENTITY_KEYS`; ``go_ids`` are the snapshot's live
    terms, strictly ascending, and ``vectors`` their raw float32 vectors, a zero row where
    the source gives none.
    """
    _refuse_another_identity(identity)
    _refuse_another_axis(go_ids, vectors)
    whitening = fit_term_code_whitening(vectors)
    document = {
        **identity,
        "format_version": FORMAT_VERSION,
        "live_terms": len(go_ids),
        "zero_vector_count": int((~covered_rows(vectors)).sum()),
        "whitening": whitening.record,
    }
    return TermCodes(document, tuple(go_ids), vectors, whitening)


def _timeless_npz(arrays: Mapping[str, np.ndarray]) -> bytes:
    """An ``.npz`` whose bytes depend on the arrays alone: sorted, stored, undated."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
        for name in sorted(arrays):
            entry = zipfile.ZipInfo(f"{name}.npy", date_time=(1980, 1, 1, 0, 0, 0))
            with archive.open(entry, "w", force_zip64=True) as handle:
                np.lib.format.write_array(handle, np.asarray(arrays[name]), allow_pickle=False)
    return buffer.getvalue()


def term_codes_bytes(codes: TermCodes) -> bytes:
    """The file of ``codes``; the same codes always give the same bytes."""
    text = json.dumps(codes.document, sort_keys=True, allow_nan=False).encode("utf-8")
    return _timeless_npz(
        {
            "document": np.frombuffer(text, dtype=np.uint8),
            "go_ids": np.asarray(codes.go_ids, dtype=np.str_),
            "vectors": codes.vectors,
            "mean": codes.whitening.mean,
            "projection": codes.whitening.projection,
            "eigenvalues": codes.whitening.eigenvalues,
        }
    )


def _opened(source: bytes | Path) -> Any:
    return io.BytesIO(source) if isinstance(source, bytes) else Path(source)


def _refuse_inconsistent(codes: TermCodes) -> None:
    document = codes.document
    if document.get("live_terms") != len(codes.go_ids):
        raise TermCodesRefused(
            f"the document counts {document.get('live_terms')} live terms, the file holds "
            f"{len(codes.go_ids)}"
        )
    zeros = int((~codes.covered).sum())
    if document.get("zero_vector_count") != zeros:
        raise TermCodesRefused(
            f"the document counts {document.get('zero_vector_count')} zero vectors, the file "
            f"holds {zeros}"
        )
    if codes.vectors.shape[1] != codes.whitening.input_dimension:
        raise TermCodesRefused("the raw vectors and the whitening differ in dimension")


def read_term_codes(source: bytes | Path) -> TermCodes:
    """The term codes of a file (its bytes or its path), refused unless whole and consistent."""
    try:
        with np.load(_opened(source), allow_pickle=False) as archive:
            missing = sorted(set(ARRAYS) - set(archive.files))
            if missing:
                raise TermCodesRefused(f"a term-codes file lacks the arrays {missing}")
            document: dict[str, Any] = json.loads(archive["document"].tobytes().decode("utf-8"))
            if document.get("format_version") != FORMAT_VERSION:
                raise TermCodesRefused(
                    f"term codes of format {document.get('format_version')}; this code reads "
                    f"{FORMAT_VERSION}"
                )
            go_ids = tuple(str(go_id) for go_id in archive["go_ids"])
            vectors = np.asarray(archive["vectors"])
            whitening = TermCodeWhitening(
                np.asarray(archive["mean"], dtype=np.float64),
                np.asarray(archive["projection"], dtype=np.float64),
                np.asarray(archive["eigenvalues"], dtype=np.float64),
                dict(document.get("whitening") or {}),
            )
    except (ValueError, KeyError, OSError, zipfile.BadZipFile) as error:
        if isinstance(error, TermCodesRefused):
            raise
        raise TermCodesRefused(f"not a term-codes file: {error}") from error
    absent = sorted(IDENTITY_KEYS - set(document))
    if absent:
        raise TermCodesRefused(f"a term-codes document lacks {absent}")
    _refuse_another_identity({key: document[key] for key in IDENTITY_KEYS})
    _refuse_another_axis(go_ids, vectors)
    codes = TermCodes(document, go_ids, vectors, whitening)
    _refuse_inconsistent(codes)
    return codes


# The matrices on an axis -------------------------------------------------------------------


def _rows_on(codes: TermCodes, go_ids: tuple[str, ...], allow_outside: bool) -> np.ndarray:
    """Each GO id's row in the file, -1 for one the snapshot does not hold live."""
    positions = codes.positions
    rows = np.fromiter((positions.get(g, -1) for g in go_ids), dtype=np.int64, count=len(go_ids))
    outside = rows < 0
    if outside.any() and not allow_outside:
        first = [g for g, out in zip(go_ids, outside, strict=True) if out][:5]
        raise TermCodesRefused(
            f"{int(outside.sum())} GO ids of the axis are not live terms of the snapshot "
            f"{codes.document['obo_version']} (first {first})"
        )
    return rows


def _on_axis(
    values: np.ndarray, covered: np.ndarray, rows: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """``values`` and ``covered`` gathered onto the axis, zero and False outside."""
    inside = rows >= 0
    out = np.zeros((len(rows), values.shape[1]), dtype=np.float32)
    out[inside] = values[rows[inside]]
    hit = np.zeros(len(rows), dtype=bool)
    hit[inside] = covered[rows[inside]]
    return out, hit


def term_code_matrix(
    codes: TermCodes, go_ids: Sequence[str], *, allow_outside: bool = False
) -> TermCodeMatrix:
    """The codes on the axis ``go_ids``: unit rows where covered, zero rows elsewhere."""
    axis = tuple(str(g) for g in go_ids)
    rows = _rows_on(codes, axis, allow_outside)
    matrix, covered = _on_axis(codes.codes, codes.covered, rows)
    return TermCodeMatrix(
        axis,
        matrix,
        covered,
        codes.dimension,
        (codes.source,),
        (codes.whitening.record,),
        int((rows < 0).sum()),
    )


def raw_term_code_matrix(
    codes: TermCodes, go_ids: Sequence[str], *, allow_outside: bool = False
) -> TermCodeMatrix:
    """The raw vectors on the axis ``go_ids``, before any whitening (the reader's term-code
    links read the raw ``ontology`` codes, as the October reader read its anc2vec cosine)."""
    axis = tuple(str(g) for g in go_ids)
    rows = _rows_on(codes, axis, allow_outside)
    matrix, covered = _on_axis(codes.vectors, codes.covered, rows)
    return TermCodeMatrix(
        axis,
        matrix,
        covered,
        codes.whitening.input_dimension,
        (codes.source,),
        (codes.whitening.record,),
        int((rows < 0).sum()),
    )


def joined_term_code_matrix(
    sources: Sequence[TermCodes], go_ids: Sequence[str], *, allow_outside: bool = False
) -> TermCodeMatrix:
    """Several sources' codes of one snapshot side by side, each row scaled to unit length.

    The world model's ``term_code_sources`` of two: each source's unit code, concatenated,
    then L2-normalised, so a term covered by every source holds equal shares and one covered
    by a single source keeps that block alone. Refused unless the sources are distinct and
    of one cut and snapshot.
    """
    if not sources:
        raise TermCodesRefused("joining term codes needs at least one source")
    names = [codes.source for codes in sources]
    snapshots = {(codes.cut_release, codes.document["obo_version"]) for codes in sources}
    if len(set(names)) != len(names) or len(snapshots) != 1:
        raise TermCodesRefused(
            f"joined term codes must be distinct sources of one cut and snapshot: {names} at "
            f"{sorted(snapshots)}"
        )
    blocks = [term_code_matrix(codes, go_ids, allow_outside=allow_outside) for codes in sources]
    joined = np.concatenate([block.codes for block in blocks], axis=1).astype(np.float64)
    norms = np.linalg.norm(joined, axis=1, keepdims=True)
    unit = np.divide(joined, norms, out=np.zeros_like(joined), where=norms > 0.0)
    return TermCodeMatrix(
        blocks[0].go_ids,
        unit.astype(np.float32),
        np.logical_or.reduce([block.covered for block in blocks]),
        sum(block.dimension for block in blocks),
        tuple(names),
        tuple(block.whitening_records[0] for block in blocks),
        blocks[0].outside,
    )
