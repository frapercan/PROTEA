"""On-disk caches for the predict_go_terms pipeline.

The reference embedding pool for an ``(EmbeddingConfig, AnnotationSet)``
pair is large (millions of rows × ~1280 dims × 2 bytes = several GB).
Re-fetching it from PostgreSQL on every batch worker is the main
bottleneck, so the pool is materialised once into ``data/ref_cache/``
and read back via numpy mmap on subsequent runs. Annotations are stored
in a CSR-style layout (``offsets`` + flat ``go_term_ids`` /
``qualifiers`` / ``evidence_codes`` arrays) so per-protein lookups stay
O(1) instead of dictionary-of-list-of-dict.

Files (under ``_DISK_CACHE_DIR``):

* ``{cfg}__{ann}_embeddings.npy``    — float16 reference embeddings
* ``{cfg}__{ann}_accessions.npy``    — aligned accession list
* ``{cfg}__{ann}__{aspect}_indices.npy`` — int32 indices into the unified pool
* ``{cfg}__{ann}__{aspect}_anno_*.npy``  — CSR annotation arrays

Invalidation: ``AnnotationSet`` rows are immutable once loaded, so the
cache stays valid for as long as the files exist. Delete the files
manually to force a reload after a model change. The tuning switch
``reference_pool_disk_write`` (default on) turns the writes off, so a
pool one run reads is built in memory and leaves nothing behind.
"""

from __future__ import annotations

import hashlib
import os
import time
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np
from scipy.sparse import csr_array, issparse

_DISK_CACHE_DIR = Path(os.environ.get("PROTEA_REF_CACHE_DIR", "data/ref_cache"))


class AnnoCsr(NamedTuple):
    """CSR-style annotation cache for one ``(EmbeddingConfig, AnnotationSet, aspect)``.

    Bundles the four parallel arrays produced by :func:`_build_anno_csr`
    and consumed by :func:`_csr_lookup` / :func:`_save_anno_csr_to_disk`.
    NamedTuple so existing 4-tuple unpacking patterns
    (``gtids, quals, ecodes, offsets = csr``) keep working alongside
    the named accessors (``csr.gtids``).

    Layout: annotations for accession ``i`` live at index range
    ``offsets[i]:offsets[i + 1]`` in the three flat arrays.
    """

    gtids: np.ndarray
    quals: np.ndarray
    ecodes: np.ndarray
    offsets: np.ndarray


class RefPoolKey(NamedTuple):
    """The triple that identifies one cached reference pool.

    The two IDs say which embeddings and which annotations the pool was built
    from; the discriminator says under which donor policy it was built. All
    three change what the pool CONTAINS, so all three belong to its identity
    and none of them may travel without the others.

    Bundling them is what keeps that true. While they were three loose
    arguments it was possible, and it happened, to thread the policy through
    the read path and forget the write path, which stores a filtered pool
    under the unfiltered name. It also keeps the loader under the master-plan
    section 3 six-parameter ceiling.

    The discriminator defaults to the permissive policy's empty string, so
    call sites that predate policies keep their historical key.
    """

    embedding_config_id: uuid.UUID
    annotation_set_id: uuid.UUID
    donor_discriminator: str = ""


#: Bumped when the MEANING of what is cached changes, as opposed to the
#: parameters it is keyed by. The two are not the same thing and the difference
#: has already cost this project a run.
#:
#: On 2026-08-19 the reference pools were built with a donor policy that gated
#: which PROTEINS entered the pool and not which annotations they could donate.
#: On 2026-08-29 that was fixed, so a pool now contains strictly fewer
#: annotations for the same policy. The policy object did not change, so the
#: discriminator did not change, so the key did not change: 240 files sat on
#: disk under exactly the name the corrected run would look for, holding 87,709
#: IEA, 26,044 IBA, 10,767 ISO and 9,691 ISS annotations the fix exists to
#: exclude. The retrieval would have found them, reported success, and produced
#: the rows the change was written to prevent.
#:
#: This constant is the thing to change when that happens again. Nothing
#: derives it, so it cannot be forgotten quietly: a semantic change with the
#: epoch left alone is a semantic change that silently reuses the old meaning.
#: Bumped to 3 on 2026-09-07. GOA 220 (cbb35a32) had its ontology_snapshot_id
#: repaired on 2026-09-04, from releases/2025-03-16 to releases/2024-03-28, and
#: every go_term id is snapshot-scoped. The key carries the annotation set's ID,
#: which did not change; what changed is what that ID MEANS. So 517 files on the
#: server and 260 on the compute node held donor annotations resolved against an
#: ontology the set no longer declares, under a key that was still valid --
#: measured on the node: 0 of 4,000 sampled term ids belong to the snapshot
#: cbb35a32 declares today, and the id ranges do not even overlap.
#:
#: Nothing would have caught it. A term id absent from the declared snapshot
#: resolves to nothing or to a different term, and a poorer or different pool
#: comes out with no error. The campaign's own runs were spared only by luck:
#: every reachable stale file carries a donor-policy discriminator, and the
#: clean campaign runs permissive, which discriminates to the empty string.
#:
#: The epoch is the right instrument for exactly the reason the docstring below
#: already gives: it does not need anyone to judge which entries are affected.
#:
#: BUMPED TO 4 on 2026-10-12, for the same reason and a different content change:
#: the reference pool and the per-aspect index arrays are now ORDERED (accession
#: order, codepoint), where before the order came from the query plan and, for
#: the aspect indices, from per-process string hashing. The ORDER is part of what
#: a cached pool contains -- ties at the k-th neighbour are resolved by bank
#: position, so it moves f_micro_w by ~1e-3 per cell -- but it is invisible to
#: every guard this cache has. ``_load_from_disk_cache`` validates only
#: ``len(accessions) == expected_count``, and the row SET did not change; on the
#: freshness branch even that count is skipped; and the aspect indices are guarded
#: by ``pool_fingerprint`` computed over the accessions JUST LOADED FROM THE SAME
#: CACHE, so it is self-referential and validates the stale arrays.
#:
#: MEASURED before the bump, on this machine's live cache for
#: ``e3__e7ba37da...__a4517ed0...__donor-f7658ad59248``: 142.422 cached
#: accessions, not in accession order; the three ``.pool`` files all read
#: ``901a354f173edfa9``, which is the fingerprint of that stale order, where the
#: ordered pool fingerprints to ``dc280304d5dce097``. Without this bump the
#: ordering fix is a silent no-op on any machine with a warm cache, which is both
#: of them.
#:
#: BUMPED TO 5 on 2026-11-28: a pool admits a donor only through a POSITIVE row
#: that passes the policy's filters (``protea.core.operations._donor_admission``).
#: Under epoch 4 the pool's query admitted a protein through any row of the
#: annotation set, NOT rows included, while the per-aspect indices and the
#: donation loader read positive rows only. So a unified pool held donors whose admitted rows were
#: all NOT rows: they took neighbour slots and donated nothing. The key's fields
#: did not move, so an epoch-4 pool would be served under the corrected meaning;
#: the epoch is what keeps it from being read. The aspect indices address the
#: unified pool by position, and their accessions are the same under both epochs.
_CACHE_EPOCH = 5


def _cache_key(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    donor_discriminator: str = "",
) -> str:
    """Return the shared prefix every reference-cache file is named from.

    This exists as one function because the key used to be spelled out
    separately in each path builder. Anything that changes what a cached pool
    CONTAINS has to change its key, and with the spelling repeated in three
    places, adding such a thing and updating only two of them would serve one
    pool under another's name with nothing to notice. That failure mode has
    already been measured on this cache once.

    ``donor_discriminator`` identifies the donor policy the pool was built
    under. The permissive policy discriminates to the empty string.

    The epoch is in front of everything and applies to every key, including
    permissive ones whose contents did not change. That is deliberate. An
    epoch that applies only to the entries somebody judged affected needs that
    judgement to be right every time, and the judgement is exactly what was
    wrong the day this was added.
    """
    key = f"e{_CACHE_EPOCH}__{embedding_config_id}__{annotation_set_id}"
    if donor_discriminator:
        # Hashed rather than interpolated: the discriminator carries
        # separators that are not safe in a filename, and hashing keeps the
        # name bounded however many fields a policy grows.
        digest = hashlib.sha256(donor_discriminator.encode("utf-8")).hexdigest()[:12]
        key = f"{key}__donor-{digest}"
    return key


def _disk_cache_paths(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    donor_discriminator: str = "",
) -> tuple[Path, Path]:
    """Return (embeddings_path, accessions_path) for the unified reference cache."""
    key = _cache_key(embedding_config_id, annotation_set_id, donor_discriminator)
    return (
        _DISK_CACHE_DIR / f"{key}_embeddings.npy",
        _DISK_CACHE_DIR / f"{key}_accessions.npy",
    )


def _aspect_index_path(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    aspect: str,
    donor_discriminator: str = "",
) -> Path:
    """Return the path for the per-aspect index array (int32 indices into the unified cache)."""
    key = _cache_key(embedding_config_id, annotation_set_id, donor_discriminator)
    return _DISK_CACHE_DIR / f"{key}__{aspect}_indices.npy"


def _aspect_index_pool_path(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    aspect: str,
    donor_discriminator: str = "",
) -> Path:
    """Return the path recording which pool an aspect index was built against."""
    key = _cache_key(embedding_config_id, annotation_set_id, donor_discriminator)
    return _DISK_CACHE_DIR / f"{key}__{aspect}_indices.pool"


def pool_fingerprint(accessions: Sequence[str]) -> str:
    """Identify a reference pool by its contents.

    Deliberately not the pool's LENGTH. The bug this defends against was two
    pools of different sizes, and a length check is that difference promoted
    to a guard: two pools that filter to the same count would pass it and the
    corruption would be silent again. The contents cannot collide that way.
    """
    h = hashlib.sha256()
    for acc in accessions:
        h.update(acc.encode("utf-8"))
        h.update(b"\x00")
    return h.hexdigest()[:16]


def _anno_disk_cache_paths(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    aspect: str,
    donor_discriminator: str = "",
) -> tuple[Path, Path, Path, Path]:
    """Return (gtids, quals, ecodes, offsets) paths for the annotation CSR cache."""
    key = _cache_key(embedding_config_id, annotation_set_id, donor_discriminator) + f"__{aspect}"
    base = _DISK_CACHE_DIR
    return (
        base / f"{key}_anno_gtids.npy",
        base / f"{key}_anno_quals.npy",
        base / f"{key}_anno_ecodes.npy",
        base / f"{key}_anno_offsets.npy",
    )


def _build_anno_csr(
    accessions: list[str],
    go_map: dict[str, list[dict[str, Any]]],
) -> AnnoCsr:
    """Build a CSR-style annotation structure for the given accession list.

    Returns an :class:`AnnoCsr` whose flat arrays satisfy the layout
    invariant: annotations for ``accessions[i]`` live at indices
    ``offsets[i]:offsets[i + 1]``.
    """
    all_gtids: list[int] = []
    all_quals: list[Any] = []
    all_ecodes: list[Any] = []
    offsets: list[int] = [0]
    for acc in accessions:
        for ann in go_map.get(acc, []):
            all_gtids.append(ann["go_term_id"])
            all_quals.append(ann.get("qualifier"))
            all_ecodes.append(ann.get("evidence_code"))
        offsets.append(len(all_gtids))
    return AnnoCsr(
        gtids=np.array(all_gtids, dtype=np.int32),
        quals=np.array(all_quals, dtype=object),
        ecodes=np.array(all_ecodes, dtype=object),
        offsets=np.array(offsets, dtype=np.int32),
    )


def _load_anno_csr_from_disk(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    aspect: str,
    donor_discriminator: str = "",
) -> AnnoCsr | None:
    """Load annotation CSR arrays from disk. Returns None on miss or error.

    The CSR is positional against the pool it was built from, so it is keyed by
    the donor discriminator like every other pool artefact. Reading a permissive
    CSR against a restricted pool does not raise, it misattributes.
    """
    gtids_p, quals_p, ecodes_p, offsets_p = _anno_disk_cache_paths(
        embedding_config_id, annotation_set_id, aspect, donor_discriminator
    )
    if not all(p.exists() for p in (gtids_p, quals_p, ecodes_p, offsets_p)):
        return None
    try:
        return AnnoCsr(
            gtids=np.load(gtids_p),
            quals=np.load(quals_p, allow_pickle=True),
            ecodes=np.load(ecodes_p, allow_pickle=True),
            offsets=np.load(offsets_p),
        )
    except Exception:
        return None


def _save_anno_csr_to_disk(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    aspect: str,
    csr: AnnoCsr,
    donor_discriminator: str = "",
) -> None:
    gtids_p, quals_p, ecodes_p, offsets_p = _anno_disk_cache_paths(
        embedding_config_id, annotation_set_id, aspect, donor_discriminator
    )
    gtids_p.parent.mkdir(parents=True, exist_ok=True)
    np.save(gtids_p, csr.gtids)
    np.save(quals_p, csr.quals)
    np.save(ecodes_p, csr.ecodes)
    np.save(offsets_p, csr.offsets)


def _csr_lookup(
    query_accessions: set[str],
    acc_to_anno_idx: dict[str, int],
    csr: AnnoCsr,
) -> dict[str, list[dict[str, Any]]]:
    """Return a go_map for query_accessions using the preloaded CSR annotation cache."""
    gtids, quals, ecodes, offsets = csr
    go_map: dict[str, list[dict[str, Any]]] = {}
    for acc in query_accessions:
        idx = acc_to_anno_idx.get(acc)
        if idx is None:
            continue
        start, end = int(offsets[idx]), int(offsets[idx + 1])
        if start >= end:
            continue
        go_map[acc] = [
            {
                "go_term_id": int(gtids[j]),
                "qualifier": quals[j] if quals[j] is not None else None,
                "evidence_code": ecodes[j] if ecodes[j] is not None else None,
            }
            for j in range(start, end)
        ]
    return go_map


def _l2_normalise_rows_sparse(codes: Any) -> Any:
    """Row-wise L2 normalisation of a CSR bank, without densifying it.

    The norms come from the matrix's own non-zeros rather than from its shape:
    ``multiply(self).sum(axis=1)`` touches ``nnz`` values and returns one float
    per row, 5,5 MB for this deployment's 684.048 rows.

    THE EPSILON IS 1e-9 TO MATCH THE DENSE PATH EXACTLY. Both divide an
    all-zero row by 1e-9 rather than by zero, so such a row stays a zero vector
    in both instead of becoming NaN in one of them. ``_stream_reference_pool``
    can emit a zero row when the count and the stream disagree, and a NaN bank
    poisons every distance rather than one of them.

    Written with ``np.repeat`` over ``np.diff(indptr)`` and not with
    ``np.add.reduceat``: ``reduceat`` on two equal offsets returns the element
    at that offset instead of the empty sum, so a row with no non-zeros would
    silently take its neighbour's norm.
    """
    out = codes.copy().astype(np.float32)
    if out.nnz == 0:
        return out
    sums = np.asarray(out.multiply(out).sum(axis=1), dtype=np.float64).ravel()
    norms = np.sqrt(sums) + 1e-9
    out.data = (out.data / np.repeat(norms, np.diff(out.indptr))).astype(np.float32)
    return out


def _sparse_reference_views(
    accessions: list[str],
    codes: Any,
    *,
    need_cos: bool,
    need_plain: bool,
) -> dict[str, Any]:
    """The same view dict for a k-WTA bank, with nothing densified.

    The keys and their meanings are the dense function's, so every reader
    downstream selects by metric exactly as before;
    ``protea_method.knn_search._search_numpy`` takes a ``csr_array`` as it
    stands, verified on this venv against the dense bank: same neighbour
    order, maximum distance difference 0,000e+00.

    TWO DIFFERENCES A READER HAS TO KNOW:

    ``embeddings`` holds the SAME float32 CSR and not an f16 array, because
    scipy.sparse has no float16 at all. The dense function keeps the f16 copy
    "for any consumer that still expects it (e.g. size reporting)", and a
    consumer reading ``.nbytes`` off this one raises rather than lying, which
    is the direction that fails loudly.

    Emptiness is read off ``shape[0]`` and never off ``.size``. On a sparse
    array ``.size`` is the number of STORED values, so a shaped bank whose
    rows are all zero would take the dense function's empty branch and lose
    its accessions.
    """
    if not accessions or codes.shape[0] == 0:
        empty = csr_array((0, codes.shape[1]), dtype=np.float32)
        return {
            "accessions": accessions,
            "embeddings": empty,
            "embeddings_f32": empty,
            "embeddings_f32_cos": empty,
        }
    return {
        "accessions": accessions,
        "embeddings": codes,
        "embeddings_f32": codes if need_plain else None,
        "embeddings_f32_cos": _l2_normalise_rows_sparse(codes) if need_cos else None,
    }


def _dense_f32_views(
    embeddings_f16: Any,
    *,
    need_cos: bool,
    need_plain: bool,
    transform: Callable[[np.ndarray], None] | None = None,
) -> tuple[Any, Any]:
    """``(raw, cosine)`` f32 views of a dense bank, materialising only the read ones.

    WHEN THE RAW COPY IS NOT READ, THE COSINE COPY IS THE SAME BUFFER. Dividing
    in place with ``out=`` is the same ufunc over the same operands, so every
    value is bit-identical to the copy it replaces; what changes is that one
    array exists here instead of two. On the production bank that is 4.24 GB
    off the peak of this path, and this path is where the peak is highest: f16
    plus two f32 copies at once, 10.60 GB for 690,407 rows by 1536 dims.

    The in-place branch is only safe because ``_reference_needs`` has already
    settled that nothing downstream reads the raw copy on this route. Reversing
    that decision without reading this returns a normalised bank to a caller
    asking for the raw one, which no test of shapes would catch.

    ``transform`` maps the float32 rows into a declared search space, in place
    and in chunks, before the cosine normalisation, so both views are of the
    transformed space and no second copy of the pool is made (a pool of
    2,560 dimensions is about 15.7 GB in float32). The half-precision bank, and
    the disk cache it came from, stay raw. None leaves every value as it was.
    """
    emb_f32 = embeddings_f16.astype(np.float32)
    if transform is not None:
        transform(emb_f32)
    if not need_cos:
        return (emb_f32 if need_plain else None), None
    norms = np.linalg.norm(emb_f32, axis=1, keepdims=True)
    if need_plain:
        return emb_f32, emb_f32 / (norms + 1e-9)
    np.divide(emb_f32, norms + 1e-9, out=emb_f32)
    return None, emb_f32


def _derive_reference_views(
    accessions: list[str],
    embeddings_f16: Any,
    *,
    need_cos: bool = True,
    need_plain: bool = True,
    transform: Callable[[np.ndarray], None] | None = None,
) -> dict[str, Any]:
    """Build the per-process reference view dict used by the KNN path.

    Stores precomputed f32 copies of the embeddings so the hot path avoids an
    ``astype(np.float32)`` and an ``np.linalg.norm`` on every batch (together
    ~9 s per batch at 555k × 1280). The KNN search reads exactly one of them
    per run: ``embeddings_f32_cos`` (L2-normalised) for cosine, otherwise the
    raw ``embeddings_f32``. ``need_cos`` / ``need_plain`` let callers skip the
    copy this run will not read, load-bearing for high-dim PLMs where each
    copy is tens of GB (ESM2-3B at 2560 dims). The unused slot is set to
    ``None``; downstream readers already select by metric and the PCA pool
    builder guards with ``is not None``. Both default to ``True`` so existing
    callers keep the old behaviour.

    The original f16 array is also kept on the result dict for any consumer
    that still expects it (e.g. size reporting), but the hot path reads the
    f32 views directly.

    A k-WTA BANK NEVER REACHES THE LINES BELOW. The f32 copy is built
    unconditionally and only dropped at the return, so for a bank of 684.048
    rows by 8192 dimensions this function held f16 plus two f32 copies at
    once: 11,21 + 22,41 + 22,41 = 56,0 GB, measured, on a machine with 30 GiB.
    That is not a bank that is merely large; a row with 64 non-zeros of 8192
    is the wrong shape for a dense copy at any size. See
    :func:`_sparse_reference_views`. Nor does a search space (``transform``, see
    :func:`_dense_f32_views`): a k-WTA bank has no dense copy to map.
    """
    if issparse(embeddings_f16):
        if transform is not None:
            raise ValueError("a sparse bank has no dense copy to map into a declared space")
        return _sparse_reference_views(
            accessions, embeddings_f16, need_cos=need_cos, need_plain=need_plain
        )
    if not accessions or embeddings_f16.size == 0:
        return {
            "accessions": accessions,
            "embeddings": embeddings_f16,
            "embeddings_f32": np.empty((0,), dtype=np.float32),
            "embeddings_f32_cos": np.empty((0,), dtype=np.float32),
        }
    emb_f32, emb_f32_cos = _dense_f32_views(
        embeddings_f16, need_cos=need_cos, need_plain=need_plain, transform=transform
    )
    return {
        "accessions": accessions,
        "embeddings": embeddings_f16,
        "embeddings_f32": emb_f32 if need_plain else None,
        "embeddings_f32_cos": emb_f32_cos,
    }


def _is_cache_fresh(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    freshness_seconds: int,
    donor_discriminator: str = "",
) -> bool:
    """Return True when both cache files exist and their oldest mtime is within
    ``freshness_seconds`` of wall-clock now.

    When ``freshness_seconds == 0`` the freshness check is disabled and the
    function always returns False (COUNT(*) is always issued).  Callers use
    this to skip the expensive COUNT(*)-over-JOIN validation when the disk
    cache is known to be recent.
    """
    if freshness_seconds <= 0:
        return False
    emb_path, acc_path = _disk_cache_paths(
        embedding_config_id, annotation_set_id, donor_discriminator
    )
    if not emb_path.exists() or not acc_path.exists():
        return False
    oldest_mtime = min(emb_path.stat().st_mtime, acc_path.stat().st_mtime)
    return (time.time() - oldest_mtime) < freshness_seconds


def _load_from_disk_cache(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    expected_count: int | None = None,
    donor_discriminator: str = "",
) -> dict[str, Any] | None:
    """Load the cached reference pool, optionally validating its row count.

    When ``expected_count`` is supplied (e.g. a fresh ``COUNT(*)`` from
    the DB), the cached row count must match exactly or the cache is
    treated as stale and ``None`` is returned. This lets callers detect
    drift after a reference re-ingest without needing to delete the
    cache files by hand.
    """
    emb_path, acc_path = _disk_cache_paths(
        embedding_config_id, annotation_set_id, donor_discriminator
    )
    if not emb_path.exists() or not acc_path.exists():
        return None
    try:
        embeddings = np.load(emb_path)
        accessions = list(np.load(acc_path))
    except Exception:
        return None
    if expected_count is not None and len(accessions) != expected_count:
        return None
    return {"accessions": accessions, "embeddings": embeddings}


def _save_to_disk_cache(
    embedding_config_id: uuid.UUID,
    annotation_set_id: uuid.UUID,
    accessions: list[str],
    embeddings: np.ndarray,
    donor_discriminator: str = "",
) -> None:
    """Persist the pool under the key the reader will look for.

    The discriminator is not optional in practice: writing without it would
    store a filtered pool under the unfiltered name, so every later read of
    the unfiltered pool would silently get someone else's filtered one. Read
    and write must agree on the key or the cache is worse than absent.
    """
    emb_path, acc_path = _disk_cache_paths(
        embedding_config_id, annotation_set_id, donor_discriminator
    )
    emb_path.parent.mkdir(parents=True, exist_ok=True)
    np.save(emb_path, embeddings)
    np.save(acc_path, np.array(accessions))


def _emit_cache_hit(
    emit: Callable[[str, dict[str, Any]], None] | None,
    emb_path: Path,
    cached: dict[str, Any],
    *,
    fresh: bool = False,
    freshness_seconds: int = 0,
) -> None:
    """Emit a ``refpool.cache_hit`` or ``refpool.cache_hit_fresh`` audit event."""
    if emit is None:
        return
    if fresh:
        emit(
            "refpool.cache_hit_fresh",
            {
                "path": str(emb_path),
                "rows": len(cached["accessions"]),
                "bytes": int(cached["embeddings"].nbytes),
                "freshness_seconds": freshness_seconds,
            },
        )
    else:
        emit(
            "refpool.cache_hit",
            {
                "path": str(emb_path),
                "rows": len(cached["accessions"]),
                "bytes": int(cached["embeddings"].nbytes),
            },
        )


def _load_and_write_cache(
    key: RefPoolKey,
    db_loader: Callable[[], tuple[list[str], np.ndarray]],
    emit: Callable[[str, dict[str, Any]], None] | None,
    emb_path: Path,
) -> tuple[list[str], np.ndarray]:
    """Invoke ``db_loader``, persist to disk, emit ``cache_write`` audit event.

    The pool is written under the same ``key`` it would be read from, so a
    pool restricted by a donor policy can never be stored under the name of
    an unrestricted one.
    """
    if emit is not None and emb_path.exists():
        emit("refpool.cache_stale", {"path": str(emb_path)})
    accessions, embeddings = db_loader()
    _save_to_disk_cache(
        key.embedding_config_id,
        key.annotation_set_id,
        accessions,
        embeddings,
        key.donor_discriminator,
    )
    if emit is not None:
        size_bytes = emb_path.stat().st_size if emb_path.exists() else int(embeddings.nbytes)
        emit(
            "refpool.cache_write",
            {"path": str(emb_path), "rows": len(accessions), "bytes": int(size_bytes)},
        )
    return accessions, embeddings


def _load_reference_pool_cached(
    key: RefPoolKey,
    db_loader: Callable[[], tuple[list[str], np.ndarray]],
    *,
    expected_count: int | None = None,
    emit: Callable[[str, dict[str, Any]], None] | None = None,
    freshness_seconds: int = 0,
    write: bool = True,
) -> tuple[list[str], np.ndarray]:
    """Return ``(accessions, embeddings)`` for the reference pool with disk-cache.

    ``key`` identifies the pool: which embeddings, which annotations, and
    under which donor policy it was built. Every path this function takes,
    the freshness probe, both reads and the write, is derived from that one
    key, so they cannot disagree about which pool is in play.

    ``db_loader`` is invoked only on miss or when the cached row count diverges
    from ``expected_count``.  When ``freshness_seconds > 0`` and the cache
    files are newer than that window, the COUNT(*) validation is skipped
    entirely; a ``refpool.cache_hit_fresh`` audit event is emitted instead of
    ``refpool.cache_hit``.  ``emit`` receives ``refpool.cache_hit`` /
    ``refpool.cache_hit_fresh`` / ``refpool.cache_stale`` /
    ``refpool.cache_write`` / ``refpool.cache_not_written`` events; pass
    ``None`` to stay quiet.

    ``write`` False (the tuning switch ``reference_pool_disk_write``) serves a
    miss from ``db_loader`` and writes nothing: a pool read by one run only is
    built in the worker's memory instead of on a disk the next pool may need.
    A cache already on disk is still read.
    """
    emb_path, _ = _disk_cache_paths(*key)
    if freshness_seconds > 0 and _is_cache_fresh(
        key.embedding_config_id,
        key.annotation_set_id,
        freshness_seconds,
        key.donor_discriminator,
    ):
        cached = _load_from_disk_cache(
            key.embedding_config_id,
            key.annotation_set_id,
            donor_discriminator=key.donor_discriminator,
        )
        if cached is not None:
            _emit_cache_hit(emit, emb_path, cached, fresh=True, freshness_seconds=freshness_seconds)
            return cached["accessions"], cached["embeddings"]
    cached = _load_from_disk_cache(
        key.embedding_config_id,
        key.annotation_set_id,
        expected_count=expected_count,
        donor_discriminator=key.donor_discriminator,
    )
    if cached is not None:
        _emit_cache_hit(emit, emb_path, cached)
        return cached["accessions"], cached["embeddings"]
    if not write:
        accessions, embeddings = db_loader()
        if emit is not None:
            emit("refpool.cache_not_written", {"path": str(emb_path), "rows": len(accessions)})
        return accessions, embeddings
    return _load_and_write_cache(key, db_loader, emit, emb_path)


__all__ = [
    "RefPoolKey",
    "_DISK_CACHE_DIR",
    "_anno_disk_cache_paths",
    "_aspect_index_path",
    "_build_anno_csr",
    "_csr_lookup",
    "_derive_reference_views",
    "_disk_cache_paths",
    "_is_cache_fresh",
    "_load_anno_csr_from_disk",
    "_load_from_disk_cache",
    "_load_reference_pool_cached",
    "_save_anno_csr_to_disk",
    "_save_to_disk_cache",
]
