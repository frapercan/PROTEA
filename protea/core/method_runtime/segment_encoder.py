"""Rung 12b through the image: the segment encoder's nearest donor, as the ladder reads it (ADR-D70).

The native arm of rung 12b (route step A7, the ladder's stage S9b) is two platform jobs
over the encoder's embedding configuration (``jepa-segments/<sha256 of encoder.npz>``):
``predict_go_terms`` searches, aspect by aspect, the photo's members that donate through
the admitted evidence channels for each target's 30 nearest by cosine distance on the
encoder's vectors, the target's own accession out, and transfers their terms
(protea-method's ``pipeline.predict``); ``score_prediction_set`` reads those candidates
at depth 1 with the ``embedding_only`` arithmetic. So a target's rows are, per aspect, the
terms its nearest donor holds in that aspect (the first by distance, then by accession),
less the terms the target is denied at t0, each scored one minus half the distance.

A bundle of the segment encoder's neighbours holds four files:

- ``vectors.parquet``: the encoder's vector of every sequence the bundle reads (``md5``,
  ``vector``: 256 half-precision values, the embedding bank's own format), each donor's and
  each held target's, as the photo's bank gives them;
- ``donors.parquet``: every donor's admitted rows (``md5``, ``accession``, ``go_id``,
  ``aspect``, ``evidence_code``, ``qualifier``): the photo's members with a vector and at
  least one positive row in the admitted channels, each row as the photo loaded it, not
  propagated;
- ``denials.parquet``: each held target's denied terms at t0 (``accession``, ``go_id``,
  ``aspect``): its NOT terms in the bank's annotation set and everything under them;
- ``retrieval.json``: the search and its reading (:class:`Retrieval`).

THE APPLY is the native's own. The donors are put in accession order and normalised as the
platform's reference cache normalises them (:func:`normalised`); per aspect,
protea-method's exact ``search_knn`` over the donors with a row of that aspect finds each
query's nearest, as the platform's search over the aspect's bank does before the transfer;
``pipeline.predict`` over those donors transfers their terms with the native's
configuration; and the rows at depth 1 are scored by ``score_prediction_set``'s
``embedding_only`` arithmetic (:func:`depth_one_score`), the denied terms out. A query is
read by its residues: its vector is its sequence's. A query whose sequence the bundle holds
no vector for receives no row (its vector would need the lexicon's cut of its residues and
the encoder's forward pass, which this revision does not run), and neither does a query
without residues, which the native search never asks about. Each query's rows are its own.

Reads the tables with pyarrow and searches with protea-method (numpy), which the image
installs; protea-method is imported when a search runs.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core.file_stage import read_record, write_record
from protea.core.method_runtime.contract import BundleRefused
from protea.core.row_alignment import lookup_by

VECTORS_FILE = "vectors.parquet"
DONORS_FILE = "donors.parquet"
DENIALS_FILE = "denials.parquet"
RETRIEVAL_FILE = "retrieval.json"
#: The bundle's files, in the order a bundle lists them.
FILES: tuple[str, ...] = (VECTORS_FILE, DONORS_FILE, DENIALS_FILE, RETRIEVAL_FILE)
#: The aspects searched apart, in the order the native search takes them.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: What the platform's reference cache adds to a vector's norm before dividing by it
#: (``protea.core.disk_cache``); a test holds the two normalisations equal.
NORM_EPSILON = 1e-9
#: The width of the encoder's vectors (``protea.core.own_encoder.model.WIDTH``).
WIDTH = 256

#: One row: the target, the GO id, its aspect and the score.
Row = tuple[str, str, str, float]


@dataclass(frozen=True)
class Retrieval:
    """How the native arm searched and how its candidates were read (``retrieval.json``).

    ``configuration`` is the encoder's embedding configuration (``jepa-segments/<sha256>``),
    ``depth`` the neighbours searched per aspect, ``self_exclusion`` what leaves a query's
    own list, ``depth_read`` the neighbours whose terms the reading keeps and ``scoring``
    its arithmetic. This revision reads the ladder's arm only: the target's own accession
    out, the aspects apart, depth 1 and ``embedding_only``.
    """

    configuration: str
    depth: int
    self_exclusion: str = "accession"
    aspect_separated: bool = True
    depth_read: int = 1
    scoring: str = "embedding_only"

    def __post_init__(self) -> None:
        if isinstance(self.depth, bool) or not isinstance(self.depth, int) or self.depth < 1:
            raise BundleRefused(f"the depth searched {self.depth!r} is not a positive count")
        read = (self.self_exclusion, self.aspect_separated, self.depth_read, self.scoring)
        if read != ("accession", True, 1, "embedding_only"):
            raise BundleRefused(
                "this revision reads the segment encoder's neighbours as the ladder does: its "
                "own accession out, the aspects apart, depth 1, embedding_only; not "
                f"{read}"
            )

    def document(self) -> dict[str, Any]:
        """What ``retrieval.json`` holds."""
        return {
            "configuration": self.configuration,
            "depth": self.depth,
            "self_exclusion": self.self_exclusion,
            "aspect_separated": self.aspect_separated,
            "depth_read": self.depth_read,
            "scoring": self.scoring,
        }


def normalised(vectors: np.ndarray) -> np.ndarray:
    """Half-precision vectors widened to float32 and divided by their norm, as the cache does."""
    widened = np.asarray(vectors).astype(np.float32)
    return widened / (np.linalg.norm(widened, axis=1, keepdims=True) + NORM_EPSILON)


def depth_one_score(distance: float) -> float:
    """``embedding_only``'s arithmetic on one candidate: one minus half the cosine distance,
    clipped to [0, 1] (``score_prediction_set``; a test holds the two equal)."""
    return float(np.clip(1.0 - float(distance) / 2.0, 0.0, 1.0))


def write_segment_encoder_inputs(
    folder: Path,
    retrieval: Retrieval,
    vectors: Mapping[str, np.ndarray],
    donors: Iterable[tuple[str, str, str, str, str, str]],
    denials: Iterable[tuple[str, str, str]],
) -> dict[str, Path]:
    """The bundle's files: their paths by name.

    ``vectors`` maps an md5 to its half-precision vector; ``donors`` are (md5, accession,
    GO id, aspect, evidence code, qualifier) and ``denials`` (accession, GO id, aspect).
    Every table is written sorted, so the same inputs write the same bytes.
    """
    folder.mkdir(parents=True, exist_ok=True)
    write_record(folder / RETRIEVAL_FILE, retrieval.document())
    held = sorted(vectors)
    flat: np.ndarray = (
        np.concatenate([np.asarray(vectors[m], dtype=np.float16) for m in held])
        if held
        else np.zeros(0, dtype=np.float16)
    )
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(held, pa.string()),
                "vector": pa.FixedSizeListArray.from_arrays(
                    pa.array(np.asarray(flat, dtype=np.float16), pa.float16()), WIDTH
                ),
            }
        ),
        folder / VECTORS_FILE,
        compression="zstd",
    )
    rows = sorted(set(donors), key=lambda r: (r[1], r[2], r[4], r[5], r[0], r[3]))
    names = ("md5", "accession", "go_id", "aspect", "evidence_code", "qualifier")
    pq.write_table(
        pa.table({n: pa.array([r[i] for r in rows], pa.string()) for i, n in enumerate(names)}),
        folder / DONORS_FILE,
        compression="zstd",
    )
    denied = sorted(set(denials))
    pq.write_table(
        pa.table(
            {
                n: pa.array([r[i] for r in denied], pa.string())
                for i, n in enumerate(("accession", "go_id", "aspect"))
            }
        ),
        folder / DENIALS_FILE,
        compression="zstd",
    )
    return {name: folder / name for name in FILES}


def read_retrieval(bundle: Path) -> Retrieval:
    """The bundle's search and reading, refused unless this revision reads them."""
    document = read_record(bundle / RETRIEVAL_FILE)
    depth, depth_read = document.get("depth"), document.get("depth_read")
    if not isinstance(depth, int) or not isinstance(depth_read, int):
        raise BundleRefused(f"{RETRIEVAL_FILE} names no depth searched or read: {document}")
    return Retrieval(
        str(document.get("configuration")),
        depth,
        str(document.get("self_exclusion")),
        bool(document.get("aspect_separated")),
        depth_read,
        str(document.get("scoring")),
    )


def read_vectors(bundle: Path, wanted: Iterable[str]) -> dict[str, np.ndarray]:
    """The half-precision vector of each wanted sequence the bundle holds, by md5."""
    table = pq.read_table(bundle / VECTORS_FILE)
    keep = pc.is_in(table.column("md5"), value_set=pa.array(sorted(set(wanted)), pa.string()))
    table = table.filter(keep)
    md5s = table.column("md5").to_pylist()
    flat = table.column("vector").combine_chunks().flatten().to_numpy(zero_copy_only=False)
    vectors = np.asarray(flat, dtype=np.float16).reshape(len(md5s), WIDTH)
    return {str(m): vectors[i] for i, m in enumerate(md5s)}


@dataclass(frozen=True)
class _Pool:
    """The donors in accession order, their normalised vectors, and each aspect's bank."""

    accessions: list[str]
    vectors: np.ndarray
    banks: dict[str, np.ndarray]


def _pool(bundle: Path, vectors: Mapping[str, np.ndarray]) -> _Pool:
    """Every donor with a vector, in accession order, and the donors of each aspect.

    Read from the donors' table without its rows: the transfer reads the rows of the
    donors the search finds only (:func:`_transferred`).
    """
    table = pq.read_table(bundle / DONORS_FILE, columns=["md5", "accession", "aspect"])
    held = pa.array(sorted(vectors), pa.string())
    table = table.filter(pc.is_in(table.column("md5"), value_set=held))
    pairs = table.group_by(["accession", "md5"]).aggregate([])
    one_sequence = lookup_by(
        zip(pairs.column("accession").to_pylist(), pairs.column("md5").to_pylist(), strict=True),
        lambda pair: pair[0],
        context=f"the donors' sequences in {DONORS_FILE}",
    )
    md5_of = {accession: md5 for accession, (_, md5) in one_sequence.items()}
    accessions = sorted(md5_of)
    position = {a: i for i, a in enumerate(accessions)}
    stacked = (
        np.stack([vectors[md5_of[a]] for a in accessions])
        if accessions
        else np.zeros((0, WIDTH), dtype=np.float16)
    )
    of = table.group_by(["accession", "aspect"]).aggregate([])
    members: dict[str, list[int]] = {aspect: [] for aspect in ASPECTS}
    for accession, aspect in zip(
        of.column("accession").to_pylist(), of.column("aspect").to_pylist(), strict=True
    ):
        if aspect in members:
            members[aspect].append(position[accession])
    banks = {a: np.asarray(sorted(found), dtype=np.int64) for a, found in members.items()}
    return _Pool(accessions, normalised(stacked), banks)


def _nearest(pool: _Pool, asked: list[str], queries: np.ndarray, depth: int) -> list[int]:
    """The donors among each query's nearest in any aspect, in accession order.

    The platform searches each aspect's bank before it transfers (the pre-search of
    ``predict_go_terms``); this search keeps a neighbour beyond the depth for the query's
    own accession, which the transfer leaves out, so the donors it hands on hold every
    query's nearest ``depth`` of every aspect. protea-method is imported here, when a search
    runs, so the runtime's other verbs and methods do not load its dependencies.
    """
    from protea_method.knn_search import search_knn

    found: set[int] = set()
    for aspect in ASPECTS:
        bank = pool.banks[aspect]
        if not len(bank):
            continue
        names = [pool.accessions[i] for i in bank]
        hits = search_knn(
            queries,
            pool.vectors[bank],
            names,
            k=min(depth + 1, len(bank)),
            metric="cosine",
            backend="numpy",
            pre_normalized=True,
        )
        position = {name: int(i) for name, i in zip(names, bank, strict=True)}
        for accession, neighbours in zip(asked, hits, strict=True):
            kept = [name for name, _ in neighbours if name != accession][:depth]
            found.update(position[name] for name in kept)
    return sorted(found)


def _transferred(
    bundle: Path, pool: _Pool, chosen: list[int], asked: list[str], queries: np.ndarray
) -> list[dict[str, Any]]:
    """``pipeline.predict`` over the chosen donors and their rows, with the native arm's
    configuration (the depth searched is the bundle's)."""
    from protea_method.pipeline import PredictConfig
    from protea_method.pipeline import predict as transfer

    references = [pool.accessions[i] for i in chosen]
    columns = ["accession", "go_id", "aspect", "evidence_code", "qualifier"]
    table = pq.read_table(bundle / DONORS_FILE, columns=columns)
    table = table.filter(
        pc.is_in(table.column("accession"), value_set=pa.array(references, pa.string()))
    )
    rows = list(zip(*(table.column(n).to_pylist() for n in columns), strict=True))
    terms = sorted({(r[1], r[2]) for r in rows})
    term_id = {go_id: i for i, (go_id, _) in enumerate(terms)}
    annotations: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for accession, go_id, _, code, qualifier in sorted(
        rows, key=lambda r: (r[0], term_id[r[1]], r[3] or "", r[4] or "")
    ):
        annotations[accession].append(
            {
                "go_term_id": term_id[go_id],
                "evidence_code": code or "",
                "qualifier": qualifier or "",
            }
        )
    config = PredictConfig(
        k=read_retrieval(bundle).depth,
        metric="cosine",
        backend="numpy",
        aspect_separated=True,
        compute_v6_features=False,
        compute_taxonomy=False,
        pre_normalized=True,
        exclude_self_neighbour=True,
        self_exclusion="accession",
    )
    return transfer(
        query_accessions=asked,
        query_embeddings=queries,
        reference_accessions=references,
        reference_embeddings=pool.vectors[chosen],
        annotations=dict(annotations),
        go_id_map={i: go_id for i, (go_id, _) in enumerate(terms)},
        go_aspect_map={i: aspect for i, (_, aspect) in enumerate(terms)},
        config=config,
    )


def _denied(bundle: Path, asked: Iterable[str]) -> set[tuple[str, str]]:
    table = pq.read_table(bundle / DENIALS_FILE, columns=["accession", "go_id"])
    keep = pc.is_in(table.column("accession"), value_set=pa.array(sorted(set(asked)), pa.string()))
    table = table.filter(keep)
    return set(
        zip(table.column("accession").to_pylist(), table.column("go_id").to_pylist(), strict=True)
    )


def predict(bundle: Path, queries: Mapping[str, str], *, configuration: str) -> Iterator[Row]:
    """Rung 12b's predict path: each held query's nearest donor's terms, per aspect, at depth 1.

    ``configuration`` is the encoder's embedding configuration the image-run method's
    declaration names, or the first characters of it: the bundle's vectors must be that
    encoder's.
    """
    retrieval = read_retrieval(bundle)
    if not retrieval.configuration.startswith(configuration):
        raise BundleRefused(
            f"the bundle holds the vectors of {retrieval.configuration}, and its method reads "
            f"those of {configuration}: a bundle holds the encoder its code names"
        )
    md5_of = {
        accession: hashlib.md5(sequence.encode(), usedforsecurity=False).hexdigest()
        for accession, sequence in queries.items()
        if sequence
    }
    donor_md5s = pq.read_table(bundle / DONORS_FILE, columns=["md5"]).column("md5").to_pylist()
    vectors = read_vectors(bundle, set(donor_md5s) | set(md5_of.values()))
    asked = [a for a in queries if a in md5_of and md5_of[a] in vectors]
    if not asked:
        return
    pool = _pool(bundle, vectors)
    embedded = np.stack([vectors[md5_of[a]] for a in asked]).astype(np.float32)
    chosen = _nearest(pool, asked, embedded, retrieval.depth)
    if not chosen:
        return
    denied = _denied(bundle, asked)
    for row in _transferred(bundle, pool, chosen, asked, embedded):
        protein, go_id = str(row["protein_accession"]), str(row["go_id"])
        if int(row["k_position"]) > retrieval.depth_read or (protein, go_id) in denied:
            continue
        yield protein, go_id, str(row["aspect"]), depth_one_score(row["distance"])


__all__ = [
    "ASPECTS",
    "DENIALS_FILE",
    "DONORS_FILE",
    "FILES",
    "NORM_EPSILON",
    "RETRIEVAL_FILE",
    "VECTORS_FILE",
    "WIDTH",
    "Retrieval",
    "Row",
    "depth_one_score",
    "normalised",
    "predict",
    "read_retrieval",
    "read_vectors",
    "write_segment_encoder_inputs",
]
