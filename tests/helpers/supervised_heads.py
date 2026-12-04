"""A tiny synthetic training set of the supervised heads and the embedding bank it reads.

Sixty members of cut 211 in five folds, six-dimensional vectors, a vocabulary of seven
terms (four of the biological process, three of the molecular function), the roots
carrying each member's mask: a member is silent in an aspect when it lacks the aspect's
root. Five of the terms follow the vectors, so a head has something to learn; the other
two are live terms of the world's ontology that no member holds, which a vocabulary fixed
by the ontology scores too (:data:`UNHELD`). The bank is written in the embedding bank's
own layout (``bank-<config>.json``, ``vectors/<config>/shard-00000.parquet``), and the
training set's manifest names it by its sha256 and records its vocabulary, as
``export_head_training_set`` does.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.heads.definitions import LABEL_RULE, ROOT_OF
from protea.core.heads.files import TRAINING_MANIFEST, vocabulary_record, write_training_set
from protea.core.query_population import population_of

#: A recipe no installed backend serves: the image cannot embed a sequence with it.
RECIPE: dict[str, Any] = {
    "chunk_overlap": 0,
    "chunk_size": 512,
    "embedding_scale": 1.0,
    "layer_agg": "mean",
    "layer_indices": [-1],
    "max_length": 1024,
    "model_backend": "no-such-backend",
    "model_name": "nobody/no-such-model",
    "normalize": False,
    "normalize_residues": False,
    "pooling": "mean",
    "use_chunking": False,
}
CONFIG_ID = str(derive_embedding_config_id(RECIPE))
CUT = 211
COUNT = 5
DIMENSION = 6
#: The terms the members' vectors decide: (GO id, aspect).
TERMS: tuple[tuple[str, str], ...] = (
    ("GO:0000101", "P"),
    ("GO:0000102", "P"),
    ("GO:0000103", "P"),
    ("GO:0000201", "F"),
    ("GO:0000202", "F"),
)
#: Live terms of the world's ontology that no member holds, one in each aspect a member is
#: labelled in.
UNHELD: tuple[tuple[str, str], ...] = (("GO:0000104", "P"), ("GO:0000203", "F"))
#: The vocabulary: every live term of the world's ontology but the roots, (GO id, aspect),
#: sorted, whether or not a member holds it.
VOCABULARY: tuple[tuple[str, str], ...] = tuple(sorted(TERMS + UNHELD))


@dataclass(frozen=True)
class Synthetic:
    """The members (accession, md5, fold), their vectors by md5 and their labels."""

    members: list[tuple[str, str, int]]
    vectors: dict[str, np.ndarray]
    labels: list[tuple[str, str]]


def sequence_of(index: int) -> str:
    """A member's sequence: distinct, so each member has an md5 of its own."""
    return "M" + "ACDEFGHIKLMNPQRSTVWY"[index % 20] * (5 + index)


def synthetic(members: int = 60, *, noise: bool = False, seed: int = 7) -> Synthetic:
    """Members whose terms follow their vectors (or, with ``noise``, are drawn at random)."""
    rng = np.random.default_rng(seed)
    rows: list[tuple[str, str, int]] = []
    vectors: dict[str, np.ndarray] = {}
    labels: list[tuple[str, str]] = []
    for i in range(members):
        accession = f"P{i:05d}"
        md5 = hashlib.md5(sequence_of(i).encode(), usedforsecurity=False).hexdigest()
        vector = rng.normal(size=DIMENSION).astype(np.float16)
        rows.append((accession, md5, i % COUNT))
        vectors[md5] = vector
        v = vector.astype(np.float64) if not noise else rng.normal(size=DIMENSION)
        held = {
            "P": i % 7 != 0,
            "F": i % 3 != 0,
        }
        rules = {
            "GO:0000101": v[0] > 0.0,
            "GO:0000102": v[1] > 0.3,
            "GO:0000103": v[0] + v[2] > 0.5,
            "GO:0000201": v[3] > 0.0,
            "GO:0000202": v[4] < -0.2,
        }
        for aspect in ("P", "F"):
            if held[aspect]:
                labels.append((accession, ROOT_OF[aspect]))
        for go_id, aspect in TERMS:
            if held[aspect] and rules[go_id]:
                labels.append((accession, go_id))
    return Synthetic(rows, vectors, labels)


def write_bank(folder: Path, vectors: dict[str, np.ndarray], *, status: str = "complete") -> str:
    """The bank's shard and manifest in the embedding bank's layout; the manifest's sha256."""
    md5s = sorted(vectors)
    flat = np.concatenate([np.asarray(vectors[m], dtype=np.float16) for m in md5s])
    shard = folder / "vectors" / CONFIG_ID / "shard-00000.parquet"
    shard.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "md5": pa.array(md5s, pa.string()),
                "vector": pa.FixedSizeListArray.from_arrays(
                    pa.array(flat, pa.float16()), DIMENSION
                ),
            }
        ),
        shard,
    )
    shard_sha = hashlib.sha256(shard.read_bytes()).hexdigest()
    manifest = folder / f"bank-{CONFIG_ID}.json"
    manifest.write_text(
        json.dumps(
            {
                "config_id": CONFIG_ID,
                "recipe": RECIPE,
                "dim": DIMENSION,
                "status": status,
                "shards": [{"shard": 0, "rows": len(md5s), "sha256": shard_sha}],
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    return hashlib.sha256(manifest.read_bytes()).hexdigest()


def write_training(
    folder: Path, data: Synthetic, bank_sha256: str, *, status: str = "complete"
) -> dict[str, Any]:
    """The training set's three tables and its manifest; the manifest."""
    positives: dict[str, int] = {}
    for _, go_id in data.labels:
        positives[go_id] = positives.get(go_id, 0) + 1
    terms = [(go_id, aspect, positives.get(go_id, 0)) for go_id, aspect in VOCABULARY]
    files = write_training_set(folder, data.members, data.labels, terms)
    manifest = {
        "status": status,
        "label_rule": LABEL_RULE,
        "vocabulary": vocabulary_record(
            [go_id for go_id, _ in VOCABULARY], [aspect for _, aspect in VOCABULARY]
        ),
        "photo": {
            "id": "00000000-0000-0000-0000-000000000211",
            "cut_release": CUT,
            "kind": "full",
            "manifest_sha256": "a" * 64,
        },
        "members": {"population": population_of(a for a, _, _ in data.members)},
        "folds": {
            "seed": "ladder-folds-1",
            "count": COUNT,
            "digest": "f" * 64,
            "instance_release": CUT,
        },
        "embedding": {
            "embedding_config_id": CONFIG_ID,
            "embedding_transform": None,
            "bank": {"id": "bank", "manifest_sha256": bank_sha256, "dim": DIMENSION},
        },
        "files": files,
    }
    (folder / TRAINING_MANIFEST).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def write_inputs(root: Path, data: Synthetic | None = None) -> tuple[Path, Path]:
    """A bank and a training set under ``root``; their folders."""
    data = data or synthetic()
    bank, training = root / "bank", root / "training"
    sha = write_bank(bank, data.vectors)
    write_training(training, data, sha)
    return bank, training
