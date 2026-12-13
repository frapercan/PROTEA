"""A small cut's world-model export folder, bank and term codes, as the cluster stage reads them.

Three aspects of nine terms each (a root, three children, five grandchildren), sixty donors of
which the first forty are the training members (eight per fold), and sixteen targets: twelve
outside the members, one of them the twin of a donor (the donor's sequence under another
accession), and four members. Each protein holds one to three leaves per aspect it holds,
closed upward; the members' rebuilt past drops a leaf, an aspect or everything. The neighbour
lists are the platform's search (:func:`protea.core.world_model.neighbours.neighbour_table`)
over the bank's vectors. The export folder is named by its manifest's sha256, as the store
names it.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.term_codes.codes import build_term_codes, term_codes_bytes
from protea.core.term_codes.manifest import file_name
from protea.core.world_model import files
from protea.core.world_model.neighbours import SEARCH, DonorPool, neighbour_table
from tests.helpers import supervised_heads as synthetic

CUT = 211
DEPTH = 4
ROOTS = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
PREFIXES = {"P": 1, "F": 2, "C": 3}
DONORS = tuple(f"A{i:03d}" for i in range(60))
MEMBERS = DONORS[:40]
OUTSIDE = tuple(f"T{i:03d}" for i in range(12))
TARGETS = tuple(sorted(OUTSIDE + MEMBERS[:4]))
#: A target outside the members with a donor's sequence: the twin of that donor.
TWIN, TWIN_OF = "T000", "A005"
#: Proteins whose only function at the cut is binding (``binding_only_function``): a target
#: outside the members and a member that is a target, so both sides carry the flag.
BINDING_ONLY = ("T003", "A001")


def _terms() -> tuple[dict[str, str], dict[str, list[str]]]:
    """GO id -> aspect, and GO id -> its parents in its aspect."""
    aspect, parents = {}, {}
    for code, root in ROOTS.items():
        aspect[root], parents[root] = code, []
        base = PREFIXES[code] * 100
        children = [f"GO:{base + i:07d}" for i in (1, 2, 3)]
        for child in children:
            aspect[child], parents[child] = code, [root]
        for i, parent in zip((4, 5, 6, 7, 8), (0, 0, 1, 1, 2), strict=True):
            leaf = f"GO:{base + i:07d}"
            aspect[leaf], parents[leaf] = code, [children[parent]]
    return aspect, parents


def _closed(leaves: set[str], parents: dict[str, list[str]]) -> set[str]:
    out, stack = set(), list(leaves)
    while stack:
        term = stack.pop()
        if term not in out:
            out.add(term)
            stack.extend(parents[term])
    return out


@dataclass(frozen=True)
class SmallExport:
    folder: Path
    bank: Path
    term_codes: Path
    vectors: dict[str, np.ndarray]
    md5: dict[str, str]


def _md5(accession: str) -> str:
    source = TWIN_OF if accession == TWIN else accession
    return hashlib.md5(source.encode()).hexdigest()


def write_small_export(root: Path, seed: int = 0) -> SmallExport:
    rng = np.random.default_rng(seed)
    aspect, parents = _terms()
    go_ids = sorted(aspect)
    leaves_of = {
        code: [g for g in go_ids if aspect[g] == code and not any(g in p for p in parents.values())]
        for code in ROOTS
    }
    proteins = sorted({*DONORS, *TARGETS})
    md5 = {a: _md5(a) for a in proteins}
    leaves: dict[str, set[str]] = {}
    for accession in proteins:
        held = [c for c in ROOTS if rng.random() < 0.8] or ["P"]
        chosen = set()
        for code in held:
            k = int(rng.integers(1, 4))
            chosen |= set(rng.choice(leaves_of[code], size=k, replace=False).tolist())
        leaves[accession] = chosen
    leaves[TWIN] = set(leaves[TWIN_OF])
    for accession in BINDING_ONLY:  # binding alone in function, which the export drops
        kept = {t for t in leaves[accession] if aspect[t] != "F"}
        leaves[accession] = kept or {leaves_of["P"][0]}
    closed = {a: _closed(leaves[a], parents) for a in proteins}
    earlier = {}
    for i, member in enumerate(MEMBERS):
        kept = sorted(leaves[member])
        if i % 4 == 0:
            kept = []
        elif i % 4 == 1 and len({aspect[t] for t in kept}) > 1:
            first = aspect[kept[0]]
            kept = [t for t in kept if aspect[t] != first]
        elif i % 4 == 2 and len(kept) > 1:
            kept = kept[1:]
        earlier[member] = _closed(set(kept), parents)
    denied = {a: {leaves_of["C"][4]} - closed[a] for a in proteins[::7]}
    work = root / "export-work"
    work.mkdir(parents=True)

    def pairs(found: dict[str, set[str]], keep: set[str]) -> pa.Table:
        rows = sorted((a, t) for a, ts in found.items() if a in keep for t in ts)
        return pa.table({"accession": [a for a, _ in rows], "go_id": [t for _, t in rows]})

    everyone = set(proteins)
    dated = sorted((a, t) for a in proteins for t in leaves[a])
    tables = {
        files.MEMBERS: pa.table(
            {
                "accession": list(MEMBERS),
                "sequence_md5": [md5[a] for a in MEMBERS],
                "fold": pa.array([i % 5 for i in range(len(MEMBERS))], pa.int16()),
                "binding_only_function": [a in BINDING_ONLY for a in MEMBERS],
            }
        ),
        files.TARGETS: pa.table(
            {
                "accession": list(TARGETS),
                "sequence_md5": [md5[a] for a in TARGETS],
                "binding_only_function": [a in BINDING_ONLY for a in TARGETS],
            }
        ),
        files.DONORS: pa.table(
            {
                "accession": list(DONORS),
                "sequence_md5": [md5[a] for a in DONORS],
                "binding_only_function": [a in BINDING_ONLY for a in DONORS],
            }
        ),
        files.STATES: pairs(closed, everyone),
        files.DENIALS: pairs(denied, everyone),
        files.DATED_ROWS: pa.table(
            {
                "accession": [a for a, _ in dated],
                "go_id": [t for _, t in dated],
                "code": ["EXP" if i % 3 else "HDA" for i in range(len(dated))],
                "annotation_date": pa.array(["20200101"] * len(dated), pa.string()),
            }
        ),
        files.EARLIER_STATES: pairs(earlier, set(MEMBERS)),
        files.TERMS: pa.table(
            {
                "go_id": go_ids,
                "aspect": [aspect[g] for g in go_ids],
                "parents": [sorted(parents[g]) for g in go_ids],
                "information_accretion": [0.0 if g in ROOTS.values() else 1.0 for g in go_ids],
            }
        ),
    }
    vectors = {md5[a]: rng.normal(size=synthetic.DIMENSION).astype(np.float16) for a in proteins}
    held = {a: {"PFC".index(aspect[t]) for t in closed[a]} for a in DONORS}
    pool = DonorPool.of(
        {a: md5[a] for a in DONORS}, {m: v.astype(np.float32) for m, v in vectors.items()}, held
    )
    queries = sorted({*MEMBERS, *TARGETS})
    tables[files.NEIGHBOURS] = neighbour_table(
        queries,
        [md5[a] for a in queries],
        np.stack([vectors[md5[a]].astype(np.float32) for a in queries]),
        pool,
        DEPTH,
    )
    for name, table in tables.items():
        pq.write_table(table, work / name)
    (work / files.CALIBRATION).write_text(json.dumps({"rule": "annotation_dates"}))
    bank = root / "bank"
    bank_sha = synthetic.write_bank(bank, vectors)
    codes_dir = root / "term-codes"
    codes_dir.mkdir()
    identity = {
        "term_code_source": "ontology",
        "cut_release": CUT,
        "obo_version": "releases/2022-07-01",
        "archived_obo_sha256": "a" * 64,
        "construction": {"what": "a synthetic source"},
        "code_revision": "0123456789abcdef",
    }
    raw = rng.normal(size=(len(go_ids), 8)).astype(np.float32)
    codes_file = codes_dir / file_name("ontology", CUT)
    codes_file.write_bytes(term_codes_bytes(build_term_codes(identity, go_ids, raw)))
    digest = {
        name: hashlib.sha256((work / name).read_bytes()).hexdigest()
        for name in files.FILES
        if name != files.MANIFEST
    }
    manifest = {
        "status": "complete",
        "photo": {"cut_release": CUT, "cut_date": "2022-09-07"},
        "embedding": {
            "embedding_config_id": synthetic.CONFIG_ID,
            "bank": {"manifest_sha256": bank_sha, "dim": synthetic.DIMENSION},
        },
        "term_codes": [
            {
                "weights_id": "00000000-0000-4000-8000-00000000c0de",
                "name": f"term-codes-ontology-{CUT}",
                "term_code_source": "ontology",
                "cut_release": CUT,
                "file": codes_file.name,
                "sha256": hashlib.sha256(codes_file.read_bytes()).hexdigest(),
            }
        ],
        "donors": {"population": {"proteins": len(DONORS)}},
        "neighbours": {"depth": DEPTH, "search": SEARCH},
        "folds": {"count": 5, "seed": "small"},
        "parity_targets": {
            "rule": files.PARITY_RULE,
            "salt": files.PARITY_SALT,
            "count": files.PARITY_TARGETS,
            "accessions": files.parity_targets(TARGETS),
        },
        "files": digest,
    }
    (work / files.MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True))
    sha = hashlib.sha256((work / files.MANIFEST).read_bytes()).hexdigest()
    folder = root / "exports" / str(CUT) / sha
    folder.parent.mkdir(parents=True)
    work.rename(folder)
    float_vectors = {m: v.astype(np.float32) for m, v in vectors.items()}
    return SmallExport(folder, bank, codes_dir, float_vectors, md5)
