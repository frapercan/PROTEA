"""The weighted cosine fusion of embedding configurations, as an embedding bank.

A configuration whose vector joins the vectors of two or more configurations, its parts: each
part's vector scaled to unit length and then by the square root of its declared share, the
shares summing to one. The cosine of two fused vectors is then the shares' weighted sum of the
parts' cosines, so a fused nearest-neighbour score becomes the cosine of one configuration,
which every reader of a bank, the search among them, reads unchanged. A part whose vector is
zero adds nothing: the fused vector of that row is shorter than one, so for it the search's
cosine, which rescales every vector, weighs the other parts above their shares. The bank counts
and names such rows.

Its first use is a research arm of rung 12b: the segment encoder's variant
``segments-with-residues-learned-summary-and-homologous-pairs`` at share 0.25 beside the residue
word fingerprint (:mod:`protea.core.residue_word_fingerprint`) at 0.75. The share was picked
label-free on the toy's three fitting windows (ADR-D67, decision 10), where the fused nearest
donor matched or beat Ankh base's on every window with no protein language model.

ONE CONFIGURATION PER DECLARATION. The configuration's ``model_name`` is
``weighted-cosine-fusion/<sha256 of the declaration>`` (:func:`declaration_sha256`: the parts'
configuration ids and shares, in their order, as canonical JSON), so two declarations get two
content-derived ids. Its backend, ``weighted-cosine-fusion``, is a producer tag in
``VALID_BACKENDS`` that only this module's banks carry. It is not in the leakage guard's
``FITTED_BACKENDS``: the fusion fits nothing, its shares are declared. The guard reads one
configuration's backend, so it could not certify a fitted part through a fusion, and a part
whose backend is a fitted one is refused. The recipe's layer and pooling fields describe no
model: layer 0, no aggregation over layers, and one vector per protein, stored at unit length
(a row with a zero part, shorter).

THE BANK (ADR-D62). ``python -m protea.core.weighted_cosine_fusion`` reads a bank folder's
population (``sequences.parquet`` and ``shards.json``, each checked against the sha256 its
record, ``prepare.json``, names: :func:`protea.core.embedding_bank.build.checked_population`)
and each part's bank in the same folder. Before anything is written, each part's
``bank-<config>.json`` must hash to the sha256 the job names, be complete, cover the same
photos and population and hold every shard ``shards.json`` lists with its rows, and every one
of those shards must be there and hash as the manifest recorded (:func:`part_manifests`). It
joins the parts shard by shard, the same md5s in the population's order, and writes
``vectors/<config>/shard-NNNNN.parquet`` with a record naming the part shards it read (each
part's configuration, bank manifest and shard sha256: ``part_shards``); the run's record names
the part banks (``part_banks``). Then ``bank-<config>.json`` goes through the embedding bank's
own writer with the fusion's block (the declaration, and each part's configuration, model,
width and bank manifest): the manifest ``load_embedding_bank`` verifies, refused when a shard
or a run read other part banks than the named ones. It runs on the processors of a machine with
PROTEA installed (no card, no model): the leakage guard it reads imports the platform's tables,
and it is not among the files ``deploy/cluster/builder_files.txt`` ships to a cluster node.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq

from protea.core import file_stage
from protea.core.embedding_bank.build import (
    BankRefused,
    checked_population,
    write_bank_manifest,
    write_shard,
)
from protea.core.embedding_bank.vector_storage import refuse_sparse_bank
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record, write_record

__all__ = [
    "BACKEND",
    "BLOCK",
    "BLOCK_KEYS",
    "FusionRefused",
    "FusionRun",
    "PART_KEYS",
    "Part",
    "checked_parts",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "declaration",
    "declaration_sha256",
    "fuse",
    "fusion_pass",
    "main",
    "manifest_pass",
    "model_name",
]

#: The producer tag of the configuration, its lineage and the first half of its ``model_name``.
BACKEND = "weighted-cosine-fusion"
#: The manifest key of the fusion's block in ``bank-<config>.json``, the block's keys and a part's.
BLOCK = "weighted_cosine_fusion"
BLOCK_KEYS = (
    "name",
    "declaration_sha256",
    "parts",
    "rows_with_a_zero_part",
    "rows_with_a_zero_part_examples",
)
PART_KEYS = (
    "embedding_config_id",
    "share",
    "model_name",
    "model_backend",
    "dim",
    "bank_manifest_sha256",
)
#: How far the shares' sum may be from one.
SHARE_TOLERANCE = 1e-9
#: How the refusal of a part whose bank stores its vectors sparse names this reader (ADR-D72).
FUSION_READER = "the weighted cosine fusion (protea.core.weighted_cosine_fusion)"
_SOFTWARE = ("numpy", "pyarrow")
_EXAMPLES = 5


class FusionRefused(RuntimeError):
    """The inputs cannot make a fused bank; nothing is written past the refusal."""


@dataclass(frozen=True)
class Part:
    """One configuration in a fusion and its share of the fused cosine."""

    embedding_config_id: str
    share: float


def checked_parts(parts: Sequence[Part]) -> tuple[Part, ...]:
    """The parts with their ids spelt as UUIDs, refused unless they make a fusion.

    Two parts at least, each a distinct configuration with a positive, finite share, the
    shares summing to one.
    """
    if len(parts) < 2:
        raise FusionRefused(f"a fusion joins two configurations at least, not {len(parts)}")
    spelt = []
    for part in parts:
        try:
            config = str(uuid.UUID(str(part.embedding_config_id)))
        except ValueError as bad:
            raise FusionRefused(f"{part.embedding_config_id!r} is not a configuration id") from bad
        try:
            share = float(part.share)
        except (TypeError, ValueError) as bad:
            raise FusionRefused(f"the share of {config} is {part.share!r}, not a number") from bad
        if not math.isfinite(share) or share <= 0:
            raise FusionRefused(f"the share of {config} is {part.share!r}, not a positive number")
        spelt.append(Part(config, share))
    if len({p.embedding_config_id for p in spelt}) != len(spelt):
        raise FusionRefused("a configuration appears twice among the parts")
    total = sum(p.share for p in spelt)
    if abs(total - 1.0) > SHARE_TOLERANCE:
        raise FusionRefused(f"the shares sum to {total}, not to one")
    return tuple(spelt)


def declaration(parts: Sequence[Part]) -> dict[str, Any]:
    """The parts' configuration ids and shares, in their order: what the fusion is."""
    return {
        "parts": [
            {"embedding_config_id": p.embedding_config_id, "share": p.share}
            for p in checked_parts(parts)
        ]
    }


def declaration_sha256(parts: Sequence[Part]) -> str:
    """The sha256 of the declaration as canonical JSON: what names the configuration."""
    text = json.dumps(declaration(parts), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def fuse(vectors: Sequence[np.ndarray], shares: Sequence[float]) -> np.ndarray:
    """Each row's parts at unit length, scaled by the square roots of the shares and joined.

    float32, in the rows' order. A zero row of a part stays zero.
    """
    if len(vectors) != len(shares) or not vectors:
        raise FusionRefused(f"{len(vectors)} parts' vectors for {len(shares)} shares")
    rows = {len(v) for v in vectors}
    if len(rows) != 1:
        raise FusionRefused(f"the parts hold different numbers of rows: {sorted(rows)}")
    joined = []
    for part, share in zip(vectors, shares, strict=True):
        unit = np.asarray(part, dtype=np.float32).copy()
        norms = np.linalg.norm(unit, axis=1, keepdims=True)
        np.divide(unit, norms, out=unit, where=norms > 0)
        joined.append(unit * np.float32(math.sqrt(share)))
    return np.concatenate(joined, axis=1)


# The configuration ---------------------------------------------------------------


def model_name(parts: Sequence[Part]) -> str:
    """``weighted-cosine-fusion/<sha256>``: the name of the configuration of one declaration."""
    return f"{BACKEND}/{declaration_sha256(parts)}"


def configuration_recipe(parts: Sequence[Part]) -> dict[str, Any]:
    """The identity fields of the configuration of one declaration, every one stated."""
    return {
        "model_name": model_name(parts),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "none",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": True,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(parts: Sequence[Part]) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one declaration."""
    return derive_embedding_config_id(configuration_recipe(parts))


def configuration(parts: Sequence[Part], part_names: Sequence[str]) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one declaration.

    ``part_names`` names each part in its order (its configuration's display name). The
    fusion fits nothing, so the body declares no training release and the kind
    ``pretrained``; its lineage is its own.
    """
    checked = checked_parts(parts)
    if len(part_names) != len(checked):
        raise FusionRefused(f"{len(part_names)} names for {len(checked)} parts")
    listed = "; ".join(
        f"{name} ({p.embedding_config_id}) at share {p.share:g}"
        for name, p in zip(part_names, checked, strict=True)
    )
    shown = " and ".join(
        f"{name} ({p.share:g})" for name, p in zip(part_names, checked, strict=True)
    )
    return {
        **configuration_recipe(checked),
        "kind": "pretrained",
        "family": BACKEND,
        "display_name": f"weighted cosine fusion of {shown}",
        "description": (
            f"The weighted cosine fusion of {listed}: each part's vector at unit length, scaled "
            "by the square root of its share and joined, so the search's cosine is the shares' "
            f"weighted sum of the parts' cosines. Declaration sha256 {declaration_sha256(checked)}; "
            "a fusion fits nothing."
        ),
    }


# The bank ------------------------------------------------------------------------


@dataclass(frozen=True)
class FusionRun:
    """One fusion job: the bank folder, the parts and the sha256 of each part's bank manifest."""

    bank: Path
    parts: tuple[Part, ...]
    manifests: tuple[str, ...]
    run_id: str = "local"
    revision: str = "unknown"


def _photos(photos: Sequence[dict[str, Any]]) -> list[tuple[Any, Any, Any]]:
    return sorted((p["cut_release"], p["kind"], p["manifest_sha256"]) for p in photos)


def part_manifests(run: FusionRun) -> list[dict[str, Any]]:
    """Each part's bank manifest, refused unless the part is the named, whole bank of this population.

    The population must hash as ``prepare.json`` recorded. Each part's manifest must hash to
    the sha256 the run names, be complete and its configuration's, cover the same photos and
    population, and hold every shard ``shards.json`` lists with its rows; every one of those
    shard files must be there and hash as the manifest recorded. A part whose backend is a
    fitted one is refused: the leakage guard could not see it. So is a part whose bank stores
    its vectors sparse (ADR-D72): its shards hold no ``vector`` column to join.
    """
    # Imported here: the guard imports the configuration table, which imports this module.
    from protea.core._evaluation_leakage import FITTED_BACKENDS

    try:
        prepare = checked_population(run.bank)
    except BankRefused as refused:
        raise FusionRefused(str(refused)) from refused
    population = sorted(
        (int(s["shard"]), int(s["rows"])) for s in read_record(run.bank / "shards.json")["shards"]
    )
    if len(run.manifests) != len(run.parts):
        raise FusionRefused(f"{len(run.manifests)} bank manifests for {len(run.parts)} parts")
    found = []
    for part, expected in zip(checked_parts(run.parts), run.manifests, strict=True):
        if not re.fullmatch(r"[0-9a-f]{64}", expected):
            raise FusionRefused(f"{expected!r} is not the sha256 of a bank manifest")
        path = run.bank / f"bank-{part.embedding_config_id}.json"
        if not path.is_file() or file_sha256(path) != expected:
            raise FusionRefused(f"{path.name} is missing or does not hash to {expected}")
        manifest = read_record(path)
        if (
            manifest.get("status") != "complete"
            or manifest.get("config_id") != part.embedding_config_id
        ):
            raise FusionRefused(
                f"{path.name} is not the complete bank of {part.embedding_config_id}"
            )
        refuse_sparse_bank(manifest, FUSION_READER, FusionRefused)
        if manifest.get("sequences_parquet_sha256") != prepare["sequences_parquet_sha256"]:
            raise FusionRefused(f"{path.name} covers another population than this bank folder's")
        if _photos(manifest.get("photos") or []) != _photos(prepare["photos"]):
            raise FusionRefused(f"{path.name} covers other photos than this bank folder's")
        if manifest["recipe"]["model_backend"] in FITTED_BACKENDS:
            raise FusionRefused(f"{part.embedding_config_id} is fitted, and a fusion fits nothing")
        shards = manifest.get("shards") or []
        if sorted((int(s["shard"]), int(s["rows"])) for s in shards) != population:
            raise FusionRefused(f"{path.name} does not hold the shards of shards.json")
        folder = run.bank / "vectors" / part.embedding_config_id
        for shard in shards:
            shard_file = folder / f"shard-{int(shard['shard']):05d}.parquet"
            if not shard_file.is_file() or file_sha256(shard_file) != shard["sha256"]:
                raise FusionRefused(
                    f"{shard_file} is missing or does not hash as its manifest recorded"
                )
        found.append(manifest)
    return found


def _part_banks(run: FusionRun) -> list[dict[str, str]]:
    """Each part's configuration and the sha256 of its bank manifest, in the declaration's order."""
    return [
        {"embedding_config_id": part.embedding_config_id, "bank_manifest_sha256": sha}
        for part, sha in zip(checked_parts(run.parts), run.manifests, strict=True)
    ]


def _part_shards(
    run: FusionRun, manifests: list[dict[str, Any]], shard: int
) -> list[dict[str, str]]:
    """What a fused shard reads from each part: its bank and that shard's recorded sha256."""
    found = []
    for bank, manifest in zip(_part_banks(run), manifests, strict=True):
        recorded = {int(s["shard"]): str(s["sha256"]) for s in manifest["shards"]}
        found.append({**bank, "sha256": recorded.get(shard, "")})
    return found


def _part_shard(bank: Path, manifest: dict[str, Any], shard: int) -> tuple[list[str], np.ndarray]:
    """One part's shard (md5s and float32 vectors), refused unless it hashes as recorded."""
    recorded = {int(s["shard"]): s for s in manifest["shards"]}
    path = bank / "vectors" / manifest["config_id"] / f"shard-{shard:05d}.parquet"
    if (
        shard not in recorded
        or not path.is_file()
        or file_sha256(path) != recorded[shard]["sha256"]
    ):
        raise FusionRefused(f"{path} is missing or does not hash as its manifest recorded")
    table = pq.read_table(path, columns=["md5", "vector"])
    flat = table.column("vector").combine_chunks().flatten().to_numpy(zero_copy_only=False)
    vectors = flat.reshape(table.num_rows, int(manifest["dim"])).astype(np.float32)
    return [str(m) for m in table.column("md5").to_pylist()], vectors


def _fusion_shard(
    run: FusionRun, manifests: list[dict[str, Any]], out: Path, shard: int
) -> dict[str, Any]:
    started = time.monotonic()
    population = pq.ParquetFile(run.bank / "sequences.parquet").read_row_group(
        shard, columns=["md5"]
    )
    md5s = [str(m) for m in population.column("md5").to_pylist()]
    vectors = []
    for manifest in manifests:
        part_md5s, part_vectors = _part_shard(run.bank, manifest, shard)
        if part_md5s != md5s:
            raise FusionRefused(f"shard {shard} of {manifest['config_id']} is not the population's")
        vectors.append(part_vectors)
    zero_part = np.zeros(len(md5s), dtype=bool)
    for part_vectors in vectors:
        zero_part |= ~part_vectors.any(axis=1)
    half = fuse(vectors, [p.share for p in checked_parts(run.parts)]).astype(np.float16)
    finite = np.asarray(np.isfinite(half.astype(np.float32)).all(axis=1), dtype=bool)
    path = write_shard(out, shard, md5s, half)
    record = {
        "shard": shard,
        "rows": len(md5s),
        "dim": int(half.shape[1]),
        "rows_with_a_zero_part": int(zero_part.sum()),
        "rows_with_a_zero_part_examples": [
            m for m, z in zip(md5s, zero_part.tolist(), strict=True) if z
        ][:_EXAMPLES],
        "not_finite": int((~finite).sum()),
        "not_finite_examples": [m for m, ok in zip(md5s, finite.tolist(), strict=True) if not ok][
            :_EXAMPLES
        ],
        "part_shards": _part_shards(run, manifests, shard),
        "sha256": file_sha256(path),
        "seconds": round(time.monotonic() - started, 1),
        "run": run.run_id,
    }
    write_record(path.with_suffix(".json"), record)
    return record


def fusion_pass(run: FusionRun) -> dict[str, Any]:
    """Every shard of the population that has no record yet, one after the other."""
    started = time.monotonic()
    manifests = part_manifests(run)
    digest = declaration_sha256(run.parts)
    config = str(configuration_id(run.parts))
    out = run.bank / "vectors" / config
    out.mkdir(parents=True, exist_ok=True)
    shards = [int(s["shard"]) for s in read_record(run.bank / "shards.json")["shards"]]
    done = []
    for shard in [k for k in shards if not (out / f"shard-{k:05d}.json").exists()]:
        done.append(_fusion_shard(run, manifests, out, shard))
        print(
            f"{time.strftime('%H:%M:%S')} shard {shard} rows {done[-1]['rows']} "
            f"{done[-1]['seconds']} s",
            flush=True,
        )
    record = {
        "pass": "fusion",
        "config_id": config,
        "run_id": run.run_id,
        # A fusion has no padded pass, so no token budget.
        "token_budget": None,
        "model_revision": digest,
        "part_banks": _part_banks(run),
        "environment": file_stage.environment("cpu", _SOFTWARE),
        "shards_done": [r["shard"] for r in done],
        "seconds": round(time.monotonic() - started),
    }
    if done:
        (out / "runs").mkdir(exist_ok=True)
        write_record(out / "runs" / f"{run.run_id}.json", record)
    return record


def _block(run: FusionRun, manifests: list[dict[str, Any]], records: list[dict[str, Any]]) -> dict:
    """The fusion's block: its declaration's digest, each part, and the rows with a zero part."""
    parts = [
        {
            "embedding_config_id": part.embedding_config_id,
            "share": part.share,
            "model_name": manifest["recipe"]["model_name"],
            "model_backend": manifest["recipe"]["model_backend"],
            "dim": int(manifest["dim"]),
            "bank_manifest_sha256": sha,
            **({"licence": manifest["licence"]} if manifest.get("licence") else {}),
        }
        for part, manifest, sha in zip(
            checked_parts(run.parts), manifests, run.manifests, strict=True
        )
    ]
    examples = [m for r in records for m in r.get("rows_with_a_zero_part_examples", [])]
    return {
        "name": BACKEND,
        "declaration_sha256": declaration_sha256(run.parts),
        "parts": parts,
        "rows_with_a_zero_part": sum(int(r["rows_with_a_zero_part"]) for r in records),
        "rows_with_a_zero_part_examples": examples[:_EXAMPLES],
    }


def manifest_pass(run: FusionRun) -> dict[str, Any]:
    """Write ``bank-<config>.json``: ``complete``, or ``refused`` with every reason.

    The embedding bank's own writer with this declaration's recipe, its refusals (shards
    computed for another declaration, vectors of another width than the parts' sum, or a
    shard or a run that read other part banks than the named ones) and its block. The
    declaration's sha256 is the model's revision.
    """
    manifests = part_manifests(run)
    digest = declaration_sha256(run.parts)
    width = sum(int(m["dim"]) for m in manifests)
    named = _part_banks(run)

    def own(
        records: list[dict[str, Any]], runs: list[dict[str, Any]]
    ) -> tuple[list[str], dict[str, Any]]:
        problems = []
        if runs and {str(r["model_revision"]) for r in runs} != {digest}:
            problems.append("the shards were computed for another declaration")
        if any(int(r["dim"]) != width for r in records):
            problems.append(f"a shard's vectors do not have the parts' {width} dimensions")
        if any(r.get("part_banks") != named for r in runs):
            problems.append("a run fused other part banks than the named ones")
        other = [
            int(r["shard"])
            for r in records
            if r.get("part_shards") != _part_shards(run, manifests, int(r["shard"]))
        ]
        if other:
            problems.append(
                f"{len(other)} shards were not fused from the named part banks' shards "
                f"(the first: shard {other[0]}); remove them and fuse again"
            )
        # A fusion has no padded pass: its bank names no token budget.
        block = {BLOCK: _block(run, manifests, records)}
        return problems, {"model_revision": digest, "token_budgets": [], **block}

    return write_bank_manifest(run.bank, configuration_recipe(run.parts), run.revision, own)


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.weighted_cosine_fusion")
    parser.add_argument("--bank", type=Path, required=True)
    parser.add_argument(
        "--part",
        nargs=3,
        action="append",
        required=True,
        metavar=("CONFIG_ID", "SHARE", "MANIFEST_SHA256"),
        help="a part: its configuration, its share and the sha256 of its bank manifest",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--revision", required=True)
    return parser


def _share(text: str) -> float:
    try:
        return float(text)
    except ValueError as bad:
        raise FusionRefused(f"the share {text!r} is not a number") from bad


def main(argv: Sequence[str] | None = None) -> int:
    """0 done, 2 refused, 3 manifest refused."""
    args = _parser().parse_args(argv)
    try:
        parts = checked_parts([Part(config, _share(share)) for config, share, _ in args.part])
        run = FusionRun(
            bank=args.bank,
            parts=parts,
            manifests=tuple(sha.strip().lower() for _, _, sha in args.part),
            run_id=args.run_id,
            revision=args.revision,
        )
        fusion_pass(run)
        manifest = manifest_pass(run)
    except FusionRefused as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    return 0 if manifest["status"] == "complete" else 3


if __name__ == "__main__":
    raise SystemExit(main())
