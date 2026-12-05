"""The lexicon's theme mass: each protein's mass over the lexicon's themes, as a sparse embedding bank.

A representation with no new model and no label. The lexicon (the segmental model of protein
sequences of ADR-D63, trained on sequences alone: decision D46, the lexicon never sees
function) decodes every sequence of a bank's population, and the lexicon bank's ``mass`` pass
(:mod:`protea.core.lexicon_bank.build`) writes each protein's theme mass, sparse: its themes
and the share of its length each one explains (:func:`protea.core.lexicon.decode.theme_mass`).
Two proteins are compared by the cosine of their masses: the laboratory's posterior-mass
neighbours, a declared research arm of rung 12b (roadmap Q08).

STORED AS IT IS, SEARCHED EXACTLY (ADR-D72). A lexicon has tens of thousands of themes (the
platform's two lexicons have 32,768, :data:`THEME_COUNT`) and a protein holds a few: 1 to 196 in
lexico-93k's mass pass, 9.87 on average over its 2,523,987 sequences. No fixed-width
projection kept the exact cosine of the masses on the fitting windows (the nearest donor's
mean global identity: 0.4188 exact, 0.4047 through a codebook of one random unit vector per
theme in 1,024 dimensions, 0.4056 in 2,048), so the author chose the exact cosine ("Coseno
exacto", 2026-12-04), stored in a ``sparsevec`` column beside the dense one ("Columna
sparsevec", 2026-12-05). Each shard holds every protein's mass as the mass pass wrote it: its
themes in ascending order (int32) and their shares (float32, the pass's half-precision values
converted exactly), with no scaling; the cosine does not depend on a protein's scale. The
configuration declares ``vector_storage`` ``sparse``, ``load_embedding_bank`` writes the rows
into ``sequence_embedding.sparse_embedding``, and the predict path ranks them by their exact
cosine (``protea_method.fused_cosine.SparseCosine``). A protein without mass keeps a row with
no entry, so the configuration covers the same sequences as every bank of its population
(the feature coverage parity rule); the search reads it as a zero vector, at distance 1 from
every protein, and the bank's block counts and names those proteins (``without_mass``).

ONE CONFIGURATION PER LEXICON. The configuration's ``model_name`` is
``lexicon-theme-mass/<sha256 of its declaration>`` (:func:`declaration`: ``lexicon_sha256``,
``theme_count`` and ``mass``, the mass pass's definition, as canonical JSON and a newline), so
two lexicons get two content-derived ids, and every bank of one lexicon's masses, whatever its
population, is a bank of the same configuration. Its backend, ``lexicon-theme-mass``, is a
producer tag in ``VALID_BACKENDS`` that only this module's banks carry, and the only one in
``SPARSE_STORAGE_BACKENDS``. It is not in the leakage guard's ``FITTED_BACKENDS``: no label is
fitted, and the lexicon was trained on sequences alone, so the configuration declares no
training release. The recipe's layer and pooling fields describe no model: layer 0, no
aggregation over layers, and one vector per protein (``mean``: a share is a theme's mass
divided by the protein's length, a mean over its residues), not normalised.

THE BANK (ADR-D62). ``python -m protea.core.lexicon_theme_mass`` reads a bank folder's
population (``sequences.parquet`` and ``shards.json``, each checked against the sha256 its
record, ``prepare.json``, names: :func:`protea.core.embedding_bank.build.checked_population`)
and a lexicon bank's mass pass in the same folder (``lexicon/<name>/``). Before anything is
written, the lexicon bank's manifest must hash to the sha256 the job names, be ``complete``,
cover the folder's photos and population and hold every shard of ``shards.json`` in its mass
pass, with its rows, and every one of those mass shards must hash as the manifest recorded
(:func:`lexicon_bank_manifest`). While a shard is written, its mass shard must still hash as
recorded, hold the population shard's proteins in their order, pair each theme with a share,
name themes within the theme count, strictly ascending within a protein, and positive, finite
shares, at most :data:`MOST_THEMES` per protein (``sparsevec``'s limit). Each shard is written
as ``vectors/<config>/shard-NNNNN.parquet`` (``md5``, ``themes``, ``shares``) with a record
naming the mass shard it read (``mass_shard_sha256``), and the run's record names the lexicon
bank (``lexicon_bank``). Once no shard is missing, ``bank-<config>.json`` goes through the
embedding bank's own writer with the theme mass's block and ``vector_storage`` ``sparse``:
the manifest ``load_embedding_bank`` verifies, refused when a shard or a run read another
lexicon bank than the named one or wrote under another declaration. It runs on the
processors of a machine with PROTEA installed (no card, no model, no download); it is not
among the files ``deploy/cluster/builder_files.txt`` ships to a cluster node.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core import file_stage
from protea.core.embedding_bank.build import BankRefused, checked_population, write_bank_manifest
from protea.core.embedding_bank.vector_storage import SPARSE_STORAGE
from protea.core.embedding_identity import derive_embedding_config_id
from protea.core.file_stage import file_sha256, read_record, write_record
from protea.core.lexicon_bank.build import lexicon_dir

__all__ = [
    "BACKEND",
    "BLOCK",
    "BLOCK_KEYS",
    "MASS_DEFINITION",
    "MOST_THEMES",
    "SHARD_COLUMNS",
    "THEME_COUNT",
    "VECTOR_STORAGE",
    "Masses",
    "ThemeMassRefused",
    "ThemeMassRun",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "declaration",
    "declaration_sha256",
    "lexicon_bank_manifest",
    "main",
    "manifest_pass",
    "mass_shard",
    "masses_pass",
    "model_name",
    "write_mass_shard",
]

#: The producer tag of the configuration, its lineage and the first half of its ``model_name``.
BACKEND = "lexicon-theme-mass"
#: How many themes the masses range over: the theme count of the platform's lexicons
#: (lexico-93k and lexico-final, from their checkpoints' training arguments), the size of the
#: segment encoder's table of themes too (``protea.core.own_encoder.model.THEMES``).
THEME_COUNT = 32_768
#: Which column of ``sequence_embedding`` holds the masses: the configuration's and the
#: manifest's ``vector_storage``, ``sparse`` (``sparse_embedding``, ADR-D72).
VECTOR_STORAGE = SPARSE_STORAGE
#: The most themes a protein's row can hold: a ``sparsevec`` stores at most 16,000 non-zero
#: entries. lexico-93k's proteins hold at most 196.
MOST_THEMES = 16_000
#: What a share is, in the words the declaration hashes: the mass pass's definition
#: (``protea.core.lexicon.decode.theme_mass`` and ``protein_shares``).
MASS_DEFINITION = (
    "for each theme among a protein's candidates, the sum of its match states' expected counts "
    "over the protein's letters and the theme's columns, divided by the protein's length and "
    "rounded to half precision; the themes in ascending order, a share that rounds to zero "
    "left out (protea.core.lexicon.decode.theme_mass)"
)
#: The manifest key of the theme mass's block in ``bank-<config>.json``, and the block's keys.
BLOCK = "lexicon_theme_mass"
BLOCK_KEYS = (
    "name",
    "lexicon",
    "lexicon_sha256",
    "lexicon_bank_manifest_sha256",
    "declaration",
    "declaration_sha256",
    "theme_count",
    "themes_held",
    "most_themes_held",
    "without_mass",
    "without_mass_examples",
)
#: The columns of a lexicon bank's mass shard, and of this bank's shards.
MASS_COLUMNS = ("md5", "themes", "shares")
SHARD_COLUMNS = MASS_COLUMNS
_SOFTWARE = ("numpy", "pyarrow")
_EXAMPLES = 5


class ThemeMassRefused(RuntimeError):
    """The inputs cannot make a theme mass bank; nothing is written past the refusal."""


def _checked_sha256(text: str, what: str) -> str:
    digest = str(text).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError(f"{text!r} is not the sha256 of {what}")
    return digest


# The configuration ---------------------------------------------------------------


def declaration(lexicon_sha256: str, theme_count: int = THEME_COUNT) -> dict[str, Any]:
    """What one configuration declares: the lexicon, its theme count and what a share is."""
    if int(theme_count) < 1:
        raise ValueError(f"the masses range over at least one theme, not {theme_count}")
    return {
        "lexicon_sha256": _checked_sha256(lexicon_sha256, "a lexicon"),
        "theme_count": int(theme_count),
        "mass": MASS_DEFINITION,
    }


def declaration_sha256(declared: dict[str, Any]) -> str:
    """The sha256 of a declaration as canonical JSON and a newline: what names the configuration."""
    text = json.dumps(declared, sort_keys=True, separators=(",", ":")) + "\n"
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def model_name(digest: str) -> str:
    """``lexicon-theme-mass/<sha256>``: the name of the configuration of one declaration."""
    return f"{BACKEND}/{_checked_sha256(digest, 'a declaration of a lexicon theme mass')}"


def configuration_recipe(digest: str) -> dict[str, Any]:
    """The identity fields of the configuration of one declaration, every one stated."""
    return {
        "model_name": model_name(digest),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "none",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": False,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(lexicon_sha256: str, theme_count: int = THEME_COUNT) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one lexicon's masses."""
    digest = declaration_sha256(declaration(lexicon_sha256, theme_count))
    return derive_embedding_config_id(configuration_recipe(digest))


def configuration(lexicon_sha256: str, theme_count: int = THEME_COUNT) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one lexicon's masses.

    Not fitted on annotations, so the body declares no training release and the kind
    ``pretrained``; its lineage is its own, and its vectors are stored sparse.
    """
    declared = declaration(lexicon_sha256, theme_count)
    digest = declaration_sha256(declared)
    lexicon = declared["lexicon_sha256"]
    return {
        **configuration_recipe(digest),
        "kind": "pretrained",
        "family": BACKEND,
        "vector_storage": VECTOR_STORAGE,
        "display_name": f"lexicon theme mass of lexicon {lexicon[:12]}, {theme_count:,} themes",
        "description": (
            f"The lexicon's theme mass, label-free: each protein's share of its length that "
            f"each of the {theme_count:,} themes of the lexicon with sha256 {lexicon} explains "
            "(the lexicon bank's mass pass; the lexicon was trained on sequences alone), stored "
            "sparse as the pass wrote it, its themes and their shares in single precision "
            f"(declaration sha256 {digest}), and searched by the exact cosine of the masses. "
            "A protein without mass is similar to nothing."
        ),
    }


# The lexicon bank's mass pass ----------------------------------------------------


def _photos(photos: Sequence[dict[str, Any]]) -> list[tuple[Any, Any, Any]]:
    return sorted((p["cut_release"], p["kind"], p["manifest_sha256"]) for p in photos)


def lexicon_bank_manifest(bank: Path, name: str, expected_sha256: str) -> dict[str, Any]:
    """The lexicon bank's manifest, refused unless its mass pass is the whole, named one of this population.

    The population must hash as ``prepare.json`` recorded. The lexicon bank's manifest
    (``lexicon/<name>/lexicon-bank.json``) must hash to ``expected_sha256``, be complete,
    cover the same photos and population, and hold every shard ``shards.json`` lists in its
    mass pass with its rows; every one of those mass shards must be there and hash as the
    manifest recorded.
    """
    try:
        prepare = checked_population(bank)
    except BankRefused as refused:
        raise ThemeMassRefused(str(refused)) from refused
    expected = str(expected_sha256).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ThemeMassRefused(f"{expected_sha256!r} is not the sha256 of a lexicon bank manifest")
    folder = lexicon_dir(bank, name)
    path = folder / "lexicon-bank.json"
    if not path.is_file() or file_sha256(path) != expected:
        raise ThemeMassRefused(f"{path} is missing or does not hash to {expected}")
    manifest = read_record(path)
    if manifest.get("status") != "complete" or manifest.get("name") != name:
        raise ThemeMassRefused(f"{path} is not the complete lexicon bank {name}")
    if not re.fullmatch(r"[0-9a-f]{64}", str(manifest.get("lexicon_sha256"))):
        raise ThemeMassRefused(f"{path} does not name its lexicon's sha256")
    if manifest.get("sequences_parquet_sha256") != prepare["sequences_parquet_sha256"]:
        raise ThemeMassRefused(f"the lexicon bank {name} covers another population")
    if _photos(manifest.get("photos") or []) != _photos(prepare["photos"]):
        raise ThemeMassRefused(f"the lexicon bank {name} covers other photos")
    population = sorted(
        (int(s["shard"]), int(s["rows"])) for s in read_record(bank / "shards.json")["shards"]
    )
    shards = ((manifest.get("passes") or {}).get("mass") or {}).get("shards") or []
    if sorted((int(s["shard"]), int(s["rows"])) for s in shards) != population:
        raise ThemeMassRefused(f"the mass pass of {name} does not hold the shards of shards.json")
    for shard in shards:
        shard_file = folder / "mass" / f"shard-{int(shard['shard']):05d}.parquet"
        if not shard_file.is_file() or file_sha256(shard_file) != shard["sha256"]:
            raise ThemeMassRefused(f"{shard_file} is missing or does not hash as recorded")
    return manifest


def _recorded(lexicon: dict[str, Any]) -> dict[int, str]:
    """Each mass shard's sha256 as the lexicon bank's manifest recorded it."""
    return {int(s["shard"]): str(s["sha256"]) for s in lexicon["passes"]["mass"]["shards"]}


class Masses(NamedTuple):
    """One shard's masses: its md5s, each protein's offsets, and its themes and shares, flat."""

    md5s: list[str]
    offsets: np.ndarray
    themes: np.ndarray
    shares: np.ndarray


def mass_shard(
    bank: Path, name: str, lexicon: dict[str, Any], shard: int, theme_count: int = THEME_COUNT
) -> Masses:
    """One verified mass shard, its shares converted exactly to single precision.

    Refused when the shard does not hash as the lexicon bank's manifest recorded, when its
    themes and shares do not pair up, or when it names a theme outside ``0..theme_count - 1``.
    """
    path = lexicon_dir(bank, name) / "mass" / f"shard-{shard:05d}.parquet"
    if not path.is_file() or file_sha256(path) != _recorded(lexicon).get(shard):
        raise ThemeMassRefused(f"{path} is missing or does not hash as recorded")
    table = pq.read_table(path, columns=list(MASS_COLUMNS))
    counts = [
        np.asarray(pc.list_value_length(table.column(c)).fill_null(0).to_numpy(), dtype=np.int64)
        for c in MASS_COLUMNS[1:]
    ]
    if not np.array_equal(counts[0], counts[1]):
        raise ThemeMassRefused(f"mass shard {shard} holds themes and shares that do not pair up")
    offsets = np.zeros(len(counts[0]) + 1, dtype=np.int64)
    np.cumsum(counts[0], out=offsets[1:])
    held = np.asarray(pc.list_flatten(table.column("themes")).to_numpy(), dtype=np.int64)
    shares = np.asarray(pc.list_flatten(table.column("shares")).to_numpy(), dtype=np.float32)
    if len(held) and (held.min() < 0 or held.max() >= theme_count):
        raise ThemeMassRefused(f"mass shard {shard} names a theme outside 0..{theme_count - 1}")
    md5s = [str(m) for m in table.column("md5").to_pylist()]
    return Masses(md5s, offsets, held.astype(np.int32), shares)


def _refuse_what_a_sparse_row_cannot_hold(masses: Masses, shard: int) -> None:
    """Refused unless every protein's themes ascend strictly, its shares are positive and finite,
    and it holds at most :data:`MOST_THEMES` themes: what a ``sparsevec`` stores."""
    per_protein = np.diff(masses.offsets)
    step = np.diff(masses.themes.astype(np.int64))
    first_of_a_protein = np.zeros(len(masses.themes), dtype=bool)
    first_of_a_protein[masses.offsets[:-1][per_protein > 0]] = True
    # An entry whose theme is not above the one before it in the same protein.
    descending = np.flatnonzero((step <= 0) & ~first_of_a_protein[1:]) + 1
    not_positive = np.flatnonzero(~(np.isfinite(masses.shares) & (masses.shares > 0)))
    problems = {
        "themes that do not ascend strictly": descending,
        "a share that is not positive and finite": not_positive,
    }
    for what, entries in problems.items():
        if len(entries):
            protein = int(np.searchsorted(masses.offsets, entries[0], side="right")) - 1
            raise ThemeMassRefused(
                f"mass shard {shard} holds {what} ({len(entries)} entries; the first in protein "
                f"{masses.md5s[protein]})"
            )
    if len(per_protein) and int(per_protein.max()) > MOST_THEMES:
        widest = masses.md5s[int(per_protein.argmax())]
        raise ThemeMassRefused(
            f"mass shard {shard}: protein {widest} holds {int(per_protein.max()):,} themes, more "
            f"than the {MOST_THEMES:,} a sparse row stores"
        )


def write_mass_shard(out: Path, shard: int, masses: Masses) -> Path:
    """``shard-NNNNN.parquet`` (``md5``; ``themes``, int32 lists; ``shares``, float32 lists), written whole."""
    offsets = pa.array(masses.offsets.astype(np.int32), pa.int32())
    table = pa.table(
        {
            "md5": pa.array(masses.md5s, pa.string()),
            "themes": pa.ListArray.from_arrays(offsets, pa.array(masses.themes, pa.int32())),
            "shares": pa.ListArray.from_arrays(offsets, pa.array(masses.shares, pa.float32())),
        }
    )
    path = out / f"shard-{shard:05d}.parquet"
    partial = path.with_suffix(".partial")
    pq.write_table(table, partial, compression="zstd")
    partial.rename(path)
    return path


# The bank ------------------------------------------------------------------------


@dataclass(frozen=True)
class ThemeMassRun:
    """One masses job: the bank's population, the named lexicon bank, the theme count and its shards."""

    bank: Path
    lexicon: str
    lexicon_bank_sha256: str
    first: int
    last: int
    theme_count: int = THEME_COUNT
    run_id: str = "local"


def _named_bank(run: ThemeMassRun) -> dict[str, str]:
    return {"name": run.lexicon, "manifest_sha256": str(run.lexicon_bank_sha256).strip().lower()}


def _masses_shard(
    run: ThemeMassRun, lexicon: dict[str, Any], out: Path, shard: dict[str, Any]
) -> dict[str, Any]:
    started = time.monotonic()
    number = int(shard["shard"])
    population = pq.ParquetFile(run.bank / "sequences.parquet").read_row_group(
        number, columns=["md5"]
    )
    masses = mass_shard(run.bank, run.lexicon, lexicon, number, run.theme_count)
    if masses.md5s != [str(m) for m in population.column("md5").to_pylist()]:
        raise ThemeMassRefused(f"mass shard {number} of {run.lexicon} is not the population's")
    _refuse_what_a_sparse_row_cannot_hold(masses, number)
    path = write_mass_shard(out, number, masses)
    per_protein = np.diff(masses.offsets)
    massless = per_protein == 0
    record = {
        "shard": number,
        "rows": len(masses.md5s),
        # The masses' width: the theme count, which the loader stores as each row's dimension.
        "dim": run.theme_count,
        "themes_held": int(len(masses.themes)),
        "most_themes_held": int(per_protein.max(initial=0)),
        "without_mass": int(massless.sum()),
        "without_mass_examples": [
            m for m, e in zip(masses.md5s, massless.tolist(), strict=True) if e
        ][:_EXAMPLES],
        # Every share was checked finite above; the bank writer refuses a shard that counts any.
        "not_finite": 0,
        "not_finite_examples": [],
        "mass_shard_sha256": _recorded(lexicon)[number],
        "sha256": file_sha256(path),
        "seconds": round(time.monotonic() - started, 1),
        "run": run.run_id,
    }
    write_record(path.with_suffix(".json"), record)
    return record


def masses_pass(run: ThemeMassRun) -> dict[str, Any]:
    """The shards ``first`` to ``last`` that have no record yet, one after the other."""
    started = time.monotonic()
    lexicon = lexicon_bank_manifest(run.bank, run.lexicon, run.lexicon_bank_sha256)
    digest = declaration_sha256(declaration(str(lexicon["lexicon_sha256"]), run.theme_count))
    config = str(derive_embedding_config_id(configuration_recipe(digest)))
    out = run.bank / "vectors" / config
    out.mkdir(parents=True, exist_ok=True)
    shards = read_record(run.bank / "shards.json")["shards"]
    todo = [
        s
        for s in shards
        if run.first <= int(s["shard"]) <= run.last
        and not (out / f"shard-{int(s['shard']):05d}.json").exists()
    ]
    done = []
    for shard in todo:
        done.append(_masses_shard(run, lexicon, out, shard))
        print(
            f"{time.strftime('%H:%M:%S')} shard {shard['shard']} rows {done[-1]['rows']} "
            f"{done[-1]['seconds']} s",
            flush=True,
        )
    record = {
        "pass": "vectors",
        "config_id": config,
        "run_id": run.run_id,
        "range": [run.first, run.last],
        # A theme mass has no padded pass, so no token budget.
        "token_budget": None,
        "model_revision": digest,
        "lexicon_bank": _named_bank(run),
        "environment": file_stage.environment("cpu", _SOFTWARE),
        "shards_done": [r["shard"] for r in done],
        "seconds": round(time.monotonic() - started),
    }
    if done:
        (out / "runs").mkdir(exist_ok=True)
        write_record(out / "runs" / f"{run.run_id}.json", record)
    return record


def _block(
    run: ThemeMassRun, lexicon: dict[str, Any], declared: dict[str, Any], records: list[dict]
) -> dict[str, Any]:
    """The theme mass's block: the lexicon bank, the declaration, the themes held and the empty rows."""
    examples = [m for r in records for m in r.get("without_mass_examples", [])]
    return {
        "name": BACKEND,
        "lexicon": run.lexicon,
        "lexicon_sha256": str(lexicon["lexicon_sha256"]),
        "lexicon_bank_manifest_sha256": _named_bank(run)["manifest_sha256"],
        "declaration": declared,
        "declaration_sha256": declaration_sha256(declared),
        "theme_count": run.theme_count,
        "themes_held": sum(int(r["themes_held"]) for r in records),
        "most_themes_held": max((int(r["most_themes_held"]) for r in records), default=0),
        "without_mass": sum(int(r["without_mass"]) for r in records),
        "without_mass_examples": examples[:_EXAMPLES],
    }


def manifest_pass(run: ThemeMassRun, revision: str) -> dict[str, Any]:
    """Write ``bank-<config>.json``: ``complete``, or ``refused`` with every reason.

    The embedding bank's own writer with this declaration's recipe, its refusals (shards
    written under another declaration, masses over another theme count, or a shard or a run
    that read another lexicon bank than the named one), its block and its storage. The
    declaration's sha256 is the model's revision.
    """
    lexicon = lexicon_bank_manifest(run.bank, run.lexicon, run.lexicon_bank_sha256)
    declared = declaration(str(lexicon["lexicon_sha256"]), run.theme_count)
    digest = declaration_sha256(declared)
    named, recorded = _named_bank(run), _recorded(lexicon)

    def own(
        records: list[dict[str, Any]], runs: list[dict[str, Any]]
    ) -> tuple[list[str], dict[str, Any]]:
        problems = []
        if runs and {str(r["model_revision"]) for r in runs} != {digest}:
            problems.append("the shards were written under another declaration")
        if any(int(r["dim"]) != run.theme_count for r in records):
            problems.append(f"a shard's masses do not range over {run.theme_count} themes")
        if any(r.get("lexicon_bank") != named for r in runs):
            problems.append("a run read another lexicon bank than the named one")
        other = [
            int(r["shard"])
            for r in records
            if r.get("mass_shard_sha256") != recorded.get(int(r["shard"]))
        ]
        if other:
            problems.append(
                f"{len(other)} shards were not written from the named lexicon bank's mass "
                f"shards (the first: shard {other[0]}); remove them and write them again"
            )
        keys = {
            "model_revision": digest,
            # A theme mass has no padded pass: its bank names no token budget.
            "token_budgets": [],
            "vector_storage": VECTOR_STORAGE,
            BLOCK: _block(run, lexicon, declared, records),
        }
        return problems, keys

    return write_bank_manifest(run.bank, configuration_recipe(digest), revision, own)


# Command line --------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.lexicon_theme_mass")
    parser.add_argument("--bank", type=Path, required=True)
    parser.add_argument("--lexicon-bank", required=True, help="the lexicon bank's name")
    parser.add_argument(
        "--lexicon-bank-sha256", required=True, help="the sha256 of its lexicon-bank.json"
    )
    parser.add_argument("--theme-count", type=int, default=THEME_COUNT)
    parser.add_argument("--first", type=int, default=0)
    parser.add_argument("--last", type=int, default=None)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--revision", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """0 done, 2 refused, 3 manifest refused.

    The manifest is written as soon as no shard of the bank is missing; a range that
    leaves shards for other jobs ends without one.
    """
    args = _parser().parse_args(argv)
    try:
        checked_population(args.bank)
        shards = read_record(args.bank / "shards.json")["shards"]
        last = args.last if args.last is not None else max(int(s["shard"]) for s in shards)
        run = ThemeMassRun(
            bank=args.bank,
            lexicon=args.lexicon_bank,
            lexicon_bank_sha256=args.lexicon_bank_sha256,
            first=args.first,
            last=last,
            theme_count=args.theme_count,
            run_id=args.run_id,
        )
        record = masses_pass(run)
        out = args.bank / "vectors" / record["config_id"]
        missing = [s for s in shards if not (out / f"shard-{int(s['shard']):05d}.json").exists()]
        if missing:
            print(f"the manifest waits for {len(missing)} shards of the bank", flush=True)
            return 0
        manifest = manifest_pass(run, args.revision)
    except (ThemeMassRefused, BankRefused, ValueError) as refused:
        print(f"REFUSED: {refused}", file=sys.stderr)
        return 2
    return 0 if manifest["status"] == "complete" else 3


if __name__ == "__main__":
    raise SystemExit(main())
