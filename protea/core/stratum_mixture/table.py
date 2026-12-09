"""The stratum mixture's table: its strata, and the weights each one mixes the members by.

A stratum is read at the window's opening cut only, on the axes every reading of the
platform is already stratified on, so the key and the report share one definition and
no stratum code is written here:

- the protein's t0 category in the aspect (:mod:`protea.core.t0_category`) and the
  aspect, spelled as the evaluator cell is (:func:`protea.core.domain.cell.cell_key`);
- the identity band of the protein's closest truth member
  (:func:`protea.core.strata.homology_band_for`, read from the window's placement);
- the protein's length band (:func:`protea.core.strata.length_band_for`).

The strata form a tree of four levels: every row (level 0), then the t0 category and
the aspect, then the identity band under them, then the length band under that. A node
the fit kept holds weights of its own; a node it did not keep holds its parent's, so
every node names the weights a row under it is mixed by and the level they come from.

The table is a JSON document: the rule version, the levels, the members in their
column order, the weighting, the strength the fit chose, and one entry per node (its
key, level, whether the fit kept it, the level its weights come from, the weights at a
fixed rendering of nine decimals, its fitting rows, their information-accretion mass,
and its inner-fold loss gain pooled over the outer folds). Its sha256 over canonical
bytes names the table. A parquet rendering of the same entries, one row per node and
member, is written for readers with a header of what the table was fitted on.

Standard library, numpy and pyarrow only: the method runtime image imports it.
"""

from __future__ import annotations

import hashlib
import io
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from protea.core.domain.cell import SETTINGS, cell_key
from protea.core.strata import HomologyBand, LengthBand, homology_band_for, length_band_for

#: The version of the table's rule: its strata, levels, rendering and document.
RULE_VERSION = "1"
#: The levels of the tree, by depth: what each one adds to its parent's key.
LEVELS: tuple[str, ...] = ("every row", "t0 category and aspect", "identity band", "length band")
#: How many components of a leaf's path the key of each level holds.
KEY_LENGTH: tuple[int, ...] = (0, 2, 3, 4)
#: The aspects in the order every report lists them.
ASPECTS: tuple[str, ...] = ("MFO", "BPO", "CCO")
#: The t0 categories, spelled as the evaluator's settings are.
CATEGORIES: tuple[str, ...] = SETTINGS
#: The identity bands and the length bands, in their declared order.
IDENTITY_BANDS: tuple[str, ...] = tuple(band.value for band in HomologyBand)
LENGTH_BANDS: tuple[str, ...] = tuple(band.value for band in LengthBand)
#: The decimals a weight is rendered with, so the table's bytes are fixed.
WEIGHT_DECIMALS = 9
#: The decimals a node's mass and gain are rendered with.
RECORD_DECIMALS = 6
#: The strength the table records when every stratum inherits the root's weights.
INFINITE = "infinite"

#: A leaf's path: t0 category, aspect, identity band, length band.
Path = tuple[str, str, str, str]
Key = tuple[str, ...]

_ORDERS: tuple[tuple[str, ...], ...] = (CATEGORIES, ASPECTS, IDENTITY_BANDS, LENGTH_BANDS)


class StratumUnreadable(ValueError):
    """A path or a table that does not name strata of this rule."""


def leaf_path(category: str, aspect: str, identity: float | None, residues: int) -> Path:
    """A protein's leaf in one aspect: its t0 category, the aspect, its identity and length bands.

    ``aspect`` is the three-letter code, ``identity`` the closest truth member's identity
    as a percentage (None when none is close enough to be hit), ``residues`` the length.
    """
    if category not in CATEGORIES:
        raise StratumUnreadable(f"{category!r} is not a t0 category {list(CATEGORIES)}")
    if aspect not in ASPECTS:
        raise StratumUnreadable(f"{aspect!r} is not an aspect {list(ASPECTS)}")
    return (category, aspect, homology_band_for(identity).value, length_band_for(residues).value)


def key_of(path: Sequence[str], level: int) -> Key:
    """The key of ``path``'s node at ``level``."""
    return tuple(path[: KEY_LENGTH[level]])


def level_of(key: Key) -> int:
    """The level of a node by its key's length."""
    try:
        return KEY_LENGTH.index(len(key))
    except ValueError as exc:
        raise StratumUnreadable(f"{list(key)} is no node's key") from exc


def key_text(key: Key) -> str:
    """A node's key as reports spell it: ``"all"``, ``"NK:MFO"``, ``"NK:MFO|30-60|<=512"``."""
    if not key:
        return "all"
    return "|".join((cell_key(key[0], key[1]), *key[2:]))


def _rank(key: Key) -> tuple[int, ...]:
    """A key's position in the declared orders of its components."""
    try:
        return tuple(order.index(value) for order, value in zip(_ORDERS, key, strict=False))
    except ValueError as exc:
        raise StratumUnreadable(f"{list(key)} holds a value outside the declared strata") from exc


def canonical_order(keys: Iterable[Key]) -> list[Key]:
    """Keys by level, then by the declared order of their components: parents first."""
    return sorted(set(keys), key=lambda k: (level_of(k), _rank(k)))


@dataclass(frozen=True)
class StratumTree:
    """Every node over a set of leaves, in canonical order, with each node's span of leaves.

    The leaves are in canonical order too, so the leaves under a node are consecutive:
    ``first_leaf[n]`` up to ``last_leaf[n]`` (exclusive).
    """

    keys: tuple[Key, ...]
    levels: np.ndarray
    parents: np.ndarray
    leaves: np.ndarray
    first_leaf: np.ndarray
    last_leaf: np.ndarray

    @classmethod
    def over(cls, paths: Iterable[Sequence[str]]) -> StratumTree:
        """The tree over the distinct leaves of ``paths``."""
        leaf_keys = canonical_order(tuple(p) for p in paths)
        if any(len(k) != KEY_LENGTH[-1] for k in leaf_keys):
            raise StratumUnreadable("a leaf's path holds four components")
        keys = canonical_order(
            key_of(path, level) for path in leaf_keys for level in range(len(LEVELS))
        )
        index = {key: i for i, key in enumerate(keys)}
        levels = np.array([level_of(k) for k in keys], dtype=np.int64)
        parents = np.array(
            [-1 if not k else index[key_of(k, level_of(k) - 1)] for k in keys], dtype=np.int64
        )
        first = np.full(len(keys), len(leaf_keys), dtype=np.int64)
        last = np.zeros(len(keys), dtype=np.int64)
        for position, path in enumerate(leaf_keys):
            for level in range(len(LEVELS)):
                node = index[key_of(path, level)]
                first[node] = min(first[node], position)
                last[node] = max(last[node], position + 1)
        leaves = np.array([index[k] for k in leaf_keys], dtype=np.int64)
        return cls(tuple(keys), levels, parents, leaves, first, last)

    @property
    def size(self) -> int:
        return len(self.keys)

    def leaf_index(self, paths: Sequence[Sequence[str]]) -> np.ndarray:
        """Each path's position among the tree's leaves."""
        position = {self.keys[node]: i for i, node in enumerate(self.leaves.tolist())}
        try:
            return np.array([position[tuple(p)] for p in paths], dtype=np.int64)
        except KeyError as exc:
            raise StratumUnreadable(f"leaf {exc.args[0]} is not in the tree") from exc


def _render_weight(value: float) -> float:
    return round(float(value), WEIGHT_DECIMALS) + 0.0


def _render_record(value: float | None) -> float | None:
    return None if value is None else round(float(value), RECORD_DECIMALS) + 0.0


def render_strength(strength: float) -> float | str:
    """A strength as the table records it: a number, or ``"infinite"``."""
    return INFINITE if math.isinf(strength) else float(strength)


def read_strength(value: float | str) -> float:
    return math.inf if value == INFINITE else float(value)


@dataclass(frozen=True)
class TableNode:
    """One stratum of the table: its key, what the fit decided, the weights it mixes by."""

    key: Key
    kept: bool
    weights_level: int
    weights: tuple[float, ...]
    rows: int
    mass: float
    inner_loss_gain: float | None

    @property
    def level(self) -> int:
        return level_of(self.key)

    def document(self, members: Sequence[str]) -> dict[str, Any]:
        return {
            "key": list(self.key),
            "level": self.level,
            "kept": self.kept,
            "weights_level": self.weights_level,
            "weights": {m: _render_weight(w) for m, w in zip(members, self.weights, strict=True)},
            "rows": int(self.rows),
            "mass": _render_record(self.mass),
            "inner_loss_gain": _render_record(self.inner_loss_gain),
        }


@dataclass(frozen=True)
class MixtureTable:
    """The fitted table: the members in column order and every node, parents first."""

    members: tuple[str, ...]
    weighting: str
    strength: float
    nodes: tuple[TableNode, ...]

    def document(self) -> dict[str, Any]:
        """The table's canonical content, every weight rendered at nine decimals."""
        return {
            "rule_version": RULE_VERSION,
            "levels": list(LEVELS),
            "members": list(self.members),
            "weighting": self.weighting,
            "strength": render_strength(self.strength),
            "nodes": [node.document(self.members) for node in self.nodes],
        }

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> MixtureTable:
        """The table a document holds, refusing another rule's."""
        if str(document.get("rule_version")) != RULE_VERSION:
            raise StratumUnreadable(
                f"the table follows rule {document.get('rule_version')!r}; this code reads "
                f"rule {RULE_VERSION!r}"
            )
        members = tuple(str(m) for m in document["members"])
        nodes = tuple(
            TableNode(
                key=tuple(str(v) for v in entry["key"]),
                kept=bool(entry["kept"]),
                weights_level=int(entry["weights_level"]),
                weights=tuple(float(entry["weights"][m]) for m in members),
                rows=int(entry["rows"]),
                mass=float(entry["mass"]),
                inner_loss_gain=(
                    None if entry["inner_loss_gain"] is None else float(entry["inner_loss_gain"])
                ),
            )
            for entry in document["nodes"]
        )
        if not nodes or nodes[0].key != ():
            raise StratumUnreadable("a table's first node is the root, the stratum of every row")
        return cls(members, str(document["weighting"]), read_strength(document["strength"]), nodes)

    @property
    def sha256(self) -> str:
        """The sha256 of the table's canonical bytes."""
        return hashlib.sha256(canonical_bytes(self.document())).hexdigest()

    def weights_matrix(self) -> np.ndarray:
        """Every node's weights, one row per node, one column per member, as rendered."""
        return np.array(
            [[_render_weight(w) for w in node.weights] for node in self.nodes], dtype=np.float64
        )

    def node_for(self, path: Sequence[str]) -> int:
        """The node whose weights mix a row of ``path``: its deepest node the table holds.

        A leaf the fitting windows never held reads its deepest ancestor that they did;
        a node the fit did not keep already holds the weights it inherits.
        """
        index = self._index()
        for level in range(len(LEVELS) - 1, -1, -1):
            found = index.get(key_of(path, level))
            if found is not None:
                return found
        raise StratumUnreadable("the table holds no root")  # pragma: no cover

    def _index(self) -> dict[Key, int]:
        cached = self.__dict__.get("_index_cache")
        if cached is None:
            cached = {node.key: i for i, node in enumerate(self.nodes)}
            object.__setattr__(self, "_index_cache", cached)
        return cached

    def parquet(self, header: Mapping[str, Any], member_methods: Mapping[str, str | None]) -> bytes:
        """The table as parquet: one row per node and member, the header in its metadata."""
        rows: dict[str, list[Any]] = {name: [] for name in PARQUET_COLUMNS}
        for node in self.nodes:
            padded = (*node.key, *([None] * (KEY_LENGTH[-1] - len(node.key))))
            for member, weight in zip(self.members, node.weights, strict=True):
                for name, value in zip(
                    PARQUET_COLUMNS,
                    (
                        key_text(node.key),
                        *padded,
                        node.level,
                        node.kept,
                        node.weights_level,
                        member,
                        member_methods.get(member),
                        _render_weight(weight),
                        int(node.rows),
                        _render_record(node.mass),
                        _render_record(node.inner_loss_gain),
                        float(self.strength),
                    ),
                    strict=True,
                ):
                    rows[name].append(value)
        table = pa.table(
            {name: pa.array(values, PARQUET_TYPES[name]) for name, values in rows.items()}
        ).replace_schema_metadata({HEADER_KEY: canonical_bytes(dict(header))})
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="zstd")
        return buffer.getvalue()


#: The parquet rendering's columns, in order, and their types.
PARQUET_TYPES: dict[str, pa.DataType] = {
    "stratum": pa.string(),
    "t0_category": pa.string(),
    "aspect": pa.string(),
    "identity_band": pa.string(),
    "length_band": pa.string(),
    "level": pa.int8(),
    "kept": pa.bool_(),
    "weights_level": pa.int8(),
    "member": pa.string(),
    "member_method_id": pa.string(),
    "weight": pa.float64(),
    "rows": pa.int64(),
    "mass": pa.float64(),
    "inner_loss_gain": pa.float64(),
    "strength": pa.float64(),
}
PARQUET_COLUMNS: tuple[str, ...] = tuple(PARQUET_TYPES)
#: The parquet metadata key the header is kept under.
HEADER_KEY = b"stratum_mixture"


def canonical_bytes(document: Mapping[str, Any]) -> bytes:
    """Sorted keys, no spaces, ASCII: the bytes a table's sha256 is read over."""
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def read_parquet_header(blob: bytes) -> dict[str, Any]:
    """The header a table's parquet rendering carries."""
    metadata = pq.read_schema(io.BytesIO(blob)).metadata or {}
    return dict(json.loads(metadata[HEADER_KEY]))


__all__ = [
    "ASPECTS",
    "CATEGORIES",
    "HEADER_KEY",
    "IDENTITY_BANDS",
    "INFINITE",
    "KEY_LENGTH",
    "LENGTH_BANDS",
    "LEVELS",
    "PARQUET_COLUMNS",
    "RECORD_DECIMALS",
    "RULE_VERSION",
    "WEIGHT_DECIMALS",
    "Key",
    "MixtureTable",
    "Path",
    "StratumTree",
    "StratumUnreadable",
    "TableNode",
    "canonical_bytes",
    "canonical_order",
    "key_of",
    "key_text",
    "leaf_path",
    "level_of",
    "read_parquet_header",
    "read_strength",
    "render_strength",
]
