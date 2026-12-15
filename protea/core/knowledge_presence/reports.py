"""The construction reports of a store: naming per axis, restoration, continuity, discontinuity.

Section 8.5 of the knowledge-state data model lists the reports the S12b stage records
before any fit, beside the construction check. Two are already in the store's manifest
and are read from it here; two are computed from ``keys.parquet`` in batches, vectorised,
without holding the store:

:func:`naming_by_axis`
    per snapshot up to an opening cut, the distinct ids and keys each naming reason touches
    when the snapshot is named under that cut's ontology (the cut axis); the manifest holds
    each snapshot under its own;
:func:`restoration`
    per atomic step and evidence group, the additions (keys present at the later snapshot
    and not at the earlier, their code observed at both ends) and how many of them were
    present at some snapshot before the earlier one: an addition seen before is a
    restoration, not a new statement. A key that appears where its code is unobserved at
    either end (a member-observed code of a protein that is no member there under the
    truth-only rule, decision 10) is censored, neither gained nor lost, and is counted in its
    own column, never as an addition;
:func:`continuity` and :func:`discontinuity`
    the assigner continuity report with its declared aliases (invariant 12) and the ratio
    of rows by channel for every consecutive pair with the largest named (invariant 26), as
    the build recorded them.

The evidence group of a key depends on whether its entry is reviewed at the snapshot, read
from the member run that covers it, as the reader reads it (:func:`.keys.evidence_group`).

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from typing import Any, Final

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from protea.core._end_ontology import EndOntology
from protea.core.cut_photo.channels import CHANNELS
from protea.core.knowledge_presence.keys import CODES, ELECTRONIC_KINDS, evidence_group, go_id_text
from protea.core.knowledge_presence.naming import naming_report
from protea.core.knowledge_presence.observation import (
    ALWAYS_OBSERVED_CODES,
    MEMBER_RULES,
    TRUTH_ONLY,
)
from protea.core.knowledge_presence.store import Store
from protea.core.source_guards import SourceGuardError

#: Rows of ``keys.parquet`` read at once.
BATCH_ROWS: Final[int] = 1_000_000
_KEY_COLUMNS: Final[list[str]] = [
    "accession",
    "go_id",
    "code",
    "electronic_kind",
    "presence_low",
    "presence_high",
]


def _batches(store: Store) -> Iterator[pa.RecordBatch]:
    yield from pq.ParquetFile(store.folder / "keys.parquet").iter_batches(
        BATCH_ROWS, columns=_KEY_COLUMNS
    )


def _bits(batch: pa.RecordBatch, ordinal: int) -> np.ndarray:
    """Whether each key of ``batch`` is present at the snapshot of ``ordinal``."""
    word = batch.column("presence_low" if ordinal < 64 else "presence_high")
    values = np.asarray(word.to_numpy(zero_copy_only=False), dtype=np.uint64)
    return ((values >> np.uint64(ordinal % 64)) & np.uint64(1)).astype(bool)


def _before(batch: pa.RecordBatch, ordinal: int) -> np.ndarray:
    """Whether each key of ``batch`` is present at any snapshot of ordinal below ``ordinal``."""
    low = np.asarray(batch.column("presence_low").to_numpy(zero_copy_only=False), np.uint64)
    high = np.asarray(batch.column("presence_high").to_numpy(zero_copy_only=False), np.uint64)
    if ordinal <= 64:
        mask = np.uint64((1 << ordinal) - 1) if ordinal < 64 else np.uint64((1 << 64) - 1)
        return (low & mask) != 0
    mask_high = np.uint64((1 << (ordinal - 64)) - 1)
    return (low != 0) | ((high & mask_high) != 0)


def naming_by_axis(store: Store, axis: EndOntology, cut: int) -> list[dict[str, Any]]:
    """Each snapshot up to ``cut`` named under ``axis``: ids and keys by naming reason."""
    last = store.ordinal(cut)
    counts: list[Counter[int]] = [Counter() for _ in range(last + 1)]
    for batch in _batches(store):
        go_ids = np.asarray(batch.column("go_id").to_numpy(zero_copy_only=False))
        values, inverse = np.unique(go_ids, return_inverse=True)
        for ordinal in range(last + 1):
            held = np.bincount(inverse[_bits(batch, ordinal)], minlength=len(values))
            for index in np.flatnonzero(held):
                counts[ordinal][int(values[index])] += int(held[index])
    return [
        {
            "release": store.snapshots[ordinal].release,
            "naming": naming_report(
                axis, {go_id_text(number): keys for number, keys in found.items()}
            ),
        }
        for ordinal, found in enumerate(counts)
    ]


def _group_table() -> np.ndarray:
    """The evidence group's index in :data:`CHANNELS` per (code, electronic kind, reviewed);
    -1 for a combination no key can hold."""
    table = np.full((len(CODES), len(ELECTRONIC_KINDS), 2), -1, dtype=np.int64)
    for code_index, code in enumerate(CODES):
        for kind in range(len(ELECTRONIC_KINDS)):
            for reviewed in (False, True):
                try:
                    group = evidence_group(code, kind, reviewed)
                except SourceGuardError:
                    continue
                table[code_index, kind, int(reviewed)] = CHANNELS.index(group)
    return table


def _runs_at(store: Store, ordinal: int) -> pa.Table:
    return pq.read_table(
        store.folder / "members.parquet",
        columns=["accession", *MEMBER_RULES[TRUTH_ONLY]],
        filters=[("first", "<=", ordinal), ("last", ">=", ordinal)],
    )


def _reviewed_at(store: Store, ordinal: int) -> pa.Array:
    """The accessions whose run at ``ordinal`` is a superset member (a reviewed entry)."""
    table = _runs_at(store, ordinal)
    return table.filter(table.column("superset")).column("accession").combine_chunks()


def _members_at(store: Store, ordinal: int) -> pa.Array:
    """The accessions that are members at ``ordinal`` under the truth-only rule."""
    table = _runs_at(store, ordinal)
    flags = [table.column(flag) for flag in MEMBER_RULES[TRUTH_ONLY]]
    member = flags[0]
    for flag in flags[1:]:
        member = pc.or_(member, flag)
    return table.filter(member).column("accession").combine_chunks()


def _in(accessions: pa.ChunkedArray | pa.Array, value_set: pa.Array) -> np.ndarray:
    found = pc.is_in(accessions, value_set=value_set)
    return np.asarray(found.to_numpy(zero_copy_only=False), dtype=bool)


def restoration(store: Store, cut: int | None = None) -> list[dict[str, Any]]:
    """Per atomic step up to ``cut`` and evidence group: the additions observed at both ends,
    those seen before, and the appearances censored at either end.

    A key's code is observed at a snapshot as :mod:`.observation` reads it under the
    truth-only rule: a truth or curated code always, any other code only for that
    snapshot's members, as :meth:`.events.SliceView.observed` reads a group.
    """
    last = store.ordinal(cut) if cut is not None else len(store.snapshots) - 1
    groups = _group_table()
    always = np.asarray([code in ALWAYS_OBSERVED_CODES for code in CODES], dtype=bool)
    added = np.zeros((last + 1, len(CHANNELS)), dtype=np.int64)
    restored = np.zeros_like(added)
    censored = np.zeros_like(added)
    reviewed = {ordinal: _reviewed_at(store, ordinal) for ordinal in range(1, last + 1)}
    members = {ordinal: _members_at(store, ordinal) for ordinal in range(last + 1)}
    for batch in _batches(store):
        codes = np.asarray(batch.column("code").to_numpy(zero_copy_only=False), np.int64)
        kinds = np.asarray(batch.column("electronic_kind").to_numpy(zero_copy_only=False), np.int64)
        for later in range(1, last + 1):
            new = _bits(batch, later) & ~_bits(batch, later - 1)
            if not new.any():
                continue
            seen = (new & _before(batch, later - 1))[new]
            accessions = pc.filter(batch.column("accession"), pa.array(new))
            flags = _in(accessions, reviewed[later]).astype(np.int64)
            group = groups[codes[new], kinds[new], flags]
            if (group < 0).any():
                raise ValueError("a key of the store has a code and kind no evidence group holds")
            observed = always[codes[new]] | (
                _in(accessions, members[later - 1]) & _in(accessions, members[later])
            )
            added[later] += np.bincount(group[observed], minlength=len(CHANNELS))
            restored[later] += np.bincount(group[observed & seen], minlength=len(CHANNELS))
            censored[later] += np.bincount(group[~observed], minlength=len(CHANNELS))
    return [
        {
            "earlier": store.snapshots[later - 1].release,
            "later": store.snapshots[later].release,
            "group": channel,
            "additions": int(added[later, index]),
            "seen_before": int(restored[later, index]),
            "share_seen_before": (
                round(float(restored[later, index] / added[later, index]), 6)
                if added[later, index]
                else None
            ),
            "censored_appearances": int(censored[later, index]),
        }
        for later in range(1, last + 1)
        for index, channel in enumerate(CHANNELS)
    ]


def continuity(store: Store) -> dict[str, Any]:
    """The assigner continuity report and the declared aliases, as the build recorded them."""
    manifest = store.manifest
    return {
        "aliases": manifest.get("aliases", []),
        "continuity": manifest.get("continuity", []),
        "undeclared_assigner_changes": (manifest.get("refusals") or {}).get(
            "undeclared_assigner_changes", []
        ),
    }


def discontinuity(store: Store) -> dict[str, Any]:
    """The ratio of rows by channel for every consecutive pair, as the build recorded it."""
    return dict(store.manifest.get("discontinuity") or {})


__all__ = [
    "BATCH_ROWS",
    "continuity",
    "discontinuity",
    "naming_by_axis",
    "restoration",
]
