"""The world model's training-set files and what they become: the cut's graph, states and lists.

``export_world_model_training_set`` writes a cut's files under
``world-model-training/<cut>/<manifest sha256>/`` (:data:`FILES`); the cluster stage and the
apply read them back through the pure readers here:

- ``terms.parquet``: the cut's live terms in ascending GO id order (the term codes' axis), each
  with its aspect, its direct parents in the same aspect and its information accretion;
  :func:`ontology` makes the graph (:class:`~protea.core.world_model.examples.graph.GraphArrays`:
  the reflexive ancestors, the strongly connected components, the roots, and the binding
  terms, GO:0005515 and its ancestors as the platform's truth reads them) and the term frame
  without its codes;
- ``members.parquet``: the training members (accession, sequence md5, fold, and whether the
  binding rule dropped the function side), in accession order; ``targets.parquet`` the
  window's targets alike, without a fold;
- ``states.parquet`` and ``denials.parquet``: each member's closed t0 experimental state and
  its NOT terms; ``dated_rows.parquet``: the direct experimental rows with their code and
  the date the rebuilt past read (each row's earliest annotation date across the photos up to
  the cut, none for a refresh-dated source, under ``earliest_annotation_dates``; its own under
  ``annotation_dates``); :func:`states` makes the state arrays, the leaves on the condensation
  with the strongest evidence class of the rows under them;
- ``earlier_states.parquet``: each member's closed state in the rebuilt past (the rows dated
  at or before the cut's date minus the calibration's span, and the undated ones, dated by the
  calibration's rule), whose difference from the state at the cut is the pseudo-gains the masks
  are calibrated on;
- ``donors.parquet``: the donors of the neighbours front (the members of the cut's level-1
  breadth set), their states in the state files beside the members' and the targets';
- ``neighbours.parquet``: per member or target and aspect, the donors the platform's search
  ranks nearest, with their cosine distance and twin flag
  (:mod:`protea.core.world_model.neighbours`); :func:`neighbour_lists` reads it.

The manifest declares the parity targets (:func:`parity_targets`): the targets whose scores
the cluster stage writes beside the models, which the apply must reproduce.

**Two forms** (:data:`FORMS`). The form ``dates`` is the one above, and its manifest names no
form. The form ``presence`` (section 9.2 of the knowledge-state data model) reads the past
from a knowledge presence store's real snapshots instead of from annotation dates
(:mod:`protea.core.knowledge_presence.export_form`): ``direct_rows.parquet`` replaces
``dated_rows.parquet`` with the same (accession, GO id, code) rows and no date;
``earlier_states.parquet`` is the members' real closed experimental state at the cut's
farthest lattice snapshot, not intersected with the state at the cut, its column
``held_at_cut`` marking the pairs the cut's state also holds (:func:`earlier_pairs_of` reads
either arm); and three files are added: ``states_by_group.parquet`` (every evidence group's
state at the cut, every code kept), ``history.parquet`` (each named key's presence over the
cut's lattice and the cut) and ``transitions.parquet`` (the events among the lattice
snapshots and the cut). Its manifest names the form (:func:`form_of`), and
:func:`files_of` lists each form's files.

numpy, scipy and pyarrow only.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pyarrow as pa
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import connected_components

from protea.core._binding_rule import PROTEIN_BINDING
from protea.core.world_model.codecs import TermFrame
from protea.core.world_model.examples.graph import GraphArrays
from protea.core.world_model.examples.state_tables import (
    StateArrays,
    closed_leaves,
    leaf_classes,
    ordered_denials,
)

#: The store folder of a cut's training set.
PREFIX = "world-model-training"
MEMBERS = "members.parquet"
STATES = "states.parquet"
DENIALS = "denials.parquet"
DATED_ROWS = "dated_rows.parquet"
TERMS = "terms.parquet"
TARGETS = "targets.parquet"
EARLIER_STATES = "earlier_states.parquet"
DONORS = "donors.parquet"
NEIGHBOURS = "neighbours.parquet"
CALIBRATION = "calibration.json"
MANIFEST = "manifest.json"
DIRECT_ROWS = "direct_rows.parquet"
STATES_BY_GROUP = "states_by_group.parquet"
HISTORY = "history.parquet"
TRANSITIONS = "transitions.parquet"
#: The files of a training set, the manifest last.
FILES: tuple[str, ...] = (
    MEMBERS,
    TARGETS,
    DONORS,
    STATES,
    DENIALS,
    DATED_ROWS,
    EARLIER_STATES,
    TERMS,
    NEIGHBOURS,
    CALIBRATION,
    MANIFEST,
)
#: The forms of a training set: the past rebuilt from annotation dates, or read from a
#: knowledge presence store's snapshots.
DATES_FORM = "dates"
PRESENCE_FORM = "presence"
FORMS: tuple[str, ...] = (DATES_FORM, PRESENCE_FORM)
#: The files of a training set of the form ``presence``, the manifest last.
PRESENCE_FILES: tuple[str, ...] = (
    MEMBERS,
    TARGETS,
    DONORS,
    STATES,
    STATES_BY_GROUP,
    DENIALS,
    DIRECT_ROWS,
    EARLIER_STATES,
    HISTORY,
    TRANSITIONS,
    TERMS,
    NEIGHBOURS,
    CALIBRATION,
    MANIFEST,
)
#: The parity targets: at most this many of the export's targets, chosen by
#: :data:`PARITY_RULE` with :data:`PARITY_SALT`.
PARITY_TARGETS = 100
PARITY_SALT = "annotation-world-model-parity"
PARITY_RULE = (
    "the targets of least sha256(salt + accession) in hexadecimal order, at most count of "
    "them, listed in accession order"
)
#: The aspects in the order of every per-aspect array, and their roots.
ASPECT_CODES: tuple[str, ...] = ("P", "F", "C")
ROOT_TERMS: dict[str, str] = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
#: The evidence class of each truth code: low throughput, high throughput, author statements.
EVIDENCE_CLASS_OF_CODE: dict[str, int] = {
    **dict.fromkeys(("EXP", "IDA", "IPI", "IMP", "IGI", "IEP"), 0),
    **dict.fromkeys(("HTP", "HDA", "HMP", "HGI", "HEP"), 1),
    **dict.fromkeys(("TAS", "IC"), 2),
}


class TrainingSetRefused(ValueError):
    """A training-set file the readers will not take."""


def form_of(manifest: Mapping[str, Any]) -> str:
    """The form a training set's manifest names; a manifest that names none is ``dates``."""
    form = str(manifest.get("form", DATES_FORM))
    if form not in FORMS:
        raise TrainingSetRefused(f"the manifest names the form {form!r}, not one of {FORMS}")
    return form


def files_of(form: str) -> tuple[str, ...]:
    """The files of a training set of ``form``, the manifest last."""
    if form not in FORMS:
        raise TrainingSetRefused(f"{form!r} is not one of the forms {FORMS}")
    return PRESENCE_FILES if form == PRESENCE_FORM else FILES


def rows_file(form: str) -> str:
    """The file of the direct experimental rows of ``form``: dated, or without a date."""
    return DIRECT_ROWS if files_of(form) is PRESENCE_FILES else DATED_ROWS


def earlier_pairs_of(
    table: pa.Table,
    accessions: Sequence[str],
    go_ids: Sequence[str],
    held_at_cut_only: bool = False,
) -> tuple[np.ndarray, np.ndarray]:
    """The earlier state's (row, term) pairs over ``accessions`` and ``go_ids``.

    ``held_at_cut_only`` reads the declared arm of the form ``presence``: the pairs the cut's
    state also holds, which separates the source of the past from the intersection; a table
    without ``held_at_cut`` (the form ``dates``, whose past is inside the cut's state
    already) is refused for it.
    """
    if held_at_cut_only:
        if "held_at_cut" not in table.column_names:
            raise TrainingSetRefused(
                "the earlier states hold no held_at_cut column: the arm is the presence form's"
            )
        table = table.filter(table.column("held_at_cut"))
    return pairs_of(table, accessions, go_ids)


def parity_targets(
    targets: Sequence[str], count: int = PARITY_TARGETS, salt: str = PARITY_SALT
) -> list[str]:
    """:data:`PARITY_RULE`: the declared parity targets among ``targets``."""
    ranked = sorted(set(targets), key=lambda a: hashlib.sha256(f"{salt}{a}".encode()).hexdigest())
    return sorted(ranked[: max(0, int(count))])


def _ancestors(parents: list[list[int]]) -> list[list[int]]:
    """The reflexive ancestors of every term (memoised; cycles handled through the components)."""
    out: list[list[int] | None] = [None] * len(parents)
    for start in range(len(parents)):
        if out[start] is not None:
            continue
        seen, stack = {start}, [start]
        while stack:
            for p in parents[stack.pop()]:
                if p not in seen:
                    seen.add(p)
                    stack.append(p)
        out[start] = sorted(seen)
    return out  # type: ignore[return-value]


def ontology(terms: pa.Table) -> tuple[tuple[str, ...], GraphArrays, TermFrame]:
    """The axis, the graph and the codeless term frame of ``terms.parquet``."""
    go_ids = tuple(str(g) for g in terms.column("go_id").to_pylist())
    if list(go_ids) != sorted(go_ids) or len(set(go_ids)) != len(go_ids):
        raise TrainingSetRefused("terms.parquet is not in strictly ascending GO id order")
    index = {g: i for i, g in enumerate(go_ids)}
    aspect = np.asarray(
        [ASPECT_CODES.index(a) for a in terms.column("aspect").to_pylist()], dtype=np.int8
    )
    parents = [[index[p] for p in row if p in index] for row in terms.column("parents").to_pylist()]
    ancestors = _ancestors(parents)
    n = len(go_ids)
    indptr = np.concatenate([[0], np.cumsum([len(a) for a in ancestors])]).astype(np.int64)
    indices = np.asarray([t for a in ancestors for t in a], dtype=np.int64)
    edges = csr_matrix(
        (
            np.ones(sum(map(len, parents))),
            ([i for i, p in enumerate(parents) for _ in p], [q for p in parents for q in p]),
        ),
        shape=(n, n),
    )
    _, component = connected_components(edges, directed=True, connection="strong")
    roots = np.asarray([index.get(ROOT_TERMS[a], -1) for a in ASPECT_CODES], dtype=np.int64)
    # The binding rule's terms, the platform truth's: protein binding and its ancestors
    # (protea.core.own_graph_frame.binding_terms walks the same parents).
    binding = np.zeros(n, dtype=bool)
    if (top := index.get(PROTEIN_BINDING, -1)) >= 0:
        binding[ancestors[top]] = True
    graph = GraphArrays(indptr, indices, component.astype(np.int64), roots, aspect, binding)
    parent_indptr = np.concatenate([[0], np.cumsum([len(p) for p in parents])]).astype(np.int64)
    frame = TermFrame(
        codes=np.zeros((n, 0), dtype=np.float32),
        information=np.asarray(terms.column("information_accretion").to_pylist(), dtype=np.float32),
        parent_indptr=parent_indptr,
        parent_indices=np.asarray([q for p in parents for q in p], dtype=np.int64),
        aspect=aspect,
        live=np.ones(n, dtype=bool),
        roots=roots,
    )
    return go_ids, graph, frame


@dataclass(frozen=True)
class StateInputs:
    """The member tables a cut's states are read from, and the cut's axis and graph."""

    members: pa.Table
    states: pa.Table
    denials: pa.Table
    #: The direct experimental rows with their code: ``dated_rows.parquet``, or
    #: ``direct_rows.parquet`` in the form ``presence``; only (accession, go_id, code) are read.
    dated_rows: pa.Table
    go_ids: Sequence[str]
    graph: GraphArrays
    information: np.ndarray


def _kept(table: pa.Table, rows: dict[str, int], index: dict[str, int]) -> list[int]:
    """The positions of a table's (accession, GO id) rows whose protein and term are known."""
    accessions, terms = table.column("accession").to_pylist(), table.column("go_id").to_pylist()
    pairs = zip(accessions, terms, strict=True)
    return [i for i, (a, t) in enumerate(pairs) if a in rows and t in index]


def _pairs(
    table: pa.Table, rows: dict[str, int], index: dict[str, int]
) -> tuple[np.ndarray, np.ndarray]:
    """(row, term) of a table's (accession, GO id) rows, those of other proteins or terms out."""
    keep = _kept(table, rows, index)
    accessions, terms = table.column("accession").to_pylist(), table.column("go_id").to_pylist()
    r = np.asarray([rows[accessions[i]] for i in keep], dtype=np.int64)
    t = np.asarray([index[terms[i]] for i in keep], dtype=np.int64)
    return r, t


def _csr(rows: np.ndarray, terms: np.ndarray, m: int) -> tuple[np.ndarray, np.ndarray]:
    keys = np.unique(rows * (1 << 32) + terms)
    r, t = keys >> 32, keys & 0xFFFFFFFF
    return np.concatenate([[0], np.cumsum(np.bincount(r, minlength=m))]).astype(np.int64), t.astype(
        np.int64
    )


def pairs_of(
    table: pa.Table, accessions: Sequence[str], go_ids: Sequence[str]
) -> tuple[np.ndarray, np.ndarray]:
    """(row, term) of a table's (accession, GO id) rows over ``accessions`` and ``go_ids``,
    rows of other proteins or terms left out (the rebuilt past's closed pairs, read back)."""
    rows = {a: i for i, a in enumerate(accessions)}
    return _pairs(table, rows, {g: i for i, g in enumerate(go_ids)})


def states(inputs: StateInputs) -> tuple[tuple[str, ...], StateArrays]:
    """The members in order and their state arrays."""
    accessions = tuple(str(a) for a in inputs.members.column("accession").to_pylist())
    rows = {a: i for i, a in enumerate(accessions)}
    index = {g: i for i, g in enumerate(inputs.go_ids)}
    m, graph = len(accessions), inputs.graph
    closed = _pairs(inputs.states, rows, index)
    closed_indptr, closed_indices = _csr(*closed, m)
    by_row = np.repeat(np.arange(m, dtype=np.int64), np.diff(closed_indptr))
    leaf_row, leaf_term = closed_leaves((by_row, closed_indices), graph, m)
    fact_row, fact_term = _pairs(inputs.dated_rows, rows, index)
    codes = inputs.dated_rows.column("code").to_pylist()
    kept = _kept(inputs.dated_rows, rows, index)
    fact_class = np.asarray([EVIDENCE_CLASS_OF_CODE.get(codes[i], -1) for i in kept], np.int64)
    classes = leaf_classes((leaf_row, leaf_term), (fact_row, fact_term, fact_class), graph)
    denied = _pairs(inputs.denials, rows, index)
    denial_indptr, denial_indices = ordered_denials(*denied, inputs.information, m)
    negated_indptr, negated_indices = _negated(denied, graph, m)
    arrays = StateArrays(
        closed_indptr=closed_indptr,
        closed_indices=closed_indices,
        negated_indptr=negated_indptr,
        negated_indices=negated_indices,
        leaf_indptr=np.concatenate([[0], np.cumsum(np.bincount(leaf_row, minlength=m))]).astype(
            np.int64
        ),
        leaf_indices=np.asarray(leaf_term, dtype=np.int64),
        leaf_classes=classes,
        denial_indptr=denial_indptr,
        denial_indices=denial_indices,
        binding_only_function=np.asarray(
            inputs.members.column("binding_only_function").to_pylist(), dtype=bool
        ),
    )
    return accessions, arrays


def _negated(
    denied: tuple[np.ndarray, np.ndarray], graph: GraphArrays, m: int
) -> tuple[np.ndarray, np.ndarray]:
    """Everything under each member's NOT terms (the reflexive descendants)."""
    n = graph.n
    ancestors = csr_matrix(
        (
            np.ones(len(graph.ancestor_indices), dtype=bool),
            graph.ancestor_indices,
            graph.ancestor_indptr,
        ),
        shape=(n, n),
    )
    descendants = ancestors.T.tocsr()
    rows, terms = denied
    pairs = [
        (r, d)
        for r, t in zip(rows, terms, strict=True)
        for d in descendants.indices[descendants.indptr[t] : descendants.indptr[t + 1]]
    ]
    if not pairs:
        return np.zeros(m + 1, dtype=np.int64), np.zeros(0, dtype=np.int64)
    r, t = (np.asarray(x, dtype=np.int64) for x in zip(*pairs, strict=True))
    return _csr(r, t, m)


def neighbour_lists(
    neighbours: pa.Table, queries: Sequence[str], donors: Sequence[str]
) -> dict[str, np.ndarray]:
    """The ranked donors of every query and aspect as the arrays of ``NeighbourLists.of``.

    The cosine distance becomes the cosine; a donor or a query outside the given lists is refused.
    """
    query_row = {a: i for i, a in enumerate(queries)}
    donor_row = {a: i for i, a in enumerate(donors)}
    columns = {name: neighbours.column(name).to_pylist() for name in neighbours.column_names}
    missing = {a for a in columns["accession"] if a not in query_row} | {
        a for a in columns["donor_accession"] if a not in donor_row
    }
    if missing:
        raise TrainingSetRefused(
            f"{len(missing)} accessions of neighbours.parquet are neither queries nor donors"
        )
    keys = [
        (query_row[a] * 3 + ASPECT_CODES.index(s), int(k), i)
        for i, (a, s, k) in enumerate(
            zip(columns["accession"], columns["aspect"], columns["rank"], strict=True)
        )
    ]
    keys.sort()
    order = [i for *_, i in keys]
    group = np.asarray([k for k, *_ in keys], dtype=np.int64)
    return {
        "indptr": np.concatenate(
            [[0], np.cumsum(np.bincount(group, minlength=3 * len(queries)))]
        ).astype(np.int64),
        "donor": np.asarray(
            [donor_row[columns["donor_accession"][i]] for i in order], dtype=np.int64
        ),
        "cosine": np.asarray(
            [1.0 - float(columns["cosine_distance"][i]) for i in order], dtype=np.float32
        ),
        "twin": np.asarray([bool(columns["twin"][i]) for i in order], dtype=bool),
    }


__all__ = [
    "ASPECT_CODES",
    "DATES_FORM",
    "EVIDENCE_CLASS_OF_CODE",
    "FILES",
    "FORMS",
    "PRESENCE_FILES",
    "PRESENCE_FORM",
    "PARITY_RULE",
    "PARITY_SALT",
    "PARITY_TARGETS",
    "PREFIX",
    "ROOT_TERMS",
    "StateInputs",
    "TrainingSetRefused",
    "earlier_pairs_of",
    "files_of",
    "form_of",
    "neighbour_lists",
    "ontology",
    "pairs_of",
    "parity_targets",
    "rows_file",
    "states",
]
