"""A small synthetic cut for the world model's tests and its port check.

Three aspects of a dozen terms each under their roots (a few terms with two parents, a stand-in
for protein binding under the function root), forty proteins with random direct experimental
terms, a few NOT terms, closed under the graph, with the platform truth's binding rule (a closed
function side of the stand-in and its ancestors alone is dropped), their leaves and evidence
classes, sequence vectors, term codes with two uncovered terms, and ranked neighbour lists with
twins.
Everything is drawn from one seed with numpy, so two calls give equal arrays.
:func:`centre_on_the_floor` moves a random model's scores around the grid floor.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
import torch

from protea.core._binding_rule import binding_step, drop_propagated_binding_only_mfo
from protea.core.count_map.reading import FLOOR_CUT
from protea.core.own_graph_frame import BINDING_RULE
from protea.core.world_model.codecs import N_ASPECTS, TermFrame
from protea.core.world_model.definitions import FusionConfig, WorldConfig
from protea.core.world_model.examples.batches import ExampleBuilder, ExampleConfig, ExampleInputs
from protea.core.world_model.examples.graph import GraphArrays, GraphTensors
from protea.core.world_model.examples.state_tables import (
    StateArrays,
    StateTable,
    closed_leaves,
    leaf_classes,
    ordered_denials,
)
from protea.core.world_model.examples.twins import DonorSide, NeighbourLists
from protea.core.world_model.network import WorldModel

TERMS_PER_ASPECT = 13
PROTEINS = 40
D_IN, D_E = 16, 8
#: The platform truth's binding rule as the export takes it on a closed state.
BINDING_STEP = binding_step(BINDING_RULE, t1_side=True)


@dataclass
class ToyCut:
    graph: GraphArrays
    frame: TermFrame
    states: StateArrays
    vectors: np.ndarray
    neighbours: dict[str, np.ndarray]
    partitions: dict[str, np.ndarray]
    gain_pool: np.ndarray
    closed_pairs: tuple[np.ndarray, np.ndarray]
    earlier_pairs: tuple[np.ndarray, np.ndarray]


def _parents(rng: np.random.Generator) -> tuple[list[list[int]], np.ndarray, np.ndarray]:
    parents: list[list[int]] = []
    aspect, roots = [], []
    for a in range(3):
        base = len(parents)
        roots.append(base)
        parents.append([])
        aspect.append(a)
        for i in range(1, TERMS_PER_ASPECT):
            first = base + int(rng.integers(0, i))
            own = [first]
            if i > 3 and rng.random() < 0.3:
                second = base + int(rng.integers(0, i))
                if second != first:
                    own.append(second)
            parents.append(own)
            aspect.append(a)
    return parents, np.asarray(aspect, dtype=np.int8), np.asarray(roots, dtype=np.int64)


def _ancestors(parents: list[list[int]]) -> list[list[int]]:
    out: list[list[int]] = []
    for t in range(len(parents)):
        seen, stack = {t}, [t]
        while stack:
            for p in parents[stack.pop()]:
                if p not in seen:
                    seen.add(p)
                    stack.append(p)
        out.append(sorted(seen))
    return out


def _csr(lists: list[list[int]]) -> tuple[np.ndarray, np.ndarray]:
    indptr = np.concatenate([[0], np.cumsum([len(x) for x in lists])]).astype(np.int64)
    flat = [i for x in lists for i in x]
    return indptr, np.asarray(flat, dtype=np.int64)


def toy_graph(seed: int = 0) -> tuple[GraphArrays, list[list[int]], np.ndarray]:
    rng = np.random.default_rng(seed)
    parents, aspect, roots = _parents(rng)
    ancestors = _ancestors(parents)
    n = len(parents)
    # The stand-in for protein binding and its ancestors: the binding rule's terms.
    binding = np.zeros(n, dtype=bool)
    binding[ancestors[int(roots[1]) + 1]] = True
    indptr, indices = _csr(ancestors)
    graph = GraphArrays(
        ancestor_indptr=indptr,
        ancestor_indices=indices,
        component=np.arange(n, dtype=np.int64),
        roots=roots,
        aspect=aspect,
        binding=binding,
    )
    return graph, parents, np.asarray(ancestors, dtype=object)


def _protein_states(
    rng: np.random.Generator, graph: GraphArrays, ancestors: np.ndarray
) -> tuple[list[set[int]], list[list[tuple[int, int]]], list[set[int]], np.ndarray, list[set[int]]]:
    n = graph.n
    descendants = [set() for _ in range(n)]
    for t in range(n):
        for a in ancestors[t]:
            descendants[a].add(t)
    closed, facts, denied, earlier = [], [], [], []
    binding_only = np.zeros(PROTEINS, dtype=bool)
    binding_terms = frozenset(int(t) for t in np.flatnonzero(graph.binding))
    for p in range(PROTEINS):
        direct: list[tuple[int, int]] = []
        for a in range(3):
            if rng.random() < 0.35:
                continue
            base = int(graph.roots[a])
            for _ in range(int(rng.integers(1, 4))):
                direct.append(
                    (base + int(rng.integers(1, TERMS_PER_ASPECT)), int(rng.integers(0, 3)))
                )
        nots = set()
        if rng.random() < 0.25:
            nots.add(
                int(graph.roots[int(rng.integers(0, 3))]) + int(rng.integers(1, TERMS_PER_ASPECT))
            )
        under = set()
        for t in nots:
            under |= descendants[t]
        state = set()
        for t, _ in direct:
            state.update(ancestors[t])
        state -= under
        function = {t for t in state if graph.aspect[t] == 1}
        side = {p: {"F": set(function)}} if function else {}
        if drop_propagated_binding_only_mfo(side, BINDING_STEP, binding_terms):
            binding_only[p] = True
            state -= function
            direct = [(t, c) for t, c in direct if graph.aspect[t] != 1]
        closed.append(state)
        facts.append(direct)
        denied.append(nots)
        before = set()
        for t, _ in direct:
            if rng.random() < 0.6:
                before.update(ancestors[t])
        earlier.append(before - under)
    return closed, facts, denied, binding_only, earlier


def toy_cut(seed: int = 0) -> ToyCut:
    graph, parents, ancestors = toy_graph(seed)
    rng = np.random.default_rng(seed + 1)
    n = graph.n
    closed, facts, denied, binding_only, earlier = _protein_states(rng, graph, ancestors)
    rows = np.repeat(np.arange(PROTEINS), [len(s) for s in closed]).astype(np.int64)
    terms = np.asarray([t for s in closed for t in sorted(s)], dtype=np.int64)
    closed_indptr = np.concatenate([[0], np.cumsum([len(s) for s in closed])]).astype(np.int64)
    descendants = [set() for _ in range(n)]
    for t in range(n):
        for a in ancestors[t]:
            descendants[a].add(t)
    negated = [sorted(set().union(*(descendants[t] for t in d))) if d else [] for d in denied]
    neg_indptr, neg_indices = _csr(negated)
    information = np.round(rng.gamma(2.0, 1.0, size=n), 3).astype(np.float32)
    information[graph.roots] = 0.0
    lr, lt = closed_leaves((rows, terms), graph, PROTEINS)
    f_row = np.asarray([p for p, f in enumerate(facts) for _ in f], dtype=np.int64)
    f_term = np.asarray([t for f in facts for t, _ in f], dtype=np.int64)
    f_class = np.asarray([c for f in facts for _, c in f], dtype=np.int64)
    classes = leaf_classes((lr, lt), (f_row, f_term, f_class), graph)
    d_rows = np.asarray([p for p, d in enumerate(denied) for _ in d], dtype=np.int64)
    d_terms = np.asarray([t for d in denied for t in d], dtype=np.int64)
    denial_indptr, denial_indices = ordered_denials(d_rows, d_terms, information, PROTEINS)
    states = StateArrays(
        closed_indptr=closed_indptr,
        closed_indices=terms,
        negated_indptr=neg_indptr,
        negated_indices=neg_indices,
        leaf_indptr=np.concatenate([[0], np.cumsum(np.bincount(lr, minlength=PROTEINS))]).astype(
            np.int64
        ),
        leaf_indices=lt.astype(np.int64),
        leaf_classes=classes,
        denial_indptr=denial_indptr,
        denial_indices=denial_indices,
        binding_only_function=binding_only,
    )
    codes = rng.standard_normal((n, D_E)).astype(np.float32)
    codes[[4, 20]] = 0.0
    parent_indptr, parent_indices = _csr(parents)
    frame = TermFrame(
        codes=codes,
        information=information,
        parent_indptr=parent_indptr,
        parent_indices=parent_indices,
        aspect=graph.aspect,
        live=np.ones(n, dtype=bool),
        roots=graph.roots,
    )
    return ToyCut(
        graph=graph,
        frame=frame,
        states=states,
        vectors=rng.standard_normal((PROTEINS, D_IN)).astype(np.float32),
        neighbours=_neighbour_lists(rng),
        partitions={"fit": np.arange(30), "validation": np.arange(30, PROTEINS)},
        gain_pool=np.arange(0, PROTEINS, 3),
        closed_pairs=(rows, terms),
        earlier_pairs=(
            np.repeat(np.arange(PROTEINS), [len(s) for s in earlier]).astype(np.int64),
            np.asarray([t for s in earlier for t in sorted(s)], dtype=np.int64),
        ),
    )


def _neighbour_lists(rng: np.random.Generator) -> dict[str, np.ndarray]:
    donors, cosine, twin, counts = [], [], [], []
    for p in range(PROTEINS):
        for _ in range(3):
            k = int(rng.integers(0, 6))
            chosen = rng.choice([q for q in range(PROTEINS) if q != p], size=k, replace=False)
            cos = np.sort(rng.uniform(0.3, 1.0, size=k))[::-1]
            donors.extend(int(q) for q in chosen)
            cosine.extend(float(c) for c in cos)
            twin.extend(bool(c > 0.97) for c in cos)
            counts.append(k)
    return {
        "indptr": np.concatenate([[0], np.cumsum(counts)]).astype(np.int64),
        "donor": np.asarray(donors, dtype=np.int64),
        "cosine": np.asarray(cosine, dtype=np.float32),
        "twin": np.asarray(twin, dtype=bool),
    }


def small_configs(fronts: tuple[str, ...]) -> tuple[FusionConfig, WorldConfig, ExampleConfig]:
    fusion = FusionConfig(
        fronts=fronts,
        d_in=D_IN,
        d_z=16,
        d_head_hidden=32,
        d_e=D_E,
        d=16,
        n_blocks=2,
        n_heads=2,
        d_ff=32,
        neighbours_per_aspect=4,
    )
    world = WorldConfig(d=16, k=2, heads=2, set_layers=1, term_edges=64, readback_cap=64)
    examples = ExampleConfig(
        batch=8,
        fronts=fronts,
        validation_examples=16,
        relabel_probe=64,
        neighbour_depth=4,
    )
    return fusion, world, examples


def example_inputs(cut: ToyCut, device: str = "cpu", neighbours: bool = False) -> ExampleInputs:
    table = StateTable.of(cut.states, cut.graph, device)
    information = torch.as_tensor(cut.frame.information)
    lists = donors = None
    if neighbours:
        lists = NeighbourLists.of(cut.neighbours, device)
        donors = DonorSide(
            table=table,
            vectors=torch.as_tensor(cut.vectors),
            codes=torch.as_tensor(cut.frame.codes),
            information=information,
            term_aspect=torch.as_tensor(cut.graph.aspect.astype(np.int64)),
        )
    return ExampleInputs(
        graph=GraphTensors.of(cut.graph, device),
        table=table,
        vectors=torch.as_tensor(cut.vectors),
        information=information,
        partitions=cut.partitions,
        gain_pool=cut.gain_pool,
        neighbours=lists,
        donors=donors,
    )


def centre_on_the_floor(model: WorldModel, builder: ExampleBuilder) -> None:
    """Shift the decoder's bias so that the model's median score over the builder's rows is the
    grid floor: a random model's scores lie near 0.5, and about half of them then fall below."""
    rows = np.arange(builder.inputs.table.m)
    (batch,) = builder.application_batches(rows, size=len(rows))
    was = model.training
    model.eval()
    with torch.no_grad():
        slots, queries = model(batch).slots.float(), model.query_vectors()
        logits = torch.cat([model.sets.block(slots[:, a], queries) for a in range(N_ASPECTS)], 1)
        model.sets.bias += math.log(FLOOR_CUT / (1 - FLOOR_CUT)) - float(logits.median())
    model.train(was)
