"""A GO release's relations, their reachability closure, and the codes of the source ``ontology``.

The source ``ontology``, the reference of the GO term codes (ADR-D69, decision 3), reads
nothing but the relations of the GO release a snapshot was taken from: the release's full
``go.obo``, whose relations go-basic leaves out. It is a rewrite of anc2vec (Edera, Milone
and Stegmayer, Briefings in Bioinformatics, 2022) that follows the authors' code
(sinc-lab/anc2vec, ``anc2vec/train``, MIT licence, copyright (c) 2021 Alejandro Edera), as
the laboratory's ``terms/anc2vec.py`` at ``e2ea695`` ported it:

- the vocabulary: every live term, in ascending GO id; the three roots are outputs but never
  inputs, so their rows keep their initial values;
- a term's ancestor set: every term on its paths to the roots over ``is_a``, ``part_of``,
  the three ``regulates``, ``occurs_in``, ``ends_during`` and ``happens_during``, the term
  itself included. ``occurs_in`` and the temporal relations cross aspects, and so does the
  graph;
- a one-hot input, a linear embedding of dimension 200 (no bias, Glorot-uniform), and three
  softmax heads: the ancestors, the namespace and the term itself (Glorot-uniform kernels,
  zero biases);
- the loss: the mean of ``-log p`` over every (term, ancestor) pair of a batch, plus the
  namespace's cross-entropy, plus the term's own, unweighted;
- Adam with Keras's defaults (learning rate 1e-3, epsilon 1e-7), batches of 64, 100 epochs,
  seed 0, and the embedding of the epoch with the lowest training loss.

The reader (:func:`read_ontology_relations`) keeps what the laboratory's ``obo.py`` keeps
(id, namespace, ``is_obsolete``, ``is_a`` and every ``relationship:`` line) by the same
rules, and the closure (:func:`ontology_graph`) is the laboratory's: reachability, so the
terms of one strongly connected component are ancestors of each other and no edge is
removed; a cyclic release is visible in :attr:`OntologyGraph.cycles`, not silent.

numpy and scipy; torch only inside :func:`train_ontology_codes`, which runs on the cluster.
"""

from __future__ import annotations

import math
import warnings
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from typing import Any

import numpy as np
import scipy.sparse as sp

__all__ = [
    "ANCESTOR_RELATIONS",
    "ASPECTS",
    "HIERARCHY_RELATIONS",
    "NAMESPACES",
    "ROOTS",
    "OntologyGraph",
    "OntologyRelations",
    "OntologyTraining",
    "OntologyTrainingSettings",
    "ontology_graph",
    "read_ontology_relations",
    "release_date",
    "train_ontology_codes",
]

#: The aspects, in the order of the namespace head's classes.
ASPECTS: tuple[str, ...] = ("P", "F", "C")
#: Each aspect's root.
ROOTS: dict[str, str] = {"P": "GO:0008150", "F": "GO:0003674", "C": "GO:0005575"}
#: A term's namespace and its aspect.
NAMESPACES: dict[str, str] = {
    "biological_process": "P",
    "molecular_function": "F",
    "cellular_component": "C",
}
#: The hierarchy the propagation follows, inside one aspect.
HIERARCHY_RELATIONS: frozenset[str] = frozenset({"is_a", "part_of"})
#: The relations of a term's ancestor set in the source ``ontology``, across aspects.
ANCESTOR_RELATIONS: frozenset[str] = frozenset(
    {
        "is_a",
        "part_of",
        "regulates",
        "positively_regulates",
        "negatively_regulates",
        "occurs_in",
        "ends_during",
        "happens_during",
    }
)


@dataclass(frozen=True)
class OntologyRelations:
    """What a GO release's ``go.obo`` says: its ``data-version``, its terms and its edges.

    ``terms`` are ``(go_id, aspect, is_obsolete)`` and ``edges`` ``(child, parent,
    relation)``, in the file's order; an aspect is ``?`` for a namespace that is not one of
    the three.
    """

    data_version: str
    terms: tuple[tuple[str, str, bool], ...]
    edges: tuple[tuple[str, str, str], ...]

    @property
    def live_terms(self) -> tuple[str, ...]:
        """The release's live GO ids, ascending."""
        return tuple(sorted(go_id for go_id, _, obsolete in self.terms if not obsolete))


def release_date(data_version: str) -> date:
    """The date a ``data-version`` of the form ``releases/YYYY-MM-DD`` names."""
    prefix = "releases/"
    if not data_version.startswith(prefix):
        raise ValueError(f"a GO data-version reads releases/YYYY-MM-DD, not {data_version!r}")
    return date.fromisoformat(data_version[len(prefix) :])


def _term_tag(term: dict[str, Any], tag: str, value: str) -> None:
    if tag == "id":
        term["id"] = value
    elif tag == "namespace":
        term["namespace"] = value
    elif tag == "is_obsolete":
        term["obsolete"] = value == "true"
    elif tag == "is_a":
        term["edges"].append(("is_a", value.split()[0]))
    elif tag == "relationship":
        relation, target = value.split()[:2]
        term["edges"].append((relation, target))


def read_ontology_relations(text: str) -> OntologyRelations:
    """The ``[Term]`` stanzas of an OBO file, as the laboratory's ``read_obo`` reads them.

    A line loses its trailing ``" ! "`` comment; the ``data-version:`` is read from the
    header, before the first stanza; a stanza whose id is not a GO id is skipped.
    """
    data_version = ""
    terms: list[tuple[str, str, bool]] = []
    edges: list[tuple[str, str, str]] = []
    stanza: str | None = None
    term: dict[str, Any] | None = None

    def flush() -> None:
        if term and str(term.get("id", "")).startswith("GO:"):
            go_id = term["id"]
            aspect = NAMESPACES.get(term.get("namespace", ""), "?")
            terms.append((go_id, aspect, bool(term.get("obsolete", False))))
            edges.extend((go_id, parent, relation) for relation, parent in term["edges"])

    for raw in text.splitlines():
        line = raw.split(" ! ", 1)[0].strip()
        if not line:
            continue
        if line.startswith("["):
            flush()
            stanza = line
            term = {"edges": []} if line == "[Term]" else None
            continue
        if stanza is None and line.startswith("data-version:"):
            data_version = line.split(":", 1)[1].strip()
        if term is not None:
            tag, _, value = line.partition(": ")
            _term_tag(term, tag, value)
    flush()
    return OntologyRelations(data_version, tuple(terms), tuple(edges))


# The closure ---------------------------------------------------------------------------------


@dataclass(frozen=True, eq=False)
class OntologyGraph:
    """A release's live terms over some of its relations, closed by reachability.

    ``ancestors[i, j]`` is True when ``j`` is ``i`` or one of its ancestors; ``components``
    names each term's strongly connected component and ``cycles`` lists the components of
    more than one term, by GO id.
    """

    go_ids: tuple[str, ...]
    aspects: np.ndarray
    ancestors: sp.csr_matrix
    components: np.ndarray
    cycles: tuple[tuple[str, ...], ...]

    @cached_property
    def index(self) -> dict[str, int]:
        return {go_id: row for row, go_id in enumerate(self.go_ids)}

    @property
    def n(self) -> int:
        return len(self.go_ids)


def ontology_graph(
    relations: OntologyRelations, kept: frozenset[str], *, across_aspects: bool
) -> OntologyGraph:
    """The live terms, ascending, closed over the edges of the ``kept`` relations.

    An edge that touches an obsolete or unknown term is ignored, and so is one that crosses
    aspects unless ``across_aspects`` (the source ``ontology`` follows ``occurs_in`` and the
    temporal relations from processes into components; the hierarchy does not).
    """
    live = sorted((go_id, aspect) for go_id, aspect, obsolete in relations.terms if not obsolete)
    go_ids = tuple(go_id for go_id, _ in live)
    aspects = np.array([aspect for _, aspect in live])
    index = {go_id: row for row, go_id in enumerate(go_ids)}
    parents: list[list[int]] = [[] for _ in go_ids]
    for child, parent, relation in relations.edges:
        if relation not in kept:
            continue
        c, p = index.get(child), index.get(parent)
        if c is None or p is None or (aspects[c] != aspects[p] and not across_aspects):
            continue
        parents[c].append(p)
    ancestors, components = _closure(parents)
    sizes = np.bincount(components) if len(components) else np.zeros(0, dtype=np.int64)
    cycles = tuple(
        tuple(sorted(go_ids[i] for i in np.flatnonzero(components == c)))
        for c in np.flatnonzero(sizes > 1)
    )
    return OntologyGraph(go_ids, aspects, ancestors, components, cycles)


def _closure(parents: list[list[int]]) -> tuple[sp.csr_matrix, np.ndarray]:
    """The reflexive reachability closure and each term's strongly connected component.

    The graph is condensed (one node per component), closed by a memoised depth-first
    search over the condensation, which is acyclic, and expanded back: a term's ancestors
    are every term of every component its own component reaches, its own included.
    """
    from scipy.sparse.csgraph import connected_components

    n = len(parents)
    child = np.array([c for c, ps in enumerate(parents) for _ in ps], dtype=np.int64)
    parent = np.array([p for ps in parents for p in ps], dtype=np.int64)
    graph = sp.csr_matrix((np.ones(len(child), dtype=np.int8), (child, parent)), shape=(n, n))
    k, components = connected_components(graph, directed=True, connection="strong")
    component_parents: list[set[int]] = [set() for _ in range(k)]
    for c, p in zip(components[child], components[parent], strict=True):
        if c != p:
            component_parents[c].add(int(p))
    reached = _acyclic_closure([sorted(ps) for ps in component_parents])
    members: list[list[int]] = [[] for _ in range(k)]
    for i, c in enumerate(components):
        members[c].append(i)
    member_rows = [np.array(m, dtype=np.int64) for m in members]
    sets = [
        np.unique(np.concatenate([member_rows[c] for c in reached[components[i]]]))
        for i in range(n)
    ]
    indptr = np.zeros(n + 1, dtype=np.int64)
    for i, ancestors in enumerate(sets):
        indptr[i + 1] = indptr[i] + len(ancestors)
    indices = np.concatenate(sets) if n else np.zeros(0, dtype=np.int64)
    closure = sp.csr_matrix((np.ones(len(indices), dtype=bool), indices, indptr), shape=(n, n))
    return closure, components


def _acyclic_closure(parents: list[list[int]]) -> list[np.ndarray]:
    """The reflexive transitive closure of an acyclic graph, by memoised depth-first search."""
    n = len(parents)
    state = np.zeros(n, dtype=np.int8)  # 0 new, 1 on the stack, 2 done
    reached: list[np.ndarray | None] = [None] * n
    for start in range(n):
        if state[start] == 2:
            continue
        stack = [(start, 0)]
        state[start] = 1
        while stack:
            node, i = stack[-1]
            ps = parents[node]
            if i < len(ps):
                stack[-1] = (node, i + 1)
                p = ps[i]
                if state[p] == 1:
                    raise ValueError(f"a cycle through node {p} of a graph that should be acyclic")
                if state[p] == 0:
                    state[p] = 1
                    stack.append((p, 0))
                continue
            parts = [np.array([node], dtype=np.int64)] + [reached[p] for p in ps]
            reached[node] = np.unique(np.concatenate(parts))  # type: ignore[arg-type]
            state[node] = 2
            stack.pop()
    return reached  # type: ignore[return-value]


# The codes of the relations ------------------------------------------------------------------


@dataclass(frozen=True)
class OntologyTrainingSettings:
    """The rewrite's settings: the authors' defaults, as the laboratory kept them."""

    dimension: int = 200
    epochs: int = 100
    batch: int = 64
    learning_rate: float = 1e-3
    epsilon: float = 1e-7
    seed: int = 0


@dataclass(frozen=True, eq=False)
class OntologyTraining:
    """The codes of the epoch with the lowest training loss, and every epoch's loss.

    ``nondeterministic_operations`` names each operation torch reported as having no
    deterministic implementation while it trained (on a card, under
    ``torch.use_deterministic_algorithms(True, warn_only=True)``): when it is empty the
    training is reproducible bit for bit on the same card and software."""

    vectors: np.ndarray
    best_epoch: int
    losses: tuple[float, ...]
    nondeterministic_operations: tuple[str, ...] = ()

    @property
    def best_loss(self) -> float:
        return self.losses[self.best_epoch - 1]


def _glorot(weight: Any, fan_in: int, fan_out: int, generator: Any) -> None:
    import torch

    limit = math.sqrt(6.0 / (fan_in + fan_out))
    with torch.no_grad():
        weight.uniform_(-limit, limit, generator=generator)


def _network(n_terms: int, settings: OntologyTrainingSettings) -> Any:
    """The embedding and its three heads, initialised as the laboratory initialises them."""
    import torch
    from torch import nn

    generator = torch.Generator().manual_seed(settings.seed)
    dimension = settings.dimension
    embedding = nn.Embedding(n_terms, dimension)
    # The heads: the ancestors, the namespace and the term itself.
    heads = [nn.Linear(dimension, width) for width in (n_terms, len(ASPECTS), n_terms)]
    # The embedding is a dense layer from a one-hot input: fan in n_terms, fan out dimension.
    _glorot(embedding.weight, n_terms, dimension, generator)
    for head in heads:
        _glorot(head.weight, dimension, head.out_features, generator)
        nn.init.zeros_(head.bias)
    return nn.ModuleList([embedding, *heads])


def _batch_loss(layers: Any, rows: Any, closure: tuple[Any, Any], aspects: Any) -> Any:
    """The rewrite's loss over one batch of term rows."""
    import torch
    import torch.nn.functional as functional

    indptr, indices = closure
    hidden = layers[0](rows)
    ancestor_logits, aspect_logits, term_logits = (head(hidden) for head in layers[1:])
    start, stop = indptr[rows], indptr[rows + 1]
    lengths = stop - start
    device = rows.device
    pair_rows = torch.repeat_interleave(torch.arange(len(rows), device=device), lengths)
    offsets = torch.arange(int(lengths.sum()), device=device) - torch.repeat_interleave(
        torch.cumsum(lengths, 0) - lengths, lengths
    )
    pair_columns = indices[torch.repeat_interleave(start, lengths) + offsets]
    ancestor_loss = -functional.log_softmax(ancestor_logits, -1)[pair_rows, pair_columns].mean()
    return (
        ancestor_loss
        + functional.cross_entropy(aspect_logits, aspects[rows])
        + functional.cross_entropy(term_logits, rows)
    )


def train_ontology_codes(
    graph: OntologyGraph,
    settings: OntologyTrainingSettings | None = None,
    device: str = "cpu",
) -> OntologyTraining:
    """The ``(n, dimension)`` float32 codes of ``graph``'s terms, built with
    ``ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)``."""
    import torch

    settings = settings or OntologyTrainingSettings()
    torch.manual_seed(settings.seed)
    closure = graph.ancestors.tocsr()
    indptr = torch.from_numpy(closure.indptr.astype(np.int64)).to(device)
    indices = torch.from_numpy(closure.indices.astype(np.int64)).to(device)
    aspects = torch.tensor([ASPECTS.index(a) for a in graph.aspects], device=device)
    roots = {graph.index[go_id] for go_id in ROOTS.values() if go_id in graph.index}
    inputs = np.array([i for i in range(graph.n) if i not in roots])
    layers = _network(graph.n, settings).to(device)
    optimiser = torch.optim.Adam(
        layers.parameters(), lr=settings.learning_rate, eps=settings.epsilon
    )
    rng = np.random.default_rng(settings.seed)
    best, best_loss, best_epoch, losses = None, math.inf, 0, []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        for epoch in range(1, settings.epochs + 1):
            rng.shuffle(inputs)
            total, count = torch.zeros((), device=device), 0
            for start in range(0, len(inputs), settings.batch):
                rows = torch.from_numpy(inputs[start : start + settings.batch]).to(device)
                loss = _batch_loss(layers, rows, (indptr, indices), aspects)
                optimiser.zero_grad()
                loss.backward()
                optimiser.step()
                total += loss.detach() * len(rows)
                count += len(rows)
            losses.append(float(total) / count)
            if losses[-1] < best_loss:
                best_loss, best_epoch = losses[-1], epoch
                best = layers[0].weight.detach().clone()
    if best is None:
        raise ValueError("the ontology codes need at least one epoch over one input term")
    vectors = best.cpu().numpy().astype(np.float32)
    alerts = set()
    for caught_warning in caught:
        if "deterministic" in str(caught_warning.message):
            alerts.add(str(caught_warning.message).split("\n")[0])
        else:  # any other warning is shown as it would have been
            warnings.warn_explicit(
                caught_warning.message,
                caught_warning.category,
                caught_warning.filename,
                caught_warning.lineno,
            )
    return OntologyTraining(vectors, best_epoch, tuple(losses), tuple(sorted(alerts)))
