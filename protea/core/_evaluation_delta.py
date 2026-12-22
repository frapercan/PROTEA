"""The ground-truth delta of a window and the per-protein classification that fills it.

:class:`EvaluationData` holds a window's buckets (``nk``, ``lk``, ``pk``, ``known``,
``pk_known``, ``removed``) and :func:`_classify_protein_deltas` sorts each protein into
them. Both are re-exported by :mod:`protea.core.evaluation`, which reads the windows from
the database; they live here, apart from the database layer, so the own-graph frame
(:mod:`protea.core._own_graph_truth`) runs on a compute node with the builder code alone.

Standard library only.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

_NAMESPACES = ("F", "P", "C")


@dataclass
class EvaluationData:
    """Computed ground-truth delta between two annotation sets."""

    # {protein_accession: {go_id}}: delta annotations per category
    nk: dict[str, set[str]] = field(default_factory=dict)
    lk: dict[str, set[str]] = field(default_factory=dict)
    pk: dict[str, set[str]] = field(default_factory=dict)
    # known-terms: ALL experimental annotations from OLD (for reference download)
    known: dict[str, set[str]] = field(default_factory=dict)
    # pk_known: old terms in PK namespaces only, passed as -known to cafaeval
    pk_known: dict[str, set[str]] = field(default_factory=dict)
    # removed: terms present at the window start and absent at its end.
    # Reported, never scored. See _classify_protein_deltas.
    removed: dict[str, set[str]] = field(default_factory=dict)
    #: What the projection did while this delta was built, or None under the
    #: default profile. BUILD TIME ONLY: the parquet holds the six buckets and
    #: nothing else, so a round trip returns None here. The operation stamps
    #: it on the ``evaluation_set`` row, which is where it has to survive.
    projection: dict[str, int] | None = None
    #: Proteins whose ENTIRE F side the binding rule emptied, per side: some
    #: 26,000 a window, computed on every build and recorded by nothing until
    #: this field. SEPARATE from ``projection``, whose ``None`` claims "no
    #: profile rule ran" while this rule runs on every window.
    binding_dropped: dict[str, int] | None = None

    @property
    def nk_proteins(self) -> int:
        return len(self.nk)

    @property
    def lk_proteins(self) -> int:
        return len(self.lk)

    @property
    def pk_proteins(self) -> int:
        return len(self.pk)

    @property
    def nk_annotations(self) -> int:
        return sum(len(v) for v in self.nk.values())

    @property
    def lk_annotations(self) -> int:
        return sum(len(v) for v in self.lk.values())

    @property
    def pk_annotations(self) -> int:
        return sum(len(v) for v in self.pk.values())

    @property
    def known_terms_count(self) -> int:
        return sum(len(v) for v in self.known.values())

    @property
    def removed_proteins(self) -> int:
        return len(self.removed)

    @property
    def removed_annotations(self) -> int:
        return sum(len(v) for v in self.removed.values())

    @property
    def delta_proteins(self) -> int:
        return len(set(self.nk) | set(self.lk) | set(self.pk))

    def stats(self) -> dict:
        return {
            "delta_proteins": self.delta_proteins,
            "nk_proteins": self.nk_proteins,
            "lk_proteins": self.lk_proteins,
            "pk_proteins": self.pk_proteins,
            "nk_annotations": self.nk_annotations,
            "lk_annotations": self.lk_annotations,
            "pk_annotations": self.pk_annotations,
            "known_terms_count": self.known_terms_count,
            "removed_proteins": self.removed_proteins,
            "removed_annotations": self.removed_annotations,
            **(self.projection or {}),
            **{f"{k}_binding_dropped": v for k, v in (self.binding_dropped or {}).items()},
        }


def _classify_protein_deltas(
    old_by_ns: dict[str, dict[str, set[str]]],
    new_by_ns: dict[str, dict[str, set[str]]],
) -> tuple[
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """Sort each protein into the (NK, LK, PK, pk_known, removed) buckets.

    Per-(protein, namespace) classification following the CAFA5
    protocol; same protein can be LK in one namespace and PK in
    another. See :func:`compute_evaluation_data` for the full rules.

    ``removed`` holds terms present at the start of the window and absent at
    its end. It is reported rather than scored: the annotation corpus contracts
    as well as grows, and a window described only by its additions cannot say
    whether a drop in recall came from the method or from the corpus.
    """
    nk: dict[str, set[str]] = {}
    lk: dict[str, set[str]] = defaultdict(set)
    pk: dict[str, set[str]] = defaultdict(set)
    pk_known: dict[str, set[str]] = defaultdict(set)
    removed: dict[str, set[str]] = defaultdict(set)
    for protein in set(old_by_ns) | set(new_by_ns):
        old_ns_map = old_by_ns.get(protein, {})
        new_ns_map = new_by_ns.get(protein, {})
        # Removals are collected before the additions logic, because a protein
        # that keeps nothing at the end of the window exits early below. Those
        # are the proteins that lost the most, so computing removals after the
        # early exit would make the largest losses the only invisible ones.
        for ns in _NAMESPACES:
            gone_ns = old_ns_map.get(ns, set()) - new_ns_map.get(ns, set())
            if gone_ns:
                removed[protein] |= gone_ns
        new_all = {go for terms in new_ns_map.values() for go in terms}
        if not new_all:
            continue
        if not old_ns_map:
            # NK: no experimental annotations anywhere at t0.
            nk[protein] = new_all
            continue
        for ns in _NAMESPACES:
            old_ns = old_ns_map.get(ns, set())
            new_ns = new_ns_map.get(ns, set())
            delta_ns = new_ns - old_ns
            if not delta_ns:
                continue
            if not old_ns:
                lk[protein] |= delta_ns
            else:
                pk[protein] |= delta_ns
                pk_known[protein] |= old_ns
    return nk, dict(lk), dict(pk), dict(pk_known), dict(removed)


__all__ = ["EvaluationData", "_classify_protein_deltas"]
