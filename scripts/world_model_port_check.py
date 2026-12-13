#!/usr/bin/env python
"""The desktop check of the annotation world model's port: the laboratory's code and the platform's.

The world model of rung 12c was ported from the laboratory's ``model/world.py``,
``model/fusion.py``, ``model/heads.py``, ``model/sigreg.py``, ``model/targets.py``,
``fit/sampler.py`` and ``fit/world_loop.py`` into ``protea.core.world_model``. On a synthetic
cut (``tests/helpers/world_model_toy.py``: three aspects of thirteen terms, forty proteins,
NOT terms, the binding rule, neighbours with twins) this builds both sides from the same seeds,
on the processor, and checks, each to a gap of exactly 0.0 unless ``--tolerance`` says more:

- **graph operators**: closure, leaves on the condensation, anchor candidates, anchors and
  anchors at a target gap, with the same random keys;
- **calibration**: the Kolmogorov-Smirnov statistic, the mask shares, the partial-knowledge
  gain sizes, the empirical hide table, the deepening gaps and their table, the gain pool, the
  relabel probe and the compensated shares, and the size rate fitted on the grid with the
  simulations of both samplers;
- **examples**: every field but the neighbours' of the training batches of several steps, of
  the fixed validation set and of the application batches (the laboratory's sampler, without
  its neighbours front, with its store replaced by the synthetic cut's tables);
- **model**: every parameter at initialisation (positionally, the names recorded), the
  sequence code, the per-aspect prediction and the slots, every loss and statistic with the
  same draws, and every gradient, with every front the port builds and the centroid and slot
  regulariser arms on; the neighbours front reads the platform's neighbour fields on both
  sides;
- **training**: a staged fit of a few steps per stage under the laboratory's settings (its
  stage criteria and its next stage from the last weights, passed explicitly), its validation
  figures and its final weights;
- **apply**: a bundle of fold models and a full model, each target scored by the
  cross-fitting rule's model, against the laboratory's ``p3_world_predictions``
  (``eval/p3.py``) fed by its own sampler's application batches and models of the same
  weights, with the targets' known and denied terms: the candidates, every pair scored, the
  scores and the rows at the grid floor.

What the port changes by design is not compared, and the record lists it (``not_compared``):
the neighbours' walk and the laboratory's near-identical rule (the platform's lists replace
them), the instant front and the transitions' examples (not ported), the store's state
operator (the platform's t0 rules give the states), the binding terms (the platform truth's:
protein binding and its ancestors) and the top-N cut (the apply keeps every term at or above
the grid floor).

The record goes to ``--out`` as JSON; the exit status is 0 when every gap is within the
tolerance, 1 otherwise. Not a test: the laboratory's package is not in this repository. Export
it at the commit with ``git archive`` (never check it out) and run this with no card visible,
in a unit with a memory cap::

    git -C <lab repository> archive e2ea695 src/sfjepa | tar -x -C <folder>
    CUDA_VISIBLE_DEVICES= python scripts/world_model_port_check.py \\
        --laboratory <folder>/src --laboratory-commit e2ea695 --out port-check.json
"""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import json
import sys
import tempfile
import types
from pathlib import Path

import numpy as np
import scipy.sparse as sp
import torch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from protea.core.count_map.reading import FLOOR_CUT  # noqa: E402
from protea.core.world_model import definitions  # noqa: E402
from protea.core.world_model.apply import (  # noqa: E402
    ASPECTS,
    axis_digest,
    floor_rows,
    read_bundle,
    scored,
    write_bundle,
)
from protea.core.world_model.codecs import TermFrame  # noqa: E402
from protea.core.world_model.examples import calibration  # noqa: E402
from protea.core.world_model.examples.batches import ExampleBuilder, ExampleConfig  # noqa: E402
from protea.core.world_model.examples.graph import GraphTensors  # noqa: E402
from protea.core.world_model.fusion import FusionModel, TokenBatch  # noqa: E402
from protea.core.world_model.network import LossDraws, WorldModel  # noqa: E402
from protea.core.world_model.stages import LABORATORY_CRITERIA, default_stages  # noqa: E402
from protea.core.world_model.train import FitConfig, FitPlan, NullSink, fit  # noqa: E402
from tests.helpers.world_model_toy import (  # noqa: E402
    ToyCut,
    centre_on_the_floor,
    example_inputs,
    toy_cut,
)

#: The laboratory's modules the check reads.
MODULES = (
    "model.fusion",
    "model.world",
    "fit.sampler",
    "fit.world_loop",
    "world.closure",
    "eval.p3",
)
#: The laboratory's front names of the platform's fronts.
FRONT_ALIASES = {v: k for k, v in definitions.LABORATORY_FRONT_NAMES.items()}
#: The laboratory's statistic names, piece by piece, as the platform names them.
STATISTIC_PIECES = (
    ("dec_auc_sib_shuffled", "decoding_sibling_auc_shuffled"),
    ("dec_auc_sib", "decoding_sibling_auc"),
    ("dec_pos", "decoding_positives"),
    ("dec_neg", "decoding_negatives"),
    ("dec_by_", "decoding_loss_"),
    ("dec_n_", "decoding_count_"),
    ("dec_", "decoding_"),
    ("rec_tgt_auc_sib", "reconstruction_target_sibling_auc"),
    ("rec_ctx_auc_sib", "reconstruction_context_sibling_auc"),
    ("rec_tgt_", "reconstruction_target_"),
    ("rec_ctx_", "reconstruction_context_"),
    ("codec_slots_mean_cos", "codec_slots_mean_cosine"),
    ("term_text", "term_code"),
    ("tok_seq_x_cos", "readback_sequence_vector_cosine"),
    ("tok_exp_hoja_e_cos", "readback_experimental_leaves_code_cosine"),
    ("tok_not_e_cos", "readback_denied_terms_code_cosine"),
    ("tok_exp_pool_cos", "readback_experimental_summary_cosine"),
    ("tok_nbr_pool_cos", "readback_neighbours_summary_cosine"),
    ("tok_nbr_x_cos", "readback_neighbours_vector_cosine"),
    ("tok_seq", "readback_sequence"),
    ("tok_exp_hoja", "readback_experimental_leaves"),
    ("tok_exp_pool", "readback_experimental_summary"),
    ("tok_not", "readback_denied_terms"),
    ("tok_nbr", "readback_neighbours"),
)
KIND_PIECES = (
    ("_NK", "_no_knowledge"),
    ("_LK", "_limited_knowledge"),
    ("_PK", "_partial_knowledge"),
)
HOMOLOGY_PIECES = (
    ("_hom_none", "_homology_no_neighbour"),
    ("_hom_lt090", "_homology_below_0_90"),
    ("_hom_090_099", "_homology_0_90_to_0_99"),
    ("_hom_ge099", "_homology_at_least_0_99"),
)
#: What the port changes by design and the check does not compare.
NOT_COMPARED = {
    "neighbour walk": "the platform's ranked lists from the export replace the laboratory's walk "
    "over its banks, its versions table and the shared-reference rule. The laboratory's sampler "
    "runs here without its neighbours front, so the example builder's neighbour fields (the "
    "summaries, vectors, similarities, ranks, near-identical flags and presence) are the "
    "platform's own and are not compared; the trunk's tokens, losses and gradients over them are",
    "near-identical rule": "the laboratory counted a neighbour at cosine >= tau as a twin beside "
    "an equal sequence (sampler rule 4); the platform's twin is an equal sequence md5 only",
    "top-N cut": "the laboratory's ranking kept the top 100 terms per protein and aspect; the "
    "apply keeps every term at or above the grid floor, and the check passes n = every candidate",
    "instant front, transitions": "not ported: the holes arm reads neither",
    "state operator": "the platform's t0 rules give the states; the tables built from them are compared",
    "binding terms": "the laboratory read protein binding and its descendants; the platform's "
    "truth reads protein binding and its ancestors (decided 2026-12-13), and both samplers mask "
    "with the platform's terms and flags",
    "store-backed calibration": "the laboratory read its transitions from its store; the pieces "
    "are compared on the same pseudo-gains",
}


def statistic_name(name: str) -> str:
    """The platform's name of a laboratory statistic."""
    for old, new in STATISTIC_PIECES:
        if name.startswith(old):
            name = new + name[len(old) :]
            break
    for old, new in (*KIND_PIECES, *HOMOLOGY_PIECES):
        name = name.replace(old, new)
    return name.replace("_kind_T", "_kind_transitions")


def load_laboratory(src: Path) -> types.SimpleNamespace:
    sys.path.insert(0, str(src))
    modules = {m.split(".")[-1]: importlib.import_module(f"sfjepa.{m}") for m in MODULES}
    return types.SimpleNamespace(**modules)


def gap(a: object, b: object) -> float:
    """The largest absolute difference (inf on a shape mismatch, 0 for two empty values)."""
    if a is None or b is None:
        return 0.0 if a is None and b is None else float("inf")
    if isinstance(a, list | tuple):
        if len(a) != len(b):
            return float("inf")
        return max([gap(x, y) for x, y in zip(a, b, strict=True)], default=0.0)
    x = torch.as_tensor(np.asarray(a.detach().cpu() if torch.is_tensor(a) else a, dtype=np.float64))
    y = torch.as_tensor(np.asarray(b.detach().cpu() if torch.is_tensor(b) else b, dtype=np.float64))
    if x.numel() == 0 and y.numel() == 0:
        return 0.0
    if x.shape != y.shape:
        return float("inf")
    both_nan = torch.isnan(x) & torch.isnan(y)
    return float(torch.where(both_nan, 0.0, (x - y).abs()).max())


class Record:
    def __init__(self, tolerance: float) -> None:
        self.tolerance, self.checks = tolerance, []

    def add(self, section: str, name: str, value: float) -> None:
        self.checks.append({"section": section, "name": name, "gap": value})

    @property
    def worst(self) -> float:
        return max((c["gap"] for c in self.checks), default=0.0)

    @property
    def ok(self) -> bool:
        return bool(self.checks) and self.worst <= self.tolerance


def check_graph(lab: types.SimpleNamespace, cut: ToyCut, record: Record) -> None:
    mine = GraphTensors.of(cut.graph, "cpu")
    theirs = laboratory_frame(lab, cut)
    rows, terms = (torch.as_tensor(a) for a in cut.closed_pairs)
    m = int(rows.max()) + 1
    record.add(
        "graph",
        "closure",
        gap(mine.propagate_pairs(rows, terms, m), theirs.propagate_pairs(rows, terms, m)),
    )
    closed = mine.propagate_pairs(rows, terms, m)
    record.add("graph", "leaves", gap(mine.leaves(closed), theirs.leaves(closed)))
    leaf_row, leaf_term = mine.leaves(closed).nonzero(as_tuple=True)
    record.add(
        "graph",
        "anchor candidates",
        gap(
            mine.anchor_candidates(leaf_row, leaf_term, closed),
            theirs.anchor_candidates(leaf_row, leaf_term, closed),
        ),
    )
    g1, g2 = torch.Generator().manual_seed(5), torch.Generator().manual_seed(5)
    record.add(
        "graph",
        "anchors",
        gap(
            mine.anchors(leaf_row, leaf_term, closed, g1),
            theirs.anchors(leaf_row, leaf_term, closed, g2),
        ),
    )
    target = torch.arange(len(leaf_term)) % 4 - 1
    g1, g2 = torch.Generator().manual_seed(6), torch.Generator().manual_seed(6)
    depth = lab.sampler.term_depth(types.SimpleNamespace(anc_indptr=cut.graph.ancestor_indptr))
    theirs_gap = lab.sampler.gap_anchors(
        theirs, leaf_row, leaf_term, closed, g2, target, torch.as_tensor(depth)
    )
    record.add(
        "graph",
        "anchors at a gap",
        gap(mine.gap_anchors((leaf_row, leaf_term), closed, g1, target), theirs_gap),
    )


def laboratory_frame(lab: types.SimpleNamespace, cut: ToyCut) -> object:
    g = cut.graph

    def t(a: np.ndarray, dtype: torch.dtype = torch.int64) -> torch.Tensor:
        return torch.as_tensor(np.asarray(a)).to(dtype)

    below_indptr, below_indices = lab.closure._below_arrays(laboratory_dag(cut))
    is_root = np.zeros(g.n, dtype=bool)
    is_root[g.roots] = True
    ancestors = sp.csr_matrix(
        (np.ones(len(g.ancestor_indices), bool), g.ancestor_indices, g.ancestor_indptr)
    )
    descendants = ancestors.T.tocsr()
    return lab.closure.GpuFrame(
        device=torch.device("cpu"),
        n=g.n,
        anc_crow=t(g.ancestor_indptr),
        anc_col=t(g.ancestor_indices),
        desc_crow=t(descendants.indptr),
        desc_col=t(descendants.indices),
        scc=t(g.component),
        cond_crow=t(np.zeros(g.n + 1)),
        cond_col=t(np.zeros(0)),
        roots=t(g.roots),
        remap=t(np.arange(g.n)),
        aspect=t(g.aspect),
        live=t(np.ones(g.n), torch.bool),
        binding=t(g.binding, torch.bool),
        below_crow=t(below_indptr),
        below_col=t(below_indices),
        is_root=t(is_root, torch.bool),
    )


def laboratory_dag(cut: ToyCut) -> types.SimpleNamespace:
    g = cut.graph
    ancestors = sp.csr_matrix(
        (np.ones(len(g.ancestor_indices), bool), g.ancestor_indices, g.ancestor_indptr),
        shape=(g.n, g.n),
    )
    return types.SimpleNamespace(
        n=g.n,
        anc_indptr=np.asarray(g.ancestor_indptr),
        anc_indices=np.asarray(g.ancestor_indices),
        scc=np.asarray(g.component),
        aspect=np.asarray(g.aspect, dtype=np.int64),
        live=np.ones(g.n, dtype=bool),
        anc=lambda: ancestors,
        desc=lambda: ancestors.T.tocsr(),
    )


def configs(fronts: tuple[str, ...], cut: ToyCut) -> dict:
    """Both sides' settings for one set of fronts, every arm on."""
    gains = calibration.gain_categories(
        cut.closed_pairs, cut.earlier_pairs, cut.graph, len(cut.vectors)
    )
    hide = calibration.hide_table_probabilities(
        calibration.hide_table_counts(gains, cut.graph, 0, 8)
    )
    gaps = calibration.anchor_gap_table(calibration.deepening_gaps(gains, cut.graph), 8)
    fusion = definitions.FusionConfig(fronts=fronts, d_in=16, d_z=16, d_head_hidden=32, d_e=8, d=16)
    fusion = dataclasses.replace(fusion, n_blocks=2, n_heads=2, d_ff=32, neighbours_per_aspect=16)
    world = definitions.WorldConfig(
        d=16, k=2, heads=2, set_layers=1, term_edges=64, readback_cap=40
    )
    world = dataclasses.replace(
        world, centroid_loss_weight=0.5, slot_gaussianity_weight=0.1, positives_cap=6
    )
    examples = ExampleConfig(
        batch=8, fronts=fronts, validation_examples=20, relabel_probe=64, seed=3
    )
    examples = dataclasses.replace(
        examples,
        neighbour_depth=16,
        hide_table=(hide, hide, hide),
        hide_table_aspects=(False, True, False),
        anchor_gaps=gaps,
        gain_mix=calibration.GAIN_MIX,
        twin_tokens_in_training="excluded",
    )
    return {"fusion": fusion, "world": world, "examples": examples, "gains": gains}


def laboratory_configs(lab: types.SimpleNamespace, settings: dict, cut: ToyCut) -> dict:
    f, w, e = settings["fusion"], settings["world"], settings["examples"]
    fronts = tuple(FRONT_ALIASES[x] for x in f.fronts)
    fusion = lab.fusion.FusionConfig(
        fusion="sab",
        head="latent",
        fronts=fronts,
        **{
            k: getattr(f, k)
            for k in ("d_in", "d_z", "d_head_hidden", "d_e", "d", "n_blocks", "n_heads", "d_ff")
        },
        **{k: getattr(f, k) for k in ("dropout", "fourier_k", "buckets", "bucketed")},
    )
    names = {
        "positives_cap": "pos_cap",
        "negative_ratio": "neg_ratio",
        "information_floor": "ia_floor",
    }
    names |= {"readback_cap": "tok_cap"} | {v: f"lambda_{k}" for k, v in _loss_fields().items()}
    world = lab.world.WorldConfig(**{names.get(k, k): v for k, v in dataclasses.asdict(w).items()})
    sampler = lab.sampler.SamplerConfig(
        mode="v1",
        batch=e.batch,
        shares=e.shares,
        p_deepen=e.p_deepen,
        lam=e.lam,
        fronts=tuple(x for x in fronts if x != "NBR"),
        ref_exclusion=False,
        n_val_s=e.validation_examples,
        seed=e.seed,
        n_hide_table=e.hide_table,
        hide_table_aspects=e.hide_table_aspects,
        relabel_probe=e.relabel_probe,
        anchor_gaps=e.anchor_gaps,
        pk_gain_mix=e.gain_mix,
        pk_gain_pool=tuple(int(x) for x in cut.gain_pool),
        tau=0.97,
    )
    return {"fusion": fusion, "world": world, "sampler": sampler}


def _loss_fields() -> dict[str, str]:
    return {
        lab_name: definitions.LOSS_WEIGHT_FIELDS[name]
        for lab_name, name in definitions.LABORATORY_LOSS_NAMES.items()
    }


def laboratory_state_table(lab: types.SimpleNamespace, table: object) -> object:
    m = table.m
    empty = torch.zeros(0, dtype=torch.int64)
    return lab.sampler.StateTable(
        pid=torch.arange(m),
        bit=torch.zeros(m, dtype=torch.int64),
        closed_crow=table.closed_crow,
        closed_col=table.closed_col,
        neg_crow=table.negated_crow,
        neg_col=table.negated_col,
        leaf_crow=table.leaf_crow,
        leaf_col=table.leaf_col,
        leaf_cls=table.leaf_class,
        not_crow=table.denial_crow,
        not_col=table.denial_col,
        fact_crow=torch.zeros(m + 1, dtype=torch.int64),
        fact_gid=empty,
        fact_rid=empty,
        fact_not=torch.zeros(0, dtype=torch.bool),
        union_f=table.binding_only_function,
        n_nonroot=table.nonroot_counts,
        n_leaves=table.leaf_counts,
    )


def _laboratory_host(cut_release: int) -> types.SimpleNamespace:
    frame = types.SimpleNamespace(
        targets=[], channel="synthetic", ontology=types.SimpleNamespace(snapshot_id="toy")
    )
    return types.SimpleNamespace(
        r=cut_release,
        max_release_read=cut_release,
        transitions=[],
        states=[],
        banks=[],
        frame=frame,
        info={"world_build_id": "toy", "world_manifest_sha256": None, "ia_set": None},
        check_cut=lambda: None,
        manifest=lambda: {"toy": True},
    )


def laboratory_sampler(
    lab: types.SimpleNamespace, inputs: object, cfg: object, cut: ToyCut
) -> object:
    """The laboratory's v1 sampler on the synthetic cut's tables (its store replaced)."""
    s = object.__new__(lab.sampler.GpuSampler)
    device = torch.device("cpu")
    s.cfg, s.partition, s.r, s.bit, s.device, s.legacy = cfg, "fit", 211, 0, device, False
    s.frame, s.n_gid, s.policy = (
        laboratory_frame(lab, cut),
        cut.graph.n,
        lab.sampler.StatePolicy.v1(),
    )
    information = torch.as_tensor(cut.frame.information)
    s.world = types.SimpleNamespace(
        r=211,
        vectors=inputs.vectors,
        emb_row=torch.arange(len(cut.vectors)),
        ia=information,
        E=torch.as_tensor(cut.frame.codes),
    )
    s.host = _laboratory_host(211)
    s.shares = s.draw_shares = torch.tensor(cfg.shares, dtype=torch.float64)
    s.lam = torch.tensor(cfg.lam, dtype=torch.float32)
    s.caps = torch.tensor(cfg.leaf_caps, dtype=torch.int64)
    s.cap_off = torch.tensor(
        [0, cfg.leaf_caps[0], cfg.leaf_caps[0] + cfg.leaf_caps[1]], dtype=torch.int64
    )
    s.counters, s.table_t, s.tau, s.tau_star, s.tau_override = {}, None, 0.97, 0.97, False
    s.hide_aspects = torch.tensor(cfg.hide_table_aspects, dtype=torch.bool)
    s.hide_cdf = torch.cumsum(torch.tensor(cfg.n_hide_table, dtype=torch.float64), 2)
    # the anchor-gap tables as the laboratory's constructor computes them
    cdf = torch.cumsum(torch.tensor(cfg.anchor_gaps, dtype=torch.float64), 1)
    s.gap_on = cdf[:, -1] > 0
    s.gap_cdf = torch.where(
        s.gap_on[:, None], cdf / cdf[:, -1:].clamp_min(1e-300), torch.zeros_like(cdf)
    )
    s.depth = s.frame.anc_crow[1:] - s.frame.anc_crow[:-1] - 1
    s.table_s = laboratory_state_table(lab, inputs.table)
    _laboratory_eligibility(lab, s, inputs, cut)
    return s


def _laboratory_eligibility(
    lab: types.SimpleNamespace, s: object, inputs: object, cut: ToyCut
) -> None:
    """The tail of the laboratory's ``_init_v1``: eligibility, the gain pool, the relabel probe."""
    nonroot, leaves = s.table_s.n_nonroot.numpy(), s.table_s.n_leaves.numpy()
    annotated = nonroot > 0
    pk_ok = annotated & ((leaves >= 2) | (nonroot >= 2))
    eligible = {"NK": annotated.any(1), "LK": annotated.sum(1) >= 2, "PK": pk_ok.any(1)}
    s.elig, s.elig_pk_aspect, ok_part = {}, {}, {}
    for part, mine in (("fit", "fit"), ("val", "validation")):
        ok = np.zeros(len(annotated), dtype=bool)
        ok[cut.partitions[mine]] = True
        ok = ok_part[part] = ok & annotated.any(1)
        s.elig[part] = [
            lab.sampler._t(np.flatnonzero(ok & eligible[k]), s.device) for k in ("NK", "LK", "PK")
        ]
        s.elig_pk_aspect[part] = [
            lab.sampler._t(np.flatnonzero(ok & pk_ok[:, a]), s.device) for a in range(3)
        ]
    s.pk_mix = {"fit": 0.0, "val": 0.0}
    s._init_pk_gain(np.arange(len(annotated), dtype=np.int64), ok_part, pk_ok)
    s.relabel_rate = s.probe_relabel(s.cfg.relabel_probe)
    s_nk, s_lk, s_pk = s.cfg.shares
    q_pk = s_pk / max(1e-12, 1.0 - s.relabel_rate)
    q_lk = max(0.0, s_lk - s.relabel_rate * q_pk)
    draw = torch.tensor([s_nk, q_lk, q_pk], dtype=torch.float64)
    s.draw_shares = draw / draw.sum()


def laboratory_batch(lab: types.SimpleNamespace, b: TokenBatch) -> object:
    zeros = torch.zeros(b.size)
    return lab.fusion.TokenBatch(
        x=b.sequence_vectors,
        ctx_row=b.context_rows,
        ctx_col=b.context_terms,
        union_f=b.binding_only_function,
        leaf_gid=b.leaf_terms,
        leaf_cls=b.leaf_classes,
        not_gid=b.denial_terms,
        nbr_pool=b.neighbour_summaries,
        nbr_pool_ok=b.neighbour_summary_valid,
        nbr_x=b.neighbour_vectors,
        nbr_u=b.neighbour_similarity,
        nbr_rank=b.neighbour_ranks,
        nbr_near=b.neighbour_near_identical,
        nbr_mask=b.neighbour_present,
        task=zeros.long(),
        dt_days=zeros,
        state=b.query_states,
        status=b.front_status,
        tgt_row=b.target_rows,
        tgt_col=b.target_terms,
        den_row=b.negated_rows,
        den_col=b.negated_terms,
        kind=b.kind,
        pid=b.proteins,
    )


BATCH_FIELDS = (
    ("sequence_vectors", "x"),
    ("context_rows", "ctx_row"),
    ("context_terms", "ctx_col"),
    ("binding_only_function", "union_f"),
    ("leaf_terms", "leaf_gid"),
    ("leaf_classes", "leaf_cls"),
    ("denial_terms", "not_gid"),
    ("query_states", "state"),
    ("front_status", "status"),
    ("target_rows", "tgt_row"),
    ("target_terms", "tgt_col"),
    ("negated_rows", "den_row"),
    ("negated_terms", "den_col"),
    ("kind", "kind"),
    ("proteins", "pid"),
)


def batch_gap(mine: TokenBatch, theirs: object) -> float:
    return max(gap(getattr(mine, a), getattr(theirs, b)) for a, b in BATCH_FIELDS)


def check_examples(
    lab: types.SimpleNamespace, builder: ExampleBuilder, sampler: object, record: Record
) -> None:
    record.add("examples", "relabel rate", abs(builder.relabel_rate - sampler.relabel_rate))
    record.add("examples", "compensated shares", gap(builder.draw_shares, sampler.draw_shares))
    for step in range(6):
        record.add(
            "examples",
            f"training batch {step}",
            batch_gap(builder.batch(step), sampler.batch(step)),
        )
    mine, theirs = builder.validation("validation"), sampler.validation("val")
    record.add("examples", "validation batches", float(len(mine) != len(theirs)))
    for i in range(len(mine)):
        record.add("examples", f"validation batch {i}", batch_gap(mine[i], theirs[i]))
    rows = np.asarray([0, 3, 17, 31, 39], dtype=np.int64)
    mine_app = next(builder.application_batches(rows, size=len(rows)))
    theirs_app = sampler._full_batch(
        sampler.table_s,
        torch.as_tensor(rows),
        kind=None,
        task=0,
        dt=torch.zeros(len(rows)),
        nbr_task="inference",
        gen=None,
        train=False,
        state=None,
        tgt=None,
        origin=None,
    )
    record.add("examples", "application batch", batch_gap(mine_app, theirs_app))


def laboratory_deltas(lab: types.SimpleNamespace, gains: calibration.PseudoGains, n: int) -> object:
    """The laboratory's real partial-knowledge deltas, made of the same pseudo-gains."""
    pool = gains.pool()
    local = np.full(len(gains.category), -1, dtype=np.int64)
    local[pool] = np.arange(len(pool))

    def matrix(pairs: tuple[np.ndarray, np.ndarray]) -> sp.csr_matrix:
        rows, terms = pairs
        data = np.ones(len(rows), dtype=bool)
        return lab.closure.as_bool_csr(
            sp.csr_matrix((data, (local[rows], terms)), shape=(len(pool), n))
        )

    return lab.sampler.PkDeltas(
        used=[(0, 1)],
        skipped=[],
        single_dag=True,
        known=[matrix(gains.known)],
        gain=[matrix(gains.gain)],
        pids=[pool],
        source={"0-1": "targets"},
    )


def check_calibration(
    lab: types.SimpleNamespace,
    sides: tuple[ExampleBuilder, object],
    cut: ToyCut,
    gains: object,
    record: Record,
) -> None:
    builder, sampler = sides
    rng = np.random.default_rng(9)
    a, b = rng.integers(0, 6, 50), rng.integers(0, 6, 70)
    record.add(
        "calibration",
        "Kolmogorov-Smirnov",
        abs(calibration.ks_statistic(a, b) - lab.sampler.ks_statistic(a, b)),
    )
    counts = [gains.counts(), (3, 1, 7)]
    record.add(
        "calibration",
        "mask shares",
        gap(calibration.mask_shares(counts), lab.sampler.mask_shares(counts)),
    )
    deltas = laboratory_deltas(lab, gains, cut.graph.n)
    frame = types.SimpleNamespace(dag=laboratory_dag(cut), roots=np.asarray(cut.graph.roots))
    for aspect in range(3):
        sizes = gains.partial_sizes(aspect, cut.graph.aspect)
        theirs = lab.sampler.real_pk_sizes(
            deltas, aspect, np.asarray(cut.graph.aspect, dtype=np.int64)
        )
        record.add("calibration", f"gain sizes, aspect {aspect}", gap(sizes, theirs))
        table = calibration.hide_table_counts(gains, cut.graph, aspect, 8)
        record.add(
            "calibration",
            f"hide table, aspect {aspect}",
            gap(table, lab.sampler.empirical_hide_table(deltas, frame, aspect, 8)),
        )
        record.add(
            "calibration",
            f"hide probabilities, aspect {aspect}",
            gap(
                calibration.hide_table_probabilities(table),
                lab.sampler.hide_table_probabilities(table),
            ),
        )
        curves = ({}, {})
        grid = calibration.LAMBDA_GRID[:9]
        mine = calibration.fit_lambda(
            lambda lam, a=aspect: builder.simulate_partial_sizes(a, lam, 96, 0),
            sizes,
            grid,
            curves[0],
        )
        theirs = lab.sampler.fit_lambda(
            lambda lam, a=aspect: sampler.simulate_pk(a, lam, 96, 0), sizes, grid, curves[1]
        )
        record.add("calibration", f"size rate, aspect {aspect}", gap(mine, theirs))
        record.add(
            "calibration",
            f"size rate curve, aspect {aspect}",
            gap(list(curves[0].values()), list(curves[1].values())),
        )
    events = lab.sampler.deepening_events(None, [(0, 1)], frame, types.SimpleNamespace(r=1), deltas)
    mine = np.stack(calibration.deepening_gaps(gains, cut.graph)).T
    theirs = np.stack([events.aspect, events.gap, events.weight]).T
    record.add(
        "calibration",
        "deepening gaps",
        gap(mine[np.lexsort(mine.T[::-1])], theirs[np.lexsort(theirs.T[::-1])]),
    )
    record.add(
        "calibration",
        "anchor gap table",
        gap(
            calibration.anchor_gap_table(calibration.deepening_gaps(gains, cut.graph), 8),
            lab.sampler.anchor_gap_table(events, 8),
        ),
    )
    record.add("calibration", "gain pool", gap(gains.pool(), lab.sampler.real_gain_pool(deltas)[0]))


def laboratory_term_frame(lab: types.SimpleNamespace, frame: TermFrame) -> object:
    return lab.world.TermFrame(
        np.asarray(frame.codes, np.float32),
        np.asarray(frame.information, np.float32),
        np.asarray(frame.parent_indptr),
        np.asarray(frame.parent_indices),
        np.asarray(frame.aspect),
        np.asarray(frame.live, bool),
        np.asarray(frame.roots),
    )


def build_models(lab: types.SimpleNamespace, cut: ToyCut, settings: dict, theirs: dict) -> tuple:
    codes, information = torch.as_tensor(cut.frame.codes), torch.as_tensor(cut.frame.information)
    torch.manual_seed(11)
    laboratory = lab.world.WorldModel(
        lab.fusion.FusionModel(theirs["fusion"], codes.clone(), information.clone()),
        laboratory_term_frame(lab, cut.frame),
        theirs["world"],
    )
    torch.manual_seed(11)
    platform = WorldModel(
        FusionModel(settings["fusion"], codes.clone(), information.clone()),
        cut.frame,
        settings["world"],
    )
    return platform, laboratory


def _losses_gap(
    parts: tuple[dict, dict], stats: tuple[dict, dict], record: Record, step: int
) -> None:
    mine_parts, lab_parts = parts
    names = definitions.LABORATORY_LOSS_NAMES
    translated = {names[k]: v for k, v in lab_parts.items()}
    record.add("model", f"loss names, batch {step}", float(set(translated) != set(mine_parts)))
    for k in sorted(set(translated) & set(mine_parts)):
        record.add("model", f"loss {k}, batch {step}", gap(mine_parts[k], translated[k]))
    mine_stats, lab_stats = stats
    translated = {statistic_name(k): v for k, v in lab_stats.items()}
    record.add("model", f"statistic names, batch {step}", float(set(translated) != set(mine_stats)))
    common = sorted(set(translated) & set(mine_stats))
    record.add(
        "model", f"statistics, batch {step}", max(gap(mine_stats[k], translated[k]) for k in common)
    )


def check_model(lab: types.SimpleNamespace, cut: ToyCut, record: Record) -> list[list[str]]:
    settings = configs(definitions.FRONTS, cut)
    theirs = laboratory_configs(lab, settings, cut)
    platform, laboratory = build_models(lab, cut, settings, theirs)
    mine_state, lab_state = (
        list(platform.state_dict().items()),
        list(laboratory.state_dict().items()),
    )
    record.add("model", "parameter tensors", float(len(mine_state) != len(lab_state)))
    record.add(
        "model",
        "parameters at initialisation",
        max(gap(x, y) for (_, x), (_, y) in zip(mine_state, lab_state, strict=False)),
    )
    builder = ExampleBuilder(example_inputs(cut, neighbours=True), settings["examples"], cut=211)
    use = ("centroid", "decoding", "latent", "reconstruction", "term_codec", "readback")
    lab_use = ("centroid", "dec", "lat", "rec", "term", "tok")
    for step in range(3):
        batch = builder.batch(step)
        lab_batch = laboratory_batch(lab, batch)
        torch.manual_seed(100 + step)
        lab_out = laboratory(lab_batch)
        torch.manual_seed(100 + step)
        out = platform(batch)
        record.add("model", f"sequence code, batch {step}", gap(out.fusion.z, lab_out.fusion.z))
        record.add(
            "model", f"prediction, batch {step}", gap(out.fusion.y_hat, lab_out.fusion.y_hat)
        )
        record.add("model", f"slots, batch {step}", gap(out.slots, lab_out.slots))
        g1, g2 = torch.Generator().manual_seed(step), torch.Generator().manual_seed(step)
        lab_parts, lab_stats = laboratory.losses(
            lab_batch, lab_out, use=lab_use, gen=g2, step=step, diagnostics=True
        )
        parts, stats = platform.losses(batch, out, LossDraws(use, g1, step, True))
        _losses_gap((parts, lab_parts), (stats, lab_stats), record, step)
        platform.zero_grad(set_to_none=True)
        laboratory.zero_grad(set_to_none=True)
        platform.total(parts).backward()
        laboratory.total(lab_parts).backward()
        grads = [
            gap(p.grad, q.grad) if (p.grad is not None or q.grad is not None) else 0.0
            for p, q in zip(platform.parameters(), laboratory.parameters(), strict=True)
        ]
        record.add("model", f"gradients, batch {step}", max(grads))
    return [[a, b] for (a, _), (b, _) in zip(mine_state, lab_state, strict=False)]


VALIDATION_NAMES = {
    "rankme_z": "effective_rank_z",
    "rankme_slots": "effective_rank_slots",
    "mean_cos_slots": "slots_mean_cosine",
}


def _validation_name(name: str) -> str:
    name = name.removeprefix("val_")
    if name in VALIDATION_NAMES:
        return VALIDATION_NAMES[name]
    return definitions.LABORATORY_LOSS_NAMES.get(name, statistic_name(name))


def check_training(lab: types.SimpleNamespace, cut: ToyCut, record: Record, scratch: Path) -> None:
    settings = configs(definitions.FRONTS[:4], cut)
    theirs = laboratory_configs(lab, settings, cut)
    inputs = example_inputs(cut)
    builder = ExampleBuilder(inputs, settings["examples"], cut=211)
    sampler = laboratory_sampler(lab, inputs, theirs["sampler"], cut)
    platform, laboratory = build_models(lab, cut, settings, theirs)
    quiet = types.SimpleNamespace(log_params=lambda *a, **k: None, log_metrics=lambda *a, **k: None)
    quiet.log_artifact = lambda *a, **k: None
    lab_config = lab.world_loop.WorldFitConfig(
        batch=8, val_every=2, log_every=1, ckpt_every=2, bf16=False, seed=3
    )
    lab_stages = lab.world_loop.default_stages(
        {"terms": 3, "sets": 3, "masked": 4, "transitions": 4}
    )
    torch.manual_seed(21)
    lab_summary = lab.world_loop.world_fit(
        laboratory,
        lab_stages,
        lambda stage: sampler,
        sampler.validation("val"),
        lab_config,
        quiet,
        scratch / "laboratory",
    )
    torch.manual_seed(21)
    # The laboratory's settings, explicitly: its stage criteria, and each stage from the
    # previous stage's last weights (the platform's defaults follow block design 3.4).
    plan = FitPlan(
        default_stages(
            {"terms": 3, "sets": 3, "masked": 4, "masked_continued": 4},
            criteria=LABORATORY_CRITERIA,
        ),
        builder,
        builder.validation("validation"),
        211,
    )
    config = FitConfig(
        batch=8,
        validate_every=2,
        log_every=1,
        checkpoint_every=2,
        bf16=False,
        seed=3,
        continue_from_choice=False,
    )
    summary = fit(platform, plan, config, NullSink(), scratch / "platform")
    final = zip(platform.state_dict().values(), laboratory.state_dict().values(), strict=True)
    record.add("training", "final weights", max(gap(x, y) for x, y in final))
    record.add("training", "validations", float(len(summary["log"]) != len(lab_summary["log"])))
    for mine, ours in zip(summary["log"], lab_summary["log"], strict=False):
        translated = {
            _validation_name(k): v
            for k, v in ours.items()
            if k not in ("stage", "stage_step", "step")
        }
        common = sorted(set(translated) & set(mine) - {"stage", "stage_step", "step"})
        record.add(
            "training",
            f"validation at step {mine['step']}",
            max(gap(mine[k], translated[k]) for k in common),
        )


#: The members of the apply's bundle, with their folds; every other target goes to the full model.
APPLY_MEMBERS = {"P000": 0, "P001": 1, "P004": 0, "P009": 1, "P013": 0}


def _state_rows(indptr: np.ndarray, indices: np.ndarray, rows: np.ndarray, n: int) -> sp.csr_matrix:
    """(len(rows), n) bool: the given rows of a state table's CSR array."""
    starts, ends = indptr[rows], indptr[rows + 1]
    flat = np.concatenate([indices[a:b] for a, b in zip(starts, ends, strict=True)])
    counts = (ends - starts).astype(np.int64)
    out = sp.csr_matrix(
        (np.ones(len(flat), dtype=bool), flat, np.concatenate([[0], np.cumsum(counts)])),
        shape=(len(rows), n),
    )
    out.sum_duplicates()
    return out


def _apply_models(
    lab: types.SimpleNamespace, cut: ToyCut, settings: dict, theirs: dict, builder: ExampleBuilder
) -> tuple:
    """The bundle's models, their scores centred on the grid floor, and the laboratory's of the
    same weights (copied positionally)."""
    codes, information = torch.as_tensor(cut.frame.codes), torch.as_tensor(cut.frame.information)
    mine, laboratory = {}, {}
    for seed, name in enumerate(("fold-0", "fold-1", "full")):
        torch.manual_seed(40 + seed)
        model = WorldModel(
            FusionModel(settings["fusion"], codes.clone(), information.clone()),
            cut.frame,
            settings["world"],
        )
        centre_on_the_floor(model, builder)
        twin = lab.world.WorldModel(
            lab.fusion.FusionModel(theirs["fusion"], codes.clone(), information.clone()),
            laboratory_term_frame(lab, cut.frame),
            theirs["world"],
        )
        names = list(twin.state_dict())
        twin.load_state_dict(dict(zip(names, model.state_dict().values(), strict=True)))
        mine[name], laboratory[name] = model, twin.eval()
    return mine, laboratory


def check_apply(
    lab: types.SimpleNamespace, cut: ToyCut, record: Record, scratch: Path
) -> dict[str, object]:
    """The apply against the laboratory's ``p3_world_predictions``; returns the toy's counts."""
    settings = configs(definitions.FRONTS[:4], cut)
    theirs = laboratory_configs(lab, settings, cut)
    inputs = example_inputs(cut)
    sampler = laboratory_sampler(lab, inputs, theirs["sampler"], cut)
    centring = ExampleBuilder(inputs, settings["examples"], cut=211)
    models, laboratory_models = _apply_models(lab, cut, settings, theirs, centring)
    go_ids = [f"GO:{i:07d}" for i in range(cut.graph.n)]
    document = {
        "axis_sha256": axis_digest(go_ids),
        "roots": [int(r) for r in cut.graph.roots],
        "examples": dataclasses.asdict(settings["examples"]),
    }
    write_bundle(scratch / "bundle", models, APPLY_MEMBERS, document)
    bundle = read_bundle(scratch / "bundle", cut.frame, go_ids)
    builder = ExampleBuilder(inputs, bundle.example_configuration(), cut=211)
    accessions = [f"P{i:03d}" for i in range(len(cut.vectors))]
    candidates = bundle.candidates()
    their_candidates = lab.p3.candidates(cut.frame.live, cut.graph.aspect, cut.graph.roots, None)
    record.add("apply", "candidates", gap(candidates, their_candidates))
    every, n, s = max(len(c) for c in candidates), cut.graph.n, cut.states
    theirs_scored: dict[tuple[str, str, str], float] = {}
    unmasked: dict[tuple[str, str, str], float] = {}
    for name in sorted({bundle.model_of(a) for a in accessions}):
        rows = np.asarray([i for i, a in enumerate(accessions) if bundle.model_of(a) == name])
        batch = sampler._full_batch(
            sampler.table_s,
            torch.as_tensor(rows),
            kind=None,
            task=0,
            dt=torch.zeros(len(rows)),
            nbr_task="inference",
            gen=None,
            train=False,
            state=None,
            tgt=None,
            origin=None,
        )
        model = laboratory_models[name]
        with torch.no_grad():
            slots, queries = model(batch).slots, model.query_vectors()
        known_rows = _state_rows(s.closed_indptr, s.closed_indices, rows, n)
        denied_rows = _state_rows(s.negated_indptr, s.negated_indices, rows, n)
        names = [accessions[i] for i in rows]
        for masks, into in (((known_rows, denied_rows), theirs_scored), ((None, None), unmasked)):
            frame = lab.p3.p3_world_predictions(
                names,
                slots,
                queries,
                model.sets.block,
                np.asarray(go_ids),
                their_candidates,
                *masks,
                n=every,
            )
            columns = (frame["protein"], frame["go_id"], frame["aspect"], frame["score"])
            for p, g, a, x in zip(*columns, strict=True):
                into[(str(p), str(g), str(a))] = float(x)
    mine_scored = {}
    for accession, _, per_aspect in scored(bundle, builder, accessions):
        for a, row in enumerate(per_aspect):
            for j in np.flatnonzero(np.isfinite(row) & (row > 0)):
                key = (accession, go_ids[int(candidates[a][j])], ASPECTS[a])
                mine_scored[key] = float(row[j])
    record.add("apply", "pairs scored", float(len(set(mine_scored) ^ set(theirs_scored))))
    common = set(mine_scored) & set(theirs_scored)
    record.add(
        "apply",
        "scores",
        max((abs(mine_scored[k] - theirs_scored[k]) for k in common), default=0.0),
    )
    floor = {(a, g, x) for a, g, x, _, _ in floor_rows(bundle, builder, accessions)}
    theirs_floor = {k for k, v in theirs_scored.items() if v >= FLOOR_CUT}
    record.add("apply", "rows at the grid floor", float(len(floor ^ theirs_floor)))
    row_of, term_of = {a: i for i, a in enumerate(accessions)}, {g: i for i, g in enumerate(go_ids)}
    masked = [
        (row_of[a], term_of[g], k) for k in set(unmasked) - set(theirs_scored) for a, g, _ in [k]
    ]
    known = _pairs_of(s.closed_indptr, s.closed_indices)
    denied = _pairs_of(s.negated_indptr, s.negated_indices)
    return {
        "targets": len(accessions),
        "models": {m: [bundle.model_of(a) for a in accessions].count(m) for m in bundle.models},
        "candidate_pairs": len(accessions) * sum(len(c) for c in candidates),
        "known_pairs_out": sum((r, t) in known for r, t, _ in masked),
        "denied_pairs_out": sum((r, t) in denied for r, t, _ in masked),
        "pairs_out_at_or_above_the_floor_unmasked": sum(
            unmasked[k] >= FLOOR_CUT for *_, k in masked
        ),
        "pairs_scored": len(theirs_scored),
        "rows_at_the_grid_floor": len(floor),
    }


def _pairs_of(indptr: np.ndarray, indices: np.ndarray) -> set[tuple[int, int]]:
    """The (row, term) pairs of a state table's CSR array."""
    rows = np.repeat(np.arange(len(indptr) - 1), np.diff(indptr))
    return set(zip(rows.tolist(), np.asarray(indices).tolist(), strict=True))


def _revision() -> str:
    import subprocess

    done = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=False
    )
    return done.stdout.strip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--laboratory", type=Path, required=True, help="the exported package's src folder"
    )
    parser.add_argument("--laboratory-commit", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--tolerance", type=float, default=0.0)
    args = parser.parse_args(argv)
    torch.use_deterministic_algorithms(True)
    lab = load_laboratory(args.laboratory)
    cut = toy_cut()
    record = Record(args.tolerance)
    check_graph(lab, cut, record)
    settings = configs(definitions.FRONTS[:4], cut)
    theirs = laboratory_configs(lab, settings, cut)
    inputs = example_inputs(cut)
    builder = ExampleBuilder(inputs, settings["examples"], cut=211)
    sampler = laboratory_sampler(lab, inputs, theirs["sampler"], cut)
    check_calibration(lab, (builder, sampler), cut, settings["gains"], record)
    check_examples(lab, builder, sampler, record)
    names = check_model(lab, cut, record)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.out.parent) as scratch:
        check_training(lab, cut, record, Path(scratch))
        apply_counts = check_apply(lab, cut, record, Path(scratch))
    result = {
        "laboratory_commit": args.laboratory_commit,
        "platform_revision": _revision(),
        "tolerance": args.tolerance,
        "worst_gap": record.worst,
        "ok": record.ok,
        "checks": record.checks,
        "not_compared": NOT_COMPARED,
        "apply": apply_counts,
        "parameter_names": names,
        "torch": torch.__version__,
        "numpy": np.__version__,
    }
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    failing = [c for c in record.checks if not c["gap"] <= args.tolerance]
    print(
        f"{len(record.checks)} checks, worst gap {record.worst}, {len(failing)} above {args.tolerance}"
    )
    for c in failing:
        print(f"  {c['section']}: {c['name']}: {c['gap']}")
    return 0 if record.ok else 1


if __name__ == "__main__":
    sys.exit(main())
