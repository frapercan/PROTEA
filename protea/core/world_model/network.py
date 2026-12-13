"""The annotation world model: the trunk, the codecs, the slot head, the read-back probe, the losses.

Ported from the laboratory's ``model/world.py`` (sf-jepa ``e2ea695``), components C10 and C13
and the losses L1 to L7, with the same random draws in the same order, so a port check finds
every difference at 0.0:

- :class:`WorldHead` (C10): the trunk's per-aspect output y_hat (B, 3, d_e) becomes the
  predicted slots (B, 3, K, d);
- :class:`ReadbackProbe` (C13): small linear decoders read every input token back to the
  evidence it was built from (the sequence vector, a term's code, evidence class and
  information, the pooled context, a neighbour's four summands apart);
- :class:`WorldModel`: the trunk plus the term codec, the set codec, the slot head and the
  probe; :meth:`WorldModel.losses` returns each active loss unweighted with its statistics:

  - ``centroid`` (L1, weight 0 by default): the cosine distance to the information centroid
    of the hidden terms;
  - ``decoding`` (L2): the predicted slots decode the hidden terms as positives (weighted by
    information + ``information_floor``, mean 1) against ``negative_ratio`` negatives per
    positive from its aspect, ``sibling_share`` of them among the children of one of its
    parents; the visible context, the hidden terms and the denied terms are never negatives;
  - ``latent`` (L3): Chamfer cosine between the predicted slots and the codec's slots of the
    hidden terms (stop gradient), the latent prediction;
  - ``reconstruction`` (L4): the codec reconstructs the hidden set and the visible context
    from their own slots;
  - ``term_codec`` (L5): :meth:`~protea.core.world_model.codecs.TermCodec.loss`;
  - ``slot_gaussianity`` (L6, weight 0 by default): the sliced Gaussianity regulariser on
    each example's predicted slots;
  - ``readback`` (L7): the probe's reconstruction of the input tokens.

Scores are the sigmoid of the decoder's logits (:meth:`WorldModel.score_pairs`,
:meth:`WorldModel.query_vectors` with :meth:`~protea.core.world_model.codecs.SetCodec.block`).
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import torch
import torch.nn.functional as F
from torch import nn

from protea.core.world_model.codecs import (
    N_ASPECTS,
    SetCodec,
    TermCodec,
    TermFrame,
    cap_per_group,
    flat_pairs,
    padded_sets,
)
from protea.core.world_model.definitions import LOSSES, WorldConfig
from protea.core.world_model.fusion import (
    EVIDENCE_CLASSES,
    LIMITED_KNOWLEDGE,
    NO_KNOWLEDGE,
    PARTIAL_KNOWLEDGE,
    FrontInputs,
    FusionModel,
    FusionOutput,
    TokenBatch,
    front_slots,
)
from protea.core.world_model.losses import (
    GAUSSIANITY_CHUNK,
    centroid_loss,
    chamfer_distance,
    cosine_loss,
    information_pool,
    mann_whitney_auc,
    sliced_gaussianity,
)

#: The example kinds, by name, for the statistics per kind.
KIND_NAMES: tuple[tuple[str, int], ...] = (
    ("no_knowledge", NO_KNOWLEDGE),
    ("limited_knowledge", LIMITED_KNOWLEDGE),
    ("partial_knowledge", PARTIAL_KNOWLEDGE),
)
#: The strata of the closest neighbour's cosine, and of the sequence length.
HOMOLOGY_STRATA = ("no_neighbour", "below_0_90", "0_90_to_0_99", "at_least_0_99")
LENGTH_STRATA = ("below_200", "200_to_500", "500_to_1000", "above_1000")


class WorldHead(nn.Module):
    """C10: the trunk's output y_hat (B, 3, d_y) to the predicted slots (B, 3, K, d)."""

    def __init__(self, d_y: int, cfg: WorldConfig) -> None:
        super().__init__()
        self.cfg = cfg
        self.proj = nn.Sequential(nn.LayerNorm(d_y), nn.Linear(d_y, cfg.k * cfg.d))
        self.norm = nn.LayerNorm(cfg.d)

    def forward(self, y_hat: torch.Tensor) -> torch.Tensor:
        b, a, _ = y_hat.shape
        return self.norm(self.proj(y_hat.float()).view(b, a, self.cfg.k, self.cfg.d))


class ReadbackProbe(nn.Module):
    """C13: every input token read back to what it was built from, per front (L7).

    Tokens are recomputed with the trunk's own token encoder, at most ``cap`` per front and step.
    """

    def __init__(self, fusion: FusionModel) -> None:
        super().__init__()
        cfg = fusion.cfg
        d, d_e, fronts = cfg.d, cfg.d_e, set(cfg.fronts)
        self.fronts = tuple(
            f
            for f in (
                "sequence",
                "experimental_leaves",
                "experimental_summary",
                "denied_terms",
                "neighbours",
            )
            if f in fronts
        )
        self.sequence_vector = nn.Linear(d, cfg.d_in)
        if fronts & {"experimental_leaves", "denied_terms"}:
            self.term_code = nn.Linear(d, d_e)
        if fronts & {"experimental_summary", "neighbours"}:
            self.summary_code = nn.Linear(d, d_e)
        if "experimental_leaves" in fronts:
            self.evidence_class = nn.Linear(d, EVIDENCE_CLASSES)
            self.information = nn.Linear(d, 1)
        if "neighbours" in fronts:
            self.neighbour_vector = nn.Linear(d, cfg.d_in)
            self.similarity = nn.Linear(d, 1)
            self.near_identical = nn.Linear(d, 1)

    def _parts(
        self,
        front: str,
        inputs: FrontInputs,
        slots: tuple[torch.Tensor, torch.Tensor],
        token: torch.Tensor,
    ) -> tuple[list[torch.Tensor], dict[str, torch.Tensor]]:
        batch, (r, s) = inputs.batch, slots
        if front == "sequence":
            loss, cos = cosine_loss(self.sequence_vector(token), batch.sequence_vectors[r])
            return [loss], {"readback_sequence_vector_cosine": cos}
        if front in ("experimental_leaves", "denied_terms"):
            terms = (batch.leaf_terms if front == "experimental_leaves" else batch.denial_terms)[
                r, s
            ]
            loss, cos = cosine_loss(self.term_code(token), inputs.codes[terms])
            parts = [loss]
            if front == "experimental_leaves":
                parts.append(F.cross_entropy(self.evidence_class(token), batch.leaf_classes[r, s]))
                parts.append(
                    F.mse_loss(
                        self.information(token)[:, 0],
                        torch.log1p(inputs.information[terms].float()),
                    )
                )
            return parts, {f"readback_{front}_code_cosine": cos}
        if front == "experimental_summary":
            pooled = [
                information_pool(
                    inputs.codes,
                    inputs.information,
                    batch.context_rows[a],
                    batch.context_terms[a],
                    batch.size,
                )[0]
                for a in range(N_ASPECTS)
            ]
            loss, cos = cosine_loss(self.summary_code(token), torch.stack(pooled, 1)[r, s])
            return [loss], {"readback_experimental_summary_cosine": cos}
        return self._neighbour_parts(batch, slots, token)

    def _neighbour_parts(
        self, batch: TokenBatch, slots: tuple[torch.Tensor, torch.Tensor], token: torch.Tensor
    ) -> tuple[list[torch.Tensor], dict[str, torch.Tensor]]:
        r, s = slots
        ok = batch.neighbour_summary_valid[r, s].bool()
        summary = batch.neighbour_summaries[r, s].float()
        target = torch.where(ok[:, None], summary, torch.zeros_like(summary))
        loss, cos = cosine_loss(self.summary_code(token), target)
        loss_x, cos_x = cosine_loss(self.neighbour_vector(token), batch.neighbour_vectors[r, s])
        parts = [
            loss,
            loss_x,
            F.mse_loss(self.similarity(token)[:, 0], batch.neighbour_similarity[r, s].float() / 10),
            F.binary_cross_entropy_with_logits(
                self.near_identical(token)[:, 0], batch.neighbour_near_identical[r, s].float()
            ),
        ]
        stats = {
            "readback_neighbours_summary_cosine": cos,
            "readback_neighbours_vector_cosine": cos_x,
        }
        return parts, stats

    def forward(
        self,
        fusion: FusionModel,
        batch: TokenBatch,
        z: torch.Tensor,
        cap: int = 8192,
        generator: torch.Generator | None = None,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        inputs = FrontInputs(batch, z, fusion.term_codes, fusion.term_information)
        losses, stats = [], {}
        for name, real, _ in front_slots(batch, self.fronts):
            r, s = real.nonzero(as_tuple=True)
            if len(r) == 0:
                continue
            if len(r) > cap:
                keep = torch.randperm(len(r), device=r.device, generator=generator)[:cap]
                r, s = r[keep], s[keep]
            token = fusion.tokens.front_tokens(name, inputs, r, s).float()
            parts, front_stats = self._parts(name, inputs, (r, s), token)
            stats.update(front_stats)
            front_loss = torch.stack(parts).mean()
            stats[f"readback_{name}"] = front_loss.detach()
            losses.append(front_loss)
        if not losses:
            return z.sum() * 0, stats
        return torch.stack(losses).mean(), stats


@dataclass
class WorldOutput:
    fusion: FusionOutput
    slots: torch.Tensor  # (B, 3, K, d)


@dataclass(frozen=True)
class DecodedSet:
    """A decoding task: slots (G, K, d), the set's (group, term) pairs and the blocked keys.

    ``blocked`` holds the sorted keys group * n + term that are never negatives.
    """

    slots: torch.Tensor
    group: torch.Tensor
    term: torch.Tensor
    blocked: torch.Tensor


@dataclass(frozen=True)
class GroupStrata:
    """The kind of every group and, in validation, the strata of every group."""

    kind_of_group: torch.Tensor | None = None
    strata: dict[str, tuple[torch.Tensor, tuple[str, ...]]] = field(default_factory=dict)


@dataclass(frozen=True)
class LossDraws:
    """Which losses run, the generator of their draws, the step and the validation extras."""

    use: tuple[str, ...] = LOSSES
    generator: torch.Generator | None = None
    step: int = 0
    diagnostics: bool = False


def _by_kind(
    decoded: tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor],
    kind_of_group: torch.Tensor,
) -> dict[str, torch.Tensor]:
    positive_group, negative_group, positive_bce, negative_bce = decoded
    stats = {}
    for name, code in KIND_NAMES:
        sp, sn = kind_of_group[positive_group] == code, kind_of_group[negative_group] == code
        m = int(sp.sum()) + int(sn.sum())
        if m:
            stats[f"loss_{name}"] = (positive_bce[sp].sum() + negative_bce[sn].sum()) / m
            stats[f"count_{name}"] = torch.tensor(float(m))
    return stats


class WorldModel(nn.Module):
    """The trunk, the term codec, the set codec, the slot head and the read-back probe."""

    def __init__(
        self, fusion: FusionModel, frame: TermFrame, cfg: WorldConfig | None = None
    ) -> None:
        super().__init__()
        cfg = cfg or WorldConfig()
        self.cfg = cfg
        self.fusion = fusion
        self.terms = TermCodec(frame, cfg.d)
        self.sets = SetCodec(cfg)
        self.head = WorldHead(int(fusion.term_codes.shape[1]), cfg)
        self.probe = ReadbackProbe(fusion)

    def set_frame(self, frame: TermFrame) -> None:
        """Swap the term frame everywhere (the trunk's codes and information, the term codec)."""
        device = self.fusion.term_codes.device
        self.fusion.term_codes = torch.as_tensor(frame.codes, dtype=torch.float32, device=device)
        self.fusion.term_information = torch.as_tensor(
            frame.information, dtype=torch.float32, device=device
        )
        self.terms.set_frame(frame)

    def n_params(self) -> int:
        return sum(p.numel() for p in self.parameters())

    def parts(self) -> dict[str, nn.Module]:
        return {
            "fusion": self.fusion,
            "terms": self.terms,
            "sets": self.sets,
            "head": self.head,
            "probe": self.probe,
        }

    def forward(self, batch: TokenBatch) -> WorldOutput:
        out = self.fusion(batch)
        return WorldOutput(out, self.head(out.y_hat))

    def encode_sets(
        self, group: torch.Tensor, term: torch.Tensor, n_groups: int, u: torch.Tensor
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """The codec's slots of every group's set (zeros for a group without members), has."""
        terms, has = padded_sets(group, term, n_groups, self.terms.information, self.cfg.max_set)
        idx = has.nonzero(as_tuple=True)[0]
        slots = torch.zeros(n_groups, self.cfg.k, self.cfg.d, device=u.device, dtype=torch.float32)
        if len(idx):
            g = terms[idx]
            encoded = self.sets.encode(u[g.clamp_min(0)], g < 0)
            slots = slots.index_copy(0, idx, encoded.float())
        return slots, has

    def decode_loss(
        self,
        target: DecodedSet,
        queries: torch.Tensor,
        generator: torch.Generator | None = None,
        groups: GroupStrata | None = None,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        """Binary cross-entropy of the decoder on the set against sampled negatives, with its AUCs."""
        cfg, n = self.cfg, self.terms.n
        pg, pc = cap_per_group(target.group, target.term, cfg.positives_cap, generator)
        ng, nc, sibling = self.terms.negatives(
            pg, pc, cfg.negative_ratio, cfg.sibling_share, generator
        )
        keep = ~torch.isin(ng * n + nc, target.blocked)
        ng, nc, sibling = ng[keep], nc[keep], sibling[keep]
        lp = self.sets.logits(target.slots, pg, queries[pc])
        ln = self.sets.logits(target.slots, ng, queries[nc])
        w = self.terms.information[pc] + cfg.information_floor
        w = w / w.mean().clamp_min(1e-12)
        bp = F.binary_cross_entropy_with_logits(lp, torch.ones_like(lp), reduction="none") * w
        bn = F.binary_cross_entropy_with_logits(ln, torch.zeros_like(ln), reduction="none")
        loss = (bp.sum() + bn.sum()) / max(len(lp) + len(ln), 1)
        stats: dict[str, torch.Tensor] = {}
        with torch.no_grad():
            lp_, ln_ = lp.detach(), ln.detach()
            stats["auc"] = mann_whitney_auc(lp_, ln_)
            stats["sibling_auc"] = mann_whitney_auc(lp_, ln_[sibling])
            stats["positives"] = torch.tensor(float(len(lp)))
            stats["negatives"] = torch.tensor(float(len(ln)))
            if groups is not None and groups.kind_of_group is not None:
                stats.update(_by_kind((pg, ng, bp, bn), groups.kind_of_group))
            for family, (sid, names) in (groups.strata if groups is not None else {}).items():
                for v, name in enumerate(names):
                    sp, sn = sid[pg] == v, sid[ng] == v
                    if bool(sp.any()) and bool(sn.any()):
                        stats[f"auc_{family}_{name}"] = mann_whitney_auc(lp_[sp], ln_[sn])
        return loss, stats

    def strata(self, batch: TokenBatch) -> dict[str, tuple[torch.Tensor, tuple[str, ...]]]:
        """The stratum of each (example, aspect) group: aspect, kind, homology, sequence length."""
        b, a = batch.size, N_ASPECTS
        device = batch.sequence_vectors.device
        out: dict[str, tuple[torch.Tensor, tuple[str, ...]]] = {
            "aspect": (torch.arange(b * a, device=device) % a, ("P", "F", "C"))
        }
        if batch.kind is not None:
            out["kind"] = (batch.kind.repeat_interleave(a), tuple(n for n, _ in KIND_NAMES))
        width = batch.neighbour_present.shape[1]
        if width:
            cos = 1 - torch.exp(-batch.neighbour_similarity.float()) + 1e-4
            present = batch.neighbour_present.bool()
            cos = torch.where(present, cos, torch.full_like(cos, -2.0)).view(b, a, width // a)
            cos = cos.amax(-1)
            homology = torch.where(
                cos < -1, 0, torch.where(cos < 0.9, 1, torch.where(cos < 0.99, 2, 3))
            )
            out["homology"] = (homology.reshape(-1), HOMOLOGY_STRATA)
        lengths = getattr(self, "protein_length", None)
        if lengths is not None and batch.proteins is not None:
            length = lengths[batch.proteins.clamp_min(0)].float()
            edges = torch.tensor([200.0, 500.0, 1000.0], device=device)
            out["length"] = (
                torch.bucketize(length, edges, right=True).repeat_interleave(a),
                LENGTH_STRATA,
            )
        return out

    def set_lengths(self, length_by_protein: np.ndarray) -> None:
        """The sequence length of every protein row, for the length strata."""
        t = torch.tensor(
            np.array(length_by_protein, dtype=np.int32), device=self.terms.codes.device
        )
        if "protein_length" in self._buffers:
            self._buffers["protein_length"] = t
        else:
            self.register_buffer("protein_length", t, persistent=False)

    def losses(
        self, batch: TokenBatch | None, output: WorldOutput | None, draws: LossDraws | None = None
    ) -> tuple[dict[str, torch.Tensor], dict[str, torch.Tensor]]:
        """The active losses of ``draws.use``, each unweighted, and their statistics.

        ``draws.step`` seeds the slicing directions of the slot regulariser. With
        ``draws.diagnostics`` (validation), no gradient: ``decoding_auc_shuffled``, the
        decoder's AUC when each example is scored with another example's slots (the gap to
        ``decoding_auc`` is what the protein adds beyond the terms' popularity), and
        ``codec_slots_mean_cosine``, how diverse the hidden sets the prediction chases are.
        """
        draws = draws or LossDraws()
        use, generator = draws.use, draws.generator
        u = self.terms.latents()
        parts: dict[str, torch.Tensor] = {}
        stats: dict[str, torch.Tensor] = {}
        if "term_codec" in use:
            parts["term_codec"], s = self.terms.loss(u, self.cfg.term_edges, generator)
            stats.update(s)
        if batch is None:
            return parts, stats
        sets = self._sets(batch, u, "decoding" in use or "reconstruction" in use)
        if "centroid" in use and output is not None:
            y, valid = self.fusion.targets(batch)
            if output.fusion.y_hat is None:
                raise ValueError("the centroid loss reads the trunk's latent prediction")
            parts["centroid"] = centroid_loss(output.fusion.y_hat, y, valid)
        if output is not None:
            self._prediction_losses((batch, output, sets), draws, parts, stats)
        self._codec_losses((batch, output, sets, u), draws, parts, stats)
        return parts, stats

    def _sets(
        self, batch: TokenBatch, u: torch.Tensor, need_queries: bool
    ) -> dict[str, torch.Tensor]:
        n = self.terms.n
        tg, tc = flat_pairs(batch.target_rows, batch.target_terms, u.device)
        cg, cc = flat_pairs(batch.context_rows, batch.context_terms, u.device)
        if batch.negated_rows:
            dg, dc = flat_pairs(batch.negated_rows, batch.negated_terms, u.device)
        else:
            dg, dc = tg[:0], tc[:0]
        t_keys, c_keys = torch.unique(tg * n + tc), torch.unique(cg * n + cc)
        return {
            "target_group": tg,
            "target_term": tc,
            "context_group": cg,
            "context_term": cc,
            "target_keys": t_keys,
            "context_keys": c_keys,
            "queries": self.sets.query(u) if need_queries else None,
            "everything": torch.unique(torch.cat([t_keys, c_keys, dg * n + dc])),
        }

    def _prediction_losses(
        self,
        inputs: tuple[TokenBatch, WorldOutput, dict[str, torch.Tensor]],
        draws: LossDraws,
        parts: dict[str, torch.Tensor],
        stats: dict[str, torch.Tensor],
    ) -> None:
        batch, output, sets = inputs
        cfg, use, generator = self.cfg, draws.use, draws.generator
        b = batch.size
        g = b * N_ASPECTS
        tg, tc = sets["target_group"], sets["target_term"]
        if "decoding" in use and tg.numel():
            predicted = output.slots.reshape(g, cfg.k, cfg.d)
            kind_of_group = (
                batch.kind.repeat_interleave(N_ASPECTS) if batch.kind is not None else None
            )
            groups = GroupStrata(kind_of_group, self.strata(batch) if draws.diagnostics else {})
            target = DecodedSet(predicted, tg, tc, sets["everything"])
            parts["decoding"], s = self.decode_loss(target, sets["queries"], generator, groups)
            stats.update({f"decoding_{k}": v for k, v in s.items()})
            if draws.diagnostics and b > 1:
                with torch.no_grad():
                    shuffled = DecodedSet(
                        predicted.roll(N_ASPECTS, dims=0), tg, tc, sets["everything"]
                    )
                    _, sh = self.decode_loss(shuffled, sets["queries"], generator)
                stats["decoding_auc_shuffled"] = sh["auc"]
                stats["decoding_sibling_auc_shuffled"] = sh["sibling_auc"]
        if "readback" in use:
            parts["readback"], s = self.probe(
                self.fusion, batch, output.fusion.z, cfg.readback_cap, generator
            )
            stats.update(s)
        if cfg.slot_gaussianity_weight > 0 and "decoding" in use:
            flat = output.slots.reshape(b, -1).float()
            chunks = torch.split(flat, GAUSSIANITY_CHUNK)
            parts["slot_gaussianity"] = torch.stack(
                [sliced_gaussianity(c, draws.step) for c in chunks]
            ).mean()

    def _codec_losses(
        self,
        inputs: tuple[TokenBatch, WorldOutput | None, dict[str, torch.Tensor], torch.Tensor],
        draws: LossDraws,
        parts: dict[str, torch.Tensor],
        stats: dict[str, torch.Tensor],
    ) -> None:
        batch, output, sets, u = inputs
        cfg, use, generator = self.cfg, draws.use, draws.generator
        g = batch.size * N_ASPECTS
        tg, tc = sets["target_group"], sets["target_term"]
        cg, cc = sets["context_group"], sets["context_term"]
        need_targets = "reconstruction" in use or ("latent" in use and output is not None)
        if need_targets and tg.numel():
            t_slots, t_has = self.encode_sets(tg, tc, g, u)
            if "latent" in use and output is not None:
                predicted = output.slots.reshape(g, cfg.k, cfg.d)
                parts["latent"] = chamfer_distance(predicted[t_has], t_slots[t_has].detach()).mean()
            if draws.diagnostics and int(t_has.sum()) > 1:
                with torch.no_grad():
                    m = int(t_has.sum())
                    v = F.normalize(t_slots[t_has].reshape(m, -1).double(), dim=-1)
                    total = v.sum(0)
                    stats["codec_slots_mean_cosine"] = ((total @ total - m) / (m * (m - 1))).float()
            if "reconstruction" in use:
                target = DecodedSet(t_slots, tg, tc, sets["target_keys"])
                loss, s = self.decode_loss(target, sets["queries"], generator)
                stats["reconstruction_target_auc"] = s["auc"]
                stats["reconstruction_target_sibling_auc"] = s["sibling_auc"]
                parts["reconstruction"] = loss
        if "reconstruction" in use and cfg.reconstruct_context and cg.numel():
            c_slots, _ = self.encode_sets(cg, cc, g, u)
            context = DecodedSet(c_slots, cg, cc, sets["context_keys"])
            loss, s = self.decode_loss(context, sets["queries"], generator)
            stats["reconstruction_context_auc"] = s["auc"]
            stats["reconstruction_context_sibling_auc"] = s["sibling_auc"]
            if "reconstruction" in parts:
                parts["reconstruction"] = (parts["reconstruction"] + loss) / 2
            else:
                parts["reconstruction"] = loss

    def total(self, parts: dict[str, torch.Tensor]) -> torch.Tensor:
        total = sum(self.cfg.weight(k) * v for k, v in parts.items())
        if not isinstance(total, torch.Tensor):
            raise ValueError("a loss needs at least one part")
        return total

    @torch.no_grad()
    def query_vectors(self) -> torch.Tensor:
        """(n, d) the decoder query of every term of the current frame."""
        return self.sets.query(self.terms.latents()).float()

    @torch.no_grad()
    def score_pairs(
        self,
        slots: torch.Tensor,
        rows: torch.Tensor,
        terms: torch.Tensor,
        aspects: torch.Tensor,
        queries: torch.Tensor | None = None,
    ) -> torch.Tensor:
        """Probabilities of (row, term) pairs; ``slots`` (n_rows, 3, K, d), ``aspects`` per pair."""
        queries = self.query_vectors() if queries is None else queries
        s = slots.reshape(-1, self.cfg.k, self.cfg.d)
        return torch.sigmoid(self.sets.logits_gather(s, rows * N_ASPECTS + aspects, queries[terms]))


__all__ = [
    "HOMOLOGY_STRATA",
    "KIND_NAMES",
    "LENGTH_STRATA",
    "DecodedSet",
    "GroupStrata",
    "LossDraws",
    "ReadbackProbe",
    "WorldHead",
    "WorldModel",
    "WorldOutput",
]
