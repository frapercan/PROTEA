"""The annotation world model of rung 12c: its identity, its fronts and its settings.

Rung 12c ports the laboratory's annotation world model, its holes arm (sf-jepa ``e2ea695``):
a set-attention trunk reads a protein's fronts at a cut through three aspect queries and
predicts the GO terms a mask hides from its experimental state, decoding through codecs of
GO terms and of GO term sets built on the GO term codes. Every setting below is a field of a
frozen dataclass whose default is the laboratory's value at that commit, so the port check
builds both sides from the same values; the method's recorded definition fills them from its
recipe.

The fronts carry the platform's names; the laboratory's aliases are kept in
:data:`LABORATORY_FRONT_NAMES` for the record. The laboratory's instant front, its
transitions examples and its pipeline-v1 sampling mode are not ported: the holes arm reads
none of them. Standard library only.
"""

from __future__ import annotations

from dataclasses import dataclass

#: The method code of a cut's world model (family ``world-model``), one method per cut.
METHOD_CODE = "annotation-world-model"
#: The method family the world model belongs to.
METHOD_FAMILY = "world-model"
#: The weights kind its fold models and full model register under.
WEIGHTS_KIND = "world_model"
#: The arm ported: the holes arm (the history arm needs releases the platform does not hold).
ARM = "holes"
#: The pin role of a world model's weights: window-varying, the cut differs with the window.
PIN_ROLE = "world-model-weights"
#: The pin role of the GO term codes a method reads: window-varying, one row per cut.
TERM_CODES_PIN_ROLE = "term-codes"

#: The fronts the trunk can read, in the order their tokens are laid out.
FRONTS: tuple[str, ...] = (
    "sequence",
    "experimental_leaves",
    "experimental_summary",
    "denied_terms",
    "neighbours",
)
#: The laboratory's alias of each front, and of the aspect queries.
LABORATORY_FRONT_NAMES: dict[str, str] = {
    "SEQ": "sequence",
    "EXP_HOJA": "experimental_leaves",
    "EXP_POOL": "experimental_summary",
    "NOT": "denied_terms",
    "NBR": "neighbours",
    "QUERY": "aspect_queries",
}
#: The trunk's default fronts: all five (block design 3.4), the neighbours front read from the
#: export's lists. The laboratory's ``FusionConfig`` left the neighbours out by default.
DEFAULT_FRONTS: tuple[str, ...] = FRONTS

#: Experimental leaves per aspect (P, F, C) in the laboratory's slot layout.
LEAF_CAPS: tuple[int, int, int] = (32, 12, 12)
#: Denied-term tokens per example.
DENIAL_CAP = 8
#: Neighbour slots per aspect.
NEIGHBOURS_PER_ASPECT = 16
#: The token-count edges an example is padded to.
BUCKETS: tuple[int, ...] = (16, 32, 48, 64, 96, 128, 176, 236)


@dataclass(frozen=True)
class FusionConfig:
    """The trunk: its fronts, its widths, its set-transformer blocks and its buckets."""

    fronts: tuple[str, ...] = DEFAULT_FRONTS
    d_in: int = 768
    d_z: int = 512
    d_head_hidden: int = 1024
    d_e: int = 512
    d: int = 256
    n_blocks: int = 3
    n_heads: int = 8
    d_ff: int = 1024
    dropout: float = 0.1
    fourier_k: int = 8
    buckets: tuple[int, ...] = BUCKETS
    bucketed: bool = True
    neighbours_per_aspect: int = NEIGHBOURS_PER_ASPECT


@dataclass(frozen=True)
class WorldConfig:
    """The codecs, the decoder and the loss weights (the laboratory's ``WorldConfig``)."""

    d: int = 256
    k: int = 4
    heads: int = 4
    set_layers: int = 2
    set_dropout: float = 0.0
    max_set: int = 64
    positives_cap: int = 128
    negative_ratio: int = 4
    sibling_share: float = 0.5
    tau: float = 0.5
    information_floor: float = 0.1
    term_edges: int = 8192
    centroid_loss_weight: float = 0.0
    decoding_loss_weight: float = 1.0
    latent_loss_weight: float = 0.25
    reconstruction_loss_weight: float = 0.5
    term_codec_loss_weight: float = 0.1
    slot_gaussianity_weight: float = 0.0
    readback_loss_weight: float = 0.05
    readback_cap: int = 8192
    reconstruct_context: bool = True

    def weight(self, loss: str) -> float:
        """The weight of one of :data:`LOSSES` (or of the slot regulariser)."""
        return float(getattr(self, LOSS_WEIGHT_FIELDS[loss]))


#: The world model's losses, each logged on its own.
LOSSES: tuple[str, ...] = (
    "centroid",
    "decoding",
    "latent",
    "reconstruction",
    "term_codec",
    "readback",
)
#: The field of :class:`WorldConfig` that weighs each loss.
LOSS_WEIGHT_FIELDS: dict[str, str] = {
    "centroid": "centroid_loss_weight",
    "decoding": "decoding_loss_weight",
    "latent": "latent_loss_weight",
    "reconstruction": "reconstruction_loss_weight",
    "term_codec": "term_codec_loss_weight",
    "readback": "readback_loss_weight",
    "slot_gaussianity": "slot_gaussianity_weight",
}
#: The laboratory's name of each loss.
LABORATORY_LOSS_NAMES: dict[str, str] = {
    "centroid": "centroid",
    "dec": "decoding",
    "lat": "latent",
    "rec": "reconstruction",
    "term": "term_codec",
    "tok": "readback",
    "sigreg_slots": "slot_gaussianity",
}


__all__ = [
    "ARM",
    "BUCKETS",
    "DEFAULT_FRONTS",
    "DENIAL_CAP",
    "FRONTS",
    "LABORATORY_FRONT_NAMES",
    "LABORATORY_LOSS_NAMES",
    "LEAF_CAPS",
    "LOSSES",
    "LOSS_WEIGHT_FIELDS",
    "METHOD_CODE",
    "METHOD_FAMILY",
    "NEIGHBOURS_PER_ASPECT",
    "PIN_ROLE",
    "TERM_CODES_PIN_ROLE",
    "WEIGHTS_KIND",
    "FusionConfig",
    "WorldConfig",
]
