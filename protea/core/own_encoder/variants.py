"""The segment encoder's declared variants: what a training reads, hides and keeps apart.

The laboratory's arm (``segments``) reads each protein as the sequence of its lexicon
segments, one token per segment (theme, length in log2 buckets, order), and hides
about 30 % of the tokens; a protein with one segment does not train. Read on the toy
211->227 it stays below Ankh base in every cell, and its vectors repeat: about 2.2
segments per protein, so proteins with the same run of themes get one vector. The
variants that follow keep the lexicon as the segmentation scaffold and add:

- **the residues inside each segment** (``residues``): a segment's token adds a summary
  of its own residues (``protea.core.own_encoder.residues``: a residue embedding, three
  dilated convolutions that never cross from one segment to the next, mean and max
  pooling projected to the width). No protein language model, no structure and no
  label is read (decision D46 and the author's rule for this line);
- **hidden residue spans** (``span_share``, ``span_probability``): besides the hidden
  segments, one contiguous span of a segment's residues is hidden from the context
  side, a share of them drawn uniformly in ``span_share``; the only segment of a
  one-segment protein always has one, any other visible segment with probability
  ``span_probability``. The context side builds the segment's token from its visible
  residues only, and the predictor predicts the target encoder's representation of
  the whole segment, so every protein trains;
- **the spread terms** (``variance_weight``, ``covariance_weight``): a variance hinge
  and a covariance penalty on the protein vectors of each step, the context side's mean
  over its visible segments (the target side, a moving average, takes no gradient), as
  in variance-invariance-covariance regularisation (Bardes, Ponce and LeCun, 2022);
- **the target's momentum** (``momentum``): its value at the start and at the end of
  the plan, rising by a cosine; the laboratory's rises from 0.996 to 1;
- **every segment read** (``all_segments``): a bank vector is the target encoder's mean
  over all of a protein's segments, read in consecutive runs of at most 64 (the order
  table's size), instead of its first 64 only.

A training names its variant (``--variant``), the record's plan states it whole, and a
resumed job must keep it. The laboratory's arm, the default, states nothing new, so its
records and weights are those of the revisions before the variants.

This module imports only the standard library, so the package's configuration (which
reads a training's variant from its record) stays free of torch.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

__all__ = [
    "LABORATORY_MOMENTUM",
    "RESIDUE_ALPHABET",
    "RESIDUE_DILATIONS",
    "RESIDUE_GAP",
    "RESIDUE_KERNEL",
    "RESIDUE_KINDS",
    "RESIDUE_WIDTH",
    "SEGMENTS",
    "SEGMENTS_WITH_RESIDUES",
    "SEGMENTS_WITH_RESIDUES_AND_SPREAD",
    "VARIANTS",
    "Variant",
    "VariantRefused",
    "variant_named",
    "variant_of_record",
]

#: The target momentum's start and end in the laboratory's schedule.
LABORATORY_MOMENTUM = (0.996, 1.0)
#: The standard residues, coded 1 to 20 in this order; 0 is no residue (the gap between two
#: segments' residues) and 21 any other letter.
RESIDUE_ALPHABET = "ACDEFGHIKLMNPQRSTVWY"
RESIDUE_KINDS = len(RESIDUE_ALPHABET) + 2
#: The residue summary's channels, its convolutions' kernel and their dilations.
RESIDUE_WIDTH, RESIDUE_KERNEL, RESIDUE_DILATIONS = 128, 5, (1, 2, 4)
#: The empty positions between two segments' residues: at least the widest convolution's
#: reach (dilation 4 times half the kernel's width less one, 8), so with the empty
#: positions zeroed after every convolution no segment reads another's residues.
RESIDUE_GAP = max(RESIDUE_DILATIONS) * (RESIDUE_KERNEL - 1) // 2


class VariantRefused(ValueError):
    """A variant nobody declared, or a record's variant that is not the one declared."""


@dataclass(frozen=True)
class Variant:
    """One declared way to train and read the segment encoder."""

    name: str
    residues: bool = False
    span_share: tuple[float, float] = (0.0, 0.0)
    span_probability: float = 0.0
    variance_weight: float = 0.0
    covariance_weight: float = 0.0
    momentum: tuple[float, float] = LABORATORY_MOMENTUM
    all_segments: bool = False

    @property
    def least_segments(self) -> int:
        """The fewest segments a protein needs to train: one when residue spans are hidden."""
        return 1 if self.residues else 2

    @property
    def spread_terms(self) -> bool:
        return bool(self.variance_weight or self.covariance_weight)

    @property
    def arm(self) -> str:
        """The arm a training's record names."""
        if not self.residues:
            return "segments (the laboratory's jepa-tramos)"
        return f"{self.name} (the laboratory's segment arm with the residues inside each segment)"

    def declared(self) -> dict[str, Any]:
        """The variant as a training's plan states it, with the residue summary's shape."""
        block = {
            **asdict(self),
            "span_share": list(self.span_share),
            "momentum": list(self.momentum),
        }
        if self.residues:
            block["residue_summary"] = {
                "alphabet": RESIDUE_ALPHABET,
                "kinds": RESIDUE_KINDS,
                "width": RESIDUE_WIDTH,
                "kernel": RESIDUE_KERNEL,
                "dilations": list(RESIDUE_DILATIONS),
                "gap": RESIDUE_GAP,
                "pooling": ["mean", "max"],
            }
        return block


#: The laboratory's arm: segment tokens only, its records unchanged.
SEGMENTS = Variant("segments")
#: Residues inside each segment, residue spans hidden, every segment read.
SEGMENTS_WITH_RESIDUES = Variant(
    "segments-with-residues",
    residues=True,
    span_share=(0.3, 0.5),
    span_probability=0.5,
    all_segments=True,
)
#: The same, with the spread terms and a target that keeps following to the plan's end.
SEGMENTS_WITH_RESIDUES_AND_SPREAD = Variant(
    "segments-with-residues-and-spread",
    residues=True,
    span_share=(0.3, 0.5),
    span_probability=0.5,
    variance_weight=0.1,
    covariance_weight=0.004,
    momentum=(0.996, 0.999),
    all_segments=True,
)
VARIANTS = {
    v.name: v for v in (SEGMENTS, SEGMENTS_WITH_RESIDUES, SEGMENTS_WITH_RESIDUES_AND_SPREAD)
}


def variant_named(name: str) -> Variant:
    """The declared variant of that name; a name nobody declared is refused."""
    if name not in VARIANTS:
        raise VariantRefused(f"no variant {name!r}; declared: {', '.join(VARIANTS)}")
    return VARIANTS[name]


def variant_of_record(record: dict[str, Any]) -> Variant:
    """The variant a training's record (or a bank's copy of its plan) states.

    A plan without a variant is the laboratory's arm. A stated variant must be the
    declared one of its name, setting for setting.
    """
    stated = (record.get("plan") or {}).get("variant")
    if stated is None:
        return SEGMENTS
    variant = variant_named(stated["name"])
    if stated != variant.declared():
        raise VariantRefused(f"the record's variant {stated['name']!r} is not the one declared")
    return variant
