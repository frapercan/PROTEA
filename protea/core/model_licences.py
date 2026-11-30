"""The licences that travel with what the platform computes from an upstream model.

Most of the language models the platform reads are licensed so that what is computed
with them carries no condition beyond a citation (MIT, Apache 2.0, the Academic Free
License; docs/source/appendix/licences.rst lists them all). Ankh is not: its weights
are licensed under the Creative Commons Attribution-NonCommercial-ShareAlike 4.0
International licence, and the author decided on 2026-11-30 that everything the
platform derives from Ankh carries that licence and its attribution, and is for
non-commercial research. So every manifest of an artifact computed from an Ankh model
(an embedding bank, the shards of per-residue vocabulary codes of ADR-D51) records the
licence below, read from :func:`licence_record` by the model's name.

A model absent from :data:`MODEL_LICENCES` adds nothing to a manifest.
"""

from __future__ import annotations

from dataclasses import dataclass

_ANKH_CITATION = (
    "Elnaggar et al., Ankh: Optimized Protein Language Model Unlocks General-Purpose "
    "Modelling, arXiv:2301.06568, 2023"
)
_BY_NC_SA = "https://creativecommons.org/licenses/by-nc-sa/4.0/"


@dataclass(frozen=True)
class ModelLicence:
    """The licence an artifact computed from one model carries, and its attribution."""

    spdx: str
    url: str
    attribution: str
    use: str

    def record(self) -> dict[str, str]:
        """The licence as a manifest records it."""
        return {
            "spdx": self.spdx,
            "url": self.url,
            "attribution": self.attribution,
            "use": self.use,
        }


def _ankh(model_name: str, label: str) -> ModelLicence:
    return ModelLicence(
        spdx="CC-BY-NC-SA-4.0",
        url=_BY_NC_SA,
        attribution=(
            f"Computed from {label} ({model_name}, ElnaggarLab), licensed under the Creative "
            f"Commons Attribution-NonCommercial-ShareAlike 4.0 International licence; "
            f"{_ANKH_CITATION}."
        ),
        use="non-commercial research; adaptations shared under the same licence",
    )


#: The models whose licence travels with what is derived from them, by model name.
MODEL_LICENCES: dict[str, ModelLicence] = {
    "ElnaggarLab/ankh-base": _ankh("ElnaggarLab/ankh-base", "Ankh base"),
    "ElnaggarLab/ankh-large": _ankh("ElnaggarLab/ankh-large", "Ankh large"),
}


def licence_record(model_name: str | None) -> dict[str, str] | None:
    """The licence a manifest of an artifact computed from ``model_name`` records, if any."""
    if model_name is None:
        return None
    licence = MODEL_LICENCES.get(model_name)
    return licence.record() if licence is not None else None


__all__ = ["MODEL_LICENCES", "ModelLicence", "licence_record"]
