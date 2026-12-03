"""A fine-tune's start: a complete pretrained encoder's last state, checked and loaded.

A run given ``initial_encoder`` (``protea.core.own_encoder.train``) starts from the folder
of a complete training of the same lexicon whose ``state.pt`` wrote its ``encoder.npz``.
The pretrained encoder is of the run's own variant, or of a variant the run's variant
declares it may start from (``starts_from``): then the state's weights go to the modules of
the same names and the variant's new parts keep their start
(``protea.core.own_encoder.summary.load_started_from``).
"""

from __future__ import annotations

import hashlib
from typing import Any

import torch

from protea.core.file_stage import file_sha256, read_record
from protea.core.own_encoder.corpus import CorpusRefused
from protea.core.own_encoder.model import Model, encoder_bytes
from protea.core.own_encoder.summary import load_started_from
from protea.core.own_encoder.variants import variant_of_record

__all__ = ["load_modules", "pretrained_start"]


def load_modules(model: Model, state: dict[str, Any]) -> None:
    model.encoder.load_state_dict(state["encoder"])
    model.predictor.load_state_dict(state["predictor"])
    model.target.load_state_dict(state["target"])


def pretrained_start(run: Any, model: Model, lexicon_sha256: str) -> dict[str, Any] | None:
    """A fine-tune's start: the pretrained encoder's last state, loaded into ``model``.

    The folder must hold a complete training that read the themes of the run's own
    lexicon (``lexicon_sha256``: a theme id means nothing under another lexicon)
    and whose ``state.pt`` is the state that wrote its ``encoder.npz``. What the
    record says of that encoder is returned: its weights, its name and its record,
    and the corpus it was trained on with that corpus's declaration (its UniRef50
    sample or its member list), so the fine-tune's record names both corpora.
    """
    if run.initial_encoder is None:
        return None
    folder = run.initial_encoder
    record = read_record(folder / "own-encoder.json")
    if record.get("status") != "complete":
        raise CorpusRefused(
            f"the encoder in {folder} is {record.get('status')!r}: only a complete training "
            "is fine-tuned"
        )
    started_as = variant_of_record(record)
    same = started_as == run.declared_variant
    if not same and started_as.name not in run.declared_variant.starts_from:
        raise CorpusRefused(
            f"the encoder in {folder} is of the variant {started_as.name}, not {run.variant}"
        )
    if record["lexicon"]["lexicon_sha256"] != lexicon_sha256:
        raise CorpusRefused(
            f"the encoder in {folder} was trained on another lexicon's themes than {run.lexicon}'s"
        )
    sha = file_sha256(folder / "encoder.npz")
    state = torch.load(folder / "state.pt", map_location=run.device, weights_only=False)
    if same:
        load_modules(model, state)
    trained = model.target if same else load_started_from(model, state, started_as, run.seed)
    if sha != record["encoder"]["sha256"] or (
        hashlib.sha256(encoder_bytes(trained)).hexdigest() != sha
    ):
        raise CorpusRefused(f"{folder}'s state.pt is not the state that wrote its encoder.npz")
    return {
        "sha256": sha,
        "model_name": record["model_name"],
        "training_record_sha256": file_sha256(folder / "own-encoder.json"),
        "corpus": record["corpus"],
        **{k: record[k] for k in ("uniref50", "members") if k in record},
    }
