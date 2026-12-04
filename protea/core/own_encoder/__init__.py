"""The own segment encoder (``jepa-segments``) and the embedding bank it writes.

A label-free encoder of our own over the lexicon's cut: each protein is the
sequence of its lexicon segments (theme, length, order), and a predictive
encoder learns to predict, in latent space, the target encoder's representation
of hidden segments from the visible ones. It never reads a GO label or a
protein language model. Ported from the laboratory's segment arm (``jepa-tramos``
of ``jepa_lexico.py``, card jepa-lexico of 2026-11-13); the port is
``protea.core.own_encoder.model``.

It reaches the platform as an embedding bank (ADR-D62), so the search reads it
like any language model's bank:

- ``protea.core.own_encoder.uniref50`` declares the UniRef50 sample it is
  pretrained on (ADR-D67, decision 3): the release's representatives ranked by the
  laboratory's sampling hash, a held-out and a training sample, written as a
  population the lexicon bank cuts unchanged;
- ``protea.core.own_encoder.train`` trains it on a cluster card on a lexicon cut
  from one of two declared corpus sources (``CORPUS_SOURCES``): ``uniref50``, a
  declared UniRef50 sample, where it is pretrained (read from its own population's
  cut, or from the cut of a parent population it is nested in), or ``photo-members``,
  the cut of a declared list of member sequences, where it is trained from scratch
  or, from a pretrained encoder, fine-tuned, for a plan of steps
  (``protea.core.own_encoder.steps``: the schedule a function of the step, the steps
  drawn ahead by worker processes).
  Each run writes ``encoder.npz`` (the target encoder's weights, the same bytes for
  the same weights) with its record, ``own-encoder.json``;
- ``protea.core.own_encoder.vectors`` writes every bank sequence's vector (the
  target encoder's mean over the protein's segments) as the shards and the
  manifest ``load_embedding_bank`` checks.

ONE CONFIGURATION PER TRAINED ENCODER. The configuration's ``model_name`` is
``jepa-segments/<sha256 of encoder.npz>`` and its backend is ``own-encoder``, so
two encoders (an encoder pretrained on UniRef50 and its fine-tune on the members
up to 211, or two instances) get two content-derived configuration ids. The
backend is a producer tag in ``VALID_BACKENDS`` and not in the leakage guard's
``FITTED_BACKENDS``: the encoder fits no annotation, and declaring a training
release for it would be false. Its training population (the member list or the
UniRef50 sample) is declared by digest in its record instead, and a fine-tune's
record names the encoder it started from. The configuration is registered through the API's configuration
create endpoint with :func:`configuration` before ``load_embedding_bank`` runs.

VARIANTS. A training names a declared variant (``protea.core.own_encoder.variants``): the
laboratory's arm, or one that reads the residues inside each segment, hides residue spans
so every protein trains, may weigh spread terms and reads every segment for a bank. The
weights' sha256 names the configuration either way; its display name and description
name the variant and how a vector is read.

THE FAMILY. The segment encoder belongs to the ``world-model`` method family
(the author's decision of 2026-11-28): a learned representation of our own, not
a protein language model's and not an explainable unit. Its records say so.

This module imports nothing outside the standard library and
``protea.core.embedding_identity``, so a cluster node can import it.
"""

from __future__ import annotations

import uuid
from typing import Any

from protea.core.embedding_identity import derive_embedding_config_id

__all__ = [
    "BACKEND",
    "CORPUS_SOURCES",
    "FAMILY",
    "LINEAGE",
    "NAME",
    "PHOTO_MEMBERS",
    "UNIREF50",
    "configuration",
    "configuration_id",
    "configuration_recipe",
    "model_name",
    "training_phrase",
]

#: The producer tag of the configuration: written only for this encoder's banks.
BACKEND = "own-encoder"
#: The encoder's name, the first half of every ``model_name`` it gets.
NAME = "jepa-segments"
#: The lineage a configuration names in ``embedding_config.family``: a lineage of
#: its own, since it descends from no pretrained model.
LINEAGE = NAME
#: The method family (``protea.core.contracts.method.Family``) the encoder belongs
#: to; written as its slug so this module stays free of the contracts package.
FAMILY = "world-model"
#: The corpus sources a training declares: the cut of a declared list of member
#: sequences, or every sequence of a declared UniRef50 sample.
PHOTO_MEMBERS, UNIREF50 = "photo-members", "uniref50"
CORPUS_SOURCES = (PHOTO_MEMBERS, UNIREF50)


def model_name(encoder_sha256: str) -> str:
    """``jepa-segments/<sha256>``: the name of the configuration of one trained encoder."""
    digest = encoder_sha256.strip().lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError(f"{encoder_sha256!r} is not a sha256 of the encoder's weights")
    return f"{NAME}/{digest}"


def configuration_recipe(encoder_sha256: str) -> dict[str, Any]:
    """The identity fields of the configuration of one trained encoder, every one stated.

    The vector is the target encoder's output after its final layer norm (layer
    0, counted from the last), averaged over the protein's segments, stored as
    computed (not normalised: the search's cosine normalises it). Nothing is
    truncated by residues, so ``max_length`` is null; the encoder reads at most
    a protein's first 64 segments, a property of the weights, which the name
    already identifies.
    """
    return {
        "model_name": model_name(encoder_sha256),
        "model_backend": BACKEND,
        "layer_indices": [0],
        "layer_agg": "mean",
        "pooling": "mean",
        "normalize_residues": False,
        "normalize": False,
        "embedding_scale": 1.0,
        "max_length": None,
        "use_chunking": False,
        "chunk_size": 512,
        "chunk_overlap": 0,
    }


def configuration_id(encoder_sha256: str) -> uuid.UUID:
    """The content-derived id the platform gives the configuration of one trained encoder."""
    return derive_embedding_config_id(configuration_recipe(encoder_sha256))


def configuration(encoder_sha256: str, training: dict[str, Any]) -> dict[str, Any]:
    """The body of ``POST /embeddings/configs`` that registers one trained encoder.

    ``training`` is the encoder's record (``own-encoder.json``); the description
    names its training population by digest, its lexicon and its plan. The
    encoder is not fitted on annotations, so the body declares no training
    release and the kind ``pretrained``. A variant's (``training['plan']['variant']``)
    display name and description name it, its residue summary and how it reads a vector.
    """
    plan = training["plan"]
    variant = plan.get("variant")
    if variant is None:
        display = f"{NAME} {encoder_sha256[:12]}"
        read = (
            f"A vector is the target encoder's mean over a protein's first "
            f"{plan['max_segments']} segments, not normalised."
        )
    else:
        display = f"{NAME} {variant['name']} {encoder_sha256[:12]}"
        segments = (
            f"all of a protein's segments, read in consecutive runs of {plan['max_segments']}"
            if variant.get("all_segments")
            else f"a protein's first {plan['max_segments']} segments"
        )
        vector = f"the target encoder's mean over {segments}"
        if variant.get("summary"):
            vector = (
                f"the target encoder's learned summary ({variant['summary']['queries']} learned "
                f"queries attending over the segment outputs) of {segments}, trained by a "
                "protein-level predictive loss"
                + (
                    " and a contrastive loss on homologous pairs a sequence search found"
                    if variant.get("pairs")
                    else ""
                )
                + (
                    ", with hard negatives (sequences cut into the same themes as a side of a "
                    "pair that are homologues of neither side) in that loss"
                    if variant.get("hard_negatives")
                    else ""
                )
            )
        read = (
            f"Variant {variant['name']}: each segment's token adds a summary of the segment's "
            f"own residues (no protein language model, no structure, no label), and a vector "
            f"is {vector}, neither centred nor normalised."
        )
    return {
        **configuration_recipe(encoder_sha256),
        "kind": "pretrained",
        "family": LINEAGE,
        "display_name": display,
        "description": (
            f"The own segment encoder {NAME} (method family {FAMILY}), label-free and free of "
            f"protein language models: {training_phrase(training)} for a "
            f"{plan['plan_steps']:,}-step plan, weights sha256 {encoder_sha256}. {read}"
        ),
    }


def training_phrase(record: dict[str, Any]) -> str:
    """How an encoder was trained, from its record or a bank's copy of it.

    Its corpus (the member list, or the UniRef50 sample) by count and digest, the
    lexicon whose cut it read, and, for a fine-tune, the encoder it started from.
    """
    if record["corpus"].get("source") == UNIREF50:
        sample = record["uniref50"]
        verb = "pretrained"
        what = (
            f"{sample['training']['accessions']:,} UniRef50 {sample['release']} representatives "
            f"(seed {sample['seed']}, accession list sha256 {sample['training']['sha256']})"
        )
    else:
        members = record["members"]
        verb = "trained"
        what = f"{members['md5s']:,} member sequences (list sha256 {members['sha256']})"
    start = (record.get("initial_encoder") or {}).get("model_name")
    if start:
        verb = f"fine-tuned from {start}"
    return f"{verb} on the lexicon {record['lexicon']['name']}'s cut of {what}"
