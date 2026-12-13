"""The codes of the source ``text``: each term's name and definition through the admitted encoder.

A term's text at a snapshot is ``"<namespace>: <name>. <definition>"``, the namespace
written out (``biological process``, ``molecular function``, ``cellular component``) so
that homonyms across aspects differ, and the definition appended only when the term has
one (the laboratory's ``terms/text.py`` at ``e2ea695``). The names and definitions are read
from the snapshot's archived OBO by the rules ``load_ontology_snapshot`` reads them with,
so a term's text is the one the platform holds for it.

**The encoder** (decisions 4 and 5 of the ladder's block design): ``all-mpnet-base-v2`` of
sentence-transformers, pinned at the revision :data:`TEXT_ENCODER_REVISION`, committed on
2022-07-11, before cut 211's date (2022-09-16); its weights are those uploaded on 2021-08-30
and unchanged since. As its model card and its ``modules.json`` say, a text is tokenised
(lower-cased, at most 384 tokens, longer texts truncated), the token states are averaged
over the attention mask, and the mean is scaled to unit length: 768 values, kept as float32.
Every file the encoder reads must hash to the pinned revision's (:data:`TEXT_ENCODER_FILES`).

Between snapshots most texts do not change, so vectors are cached by the sha256 of the text
(:class:`TextCache`), as the sequence embeddings are deduplicated by sequence hash: a later
snapshot encodes only the texts it changed or added. torch and transformers are imported
only to encode, on the cluster.
"""

from __future__ import annotations

import hashlib
import io
import re
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from protea.core.row_alignment import lookup_by
from protea.core.term_codes.codes import TermCodesRefused
from protea.core.term_codes.ontology import NAMESPACES

__all__ = [
    "FIXTURE_TEXTS",
    "NAMESPACE_NAMES",
    "TEXT_ENCODER",
    "TEXT_ENCODER_DIMENSION",
    "TEXT_ENCODER_FILES",
    "TEXT_ENCODER_LICENCE",
    "TEXT_ENCODER_MAX_TOKENS",
    "TEXT_ENCODER_RELEASED",
    "TEXT_ENCODER_REVISION",
    "TermText",
    "TextCache",
    "encode_texts",
    "refuse_another_encoder",
    "snapshot_term_texts",
    "term_text",
    "text_sha256",
    "token_lengths",
]

#: Each aspect's namespace, written out.
NAMESPACE_NAMES: dict[str, str] = {
    "P": "biological process",
    "F": "molecular function",
    "C": "cellular component",
}

#: The admitted text encoder: its repository, its pinned revision and that revision's
#: commit time, as the repository's own history gives them, and its licence.
TEXT_ENCODER = "sentence-transformers/all-mpnet-base-v2"
TEXT_ENCODER_REVISION = "bd44305fd6a1b43c16baf96765e2ecb20bca8e1d"
TEXT_ENCODER_RELEASED = "2022-07-11T21:01:04Z"
TEXT_ENCODER_LICENCE = "apache-2.0"
TEXT_ENCODER_MAX_TOKENS = 384
TEXT_ENCODER_DIMENSION = 768
#: The files the encoder reads at the pinned revision, with their sha256: the weights, the
#: configuration, the tokenizer and the sentence-transformers modules that declare the mean
#: pooling, the normalisation and the token limit, and the model card.
TEXT_ENCODER_FILES: dict[str, str] = {
    "1_Pooling/config.json": "a37f83ada23e7887be6b88f4998927dbeac0038af301553c7cd5461413bf1a56",
    "README.md": "40781558ec1f288f40d21b1cd541d4cde9de9b3977f63883c6de731a1567559a",
    "config.json": "d46a3e04ded82bba22528424480697d394eeda6a27484e08c5bb2bdf5906cfa0",
    "config_sentence_transformers.json": (
        "061ca9d39661d6c6d6de5ba27f79a1cd5770ea247f8d46412a68a498dc5ac9f3"
    ),
    "modules.json": "84e40c8e006c9b1d6c122e02cba9b02458120b5fb0c87b746c41e0207cf642cf",
    "pytorch_model.bin": "a8fd120b1a0032e70ff3d4b8ab8e46a6d01c2cb08ffe7c007a021c1788928146",
    "sentence_bert_config.json": "cabfacded9272091a06ff595a46ef027a76ddf4ac9e77d0fcf11c605748f1667",
    "special_tokens_map.json": "9ef40e9c160511bf3f46ceb71f1471dafa1e9473d5120bb816c36b2efa75f8ba",
    "tokenizer.json": "b8be2c30ba5dd723a6d5ee26d013da103d5408d92ddcb23747622f9e48f1d842",
    "tokenizer_config.json": "67f2ff7e223518e729869bb3a70f0caf8368fe549383fc11cfe2dfb42fffc268",
    "vocab.txt": "dbd90cb94e2247bd4d4ccaecbf616d2290e66691d7d5e5bb81f063c2d0649ada",
}

#: Ten texts in the term form whose vectors the cluster's pilot and the desktop compare:
#: the three namespaces, a name without a definition, letters outside ASCII, numbers and
#: signs, and a text longer than the encoder's 384 tokens.
FIXTURE_TEXTS: tuple[str, ...] = (
    "biological process: cell cycle.",
    "molecular function: protein binding. Binding to a protein.",
    "cellular component: nucleus. A membrane-bounded organelle of eukaryotic cells in which "
    "chromosomes are housed and replicated.",
    "biological process: regulation of transcription. Any process that modulates the "
    "frequency, rate or extent of transcription.",
    "molecular function: calcium ion binding. Binding to a calcium ion (Ca2+).",
    "cellular component: mitochondrial inner membrane. The inner of the two lipid bilayers "
    "that surround a mitochondrion.",
    "biological process: response to heat. Any process that results in a change in state or "
    "activity of a cell as a result of a heat stimulus, a temperature above 37 \u00b0C.",
    "molecular function: kinase activity. Catalysis of the transfer of a phosphate group, "
    "usually from ATP, to a substrate molecule.",
    "cellular component: \u03b2-sheet and \u03b1-helix bundle. A text with Greek letters and "
    "an accent: prot\u00e9ine.",
    "biological process: a long definition. "
    + " ".join(f"Sentence {i} of a definition the encoder truncates." for i in range(60)),
)

#: The platform's rule for a definition: the first quoted string of a ``def:`` line.
_DEFINITION = re.compile(r'def:\s*"(.*?)"')


@dataclass(frozen=True)
class TermText:
    """A live term's aspect, name and definition, as the snapshot's archived OBO gives them."""

    go_id: str
    aspect: str
    name: str
    definition: str | None

    @property
    def text(self) -> str:
        return term_text(self.aspect, self.name, self.definition)


def term_text(aspect: str, name: str, definition: str | None) -> str:
    """``"<namespace>: <name>."``, then a space and the definition when there is one."""
    text = f"{NAMESPACE_NAMES.get(aspect, aspect)}: {name}."
    if definition:
        text += f" {definition}"
    return text


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _term_line(term: dict[str, Any], line: str) -> None:
    """One line of a ``[Term]`` stanza, read as ``load_ontology_snapshot`` reads it."""
    if line.startswith("id: GO:"):
        term["go_id"] = line.split(None, 1)[1].strip()
    elif line.startswith("name:"):
        term["name"] = line[5:].strip()
    elif line.startswith("namespace:"):
        term["namespace"] = line.split(None, 1)[1].strip()
    elif line.startswith("def:"):
        match = _DEFINITION.match(line)
        term["definition"] = match.group(1) if match else None
    elif line == "is_obsolete: true":
        term["is_obsolete"] = True


def snapshot_term_texts(obo_text: str) -> tuple[TermText, ...]:
    """The live terms of a snapshot's archived OBO with their texts, in ascending GO id.

    A term whose namespace is not one of the three, or that has no name, is refused: every
    live term of a snapshot gets a text.
    """
    terms: list[dict[str, Any]] = []
    term: dict[str, Any] | None = None
    for raw in obo_text.splitlines():
        line = raw.strip()
        if line.startswith("["):
            term = {} if line == "[Term]" else None
            if term is not None:
                terms.append(term)
            continue
        if term is not None and line and not line.startswith("!"):
            _term_line(term, line)
    texts = []
    for found in terms:
        if "go_id" not in found or found.get("is_obsolete"):
            continue
        aspect = NAMESPACES.get(found.get("namespace", ""))
        if aspect is None or not found.get("name"):
            raise ValueError(f"{found['go_id']} has no name or no namespace of the three")
        texts.append(TermText(found["go_id"], aspect, found["name"], found.get("definition")))
    return tuple(sorted(texts, key=lambda t: t.go_id))


# The cache ---------------------------------------------------------------------------------


class TextCache:
    """sha256 of a text -> its vector, read and written whole, for one encoder revision.

    The file records the encoder and the revision its vectors are of; a cache of another
    revision, or one that records none, is refused rather than read."""

    def __init__(self, path: Path, revision: str = TEXT_ENCODER_REVISION) -> None:
        self.path = path
        self.encoder = np.asarray([TEXT_ENCODER, revision], dtype=np.str_)
        self.vectors: dict[str, np.ndarray] = {}
        if path.exists():
            with np.load(path, allow_pickle=False) as stored:
                if "encoder" not in stored.files:
                    raise TermCodesRefused(f"the text cache {path} records no encoder")
                encoder = [str(part) for part in stored["encoder"]]
                if encoder != self.encoder.tolist():
                    raise TermCodesRefused(
                        f"the text cache {path} holds the vectors of {'@'.join(encoder)}, not "
                        f"of {'@'.join(self.encoder.tolist())}"
                    )
                hashes = [str(h) for h in stored["hashes"]]
                vectors = np.asarray(stored["vectors"], dtype=np.float32)
            if len(hashes) != len(vectors):
                raise TermCodesRefused(
                    f"the text cache {path} holds {len(hashes)} hashes and {len(vectors)} vectors"
                )
            row_of = lookup_by(range(len(hashes)), hashes.__getitem__, context=str(path))
            self.vectors = {digest: vectors[row] for digest, row in row_of.items()}

    def missing(self, texts: Sequence[str]) -> list[str]:
        """The distinct texts whose vector the cache lacks, in ascending sha256."""
        todo = {text_sha256(text): text for text in texts}
        return [todo[h] for h in sorted(todo) if h not in self.vectors]

    def add(self, texts: Sequence[str], vectors: np.ndarray) -> None:
        for text, vector in zip(texts, vectors, strict=True):
            self.vectors[text_sha256(text)] = np.asarray(vector, dtype=np.float32)

    def vectors_of(self, texts: Sequence[str]) -> np.ndarray:
        """``(len(texts), d)`` float32, every text cached."""
        return np.stack([self.vectors[text_sha256(text)] for text in texts]).astype(np.float32)

    def save(self) -> None:
        """Written to a part file and renamed, so a stopped job never leaves half a cache."""
        hashes = sorted(self.vectors)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED) as archive:
            for name, array in (
                ("encoder", self.encoder),
                ("hashes", np.asarray(hashes, dtype=np.str_)),
                ("vectors", np.stack([self.vectors[h] for h in hashes]).astype(np.float32)),
            ):
                entry = zipfile.ZipInfo(f"{name}.npy", date_time=(1980, 1, 1, 0, 0, 0))
                with archive.open(entry, "w", force_zip64=True) as handle:
                    np.lib.format.write_array(handle, array, allow_pickle=False)
        part = self.path.with_name(self.path.name + ".part")
        part.write_bytes(buffer.getvalue())
        part.replace(self.path)


# The encoder -------------------------------------------------------------------------------


def refuse_another_encoder(model_dir: Path) -> None:
    """Refuse unless every file the encoder reads hashes as the pinned revision's."""
    wrong = []
    for name, expected in TEXT_ENCODER_FILES.items():
        path = model_dir / name
        if not path.is_file():
            wrong.append(f"{name} (missing)")
            continue
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            for block in iter(lambda: handle.read(1 << 22), b""):
                digest.update(block)
        if digest.hexdigest() != expected:
            wrong.append(f"{name} (sha256 {digest.hexdigest()})")
    if wrong:
        raise TermCodesRefused(
            f"{model_dir} is not {TEXT_ENCODER} at {TEXT_ENCODER_REVISION}: {', '.join(wrong)}"
        )


def _batches(lengths: Sequence[int], batch_size: int, max_padded_tokens: int) -> list[list[int]]:
    """Text positions in ascending length, cut so no batch pads past ``max_padded_tokens``."""
    order = sorted(range(len(lengths)), key=lambda i: (lengths[i], i))
    batches: list[list[int]] = [[]]
    for i in order:  # ascending length: the newcomer sets the batch's padded length
        current = batches[-1]
        if current and (
            len(current) == batch_size or (len(current) + 1) * lengths[i] > max_padded_tokens
        ):
            batches.append([])
        batches[-1].append(i)
    return [batch for batch in batches if batch]


def _tokenizer(model_dir: Path) -> Any:
    from transformers import AutoTokenizer

    return AutoTokenizer.from_pretrained(model_dir, local_files_only=True)


def token_lengths(texts: Sequence[str], model_dir: Path) -> list[int]:
    """Each text's count of tokens before truncation."""
    if not texts:
        return []
    return [len(ids) for ids in _tokenizer(model_dir)(list(texts), truncation=False)["input_ids"]]


def encode_texts(
    texts: Sequence[str],
    model_dir: Path,
    device: str = "cpu",
    batch_size: int = 64,
    max_padded_tokens: int = 16384,
) -> tuple[np.ndarray, int]:
    """The unit-length mean-pooled vectors of ``texts``, ``(len(texts), 768)`` float32, and
    the count of texts longer than the encoder's 384 tokens (truncated)."""
    import torch
    import torch.nn.functional as functional
    from transformers import AutoModel

    if not texts:
        return np.zeros((0, TEXT_ENCODER_DIMENSION), dtype=np.float32), 0
    tokenizer = _tokenizer(model_dir)
    full = token_lengths(texts, model_dir)
    truncated = sum(n > TEXT_ENCODER_MAX_TOKENS for n in full)
    lengths = [min(n, TEXT_ENCODER_MAX_TOKENS) for n in full]
    model = AutoModel.from_pretrained(model_dir, local_files_only=True).to(device).eval()
    out = np.zeros((len(texts), TEXT_ENCODER_DIMENSION), dtype=np.float32)
    with torch.inference_mode():
        for batch in _batches(lengths, batch_size, max_padded_tokens):
            encoded = tokenizer(
                [texts[i] for i in batch],
                padding=True,
                truncation=True,
                max_length=TEXT_ENCODER_MAX_TOKENS,
                return_tensors="pt",
            ).to(device)
            states = model(**encoded).last_hidden_state
            mask = encoded["attention_mask"].unsqueeze(-1).to(states.dtype)
            pooled = (states * mask).sum(1) / mask.sum(1).clamp(min=1e-9)
            out[batch] = functional.normalize(pooled.float(), dim=-1).cpu().numpy()
    return out, int(truncated)
