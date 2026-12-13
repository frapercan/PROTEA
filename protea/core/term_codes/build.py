"""``python -m protea.core.term_codes.build``: the GO term codes of an instance's opening cuts.

Run on a cluster by ``deploy/cluster/term_codes.sh`` (ADR-D69, decisions 3 and 6), from
files placed beforehand and nothing downloaded:

- ``--archived-obo-dir``: each opening cut's archived OBO, the file the platform archived for
  the cut's ontology snapshot (``archive_ontology_snapshot``), named ``<cut>.obo``. It gives
  the live terms, the axis of every file, and their names and definitions;
- ``--full-obo-dir``: the full ``go.obo`` of each snapshot's GO release, fetched on the login
  node by ``fetch_source.sh``'s GO rule; one is found by its ``data-version``;
- ``--model-dir``: the admitted text encoder at its pinned revision, every file hashed;
- ``--not-after``: the instance's cut date. Any OBO, archived or full, dated after it is
  refused: no ontology or text dated after the instance's cut is read.

A mode writes one file per snapshot (:func:`protea.core.term_codes.manifest.file_name`):
``text``, ``ontology`` and ``typed_relation_profile``; ``manifest`` then lists the files in
``term-codes.json``, whose sha256 is the payload of ``load_term_codes``; ``all`` runs the
four in that order. A file already written by the same build is kept, so a job its time
limit stopped resumes. ``sample`` is the pilot: the first cut's first 1,000 texts and the ten
fixture texts, two epochs of the ontology's training and the first cut's typed profile,
timed, in ``sample/term-codes-sample.json`` (status ``measurement``, never loaded).

The stage refuses (exit 2), before it writes a file, a release dated after ``not_after``, a
snapshot without exactly one full ``go.obo`` of its ``data-version``, a full ``go.obo`` whose
live terms are not the snapshot's (naming the counts), an encoder whose files differ from the
pinned revision's, and a file already in ``--out`` from another build. Exit 0 written, 1
failed.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np

from protea.core.file_stage import environment, write_record
from protea.core.term_codes.codes import (
    TermCodes,
    TermCodesRefused,
    build_term_codes,
    read_term_codes,
    term_codes_bytes,
)
from protea.core.term_codes.manifest import (
    MANIFEST_FILE,
    file_name,
    manifest_document,
    manifest_entry,
)
from protea.core.term_codes.ontology import (
    ANCESTOR_RELATIONS,
    OntologyRelations,
    OntologyTrainingSettings,
    ontology_graph,
    read_ontology_relations,
    release_date,
    train_ontology_codes,
)
from protea.core.term_codes.text import (
    FIXTURE_TEXTS,
    TEXT_ENCODER,
    TEXT_ENCODER_LICENCE,
    TEXT_ENCODER_MAX_TOKENS,
    TEXT_ENCODER_RELEASED,
    TEXT_ENCODER_REVISION,
    TermText,
    TextCache,
    encode_texts,
    refuse_another_encoder,
    snapshot_term_texts,
    token_lengths,
)
from protea.core.term_codes.typed_relations import (
    CONTEXT_SMOOTHING,
    PROFILE_DIMENSION,
    typed_relation_codes,
    typed_relation_profile,
)

__all__ = [
    "MODES",
    "ArchivedSnapshot",
    "Build",
    "archived_snapshots",
    "deterministic_on_a_card",
    "full_release_of",
    "main",
]

MODES = ("text", "ontology", "typed_relation_profile", "manifest", "all", "sample")
#: The packages whose versions a file records.
PACKAGES = ("numpy", "scipy", "pyarrow", "torch", "transformers", "tokenizers")
TEXT_CACHE = "text-cache.npz"
SAMPLE_DIR = "sample"
SAMPLE_RECORD = "term-codes-sample.json"
SAMPLE_TEXTS = 1000
SAMPLE_EPOCHS = 2


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _data_version(path: Path) -> str:
    """The ``data-version:`` of an OBO file's header, read before its first stanza."""
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if line.startswith("["):
                break
            if line.startswith("data-version:"):
                return line.split(":", 1)[1].strip()
    raise TermCodesRefused(f"{path} has no data-version in its header")


def _refuse_after(path: Path, data_version: str, not_after: date) -> None:
    try:
        released = release_date(data_version)
    except ValueError as error:
        raise TermCodesRefused(f"{path}: {error}") from error
    if released > not_after:
        raise TermCodesRefused(
            f"{path} is the GO release of {released}, after the instance's cut {not_after}"
        )


@dataclass(frozen=True)
class ArchivedSnapshot:
    """An opening cut's archived OBO: its digest, its release and its live terms' texts."""

    cut_release: int
    path: Path
    sha256: str
    data_version: str
    texts: tuple[TermText, ...]

    @property
    def go_ids(self) -> tuple[str, ...]:
        return tuple(t.go_id for t in self.texts)


def archived_snapshots(directory: Path, not_after: date) -> tuple[ArchivedSnapshot, ...]:
    """The archived OBOs ``<cut>.obo`` of the directory, in ascending cut."""
    paths = sorted(directory.glob("*.obo"))
    if not paths or any(not p.stem.isdigit() for p in paths):
        raise TermCodesRefused(f"{directory} holds no archived OBO, or one not named <cut>.obo")
    snapshots = []
    for path in sorted(paths, key=lambda p: int(p.stem)):
        data = path.read_bytes()
        data_version = _data_version(path)
        _refuse_after(path, data_version, not_after)
        try:
            texts = snapshot_term_texts(data.decode("utf-8"))
        except ValueError as error:
            raise TermCodesRefused(f"{path}: {error}") from error
        snapshots.append(ArchivedSnapshot(int(path.stem), path, _sha256(data), data_version, texts))
    return tuple(snapshots)


def full_release_of(
    directory: Path, snapshot: ArchivedSnapshot, not_after: date
) -> tuple[Path, OntologyRelations]:
    """The one full ``go.obo`` of the snapshot's ``data-version``, with the same live terms."""
    found: dict[str, list[Path]] = {}
    for path in sorted(directory.rglob("go.obo")):
        data_version = _data_version(path)
        _refuse_after(path, data_version, not_after)
        found.setdefault(data_version, []).append(path)
    paths = found.get(snapshot.data_version, [])
    if len(paths) != 1:
        raise TermCodesRefused(
            f"{len(paths)} full go.obo of {snapshot.data_version} under {directory}; "
            f"one is needed (found {sorted(found)})"
        )
    relations = read_ontology_relations(paths[0].read_text(encoding="utf-8"))
    live, held = set(relations.live_terms), set(snapshot.go_ids)
    if live != held:
        raise TermCodesRefused(
            f"the full go.obo of {snapshot.data_version} lacks {len(held - live)} live terms "
            f"of cut {snapshot.cut_release}'s snapshot and adds {len(live - held)}"
        )
    return paths[0], relations


# One build -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Build:
    """A run's inputs, bound and output folder."""

    archived_obo_dir: Path
    full_obo_dir: Path
    model_dir: Path
    out: Path
    revision: str
    not_after: date
    device: str

    def identity(
        self, source: str, snapshot: ArchivedSnapshot, construction: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "term_code_source": source,
            "cut_release": snapshot.cut_release,
            "obo_version": snapshot.data_version,
            "archived_obo_sha256": snapshot.sha256,
            "construction": construction,
            "code_revision": self.revision,
        }

    def refuse_another_build(
        self, path: Path, codes: TermCodes, snapshot: ArchivedSnapshot
    ) -> None:
        """A file is this build's when it states this build's source, cut, release, archived
        OBO and revision; any other is refused."""
        mine = self.identity(codes.source, snapshot, {})
        stated = {key: codes.document[key] for key in mine if key != "construction"}
        if stated != {key: value for key, value in mine.items() if key != "construction"}:
            raise TermCodesRefused(f"{path} is the file of another build: {stated}")

    def kept(self, source: str, snapshot: ArchivedSnapshot) -> bool:
        """Whether this build already wrote the file; a file of another build is refused."""
        path = self.out / file_name(source, snapshot.cut_release)
        if not path.exists():
            return False
        self.refuse_another_build(path, read_term_codes(path), snapshot)
        print(f"kept {path.name}", flush=True)
        return True

    def write(self, codes: TermCodes) -> Path:
        """The file, written to a part file and renamed."""
        path = self.out / file_name(codes.source, codes.cut_release)
        part = path.with_name(path.name + ".part")
        part.write_bytes(term_codes_bytes(codes))
        part.replace(path)
        record = codes.whitening.record
        print(
            f"wrote {path.name}: {codes.document['live_terms']} terms, "
            f"{record['input_dimension']} values kept as {record['kept_dimension']}",
            flush=True,
        )
        return path

    def run_environment(self) -> dict[str, Any]:
        return environment(self.device, PACKAGES)


def _full_obo(path: Path, relations: OntologyRelations) -> dict[str, Any]:
    data = path.read_bytes()
    return {
        "file": path.name,
        "folder": path.parent.name,
        "data_version": relations.data_version,
        "sha256": _sha256(data),
        "bytes": len(data),
    }


def build_ontology(build: Build, snapshots: Sequence[ArchivedSnapshot]) -> None:
    """The source ``ontology``: the anc2vec rewrite over each snapshot's full release."""
    settings = OntologyTrainingSettings()
    for snapshot in snapshots:
        if build.kept("ontology", snapshot):
            continue
        started = time.monotonic()
        path, relations = full_release_of(build.full_obo_dir, snapshot, build.not_after)
        graph = ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)
        training = train_ontology_codes(graph, settings, build.device)
        construction = {
            "method": "anc2vec, rewritten after the authors' code",
            "full_obo": _full_obo(path, relations),
            "relations": sorted(ANCESTOR_RELATIONS),
            "across_aspects": True,
            "roots_as_inputs": False,
            "settings": asdict(settings),
            "best_epoch": training.best_epoch,
            "best_loss": training.best_loss,
            "losses": list(training.losses),
            "cycles": [list(c) for c in graph.cycles],
            "device": build.device,
            "deterministic_algorithms": _deterministic_algorithms(),
            "nondeterministic_operations": list(training.nondeterministic_operations),
            "environment": build.run_environment(),
            "seconds": round(time.monotonic() - started, 1),
        }
        identity = build.identity("ontology", snapshot, construction)
        build.write(build_term_codes(identity, graph.go_ids, training.vectors))


def build_typed_relation_profile(build: Build, snapshots: Sequence[ArchivedSnapshot]) -> None:
    """The source ``typed_relation_profile`` of each snapshot's full release."""
    for snapshot in snapshots:
        if build.kept("typed_relation_profile", snapshot):
            continue
        started = time.monotonic()
        path, relations = full_release_of(build.full_obo_dir, snapshot, build.not_after)
        profile = typed_relation_profile(relations)
        vectors, rank = typed_relation_codes(profile)
        construction = {
            "method": "positive mutual information of the typed relational profile, "
            "factored by a truncated singular value decomposition",
            "full_obo": _full_obo(path, relations),
            "blocks": profile.block_entries(),
            "features": int(profile.matrix.shape[1]),
            "dimension": PROFILE_DIMENSION,
            "rank": rank,
            "context_smoothing": CONTEXT_SMOOTHING,
            "seed": 0,
            "cycles": [list(c) for c in profile.graph.cycles],
            "environment": build.run_environment(),
            "seconds": round(time.monotonic() - started, 1),
        }
        identity = build.identity("typed_relation_profile", snapshot, construction)
        build.write(build_term_codes(identity, profile.graph.go_ids, vectors))


def _encoder() -> dict[str, Any]:
    return {
        "repository": TEXT_ENCODER,
        "revision": TEXT_ENCODER_REVISION,
        "released": TEXT_ENCODER_RELEASED,
        "licence": TEXT_ENCODER_LICENCE,
    }


def build_text(build: Build, snapshots: Sequence[ArchivedSnapshot]) -> None:
    """The source ``text``: every distinct text encoded once, cached by its sha256."""
    todo = [s for s in snapshots if not build.kept("text", s)]
    if not todo:
        return
    refuse_another_encoder(build.model_dir)
    started = time.monotonic()
    cache = TextCache(build.out / TEXT_CACHE)
    missing = cache.missing([t.text for s in todo for t in s.texts])
    if missing:
        vectors, _ = encode_texts(missing, build.model_dir, build.device)
        cache.add(missing, vectors)
        cache.save()
    print(f"{len(missing)} texts encoded in {time.monotonic() - started:.0f} s", flush=True)
    for snapshot in todo:
        texts = [t.text for t in snapshot.texts]
        lengths = token_lengths(texts, build.model_dir)
        construction = {
            "encoder": _encoder(),
            "text_form": "<namespace>: <name>. <definition>",
            "pooling": "mean of the token states over the attention mask",
            "normalised": True,
            "max_tokens": TEXT_ENCODER_MAX_TOKENS,
            "truncated_texts": sum(n > TEXT_ENCODER_MAX_TOKENS for n in lengths),
            "distinct_texts": len(set(texts)),
            "device": build.device,
            "environment": build.run_environment(),
        }
        identity = build.identity("text", snapshot, construction)
        build.write(build_term_codes(identity, snapshot.go_ids, cache.vectors_of(texts)))


def build_manifest(build: Build, snapshots: Sequence[ArchivedSnapshot]) -> str:
    """``term-codes.json`` over the files of the folder; returns its sha256.

    Refused unless every file is this build's, as :meth:`Build.kept` refuses one (so a file
    written by another revision is never listed under this one), and every source the folder
    holds has a file for every archived snapshot and for no other cut, so a source is listed
    for the whole instance or not at all."""
    by_cut = {s.cut_release: s for s in snapshots}
    entries = []
    for path in sorted(build.out.glob("*.npz")):
        if path.name == TEXT_CACHE:
            continue
        codes = read_term_codes(path)
        snapshot = by_cut.get(codes.cut_release)
        if snapshot is None:
            raise TermCodesRefused(
                f"{path} is of cut {codes.cut_release}, which no archived OBO is"
            )
        build.refuse_another_build(path, codes, snapshot)
        entries.append(manifest_entry(path, codes))
    cuts = sorted(by_cut)
    for source in sorted({e["term_code_source"] for e in entries}):
        held = sorted(e["cut_release"] for e in entries if e["term_code_source"] == source)
        if held != cuts:
            raise TermCodesRefused(
                f"the {source} files are of the cuts {held}; the archived snapshots are {cuts}"
            )
    context = {
        "code_revision": build.revision,
        "not_after": build.not_after.isoformat(),
        "archived_obo": [
            {"cut_release": s.cut_release, "data_version": s.data_version, "sha256": s.sha256}
            for s in snapshots
        ],
        "environment": build.run_environment(),
    }
    document = manifest_document(entries, context)
    write_record(build.out / MANIFEST_FILE, document)
    digest = _sha256((build.out / MANIFEST_FILE).read_bytes())
    print(f"wrote {MANIFEST_FILE} ({len(entries)} files) sha256 {digest}", flush=True)
    return digest


# The pilot -----------------------------------------------------------------------------------


def _timed(step: Callable[[], Any]) -> tuple[Any, float]:
    started = time.monotonic()
    result = step()
    return result, time.monotonic() - started


def build_sample(build: Build, snapshots: Sequence[ArchivedSnapshot]) -> None:
    """The pilot: rates and projections, and the fixture texts' vectors; never loaded."""
    first = snapshots[0]
    folder = build.out / SAMPLE_DIR
    folder.mkdir(parents=True, exist_ok=True)
    refuse_another_encoder(build.model_dir)
    texts = [t.text for t in first.texts[:SAMPLE_TEXTS]]
    (encoded, _), text_seconds = _timed(lambda: encode_texts(texts, build.model_dir, build.device))
    (fixture, _), _ = _timed(lambda: encode_texts(FIXTURE_TEXTS, build.model_dir, build.device))
    np.savez(folder / "fixture-text-vectors.npz", texts=np.array(FIXTURE_TEXTS), vectors=fixture)
    path, relations = full_release_of(build.full_obo_dir, first, build.not_after)
    graph = ontology_graph(relations, ANCESTOR_RELATIONS, across_aspects=True)
    settings = OntologyTrainingSettings(epochs=SAMPLE_EPOCHS)
    _, ontology_seconds = _timed(lambda: train_ontology_codes(graph, settings, build.device))
    (_, rank), typed_seconds = _timed(
        lambda: typed_relation_codes(typed_relation_profile(relations))
    )
    distinct = len({t.text for s in snapshots for t in s.texts})
    record = {
        "status": "measurement",
        "code_revision": build.revision,
        "not_after": build.not_after.isoformat(),
        "cut_release": first.cut_release,
        "full_obo": _full_obo(path, relations),
        "text": {"texts": len(encoded), "seconds": text_seconds, "distinct_texts": distinct},
        "ontology": {"epochs": SAMPLE_EPOCHS, "seconds": ontology_seconds, "terms": graph.n},
        "typed_relation_profile": {"seconds": typed_seconds, "rank": rank},
        "projected_seconds": {
            "text": distinct * text_seconds / max(len(encoded), 1),
            "ontology": len(snapshots) * ontology_seconds * 100 / SAMPLE_EPOCHS,
            "typed_relation_profile": len(snapshots) * typed_seconds,
        },
        "fixture_texts_sha256": _sha256((folder / "fixture-text-vectors.npz").read_bytes()),
        "environment": build.run_environment(),
    }
    write_record(folder / SAMPLE_RECORD, record)
    print(f"measured; projected seconds {record['projected_seconds']}", flush=True)


# The command ---------------------------------------------------------------------------------

_STEPS: dict[str, tuple[Callable[[Build, Sequence[ArchivedSnapshot]], Any], ...]] = {
    "text": (build_text,),
    "ontology": (build_ontology,),
    "typed_relation_profile": (build_typed_relation_profile,),
    "manifest": (build_manifest,),
    "all": (build_text, build_ontology, build_typed_relation_profile, build_manifest),
    "sample": (build_sample,),
}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m protea.core.term_codes.build")
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--archived-obo-dir", type=Path, required=True)
    parser.add_argument("--full-obo-dir", type=Path, required=True)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--revision", required=True, help="the code revision this runs")
    parser.add_argument("--not-after", type=date.fromisoformat, required=True)
    parser.add_argument("--device", default=None, help="cuda or cpu; cuda when a card is seen")
    return parser


def deterministic_on_a_card() -> None:
    """torch's deterministic algorithms for a run on a card, set before its first call.

    cuBLAS reads its workspace setting when its first handle is made, so it is set here, at
    the start, as ``term_codes.sh`` also exports it. An operation without a deterministic
    implementation warns instead of stopping the job, and the ontology source's file names
    it (``construction.nondeterministic_operations``)."""
    import torch

    os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    torch.use_deterministic_algorithms(True, warn_only=True)


def _deterministic_algorithms() -> bool:
    try:
        import torch
    except ImportError:
        return False
    return bool(torch.are_deterministic_algorithms_enabled())


def _device(asked: str | None) -> str:
    if asked:
        return asked
    try:
        import torch
    except ImportError:
        return "cpu"
    return "cuda" if torch.cuda.is_available() else "cpu"


def main(argv: Sequence[str] | None = None) -> int:
    """0 written, 2 refused before anything was written; anything else raises (exit 1)."""
    args = _parser().parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    build = Build(
        args.archived_obo_dir,
        args.full_obo_dir,
        args.model_dir,
        args.out,
        args.revision,
        args.not_after,
        _device(args.device),
    )
    if build.device != "cpu":
        deterministic_on_a_card()
    try:
        snapshots = archived_snapshots(build.archived_obo_dir, build.not_after)
        for step in _STEPS[args.mode]:
            step(build, snapshots)
    except TermCodesRefused as refused:
        print(f"REFUSED: {refused}", flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
