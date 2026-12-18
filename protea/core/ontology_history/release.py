"""One paired GO release read from its folder: facts, plus layer, dating, truth and mappings.

The files of a release are read where the history-source fetch keeps them
(:mod:`.layout`, decision B3 (a), addendum 2.2), flat under the release's folder:

* ``<root>/<folder>/go.obo``, required: layer ``go``, every signal;
* ``go-basic.obo`` where present: the truth view (2.7);
* ``go-plus.obo`` and ``go-plus.json``: layer ``plus``, every fact go-plus states that
  ``go.obo`` does not, read from the obo where the folder holds it and from the JSON
  otherwise; in a folder holding both, the JSON is read too and the two readers'
  disagreements on the kinds both produce are counted per kind, never refused;
* ``external2go/`` and ``GO.references``: the mapping history (3).

OWL files are never read (B3 (a)). A file the folder does not hold is recorded as absent;
the build checks first that the folder holds exactly its declared files, so an absence is
the archive's. Every file read is dated (invariant 31) and refused when dated after the
release's earliest snapshot. The plus source's own date is recorded beside its folder's,
so a go-plus file that was not regenerated (go-plus.obo stopped at 2017-03-31 while the
folders of 2017-04-01 .. 2018-02-01 still hold it) is visible per release.

Standard library and the readers of this package only.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from protea.core.ontology_history.axis import GoRelease
from protea.core.ontology_history.dating import (
    FileDating,
    file_dating,
    graph_version_texts,
    header_comment_lines,
    own_date,
    refuse_after,
)
from protea.core.ontology_history.facts import PLUS_KINDS, Fact, Layer, kind_name
from protea.core.ontology_history.layout import mapping_folder, single_file
from protea.core.ontology_history.mappings import (
    MappingFile,
    go_ref_facts,
    read_mapping_folder,
)
from protea.core.ontology_history.obo import DATING_HEADER_TAGS, OboRead, obo_facts, read_obo
from protea.core.ontology_history.obograph import read_graph
from protea.core.ontology_history.truth import (
    TWO_BUILDS,
    TruthCheck,
    TruthViewRefused,
    check_release,
)


class ReleaseRefused(ValueError):
    """A paired release whose files cannot be read as the store needs them."""


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 22), b""):
            digest.update(block)
    return digest.hexdigest()


@dataclass(frozen=True)
class ReleaseFiles:
    """Where one release's files are, ``None`` for each the folder does not hold."""

    go_obo: Path
    go_basic: Path | None
    go_plus_obo: Path | None
    go_plus_json: Path | None
    external2go: Path
    go_references: Path | None

    @classmethod
    def under(cls, root: Path, release: GoRelease) -> ReleaseFiles:
        """The release's files where the fetch keeps them (:func:`.layout.local_path`)."""
        folder = release.folder

        def present(kind: str) -> Path | None:
            path = single_file(root, folder, kind)
            return path if path.is_file() else None

        go_obo = present("go_obo")
        if go_obo is None:
            raise ReleaseRefused(
                f"{single_file(root, folder, 'go_obo')} is missing: every paired release "
                "reads its go.obo"
            )
        return cls(
            go_obo=go_obo,
            go_basic=present("go_basic_obo"),
            go_plus_obo=present("go_plus_obo"),
            go_plus_json=present("go_plus_json"),
            external2go=mapping_folder(root, folder),
            go_references=present("go_references"),
        )


@dataclass
class ReleaseRead:
    """Everything the store keeps of one release."""

    release: GoRelease
    files: ReleaseFiles
    facts: set[Fact]
    plus_source: str
    truth: TruthCheck
    mappings: list[MappingFile] | None
    go_refs: set[tuple[str, str, str, bool]] | None
    dating: list[FileDating] = field(default_factory=list)
    sources: list[dict[str, Any]] = field(default_factory=list)
    reader_disagreements: dict[str, dict[str, int]] = field(default_factory=dict)
    header: dict[str, str] = field(default_factory=dict)
    plus_file_dates: dict[str, date | None] = field(default_factory=dict)


@dataclass(frozen=True)
class PlusLayer:
    """The plus layer of one release, its source, the readers' disagreements, own dates."""

    facts: set[Fact]
    source: str
    disagreements: dict[str, dict[str, int]]
    file_dates: dict[str, date | None]


def _header_only(path: Path) -> OboRead:
    """An obo file's header, read up to its first stanza."""

    def lines() -> Iterable[str]:
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if line.startswith("["):
                    return
                yield line

    return obo_facts(lines(), int(Layer.GO))


def _dating_texts(read: OboRead) -> list[str]:
    return [value for tag, value in read.header if tag in DATING_HEADER_TAGS]


def _data_version(read: OboRead) -> str:
    return (read.header_values("data-version") or [""])[0]


def _disagreements(obo: set[Fact], graph: set[Fact]) -> dict[str, dict[str, int]]:
    """The two readers' differences on the kinds both produce (:data:`.facts.PLUS_KINDS`)."""
    obo = {f for f in obo if f.kind in PLUS_KINDS}
    graph = {f for f in graph if f.kind in PLUS_KINDS}
    only_obo = Counter(kind_name(f.kind) for f in obo - graph)
    only_json = Counter(kind_name(f.kind) for f in graph - obo)
    return {
        kind: {"only_obo": only_obo[kind], "only_json": only_json[kind]}
        for kind in sorted(set(only_obo) | set(only_json))
    }


def _without_go(plus: set[Fact], go: set[Fact]) -> set[Fact]:
    """The plus layer: every fact of go-plus, of every kind, that go.obo does not state."""
    stated = {fact[:4] for fact in go}
    return {f for f in plus if f[:4] not in stated}


class _Reading:
    """The state of one release's read: what is dated and what is recorded."""

    def __init__(self, release: GoRelease, files: ReleaseFiles) -> None:
        self.release = release
        self.files = files
        self.dating: list[FileDating] = []
        self.sources: list[dict[str, Any]] = []

    def date(self, kind: str, path: Path, texts: Iterable[str]) -> None:
        dating = file_dating(kind, self.release.folder, texts)
        refuse_after(dating, self.release.earliest_goa_date, str(path))
        self.dating.append(dating)
        self.sources.append(
            {
                "folder": self.release.folder.isoformat(),
                "kind": kind,
                "name": path.name,
                "bytes": path.stat().st_size,
                "sha256": file_sha256(path),
            }
        )

    def plus_layer(self, go: set[Fact]) -> PlusLayer:
        files = self.files
        dates: dict[str, date | None] = {}
        obo_plus: set[Fact] | None = None
        if files.go_plus_obo is not None:
            read = read_obo(files.go_plus_obo, int(Layer.PLUS))
            self.date("go_plus_obo", files.go_plus_obo, _dating_texts(read))
            obo_plus = read.facts
            dates["obo"] = own_date([_data_version(read)])
        if files.go_plus_json is None:
            if obo_plus is None:
                return PlusLayer(set(), "none", {}, dates)
            return PlusLayer(_without_go(obo_plus, go), "obo", {}, dates)
        graph = read_graph(files.go_plus_json, int(Layer.PLUS))
        self.date("go_plus_json", files.go_plus_json, graph_version_texts(graph.metadata))
        # The file's own date is its first graph's version; the others are its imports'.
        dates["json"] = own_date(graph_version_texts(graph.metadata[:1]))
        if obo_plus is None:
            return PlusLayer(_without_go(graph.facts, go), "json", {}, dates)
        disagreements = _disagreements(obo_plus, graph.facts)
        return PlusLayer(_without_go(obo_plus, go), "obo", disagreements, dates)

    def mapping_history(self) -> list[MappingFile] | None:
        found = read_mapping_folder(self.files.external2go)
        for mapping in found or []:
            path = self.files.external2go / mapping.name
            self.date(f"mapping:{mapping.name}", path, header_comment_lines(mapping.version_lines))
        return found

    def catalogue(self) -> set[tuple[str, str, str, bool]] | None:
        path = self.files.go_references
        if path is None:
            return None
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        self.date("go_references", path, header_comment_lines(lines))
        return go_ref_facts(lines)


def read_release(root: Path, release: GoRelease, two_builds: Collection[str] = ()) -> ReleaseRead:
    """One paired release read whole, with the folders two builds are declared for.

    Refused when a file is dated after its snapshot, and when the release's two obo files
    name one build whose truth views differ and ``two_builds`` does not declare the folder
    (decision B15): the verdict states a fact about GO's packaging, so a release in that
    state that nobody declared is more likely a defect in our own reader.
    """
    files = ReleaseFiles.under(root, release)
    reading = _Reading(release, files)
    go = read_obo(files.go_obo, int(Layer.GO))
    reading.date("go_obo", files.go_obo, _dating_texts(go))
    basic_version = ""
    if files.go_basic is not None:
        basic = _header_only(files.go_basic)
        reading.date("go_basic", files.go_basic, _dating_texts(basic))
        basic_version = _data_version(basic)
    truth = check_release(files.go_obo, files.go_basic, (_data_version(go), basic_version))
    if truth.record["verdict"] == TWO_BUILDS and release.folder.isoformat() not in two_builds:
        raise TruthViewRefused(
            f"{files.go_basic}: one data-version {basic_version}, and its view differs from "
            f"go.obo's {truth.record['go_obo_to_go_basic_pairs_added']} pairs added and "
            f"{truth.record['go_obo_to_go_basic_pairs_removed']} removed, and "
            f"releases_with_two_builds.tsv does not declare {release.folder.isoformat()}"
        )
    plus = reading.plus_layer(go.facts)
    return ReleaseRead(
        release=release,
        files=files,
        facts=go.facts | plus.facts,
        plus_source=plus.source,
        truth=truth,
        mappings=reading.mapping_history(),
        go_refs=reading.catalogue(),
        dating=reading.dating,
        sources=reading.sources,
        reader_disagreements=plus.disagreements,
        header={
            "data_version": _data_version(go),
            "date": (go.header_values("date") or [""])[0],
            "format_version": (go.header_values("format-version") or [""])[0],
            "go_basic_data_version": basic_version,
        },
        plus_file_dates=plus.file_dates,
    )


__all__ = [
    "PlusLayer",
    "ReleaseFiles",
    "ReleaseRead",
    "ReleaseRefused",
    "file_sha256",
    "read_release",
]
