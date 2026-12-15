"""A small fetched GO root for the ontology history tests, and a build over it.

Four paired releases, each a folder written where the history-source fetch keeps it
(:func:`protea.core.ontology_history.layout.local_path`, from the archive paths a
declaration lists), with the declaration of its files beside the release list
(``go_history_files.tsv``), and the changes the store must record:

* ``2016-01-01`` (snapshot 150): go.obo only (no go-basic, no go-plus), mappings
  ``spkw2go`` and ``ec2go`` (the fetch never takes the folder's README);
* ``2016-02-01`` (snapshot 151): GO:0000004 merged into GO:0000002, GO:0000006 created,
  GO:0000008 renamed, GO:0000009 re-parented, a ``regulates`` edge added; go-basic with the
  same data-version; go-plus.obo; mappings ``spkw2go``, ``uniprotkb_kw2go`` and ``ec2go``;
* ``2016-03-01`` (snapshots 152, 153): GO:0000005 reinstated, GO:0000007 obsoleted with two
  successors (a split), GO:0000008 redefined, a logical definition added; a go-basic of
  another build (another data-version and view); go-plus.obo and go-plus.json both; no
  ``external2go`` folder;
* ``2016-04-01`` (snapshot 154): GO:0000010 moved to another aspect; go-basic with the same
  data-version; go-plus.json only; mappings ``uniprotkb_kw2go`` and ``ec2go`` (``spkw2go``
  gone, explained by its alias group); the GO_REF catalogue.
"""

from __future__ import annotations

import importlib.util
import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import Any

from protea.core.ontology_history import build
from protea.core.ontology_history.layout import (
    DECLARED_COLUMNS,
    DECLARED_FILES_NAME,
    MAPPING_FOLDER,
    SINGLE_PATHS,
    local_path,
)

ROOT_DIR = Path(__file__).resolve().parents[2]
DECLARED = ROOT_DIR / "deploy" / "cluster" / "declared_tables" / "ontology_history"
FOLDERS = ("2016-01-01", "2016-02-01", "2016-03-01", "2016-04-01")
SNAPSHOTS = (
    (150, "2016-01-12", "2016-01-01"),
    (151, "2016-02-09", "2016-02-01"),
    (152, "2016-03-08", "2016-03-01"),
    (153, "2016-03-29", "2016-03-01"),
    (154, "2016-04-11", "2016-04-01"),
)

TYPEDEFS = """
[Typedef]
id: part_of
name: part of
xref: BFO:0000050
is_transitive: true

[Typedef]
id: regulates
name: regulates
xref: RO:0002211
transitive_over: part_of
"""


def term(identifier: str, name: str, namespace: str, *lines: str) -> str:
    """One ``[Term]`` stanza."""
    body = "\n".join(lines)
    return f"\n[Term]\nid: {identifier}\nname: {name}\nnamespace: {namespace}\n{body}\n"


def header(data_version: str | None, date_line: str = "date: 01:01:2016 10:00") -> str:
    lines = ["format-version: 1.2"]
    if data_version is not None:
        lines.append(f"data-version: {data_version}")
    lines += [
        date_line,
        'subsetdef: gocheck_do_not_annotate "Term not to be used for direct annotation"',
        "ontology: go",
    ]
    return "\n".join(lines) + "\n"


def _roots() -> list[str]:
    return [
        term("GO:0008150", "biological_process", "biological_process"),
        term("GO:0003674", "molecular_function", "molecular_function"),
        term("GO:0005575", "cellular_component", "cellular_component"),
    ]


def go_terms(release: int) -> list[str]:
    """The terms of the scenario's go.obo at release ``release`` (0 to 3)."""
    found = _roots()
    found.append(
        term(
            "GO:0000001",
            "alpha process",
            "biological_process",
            'def: "The alpha \\"process\\"." [GOC:a, PMID:1]',
            'synonym: "alpha  pathway" EXACT []',
            'xref: Reactome:R-1 "alpha reaction"',
            "subset: gocheck_do_not_annotate",
            "is_a: GO:0008150 ! biological_process",
            "property_value: RO:0002161 NCBITaxon:4751",
            "created_by: curator",
        )
    )
    second = ["is_a: GO:0000001 ! alpha process"]
    if release >= 1:
        second.insert(0, "alt_id: GO:0000004")
    found.append(term("GO:0000002", "beta process", "biological_process", *second))
    found.append(term("GO:0000003", "gamma process", "biological_process", "is_a: GO:0008150"))
    if release == 0:
        found.append(term("GO:0000004", "delta process", "biological_process", "is_a: GO:0000001"))
    if release < 2:
        found.append(
            term(
                "GO:0000005",
                "obsolete epsilon process",
                "biological_process",
                "is_obsolete: true",
                "replaced_by: GO:0000001",
            )
        )
    else:
        found.append(
            term("GO:0000005", "epsilon process", "biological_process", "is_a: GO:0008150")
        )
    if release >= 1:
        found.append(term("GO:0000006", "zeta process", "biological_process", "is_a: GO:0000002"))
    if release < 2:
        found.append(term("GO:0000007", "eta process", "biological_process", "is_a: GO:0000003"))
    else:
        found.append(
            term(
                "GO:0000007",
                "obsolete eta process",
                "biological_process",
                "is_obsolete: true",
                "replaced_by: GO:0000001",
                "consider: GO:0000003",
            )
        )
    name = "theta process" if release == 0 else "theta biological process"
    definition = 'def: "Theta." [GOC:t]' if release < 2 else 'def: "Theta, defined again." [GOC:t]'
    found.append(term("GO:0000008", name, "biological_process", definition, "is_a: GO:0000003"))
    parent = "GO:0000002" if release == 0 else "GO:0000003"
    found.append(term("GO:0000009", "iota process", "biological_process", f"is_a: {parent}"))
    if release < 3:
        found.append(term("GO:0000010", "kappa activity", "molecular_function", "is_a: GO:0003674"))
    else:
        found.append(term("GO:0000010", "kappa activity", "biological_process", "is_a: GO:0008150"))
    lambda_lines = ["is_a: GO:0008150", "relationship: part_of GO:0000001 ! alpha process"]
    if release >= 1:
        lambda_lines.append("relationship: regulates GO:0000003")
    if release >= 2:
        lambda_lines += ["intersection_of: GO:0000001", "intersection_of: part_of GO:0000003"]
    found.append(term("GO:0000011", "lambda process", "biological_process", *lambda_lines))
    return found


DATA_VERSIONS = (
    "releases/2015-12-30",
    "releases/2016-01-31",
    "releases/2016-02-29",
    "releases/2016-03-31",
)


def go_obo(release: int) -> str:
    return header(DATA_VERSIONS[release]) + "".join(go_terms(release)) + TYPEDEFS


def go_basic(release: int) -> str | None:
    """go-basic: none at 0; the same build at 1 and 3; another build at 2."""
    if release == 0:
        return None
    if release == 2:
        terms = [t for t in go_terms(2) if "GO:0000009" not in t]
        return header("releases/2016-02-28") + "".join(terms) + TYPEDEFS
    terms = [t.replace("relationship: regulates GO:0000003\n", "") for t in go_terms(release)]
    return header(DATA_VERSIONS[release]) + "".join(terms) + TYPEDEFS


PLUS_EXTRA = (
    term("CHEBI:15377", "water", "external"),
    "\n[Term]\nid: GO:0000002\nrelationship: has_participant CHEBI:15377\n",
)


def go_plus_obo(release: int) -> str:
    plus_header = header(f"go/releases/{FOLDERS[release]}/extensions/go-plus.owl")
    return plus_header + "".join(go_terms(release)) + "".join(PLUS_EXTRA) + TYPEDEFS


def _iri(identifier: str) -> str:
    prefix, local = identifier.split(":")
    return f"http://purl.obolibrary.org/obo/{prefix}_{local}"


def go_plus_json(release: int, version: str | None = None) -> str:
    """The go-plus content of ``release`` as an obo-graph JSON document, the same facts."""
    names = {
        "GO:0008150": "biological_process",
        "GO:0000001": "alpha process",
        "GO:0000002": "beta process",
        "CHEBI:15377": "water",
    }
    nodes: list[dict[str, Any]] = [
        {
            "id": _iri(identifier),
            "lbl": name,
            "type": "CLASS",
            "meta": {
                "basicPropertyValues": [
                    {
                        "pred": "http://www.geneontology.org/formats/oboInOwl#hasOBONamespace",
                        "val": "external"
                        if identifier.startswith("CHEBI")
                        else "biological_process",
                    }
                ]
            },
        }
        for identifier, name in names.items()
    ]
    nodes.append(
        {
            "id": "http://purl.obolibrary.org/obo/RO_0000057",
            "lbl": "has participant",
            "type": "PROPERTY",
            "meta": {
                "basicPropertyValues": [
                    {
                        "pred": "http://www.geneontology.org/formats/oboInOwl#shorthand",
                        "val": "has_participant",
                    }
                ]
            },
        }
    )
    edges = [
        {
            "sub": _iri("GO:0000002"),
            "pred": "http://purl.obolibrary.org/obo/RO_0000057",
            "obj": _iri("CHEBI:15377"),
        },
        {"sub": _iri("CHEBI:15377"), "pred": "is_a", "obj": _iri("CHEBI:33259")},
    ]
    meta = {
        "version": version
        or f"http://purl.obolibrary.org/obo/go/releases/{FOLDERS[release]}/extensions/go-plus.owl"
    }
    return json.dumps({"graphs": [{"id": "go-plus", "meta": meta, "nodes": nodes, "edges": edges}]})


MAPPINGS = {
    "spkw2go": "!version date: 2015/12/20 10:00:00\nUniProtKB-KW:KW-0001 Alpha > GO:alpha process ; GO:0000001\n",
    "uniprotkb_kw2go": "!version date: 2016/01/20 10:00:00\nUniProtKB-KW:KW-0001 Alpha > GO:alpha process ; GO:0000001\n",
    "ec2go": "! Generated on 2015-12-30T07:53Z from the ontology 'go' with data version: 'releases/2015-12-30'\nEC:1.1.1.1 > GO:kappa activity ; GO:0000010\n",
}
GO_REFERENCES = """!
! Gene Ontology Reference Collection
!
go_ref_id: GO_REF:0000002
title: Gene Ontology annotation through association of InterPro records with GO terms.
year: 2001

go_ref_id: GO_REF:0000037
title: OBSOLETE Automatic transfer of keyword mapping
year: 2011
"""


def _write(path: Path, text: str | None) -> None:
    if text is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _place(root: Path, folder: str, kind: str, path: str, text: str | None) -> None:
    """One file of a release folder, written where the fetch keeps it."""
    _write(root / local_path(date.fromisoformat(folder), kind, path), text)


def write_archive(root: Path) -> Path:
    """The scenario's four release folders under ``root``, the fetched GO root."""
    files = {
        0: {"spkw2go": MAPPINGS["spkw2go"], "ec2go": MAPPINGS["ec2go"]},
        1: {
            **{n: MAPPINGS[n] for n in ("spkw2go", "uniprotkb_kw2go")},
            "ec2go": MAPPINGS["ec2go"] + "EC:1.1.1.2 > GO:kappa activity ; GO:0000010\n",
        },
        2: None,
        3: {n: MAPPINGS[n] for n in ("uniprotkb_kw2go", "ec2go")},
    }
    for release, folder in enumerate(FOLDERS):
        _place(root, folder, "go_obo", SINGLE_PATHS["go_obo"], go_obo(release))
        _place(root, folder, "go_basic_obo", SINGLE_PATHS["go_basic_obo"], go_basic(release))
        if release in (1, 2):
            _place(root, folder, "go_plus_obo", SINGLE_PATHS["go_plus_obo"], go_plus_obo(release))
        if release in (2, 3):
            _place(
                root, folder, "go_plus_json", SINGLE_PATHS["go_plus_json"], go_plus_json(release)
            )
        for name, text in (files[release] or {}).items():
            _place(root, folder, MAPPING_FOLDER, f"ontology/external2go/{name}", text)
    _place(root, FOLDERS[3], "go_references", SINGLE_PATHS["go_references"], GO_REFERENCES)
    return root


_KINDS_BY_NAME = {path.rsplit("/", 1)[-1]: kind for kind, path in SINGLE_PATHS.items()}


def write_declared_files(root: Path, path: Path) -> Path:
    """The declaration of every file now under ``root``, as the fetch's list declares it."""
    lines = ["\t".join(DECLARED_COLUMNS)]
    for held in sorted(p for p in root.rglob("*") if p.is_file()):
        folder, *inside = held.relative_to(root).parts
        if inside[0] == MAPPING_FOLDER:
            kind, archive = MAPPING_FOLDER, f"ontology/external2go/{inside[-1]}"
        else:
            kind = _KINDS_BY_NAME[inside[0]]
            archive = SINGLE_PATHS[kind]
        lines.append(f"{folder}\t{kind}\t{archive}\t{held.stat().st_size}")
    path.write_text("\n".join(lines) + "\n", encoding="ascii")
    return path


def write_release_list(path: Path, rows: Sequence[tuple[int, str, str]] = SNAPSHOTS) -> Path:
    lines = ["# the scenario's release list", "release\trole\tgoa_date\tgo_release"]
    lines += [f"{release}\tseries\t{goa}\t{go}" for release, goa, go in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def build_args(tmp_path: Path, mark: int = 154, **extra: str) -> list[str]:
    args = {
        "--release-list": str(tmp_path / "list.tsv"),
        "--mark": str(mark),
        "--go-root": str(tmp_path / "archive"),
        "--declared-files": str(tmp_path / DECLARED_FILES_NAME),
        "--declared": str(extra.pop("declared", DECLARED)),
        "--out": str(tmp_path / "stores"),
        "--revision": "0" * 40,
        "--code-dir": str(ROOT_DIR),
        "--job-id": "1",
        **{f"--{key.replace('_', '-')}": value for key, value in extra.items()},
    }
    return [item for pair in args.items() for item in pair]


def scenario_store(tmp_path: Path, mark: int = 154, **extra: str) -> tuple[int, Path | None]:
    """The scenario built at ``mark``: the exit status and the store's folder.

    The archive and the list are written once; a test may change either before building,
    and the declaration of the archive's files is written again from what it holds.
    """
    if not (tmp_path / "archive").exists():
        write_archive(tmp_path / "archive")
    if not (tmp_path / "list.tsv").exists():
        write_release_list(tmp_path / "list.tsv")
    write_declared_files(tmp_path / "archive", tmp_path / DECLARED_FILES_NAME)
    code = build.main(build_args(tmp_path, mark, **extra))
    folders = [
        p for p in (tmp_path / "stores" / str(mark)).glob("*") if p.is_dir() and len(p.name) == 64
    ]
    return code, (folders[0] if len(folders) == 1 else None)


def truth_view_check_script() -> ModuleType:
    """``scripts/check_ontology_history_truth_views.py``, loaded as a module."""
    path = ROOT_DIR / "scripts" / "check_ontology_history_truth_views.py"
    spec = importlib.util.spec_from_file_location("check_ontology_history_truth_views", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
