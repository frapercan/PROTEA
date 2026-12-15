"""The values a store of format 2 keeps beside each key (ontology and annotation history,
sections 4.1 and 4.2; decisions B7 (c) and B8).

The key is decision 4's six fields, unchanged (B7 (c)). What a row carries beyond them is
read here into the side tables' values, each exactly as the photo or its companion holds it:

``relation``
    GAF column 4 without its ``NOT`` (``NOT`` is the key's ``negated``): the written
    relation as written (``enables``, ``contributes_to``, ``""`` before GAF 2.2), and its
    relation class, the part every GAF era writes the same way (:data:`RELATION_CLASSES`):
    ``contributes_to`` and ``colocalizes_with`` are their own class, every other written
    relation and the empty field are ``unqualified``. A field naming two classes is refused:
    no class could be read from it.
``interacting_taxon``
    GAF column 13 after its first pipe (the second taxon of a multi-organism row), as
    written; empty for a row of one organism.
``extension sets``
    GAF column 16: the pipe separates alternative sets, the comma joins one set's members.
    Each set is held in its canonical form (members sorted, joined by a comma), and each
    member decodes to (relation, target prefix, target id) (:func:`extension_members`).
``with/from items``
    GAF column 8 is kept as written, so the pipe and comma grouping is the GAF's own;
    :func:`with_from_items` types each item by its prefix, and :func:`with_from_prefixes`
    reads a field's sorted distinct prefixes as the companion's census does.

Standard library and ``pyarrow`` only.
"""

from __future__ import annotations

import re
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc

from protea.core.knowledge_presence.keys import KeyRefused, as_array

#: The relation classes, in the order the ``relation_class`` field indexes them.
RELATION_CLASSES: Final[tuple[str, ...]] = ("unqualified", "contributes_to", "colocalizes_with")
_MEMBER = re.compile(r"^(?P<relation>[^()]*)\((?P<target>.*)\)$")


def relation_of(qualifier: str) -> tuple[int, str]:
    """The relation class index and the written relation of one GAF column 4 value."""
    parts = [part for part in qualifier.split("|") if part and part != "NOT"]
    written = "|".join(parts)
    classes = {RELATION_CLASSES.index(part) for part in parts if part in RELATION_CLASSES[1:]}
    if len(classes) > 1:
        raise KeyRefused(f"the qualifier {qualifier!r} names two relation classes")
    return (classes.pop() if classes else 0), written


def relations(qualifier: pa.Array | pa.ChunkedArray) -> tuple[pa.Array, pa.Array]:
    """The relation class (uint8) and the written relation of every row, read once per
    distinct qualifier."""
    encoded = pc.dictionary_encode(pc.fill_null(as_array(qualifier), ""))
    read = [relation_of(value) for value in encoded.dictionary.to_pylist()]
    classes = pa.array([found[0] for found in read], pa.uint8())
    written = pa.array([found[1] for found in read], pa.string())
    return pc.take(classes, encoded.indices), pc.take(written, encoded.indices)


def interacting_taxa(taxon: pa.Array | pa.ChunkedArray) -> pa.Array:
    """The second taxon of every row (GAF column 13 after its first pipe), empty when none."""
    values = pc.fill_null(as_array(taxon), "")
    found = pc.extract_regex(values, r"^[^|]*\|(?P<second>.*)$")
    second = pc.struct_field(found, "second")
    return pc.fill_null(pc.utf8_trim_whitespace(second), "")


def extension_sets(extension: str) -> list[str]:
    """The canonical form of each alternative set of a GAF column 16 value."""
    found = []
    for alternative in extension.split("|"):
        members = sorted(member.strip() for member in alternative.split(",") if member.strip())
        if members:
            found.append(",".join(members))
    return sorted(set(found))


def extension_members(extension_set: str) -> list[tuple[str, str, str]]:
    """Each member of a canonical extension set as (relation, target prefix, target id).

    A member that is not of the form ``relation(prefix:id)`` keeps its text as the target id,
    with an empty relation and prefix: the set's canonical text stays the exact record.
    """
    out = []
    for member in extension_set.split(","):
        matched = _MEMBER.match(member)
        if matched is None:
            out.append(("", "", member))
            continue
        prefix, _, identifier = matched.group("target").partition(":")
        out.append((matched.group("relation"), prefix, identifier))
    return out


def with_from_items(with_from: str) -> list[tuple[int, str, str]]:
    """Each item of a with/from field as (pipe group, prefix, id), in the field's order.

    The pipe separates groups and the comma joins one group's items, as the GAF writes them.
    """
    out = []
    for group, part in enumerate(with_from.split("|")):
        for item in part.split(","):
            if item:
                prefix, _, identifier = item.partition(":")
                out.append((group, prefix, identifier))
    return out


def with_from_prefixes(with_from: pa.Array | pa.ChunkedArray) -> pa.Array:
    """The sorted distinct item prefixes of every with/from field, joined by ``|``, read once
    per distinct field: the census's ``with_from_prefixes`` (:mod:`protea.core.cut_photo.
    companion_tables`), so an empty field has none."""
    encoded = pc.dictionary_encode(pc.fill_null(as_array(with_from), ""))
    read = [
        "|".join(sorted({prefix for _, prefix, _ in with_from_items(value)}))
        for value in encoded.dictionary.to_pylist()
    ]
    return pc.take(pa.array(read, pa.string()), encoded.indices)


__all__ = [
    "RELATION_CLASSES",
    "extension_members",
    "extension_sets",
    "interacting_taxa",
    "relation_of",
    "relations",
    "with_from_items",
    "with_from_prefixes",
]
