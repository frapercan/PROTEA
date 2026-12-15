"""The presence key: what one photo row is reduced to (decisions 4 and 22).

A key is six fields of a GOA row as the photo of a snapshot holds it:

``accession``
    The UniProtKB accession as GAF column 2 writes it, never re-mapped.
``go_id``
    The GO id as written, stored as its number (``GO:0005515`` is 5515). Naming happens
    at read time, under one declared ontology (:mod:`.naming`).
``code``
    The evidence code, an index into :data:`CODES`, which the manifest records.
``negated``
    Whether the row's qualifier holds ``NOT``. A negation has its own presence history.
``assigner``
    GAF column 15 after the declared alias table (:mod:`.assigners`).
``electronic_kind``
    The kind of an ``IEA`` row's reference (:data:`ELECTRONIC_KINDS`), read through the
    channel table's declared references; ``none`` for every other code.

The key is the same in both store formats (decision B7 (c) of the ontology and annotation
history). Everything else a row carries is not in the key. A store of format 1 leaves it in
the photo; a store of format 2 keeps it in side tables keyed by the key (section 4.2,
:mod:`.side_values` and :mod:`.side_tables`): the relation (GAF column 4 without ``NOT``,
its class and the written relation), the with/from of every row (electronic rows included,
decision B8), the reference of every row that is not ``IEA``, the interacting taxon, and,
from the photo's companion, GAF columns 16 and 17 (annotation extensions and isoforms),
which the companion keeps since the photo does not. :data:`ROW_COLUMNS` is the list of
photo columns the store reads, and the annotation date is not among them (invariant 3:
dates enter nothing; invariant 42 for the companion's files).

The evidence group of a key (the photo's channel) is never stored in the key: it depends
on whether the entry is reviewed at the snapshot, which can change. :func:`evidence_group`
computes it from the key and the reviewed flag, exactly as
:func:`protea.core.cut_photo.channels.channel_of` computes a row's channel.

Standard library and ``pyarrow`` only, with the photo's own channel table.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc

from protea.core.cut_photo.channels import (
    CHANNELS,
    CURATED_CODES,
    ELECTRONIC_REFERENCES,
    PHYLOGENETIC_CODES,
    Channel,
)
from protea.core.cut_photo.formats import (
    AUTOMATIC_CODE,
    EMPTY_GO_REF,
    KNOWN_CODES,
    NO_DATA_CODE,
    TRUTH_CODES,
    reference_class,
)
from protea.core.source_guards import SourceGuardError

#: Every evidence code a key can hold, in the order its ``code`` field indexes them.
CODES: Final[tuple[str, ...]] = tuple(sorted(KNOWN_CODES))

#: The ``electronic_kind`` field's values, in the order it indexes them.
ELECTRONIC_KINDS: Final[tuple[str, ...]] = ("none", "orthology", "field", "signature")

#: The key's fields, in the order ``keys.parquet`` is sorted by.
KEY_COLUMNS: Final[tuple[str, ...]] = (
    "accession",
    "go_id",
    "code",
    "negated",
    "assigner",
    "electronic_kind",
)

#: The columns of a photo's ``rows.parquet`` the store reads. The annotation date is not
#: one of them, and neither is the relation qualifier's meaning beyond ``NOT``.
ROW_COLUMNS: Final[tuple[str, ...]] = (
    "accession",
    "go_id",
    "qualifier",
    "code",
    "reference",
    "with_from",
    "assigned_by",
    "taxon",
    "channel",
)

#: Evidence groups from the strongest to the weakest: the photo's channel order. A gain in a
#: group the protein held the term in at a weaker group before is an upgrade.
GROUP_RANK: Final[dict[str, int]] = {channel: rank for rank, channel in enumerate(CHANNELS)}

_GO_ID = r"^GO:\d{7}$"
_NOT = r"(^|\|)NOT(\||$)"
_NUMBERED_GO_REF = re.compile(r"GO_REF:\d{7}")
_OWN_TAXON = r"^\s*taxon:(?P<taxon>\d+)\s*(?:\||$)"
#: How many offending values a refusal names.
_SHOWN = 5


class KeyRefused(SourceGuardError):
    """A photo row the key cannot be read from: the photo would have been refused too."""


def go_number(go_id: str) -> int:
    """The number of a GO id as written (``GO:0005515`` is 5515); anything else is refused."""
    if not re.fullmatch(_GO_ID, go_id):
        raise KeyRefused(f"{go_id!r} is not a GO id of the form GO:NNNNNNN")
    return int(go_id[3:])


def go_id_text(number: int) -> str:
    """The GO id a stored number stands for: 5515 is ``GO:0005515``."""
    return f"GO:{int(number):07d}"


def kind_of_reference(reference: str, with_from: str = "") -> int:
    """The ``electronic_kind`` index of an ``IEA`` row with this reference field.

    The reference is read as the photo reads it (:func:`protea.core.cut_photo.formats.
    reference_class`), so an empty ``GO_REF`` is read through its with/from; a reference
    the channel table does not declare is refused, as the photo refuses it.
    """
    entry = ELECTRONIC_REFERENCES.get(reference_class(reference, with_from))
    if entry is None:
        raise KeyRefused(
            f"electronic reference {reference!r} (with/from {with_from!r}) is not in the "
            "declared channel table"
        )
    return ELECTRONIC_KINDS.index(entry[0])


def evidence_group(code: str, electronic_kind: int, reviewed: bool) -> Channel:
    """The evidence group of a key at a snapshot where its entry is ``reviewed`` or not.

    The same partition as :func:`protea.core.cut_photo.channels.channel_of`, read from
    the key's electronic kind instead of the row's reference.
    """
    if code in TRUTH_CODES:
        return "truth"
    if code in CURATED_CODES:
        return "curated"
    if code in PHYLOGENETIC_CODES:
        return "phylogenetic"
    if code == NO_DATA_CODE:
        return "no_data"
    if code != AUTOMATIC_CODE or electronic_kind == 0:
        raise KeyRefused(f"code {code!r} with electronic kind {electronic_kind} has no group")
    kind = ELECTRONIC_KINDS[electronic_kind]
    if kind == "orthology":
        return "orthology_electronic"
    if kind == "field":
        return "reviewed_field_electronic" if reviewed else "signature_electronic"
    return "signature_electronic"


def as_array(values: pa.Array | pa.ChunkedArray) -> pa.Array:
    """One contiguous array, whether a batch's column or a table's."""
    return values.combine_chunks() if isinstance(values, pa.ChunkedArray) else values


def _encoded(values: pa.Array | pa.ChunkedArray) -> pa.DictionaryArray:
    return pc.dictionary_encode(as_array(values))


def _refuse_nulls(column: pa.Array, values: pa.Array, what: str) -> None:
    """Refuse when ``column`` (an ``index_in`` result) has a null, naming the values."""
    if column.null_count:
        unknown = pc.filter(values, pc.is_null(column)).unique().to_pylist()[:_SHOWN]
        raise KeyRefused(f"{column.null_count} rows hold an unknown {what}: {unknown}")


def _go_numbers(go_ids: pa.Array) -> pa.Array:
    valid = pc.fill_null(pc.match_substring_regex(go_ids, _GO_ID), False)
    if not pc.all(valid).as_py():
        shown = pc.filter(go_ids, pc.invert(valid)).unique().to_pylist()[:_SHOWN]
        raise KeyRefused(f"rows hold GO ids that are not of the form GO:NNNNNNN: {shown}")
    return pc.cast(pc.utf8_slice_codeunits(go_ids, 3), pa.int32())


def _kinds_of_distinct(references: pa.Array, with_from: pa.Array) -> pa.Array:
    """The kind of each row of an ``IEA`` subset, computed once per distinct reference.

    A reference that names a numbered ``GO_REF`` decides alone; an empty ``GO_REF`` is
    read through the row's with/from, once per distinct pair.
    """
    encoded = _encoded(references)
    distinct = encoded.dictionary.to_pylist()
    needs_with_from = [
        not _NUMBERED_GO_REF.search(value) and EMPTY_GO_REF in value.split("|")
        for value in distinct
    ]
    by_reference = [
        None if need else kind_of_reference(value)
        for value, need in zip(distinct, needs_with_from, strict=True)
    ]
    kinds = pc.take(pa.array(by_reference, pa.uint8()), encoded.indices)
    pending = pc.take(pa.array(needs_with_from, pa.bool_()), encoded.indices)
    if not pc.any(pending).as_py():
        return kinds
    pairs = pc.binary_join_element_wise(
        pc.filter(references, pending), pc.filter(with_from, pending), "\t"
    )
    paired = _encoded(pairs)
    read = [kind_of_reference(*pair.split("\t", 1)) for pair in paired.dictionary.to_pylist()]
    return pc.replace_with_mask(kinds, pending, pc.take(pa.array(read, pa.uint8()), paired.indices))


def electronic_kinds(code: pa.Array, reference: pa.Array, with_from: pa.Array) -> pa.Array:
    """The ``electronic_kind`` of every row: 0 for a row that is not ``IEA``."""
    automatic = pc.equal(code, AUTOMATIC_CODE)
    zeros = pa.array([0] * len(code), pa.uint8())
    if not pc.any(automatic).as_py():
        return zeros
    kinds = _kinds_of_distinct(
        pc.fill_null(pc.filter(reference, automatic), ""),
        pc.fill_null(pc.filter(with_from, automatic), ""),
    )
    return pc.replace_with_mask(zeros, automatic, kinds)


def canonical_assigners(raw: pa.Array, canonical: Mapping[str, str]) -> pa.Array:
    """Every row's assigner after the alias table: a name outside it stays as written."""
    encoded = _encoded(pc.fill_null(raw, ""))
    names = [canonical.get(name, name) for name in encoded.dictionary.to_pylist()]
    return pc.take(pa.array(names, pa.string()), encoded.indices)


def own_taxa(taxon: pa.Array) -> pa.Array:
    """The protein's own NCBI taxon of every row (the first of column 13), null when unreadable."""
    found = pc.extract_regex(pc.fill_null(taxon, ""), _OWN_TAXON)
    return pc.cast(pc.struct_field(found, "taxon"), pa.int32())


def key_columns(
    batch: pa.RecordBatch | pa.Table, canonical: Mapping[str, str]
) -> dict[str, pa.Array]:
    """The six key fields of every row of a batch holding the photo's row columns.

    Reads ``accession``, ``go_id``, ``qualifier``, ``code``, ``reference``, ``with_from`` and
    ``assigned_by``: a photo row or a companion's row identity is keyed alike.
    """

    def column(name: str) -> pa.Array:
        return as_array(batch.column(name))

    code = pc.index_in(column("code"), value_set=pa.array(CODES))
    _refuse_nulls(code, column("code"), "evidence code")
    return {
        "accession": pc.cast(column("accession"), pa.string()),
        "go_id": _go_numbers(column("go_id")),
        "code": pc.cast(code, pa.uint8()),
        "negated": pc.fill_null(pc.match_substring_regex(column("qualifier"), _NOT), False),
        "assigner": canonical_assigners(column("assigned_by"), canonical),
        "electronic_kind": electronic_kinds(
            column("code"), column("reference"), column("with_from")
        ),
    }


def key_table(batch: pa.RecordBatch | pa.Table, canonical: Mapping[str, str]) -> pa.Table:
    """The key of every row of a batch of ``rows.parquet``, with what the counts need beside it.

    Columns: the six of :data:`KEY_COLUMNS`, then ``channel`` (an index into the photo's
    channel order), ``reference`` (as written) and ``taxon`` (the row's own taxon).
    """
    channels = as_array(batch.column("channel"))
    channel = pc.index_in(channels, value_set=pa.array(CHANNELS))
    _refuse_nulls(channel, channels, "channel")
    return pa.table(
        {
            **key_columns(batch, canonical),
            "channel": pc.cast(channel, pa.uint8()),
            "reference": pc.fill_null(as_array(batch.column("reference")), ""),
            "taxon": own_taxa(as_array(batch.column("taxon"))),
        }
    )


__all__ = [
    "CODES",
    "ELECTRONIC_KINDS",
    "GROUP_RANK",
    "KEY_COLUMNS",
    "ROW_COLUMNS",
    "KeyRefused",
    "as_array",
    "canonical_assigners",
    "electronic_kinds",
    "evidence_group",
    "go_id_text",
    "go_number",
    "key_columns",
    "key_table",
    "kind_of_reference",
    "own_taxa",
]
