"""ADR-D58's short descriptor: a lowercase slug of at most :data:`SHORT_NAME_MAX` characters.

One constant, and every check reads it: the width of every ``short_name`` column (and of
``method.code``, a method's short name less its cut), the check constraints that close
them, the method contract's rule for a code, and each operation that refuses a name
before it runs or cuts one to fit.

The limit is the longest short name the platform derives, and no more (the author,
2026-11-30: "lo justo"). It was 64 until a method's code took the content name of the
own-graph frame, ``-own-graph``, which made two families of derived names longer:

* an own annotations channel set at the mark, the longest of them
  ``own-annotations-phylogenetic-orthology-reviewed-field-signature-own-graph-227``,
  77 characters, which sets the limit;
* a count map, the longest of them
  ``count-map-families-permissive-lexico-final-own-graph-accession-grid-227``, 71.

``tests/test_the_short_name_holds_every_derived_name.py`` derives every short name the
platform makes and fails when one would not fit.
"""

from __future__ import annotations

#: The most characters a short name may have.
SHORT_NAME_MAX = 77

#: The form of a short name, as a regular expression the database reads.
SHORT_NAME_PATTERN = "^[a-z0-9][a-z0-9-]*$"

#: The check constraint that closes a ``short_name`` column on its form and its length.
#: The migrations that install it carry the same text, and a test compares them.
SHORT_NAME_CHECK = f"short_name ~ '{SHORT_NAME_PATTERN}' AND length(short_name) <= {SHORT_NAME_MAX}"

__all__ = ["SHORT_NAME_CHECK", "SHORT_NAME_MAX", "SHORT_NAME_PATTERN"]
