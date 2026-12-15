"""The canonical text of an obo value, so that a serializer change makes no fact differ.

GO's files have been written by several serializers over the years. Two files that say the
same thing can differ in obo escapes (``\\"``, ``\\n``, ``\\W``), in runs of whitespace and in
trailing spaces, and the JSON graphs write no escape at all. A fact is keyed on its text, so
the text is made canonical before keying (addendum 2.3, invariant 49): escapes undone,
whitespace runs collapsed to one space, the ends stripped. The raw line is not kept.

An obo tag line's value is split here as the obo format writes it: a quoted text first when
there is one, then the words after it, then a list of references in brackets, then
qualifiers in braces, then a comment after an unescaped ``!``. Qualifiers and comments are
not facts and are dropped.

Standard library only.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final

#: What each obo escape stands for; any other escaped character stands for itself.
_ESCAPES: Final[dict[str, str]] = {"n": "\n", "t": "\t", "W": " ", "r": " "}
_WHITESPACE = re.compile(r"\s+")


def canonical_text(text: str) -> str:
    """Whitespace runs collapsed to one space and the ends stripped (escapes already undone)."""
    return _WHITESPACE.sub(" ", text).strip()


def unescape(text: str) -> str:
    """The obo escapes of ``text`` undone."""
    if "\\" not in text:
        return text
    out: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char == "\\" and index + 1 < len(text):
            following = text[index + 1]
            out.append(_ESCAPES.get(following, following))
            index += 2
            continue
        out.append(char)
        index += 1
    return "".join(out)


def canonical_obo(text: str) -> str:
    """An unquoted obo value made canonical: escapes undone, whitespace collapsed."""
    return canonical_text(unescape(text))


@dataclass(frozen=True)
class OboValue:
    """One obo tag value, split.

    ``quoted`` is the canonical quoted text (``None`` when the value starts with no quote),
    ``words`` the canonical text of what follows it (or of the whole value when unquoted),
    ``references`` the canonical items of the bracketed list, in their written order.
    """

    quoted: str | None
    words: str
    references: tuple[str, ...]


def _strip_trailer(value: str) -> str:
    """The value without its comment (after an unescaped, unquoted ``!``) or qualifiers."""
    quoted, escaped, depth = False, False, 0
    for index, char in enumerate(value):
        if escaped:
            escaped = False
            continue
        if char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif not quoted and char == "[":
            depth += 1
        elif not quoted and char == "]":
            depth = max(0, depth - 1)
        elif not quoted and depth == 0 and char == "!":
            value = value[:index]
            break
    value = value.rstrip()
    if value.endswith("}"):
        opening = _unquoted_brace(value)
        if opening is not None:
            value = value[:opening].rstrip()
    return value


def _unquoted_brace(value: str) -> int | None:
    """Where the trailing qualifier block opens, when it opens outside quotes."""
    quoted, escaped, found = False, False, None
    for index, char in enumerate(value):
        if escaped:
            escaped = False
            continue
        if char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif char == "{" and not quoted:
            found = index
    return found


def _quoted(value: str) -> tuple[str, str]:
    """The quoted text at the start of ``value`` (escapes undone) and what follows it."""
    escaped = False
    for index in range(1, len(value)):
        char = value[index]
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == '"':
            return unescape(value[1:index]), value[index + 1 :]
    return unescape(value[1:]), ""


def _references(text: str) -> tuple[str, tuple[str, ...]]:
    """The words before a bracketed list and the list's canonical items."""
    escaped, opening = False, None
    for index, char in enumerate(text):
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == "[":
            opening = index
            break
    if opening is None:
        return text, ()
    closing = text.rfind("]")
    inner = text[opening + 1 : closing if closing > opening else len(text)]
    items, current, escaped, quoted = [], [], False, False
    for char in inner:
        if escaped:
            current.append("\\" + char)
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
            current.append(char)
        elif char == "," and not quoted:
            items.append("".join(current))
            current = []
        else:
            current.append(char)
    items.append("".join(current))
    found = tuple(item for item in (canonical_obo(i) for i in items) if item)
    return text[:opening], found


def _plain_fast(value: str) -> str | None:
    """The canonical form of a value with no quote, escape, bracket or brace, else ``None``.

    Most lines of a release (``is_a``, ``relationship``, ``namespace``, ``subset``) are of
    this form, and their comment starts at the first ``!``.
    """
    if '"' in value or "\\" in value or "[" in value or "{" in value:
        return None
    return canonical_text(value.split("!", 1)[0])


def split_value(value: str) -> OboValue:
    """An obo tag value split into its quoted text, its words and its references."""
    fast = _plain_fast(value)
    if fast is not None:
        return OboValue(None, fast, ())
    value = _strip_trailer(value.strip())
    if value.startswith('"'):
        text, rest = _quoted(value)
        words, references = _references(rest)
        return OboValue(canonical_text(text), canonical_obo(words), references)
    words, references = _references(value)
    return OboValue(None, canonical_obo(words), references)


def plain_value(value: str) -> str:
    """An unquoted text value (a name, a comment) made canonical, its trailer dropped.

    Brackets are kept: a name such as ``[2Fe-2S] cluster assembly`` holds them as text.
    """
    fast = _plain_fast(value)
    if fast is not None:
        return fast
    return canonical_obo(_strip_trailer(value.strip()))


def first_word(value: str) -> str:
    """The first word of an obo value with its trailer dropped (an id, a relation)."""
    words = split_value(value).words
    return words.split(" ", 1)[0] if words else ""


__all__ = [
    "OboValue",
    "canonical_obo",
    "canonical_text",
    "first_word",
    "plain_value",
    "split_value",
    "unescape",
]
