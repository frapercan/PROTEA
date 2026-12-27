"""A presence word is compared against an unsigned zero, so its top bit can be read.

Presence is two 64-bit words, ``presence_low`` for ordinals 0 to 63 and ``presence_high``
above, and both columns are ``uint64`` in every store that writes them. Arrow has no type
that holds both uint64 and int64, so comparing such a column against a bare Python ``0``
narrows the column to int64, and a word with bit 63 set does not fit in one: pyarrow
raises ``Integer value 9223372036854775808 not in range: 0 to 9223372036854775807``
instead of answering.

Bit 63 is set only by a store of 64 snapshots or more. Every store the project built
before the 86-snapshot one had 15, so two readers compared against a signed zero for as
long as they existed and were never wrong until the first real store: the observation
build died after two hours of work on it. The rest of the package already used an
unsigned zero (``protein_facts.view``, three readers of ``knowledge_presence``, and
``ontology_history.view``, which declares ``NO_WORD`` for it); these two now use it too.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from protea.core.observation_model.graph_only import _present_at
from protea.core.ontology_history.read import _present
from protea.core.ontology_history.view import NO_WORD

#: The ordinals whose bit is the top of its word: the ones a signed zero cannot read.
TOP_BITS = (63, 127)


def _facts_present_at(ordinal: int) -> pa.Table:
    """One row, present at ``ordinal`` and at no other ordinal."""
    low = 1 << ordinal if ordinal < 64 else 0
    high = 1 << (ordinal - 64) if ordinal >= 64 else 0
    return pa.table(
        {
            "subject": ["GO:0000001"],
            "presence_low": pa.array([low], pa.uint64()),
            "presence_high": pa.array([high], pa.uint64()),
        }
    )


class TestTheZeroIsUnsigned:
    """The constant both readers compare against carries no sign."""

    def test_the_declared_zero_is_a_uint64_scalar(self) -> None:
        assert NO_WORD.type == pa.uint64()
        assert NO_WORD.as_py() == 0

    def test_a_signed_zero_cannot_read_the_top_bit(self) -> None:
        """What the readers would do with a bare ``0``, kept as the reason they do not."""
        word = pa.array([1 << 63], pa.uint64())
        with pytest.raises(pa.lib.ArrowInvalid, match="9223372036854775808"):
            pc.not_equal(word, 0)
        assert pc.not_equal(word, NO_WORD)[0].as_py() is True


class TestEachReaderReadsTheTopBit:
    """Both readers answer at the top bit of each word instead of raising."""

    @pytest.mark.parametrize("ordinal", TOP_BITS)
    def test_the_observation_reader_finds_a_fact_at_a_top_bit(self, ordinal: int) -> None:
        assert _present_at(_facts_present_at(ordinal), ordinal).num_rows == 1

    @pytest.mark.parametrize("ordinal", TOP_BITS)
    def test_the_history_reader_finds_a_fact_at_a_top_bit(self, ordinal: int) -> None:
        assert _present(_facts_present_at(ordinal), ordinal).num_rows == 1

    @pytest.mark.parametrize("ordinal", TOP_BITS)
    def test_a_top_bit_is_not_read_at_a_neighbouring_ordinal(self, ordinal: int) -> None:
        """The fix widens the comparison; it must not widen what counts as present."""
        table = _facts_present_at(ordinal)
        assert _present_at(table, ordinal - 1).num_rows == 0
        assert _present(table, ordinal - 1).num_rows == 0

    def test_a_word_with_every_bit_set_is_present_at_every_ordinal(self) -> None:
        """The hardest word to narrow: both halves full, as an 86-snapshot store makes."""
        full = pa.table(
            {
                "subject": ["GO:0000001"],
                "presence_low": pa.array([(1 << 64) - 1], pa.uint64()),
                "presence_high": pa.array([(1 << 64) - 1], pa.uint64()),
            }
        )
        for ordinal in (0, 62, 63, 64, 85, 126, 127):
            assert _present_at(full, ordinal).num_rows == 1, ordinal
            assert _present(full, ordinal).num_rows == 1, ordinal
