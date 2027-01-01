The observation review record
=============================

.. contents:: On this page
   :local:
   :depth: 2

Every number the observation decision records quote is a count of something, on one
population, at one grain, out of one denominator, under one filter. Quoted on its
own it carries the first of those five and drops the other four, and a reader who
meets it later has no way to recover them: a percentage could be a share of
transitions or a share of channel verdicts, a count could be of the population the
model is fitted on or of the population every measurement is read on, and nothing
on the page says which.

The review record puts all five together, derived from a verified store, so a
figure can be looked up instead of trusted. It is written by
:mod:`protea.core.observation_model.review_record` and included verbatim below, so
this page never retypes a number.

What the record guards against
------------------------------

Two confusions are possible in the observation store and neither is visible in a
bare figure. The record carries the warning against each beside the figures rather
than leaving it to the reader to remember.

**The two populations are never summed.** ``at_risk`` is the training population,
what the model is fitted on. ``swissprot_same_sequence`` is the reading population,
what every reported measurement is read on. The two are not nested: a protein in one
need not be in the other, so their counts do not add up to anything and neither is a
share of the other. Every cell of the record names the one it belongs to, and cells
of different populations are not comparable even where they carry the same class
name.

**The grains are never compared.** ``attribution_counts.parquet`` holds one row per
channel verdict, so the same ``(protein, term)`` movement appears once for every
channel that held the term: its pairs add up to channel verdicts, not to
transitions. ``attribution_joint_counts.parquet`` holds one row per transition with
the whole committee its channels formed, so its transitions add up to transitions. A
share taken from the first and a share taken from the second are shares of different
things. The record says which on every figure, and reports the mean number of
channel verdicts a transition drew, which is the only honest bridge between the two.

**The own-axis frame is observed on the training population alone.** No own-axis
figure can be read on the reading population. The record declares which frame and
population pairs the store actually holds, so the absence of those cells is read as
the store's and not as the record's.

How a figure stays honest
-------------------------

The record is derived and never typed, and three choices in how it is derived are
worth stating because each prevents a specific wrong reading:

A class with no verdicts in a cell is named in ``absent_classes`` rather than
written as a zero or dropped. Present plus absent is every primary class, so a name
missing from a cell is never an unanswered question.

A share of nothing is ``null``, not ``0.0``. A cell with no rows has no denominator,
and a zero there would read as "none of them" rather than "there were none".

A share is unrounded. Rounding is choosing how many of a share's digits matter, and
this record is not the place that choice belongs: rounded to four places, the
thirteen ``instrument:identity`` verdicts of one cell of 22,662,777 read as ``0.0``,
which says none and means thirteen. The share is in any case derivable from the
value and the ``n`` beside it, both exact integers, so it is a convenience and not
the figure.

The classes are the store's own, from its manifest, and never the running code's.
The store below, ``ed8b0263``, was built at revision ``3a0db0f1`` and reports
``primary_classes_are_the_running_codes`` true, with nothing either side alone holds,
so the distinction costs it nothing. The store it replaced is the case that makes the
difference concrete, and it is why the field exists: ``af2ce3b0`` was built at revision
``4c732eee``, before the code gained ``world:no_data_declared`` and
``world:no_data_withdrawn``. Read through today's vocabulary those two appeared as
absent from all twelve of its cells, which reads as "measured and found none" when the
truth is that the code which built it had no such class. The record names, in
``store``, which classes only one side has and whether the two agree at all, so a
reader never has to know which case they are holding.

What the two stores show side by side is worth more than either alone. At cut 211 on
the training population's ``cut_axis`` frame, both record ``n`` = 77,664,340 channel
verdicts, the same number to the unit. What moved is how they are named: 56,604
``unattributed`` verdicts in ``af2ce3b0`` are 14,799 ``world:no_data_declared``, 33,239
``world:no_data_withdrawn`` and 8,566 still ``unattributed`` in ``ed8b0263``, and the
three sum to the 56,604 exactly. The rebuild reclassified; it neither added an event
nor lost one.

The record's per-class counts are cut one key finer than the build's own per-instance
log line, which pools the two frames. Neither function calls the other, so pooling
the record's frames must land exactly on the build's numbers, and a test asserts that
it does. Agreement reached down two code paths is evidence; agreement reached by
calling one helper twice is not.

The record
----------

The record of the current store, every figure with its population, grain, ``n`` and
filter:

.. literalinclude:: ../_data/observation-review-211.json
   :language: json

Reading it again
----------------

Anyone with a store can write the record again. The store's files are verified
before any of them is read, so the command refuses a folder whose manifest does not
hash to its name or whose any file does not hash as the manifest records:

.. code-block:: console

   $ python -m protea.core.observation_model.review_record \
       observation/211/<manifest sha256> --out docs/source/_data

The record names the store it came from, the presence store and ontology history
store that store read, and the revision that built it, so two records of the same
mark from different stores cannot be confused for one another.
