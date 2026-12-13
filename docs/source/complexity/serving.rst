Serving: the API and the web instrument
=======================================

The web instrument (Next.js server components in ``apps/web``) reads the API
(FastAPI in ``protea/api``), which reads Postgres and the artifact store. Most
pages read stored results and are cheap; the cost sits in a few aggregates that
count over the largest tables, and in payloads that grow with the arms of a
window.

The timings on this page are single timed requests made on the development
stack on 2026-11-30 between 01:45 and 02:05 CET, while stage S5 ran and with the
API's prewarm switched off; sizes come from saved copies of the responses.

.. contents:: On this page
   :local:
   :depth: 1

Cached aggregates
-----------------

**Approach** (``protea/api/cache.py``). Aggregate endpoints keep their answers
in an in-process cache with a time to live (300 s by default). One request
computes a key under a lock while later ones receive the previous value or
wait; a refresh swaps the value only once the new one exists. An optional
prewarm loop recomputes each key before it expires; #1310 made it switchable,
because it had kept Postgres busy for 16.5 CPU-hours in 16.9 hours while the API
served two requests.

**Cost model.** Each producer is a ``GROUP BY`` or ``DISTINCT`` over joins of
the largest tables: ``O(A)`` = 113.5 M annotation rows for the annotation sets,
``O(E)`` = 20.2 M stored vectors for the embedding configurations, and
``O(proteins + E + A)`` for the protein statistics (2,758,480 proteins). The
cache is per process, so every restart empties it.

**Measured** (cold, one request each unless stated): ``/v1/proteins/stats``
83.7 s, ``/v1/proteins/stats/embeddings-by-plm`` 43.9 s,
``/v1/embeddings/prediction-sets`` 10.6 s, ``/v1/showcase`` 0.6 to 1.0 s (two
requests), a protein's card 0.02 s. Warm reads take a few milliseconds.

The front page
--------------

**Approach** (``apps/web/app/[locale]/page.tsx``). The server component reads
three aggregates per render, gives each 2.5 s and keeps the answers 300 s; a
figure it cannot read shows a dash.

**Measured.** After the development API restarted, the first renders took 2.68 s
(Spanish) and 2.54 s (English) and showed a dash for all five figures; once the
aggregates were cached, a render took 30 ms. The page's HTML is 229,835 bytes in
Spanish and 217,470 in English (about 60 kB compressed), of which about 140 kB
is the whole message catalog of the locale (2,195 keys), sent with every page.

**Limits and levers.** Cold aggregates take 17 to 34 times the page's budget, so
the figures disappear after every restart of the API, which now means after
every deploy. Counts written when a set, a photo or a bank is loaded (as each
prediction set's summary already is), or the planner's row estimates where an
exact count is not needed, make the figures ``O(1)``; the page can show the last
known counts with their date instead of a dash. Passing each page only the
message namespaces its client components use removes the catalog's weight.

Window pages and research payloads
----------------------------------

**Approach.** A window page reads one summary of the window's results (one SQL
query over the results' JSON), the full results, and the paired comparisons,
and draws five views in the browser.

**Cost model.** ``O(results)`` per window: about 9.5 kB per result in the
summary and about 20 kB per full result.

**Measured** (the full 211->227 window, 337 results): summary 3,207,085 bytes
(482 ms), results 6,890,434 bytes (215 ms), comparisons 402,949 bytes (62 ms),
fetched twice by two components: 10.9 MB of JSON per page, about 2.7 MB after
the web server's compression. The API itself sends no compressed responses.
A strata comparison is 11.9 to 12.4 MB per setting (3.8 to 4.1 s cold), three
settings per view. On a toy window (19 results) the summary is 21,417 bytes.

**Levers.** Compression in the API; load a result's full record only when it is
opened; fetch the comparisons once; filter the summary on the server by rung or
arm family as the full-corpus ladder multiplies the arms.

Searches and graphs
-------------------

**Protein search** (``GET /v1/proteins?search=``) matches ``ILIKE '%term%'`` over
accession, entry name, gene name and organism, then counts every match exactly:
two sequential scans of 2,758,480 proteins per query. Measured: 6.36 s and
6.59 s for two queries. Gene names are stored in each protein's metadata while
the column the search reads is empty, so gene names never match. Levers: an
exact or prefix accession lookup first, a trigram index on names, the gene name
filled from the metadata, and a capped count.

**The experiment graph** (``GET /v1/graph``) rebuilds its record on every
request, uncached: a ``GROUP BY`` over the stored vectors, a count of sequences,
counts of every query set and the candidate total. The total was an exact count
over ``go_prediction`` (about 100 s at 355 M rows); it now reads the catalog's
estimate, in under 1 ms. Measured after that change: 14.8 s for the seventeen
reads, 13.5 s of them the substrates' ``GROUP BY``, a parallel sequential scan
of 27.5 M stored vectors (17 GB) that grows with every stored embedding. A
public page calls it by default before its first request for strata. Levers: a
time-to-live cache like the other aggregates, or no default caller.
