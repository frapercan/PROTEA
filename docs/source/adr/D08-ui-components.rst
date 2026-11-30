ADR-D8: UI component library
=============================

:Status: Obsolete (2026-11-30). It was Accepted, and shadcn/ui was never
         adopted: the web application keeps its own components on
         Tailwind 4.
:Date: 2026-05-05
:Phase: F8a

Context
-------
The front-end needs a consistent component system supporting
accessibility AA, dark mode, and rapid composition of dashboards
(jobs, embeddings, predictions, evaluation, experiments).

Decision
--------
``shadcn/ui`` on top of Tailwind 4.x. Components are copy-paste owned
under ``apps/web/components/ui/``, not imported from a versioned
library.

Consequences
------------
- Customisation is in-tree; no library version bumps.
- Visual regression coverage via Chromatic or Percy (T8a.2).
- Lighthouse a11y target ≥95.

Resolution
----------
Closed.
