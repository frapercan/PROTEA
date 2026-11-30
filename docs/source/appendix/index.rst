Appendix
========

Operational material that complements the architecture and reference
sections: how to install PROTEA, how to configure it, recipes for common
tasks, and the on-call runbook. The path that reproduced the sealed board,
part of the platform's history, is :doc:`/operate/reproduce-the-sealed-board`.

:doc:`stack`
   The eight repositories that make up the PROTEA stack: the platform,
   the contracts package, the inference layer, source / runner / backend
   plugins, the LightGBM lab, and the cafaeval fork. Read this first when
   you need to jump between repositories.

:doc:`installation_and_quickstart`
   Bring up the full stack from a fresh checkout: dependencies, ``manage.sh``,
   the eleven process roles, and a ten-minute end-to-end smoke test.

:doc:`configuration`
   ``protea/config/system.yaml`` reference, environment-variable overrides,
   and the per-environment knobs that change behaviour without code edits.

:doc:`howto_guides`
   Task-oriented recipes (load an ontology, ingest GOA, upload a FASTA query
   set, compute embeddings, predict GO terms, scale workers) with the exact
   ``curl`` and ``manage.sh`` commands. Read this when you have one specific
   thing to accomplish.

:doc:`runbook`
   On-call procedures: diagnosing stuck jobs, draining queues, recovering
   after a worker crash, restoring from backup.

:doc:`monitoring`
   Visitor analytics middleware, the optional Grafana stack with auto-
   provisioned dashboard, and the privacy design behind the rotating
   daily salt.

:doc:`secrets`
   sops + age workflow for encrypted secret material: one-time install
   and key generation, day-to-day editing and decryption, CI integration,
   and recipient rotation.

:doc:`licences`
   The licence of every external input the platform and its packages read
   or ship (ontology, annotations, sequences, taxonomy, language models,
   evaluators), where it was read, what the platform does with the input,
   the attribution it asks for, and the licence of each repository's code.

.. toctree::
   :maxdepth: 2
   :hidden:

   stack
   installation_and_quickstart
   configuration
   howto_guides
   runbook
   monitoring
   secrets
   licences
