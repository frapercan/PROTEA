API Reference
=============

This section documents every public module in PROTEA at the symbol level.
It is generated from source docstrings via Sphinx autodoc and is always
in sync with the installed codebase.

The reference is organised into nine pages:

:doc:`core`
   The domain layer: the ``Operation`` protocol and ``OperationRegistry``,
   shared HTTP utilities, KNN search backends, feature engineering, scoring,
   metrics, evaluation, re-ranker, and all registered operations.

:doc:`infrastructure`
   The persistence and messaging layer: SQLAlchemy ORM models (including
   evaluation sets, scoring configs, and support entries), session management,
   logging, RabbitMQ publisher and consumer, and the configuration loader.

:doc:`api`
   The HTTP API: FastAPI application factory, all routers, middleware,
   authentication helpers, and a complete endpoint summary table.

:doc:`workers`
   The execution layer: ``BaseWorker`` (two-session job lifecycle),
   ``StaleJobReaper``, graceful shutdown, worker entry points, and the
   ``QueueConsumer`` / ``OperationConsumer`` distinction.

:doc:`services`
   The services layer: business-logic modules that routers delegate to,
   plus their internal helper submodules.

:doc:`config`
   The configuration subpackage: tuning parameters and benchmark YAML
   loader.

:doc:`feature_reference`
   The re-ranker feature columns: what each measures, who produces it, and
   whether that producer runs in the default export. Generated at build time
   from the shared ``protea-contracts`` feature registry.

:doc:`concepts/index`
   The semantic model in PROTEA: one page per concept of the vendored model,
   with the operations and tables that implement or store it, the literature
   ladder's rungs in order and the three method families. Generated at build
   time from the model's pinned copy and the code's declarations.

:doc:`components/index`
   One page per registered operation and per table: what it is, the concept it
   implements, where it runs or what it holds, and its own documentation.
   Generated at build time from the operation catalog and the ORM models.

.. toctree::
   :maxdepth: 2
   :hidden:

   core
   infrastructure
   api
   workers
   services
   config
   feature_reference
   concepts/index
   components/index
