# scripts/worker.py
"""
Continuous queue worker. Consumes jobs from RabbitMQ and executes them.

Usage:
    poetry run python scripts/worker.py
    poetry run python scripts/worker.py --queue protea.jobs
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from pathlib import Path

from protea.config.tuning import WorkerTuning
from protea.core import queues
from protea.core.operation_catalog import build_operation_registry
from protea.core.operation_spec import message_queues
from protea.infrastructure.environment_check import exit_on_environment_mismatch
from protea.infrastructure.queue.consumer import (
    ConsumerOptions,
    OperationConsumer,
    QueueConsumer,
)
from protea.infrastructure.session import build_session_factory
from protea.infrastructure.settings import load_settings
from protea.workers.base_worker import BaseWorker, WorkerConfig
from protea.workers.stale_job_reaper import StaleJobReaper, StaleJobReaperConfig


def _build_reaper_config(worker_settings: WorkerTuning) -> StaleJobReaperConfig:
    """Build a StaleJobReaperConfig from WorkerTuning values.

    Extracted as a standalone helper so that tests can exercise the exact
    mapping without requiring a running AMQP connection or database.
    """
    return StaleJobReaperConfig(
        timeout_seconds=worker_settings.reaper_main_timeout_seconds,
        stall_seconds=worker_settings.reaper_stall_seconds,
        max_lease_requeues=worker_settings.max_lease_requeues,
        event_grace_seconds=worker_settings.reaper_event_grace_seconds,
        deferred_stall_seconds=worker_settings.reaper_deferred_stall_seconds,
    )


def _revision_words() -> str:
    """The revision this process loaded, and the tree's when it has moved since.

    ``revision=<sha>``, followed by ``TREE_HAS_MOVED_TO=<sha>`` when the working tree
    no longer holds what was imported. Every startup line carries it, the consumers'
    and the reaper's alike, so grep over the logs answers "what was this process
    running" for each of them.
    """
    from protea.core.code_revision import code_revision, tree_revision_now

    stamped, tree = code_revision(), tree_revision_now()
    return f"revision={stamped}" + ("" if stamped == tree else f" TREE_HAS_MOVED_TO={tree}")


def main() -> None:
    parser = argparse.ArgumentParser(description="PROTEA queue worker")
    parser.add_argument("--queue", default=queues.JOBS, help="Queue name to consume")
    parser.add_argument("--requeue-on-failure", action="store_true")
    parser.add_argument(
        "--log-format",
        choices=["json", "text"],
        default="json",
        help="Log output format (default: json)",
    )
    args = parser.parse_args()

    from protea.infrastructure.logging import configure_logging
    from protea.infrastructure.telemetry import configure_telemetry

    configure_logging(json=(args.log_format == "json"))
    # Suppress pika's verbose connection lifecycle messages
    logging.getLogger("pika").setLevel(logging.WARNING)

    # T5.1b: boot the OTel SDK before building the session factory so
    # the SQLAlchemy instrumentor in ``build_engine`` sees an active
    # provider. ``default_service_name`` derives from the queue so
    # workers show up as distinct resources (``protea-worker-<queue>``)
    # in the OTel UI.
    configure_telemetry(
        default_service_name=f"protea-worker-{args.queue}",
    )

    project_root = Path(__file__).resolve().parents[1]
    settings = load_settings(project_root)
    # A dev worker on a database or vhost that is not dev's exits 78 here,
    # before it opens anything (protea.infrastructure.environment_check).
    exit_on_environment_mismatch(settings)

    factory = build_session_factory(settings.db_url)

    registry = build_operation_registry()

    # A queue whose operations travel as their own message, with no Job row per
    # message (the message stages and the writes), takes an OperationConsumer;
    # every other queue takes the standard QueueConsumer. The operation specs say
    # which (ADR-D60, decision 6), so a new stage brings its consumer with it.
    operation_queues = message_queues(registry.specs().values())

    # Special mode: stale job reaper (no queue, just periodic DB check).
    if args.queue == "reaper":
        # 24h hard timeout + 30min stall window by default. Earlier value
        # (6h) killed predict_go_terms coords that waited in the batch FIFO
        # behind other coords; with only one predictions.batch worker the
        # last ones in a 23-job batch routinely sat past 6h even though
        # work was progressing upstream.
        # Both numbers configurable via WorkerTuning (PROTEA_TUNING__WORKER__
        # REAPER_MAIN_TIMEOUT_SECONDS and ..._STALL_SECONDS).
        from protea.config.tuning import get_tuning

        worker_settings = get_tuning().worker
        # F-OPS-JOBS.1: pass the AMQP URL so lease-expired jobs can be
        # re-enqueued onto their source queue instead of marked FAILED.
        reaper = StaleJobReaper(
            factory,
            amqp_url=settings.amqp_url,
            config=_build_reaper_config(worker_settings),
        )
        # The reaper is no consumer, and its line names the revision it loaded as
        # theirs does (_revision_words), before its first cycle.
        logging.info(
            "Stale job reaper started. %s timeout=%ds stall=%ds interval=60s",
            _revision_words(),
            worker_settings.reaper_main_timeout_seconds,
            worker_settings.reaper_stall_seconds,
        )
        reaper.run(interval_seconds=60)
        return

    options = ConsumerOptions(requeue_on_failure=args.requeue_on_failure)
    if args.queue in operation_queues:
        consumer: QueueConsumer | OperationConsumer = OperationConsumer(
            amqp_url=settings.amqp_url,
            queue_name=args.queue,
            registry=registry,
            session_factory=factory,
            options=options,
        )
    else:
        worker = BaseWorker(
            factory, registry, WorkerConfig(worker_name="queue-worker"), amqp_url=settings.amqp_url
        )
        consumer = QueueConsumer(
            amqp_url=settings.amqp_url,
            queue_name=args.queue,
            worker=worker,
            options=options,
        )

    # The revision goes on the startup line beside the queue, so grep over the
    # logs answers "what was this process actually running" with no database
    # round trip. Its absence is why a tree that moved under two live arms on
    # 2026-08-30 went unnoticed until the labels were read back out of the
    # database hours later.
    #
    # AND IT IS STAMPED BEFORE THE WARM-UP, which is the order and not an
    # accident. What this line claims is settled at import: a process cannot
    # reload its modules because a file changed underneath it, so the revision
    # is known before any work is done. Behind the warm-up it waited on a
    # ~100 MB download and 2.9 million parsed nodes for three queues, and a
    # node without the cached dump would publish its identity minutes late or,
    # if the download hung, never. The compute node's deploy sync reads this
    # exact line as the only witness that a worker came back on the declared
    # revision, with a bounded wait; measured on that node the warm-up costs
    # under 1 ms because the dump is already local, so nothing there was
    # failing. The coupling is what is wrong: the proof of what a process
    # loaded must not depend on a network.
    #
    # It does NOT claim the worker is consuming. The consumer starts below,
    # after the warm-up, and this line never said otherwise.
    logging.info("Worker started. queue=%s %s", args.queue, _revision_words())
    # Pre-warm taxonomy DB for prediction workers that may need it.
    #
    # PROTEA_SKIP_TAXONOMY_WARMUP exists for the deploy smoke. The warm-up
    # downloads about 100 MB and parses 2.9 million nodes before the worker
    # consumes anything, which is right in production and fatal in CI: the
    # smoke posts a ping to protea.jobs and waits 60 seconds for it to
    # succeed, and this is the queue whose worker is still parsing taxonomy.
    # Ping needs no taxonomy, so the smoke skips the warm-up rather than
    # waiting for it. Raising the timeout instead would only make the failure
    # intermittent, since the download time is not ours to bound.
    skip_warmup = os.environ.get("PROTEA_SKIP_TAXONOMY_WARMUP", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    if skip_warmup:
        logging.info("Taxonomy DB warmup skipped: PROTEA_SKIP_TAXONOMY_WARMUP is set")
    elif args.queue in (queues.PREDICTIONS_BATCH, queues.JOBS, queues.TRAINING):
        try:
            from protea.core.feature_engineering import warmup_taxonomy_db

            warmup_taxonomy_db()
        except Exception as exc:
            logging.warning("Taxonomy DB warmup skipped: %s", exc)

    while True:
        try:
            consumer.run()
        except KeyboardInterrupt:
            logging.info("Worker stopped.")
            break
        except Exception as exc:
            logging.error("Consumer crashed: %s — reconnecting in 5s", exc)
            time.sleep(5)
            continue
        # run() returns without raising both when the connection drops and
        # when a signal stopped it deliberately. Reconnecting is right in the
        # first case and wrong in the second: SIGTERM would stop the consumer,
        # fall through to the loop, and start a fresh one with the old code
        # still loaded, so a deploy could not restart the worker at all.
        if consumer.stopped:
            logging.info("Worker stopped.")
            break


if __name__ == "__main__":
    main()
