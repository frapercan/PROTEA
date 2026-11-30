"""The ack follows the job the moment the job ends, and the pump still services the link.

``run_while_pumping`` runs inside the consumer's callback, where pika is already
dispatching, so a nested ``process_data_events`` returns only when its time limit
runs out. The pump used to block five seconds at a time and only then look at the
job thread, so every ack waited up to five seconds after its job (a toy
evaluation of about 6.5 s of work kept its worker for about 10.3 s). The fake
connection below behaves as a nested pump does: each call sleeps out its whole
time limit. The last test runs the same check inside a real consumer callback on
the broker the integration workflow offers, and is skipped where none is offered.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from protea.infrastructure.queue._job_pump import ack_when_done, run_while_pumping
from protea.infrastructure.queue.consumer import ConsumerOptions, QueueConsumer

#: Longer than one wait on the job thread, so the pump runs at least once.
_JOB_SECONDS = 0.6
#: How long after its job an ack may come. A pump that waited out a blocking
#: five-second call came about 4.4 s after a job of this length.
_PROMPT_SECONDS = 0.5


class _NestedPump:
    """A connection pumped from inside a consumer callback: each call lasts its time limit."""

    def __init__(self, on_call=None, fail_with: BaseException | None = None) -> None:
        self.time_limits: list[float] = []
        self._on_call = on_call
        self._fail_with = fail_with

    def process_data_events(self, time_limit: float = 0) -> None:
        self.time_limits.append(time_limit)
        if self._fail_with is not None:
            raise self._fail_with
        if self._on_call is not None:
            self._on_call(len(self.time_limits))
        time.sleep(time_limit or 0)


def _channel(connection: _NestedPump) -> SimpleNamespace:
    return SimpleNamespace(connection=connection)


def _timed_job(seen: dict[str, float]):
    def job() -> None:
        time.sleep(_JOB_SECONDS)
        seen["ended"] = time.monotonic()

    return job


class TestThePumpReturnsWhenTheJobEnds:
    def test_it_returns_as_soon_as_the_job_ends(self) -> None:
        seen: dict[str, float] = {}
        connection = _NestedPump()

        run_while_pumping(_channel(connection), _timed_job(seen), uuid4())

        assert time.monotonic() - seen["ended"] < _PROMPT_SECONDS
        assert connection.time_limits, "the link was not serviced while the job ran"

    def test_the_link_is_serviced_while_the_job_runs(self) -> None:
        """Heartbeats are answered: the job here can only end once the pump has run three times."""
        serviced = threading.Event()
        connection = _NestedPump(on_call=lambda calls: calls >= 3 and serviced.set())
        finished: dict[str, bool] = {}

        def job() -> None:
            finished["by_the_pump"] = serviced.wait(timeout=30)

        run_while_pumping(_channel(connection), job, uuid4())

        assert finished == {"by_the_pump": True}
        assert len(connection.time_limits) >= 3

    def test_the_jobs_exception_is_raised_on_the_callers_thread(self) -> None:
        boom = ValueError("boom")

        def job() -> None:
            time.sleep(_JOB_SECONDS)
            raise boom

        with pytest.raises(ValueError) as raised:
            run_while_pumping(_channel(_NestedPump()), job, uuid4())
        assert raised.value is boom

    def test_a_dead_link_lets_the_job_finish(self, caplog: pytest.LogCaptureFixture) -> None:
        seen: dict[str, float] = {}
        connection = _NestedPump(fail_with=ConnectionError("link gone"))

        with caplog.at_level(logging.WARNING, logger="protea.infrastructure.queue._job_pump"):
            run_while_pumping(_channel(connection), _timed_job(seen), uuid4())

        assert "ended" in seen, "the job was abandoned when the link died"
        assert len(connection.time_limits) == 1, "a dead link was pumped again"
        assert "AMQP pump stopped; job continues" in caplog.text


class TestTheConsumerAcksAtOnce:
    def test_the_ack_comes_right_after_the_job(self) -> None:
        seen: dict[str, float] = {}
        worker = MagicMock()
        worker.handle_job.side_effect = lambda _job_id: _timed_job(seen)()
        channel = MagicMock()
        channel.connection = _NestedPump()
        channel.basic_ack.side_effect = lambda **_kwargs: seen.setdefault("acked", time.monotonic())
        consumer = QueueConsumer(
            amqp_url="amqp://guest:guest@localhost/",
            queue_name="test.jobs",
            worker=worker,
            options=ConsumerOptions(),
        )
        method = MagicMock(delivery_tag=5)
        body = f'{{"job_id": "{uuid4()}"}}'.encode()

        consumer._on_message(channel, method, MagicMock(), body)

        assert seen["acked"] >= seen["ended"]
        assert seen["acked"] - seen["ended"] < _PROMPT_SECONDS
        channel.basic_ack.assert_called_once_with(delivery_tag=5)


_BROKER = os.environ.get("PROTEA_TEST_AMQP_URL")


@pytest.mark.broker
@pytest.mark.skipif(not _BROKER, reason="no broker offered (PROTEA_TEST_AMQP_URL)")
def test_inside_a_real_consumer_callback_the_ack_follows_the_job() -> None:
    """The nested dispatch is pika's, so this is the case the fake above stands for."""
    import pika

    connection = pika.BlockingConnection(pika.URLParameters(_BROKER))
    try:
        channel = connection.channel()
        queue = channel.queue_declare(queue="", exclusive=True).method.queue
        channel.basic_qos(prefetch_count=1)
        channel.basic_publish(exchange="", routing_key=queue, body=b"job")
        seen: dict[str, float] = {}

        def on_message(ch, method, _properties, _body) -> None:
            job_id = uuid4()
            run_while_pumping(ch, _timed_job(seen), job_id)
            seen["returned"] = time.monotonic()
            ack_when_done(ch, method, job_id)
            ch.stop_consuming()

        channel.basic_consume(queue=queue, on_message_callback=on_message)
        channel.start_consuming()
        assert seen["returned"] - seen["ended"] < _PROMPT_SECONDS
        # The ack reached the broker: an unacked delivery would be back on the
        # queue once its channel closes.
        channel.close()
        check = connection.channel()
        assert check.queue_declare(queue=queue, passive=True).method.message_count == 0
    finally:
        connection.close()
