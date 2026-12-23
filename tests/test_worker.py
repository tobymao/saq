from __future__ import annotations

import asyncio
import contextvars
import logging
import time
import typing as t
import unittest
from collections.abc import Awaitable
from datetime import UTC, datetime, timedelta, timezone
from unittest import mock

from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase
from time_machine import travel

from saq.job import ACTIVE_STATUSES, CronJob, Job, Status
from saq.queue import Queue
from saq.queue.http import HttpProxy
from saq.queue.redis import RedisQueue
from saq.types import Context
from saq.utils import uuid1
from saq.worker import Worker
from tests.helpers import (
    cleanup_queue,
    create_postgres_queue,
    create_redis_queue,
    setup_postgres,
    teardown_postgres,
    wait_for_count,
    wait_for_job,
    wait_for_status,
)

if t.TYPE_CHECKING:
    from unittest.mock import MagicMock

    from saq.types import Function


logging.getLogger().setLevel(logging.INFO)

ctx_var = contextvars.ContextVar[str]("ctx_var")


async def noop(_ctx: Context) -> int:
    return 1


async def sleeper(_ctx: Context, sleep: float = 0.1) -> dict[str, t.Any]:
    await asyncio.sleep(sleep)
    return {"a": 1, "b": []}


async def cron(_ctx: Context, *, param: int) -> int:
    return param


async def error(_ctx: Context) -> t.NoReturn:
    raise ValueError("oops")


async def unserializable(_ctx: Context) -> object:
    return object()


def sync_echo_ctx(_ctx: Context) -> str:
    return ctx_var.get()


async def recurse(ctx: Context, *, n: int) -> list[str]:
    var = ctx_var.get()
    result = [var]
    if n > 0:
        result += await ctx["queue"].apply("recurse", n=n - 1)
    return result


FUNCTIONS: list[Function[Context]] = [
    noop,
    sleeper,
    error,
    sync_echo_ctx,
    recurse,
    unserializable,
]


class TestWorker(unittest.IsolatedAsyncioTestCase):
    queue: Queue
    worker: Worker
    create_queue: t.Callable[[], Awaitable[Queue]]

    async def asyncSetUp(self) -> None:
        self.skipTest("Skipping base test case")

    async def asyncTearDown(self) -> None:
        await self.worker.stop()
        await cleanup_queue(self.queue)

    async def enqueue(self, function: str, **kwargs: t.Any) -> Job:
        job = await self.queue.enqueue(function, **kwargs)
        assert job is not None
        return job

    @mock.patch("saq.worker.logger")
    async def test_start(self, _mock_logger: MagicMock) -> None:
        task = asyncio.create_task(self.worker.start())
        job = await self.enqueue("noop")
        await job.refresh(0)
        self.assertEqual(job.result, 1)
        job = await self.enqueue("error")
        await job.refresh(0)
        self.assertEqual(job.status, Status.FAILED)
        assert job.error is not None and "oops" in job.error
        job = await self.enqueue("sleeper", sleep=10)
        self.assertEqual(job.status, Status.QUEUED)
        await wait_for_status(job, Status.ACTIVE)
        self.assertEqual(job.status, Status.ACTIVE)
        task.cancel()
        await task
        # the in-flight job is re-queued in the worker's CancelledError
        # handler, which may land a little after the worker task returns
        await wait_for_status(job, Status.QUEUED)
        self.assertEqual(job.status, Status.QUEUED)

        task = asyncio.create_task(self.worker.start())
        job = await self.enqueue("noop")
        await job.refresh(0)
        self.assertEqual(job.result, 1)
        job = await self.enqueue("sleeper", sleep=10)
        self.assertEqual(job.status, Status.QUEUED)
        await wait_for_status(job, Status.ACTIVE)
        self.assertEqual(job.status, Status.ACTIVE)
        await self.worker.stop()
        await asyncio.sleep(0.01)
        assert task.done()
        await wait_for_status(job, Status.QUEUED)
        self.assertEqual(job.status, Status.QUEUED)

    async def test_noop(self) -> None:
        job = await self.enqueue("noop")
        assert job.queue != 0
        assert job.started == 0
        assert job.completed == 0
        await self.worker.process()
        await job.refresh()
        assert job.queue != 0
        assert job.started != 0
        assert job.completed != 0
        self.assertEqual(job.status, Status.COMPLETE)
        self.assertEqual(job.result, 1)

    @mock.patch("saq.worker.logger")
    async def test_sleeper(self, _mock_logger: MagicMock) -> None:
        job = await self.enqueue("sleeper")
        await self.worker.process()
        await job.refresh()
        assert job.queue != 0
        assert job.started != 0
        assert job.completed != 0
        self.assertEqual(job.status, Status.COMPLETE)
        self.assertEqual(job.result, {"a": 1, "b": []})

        job = await self.enqueue("sleeper", timeout=0.05, retries=2)
        await self.worker.process()
        await self.worker.process()
        await job.refresh()
        self.assertEqual(job.attempts, 2)
        assert job.queue != 0
        assert job.started != 0
        assert job.completed != 0
        self.assertEqual(job.status, Status.FAILED)
        assert job.error is not None and "TimeoutError" in job.error

    @mock.patch("saq.worker.logger")
    async def test_error(self, _mock_logger: MagicMock) -> None:
        job = await self.enqueue("error", retries=2)
        await self.worker.process()
        await job.refresh()
        self.assertEqual(job.attempts, 1)
        self.assertEqual(job.result, None)
        assert job.queue != 0
        assert job.started == 0
        assert job.completed == 0
        self.assertEqual(job.status, Status.QUEUED)

        await self.worker.process()
        await job.refresh()
        assert job.queue != 0
        assert job.started != 0
        assert job.completed != 0
        self.assertEqual(job.attempts, 2)
        self.assertEqual(job.status, Status.FAILED)
        assert job.error is not None and 'ValueError("oops")' in job.error

    @mock.patch("saq.worker.logger")
    async def test_unserializable_result(self, _mock_logger: MagicMock) -> None:
        job = await self.enqueue("unserializable", retries=2)
        await self.worker.process()
        await job.refresh()
        self.assertEqual(job.attempts, 1)
        self.assertEqual(job.status, Status.QUEUED)
        assert job.error is not None and "not JSON serializable" in job.error

        await self.worker.process()
        await job.refresh()
        self.assertEqual(job.attempts, 2)
        self.assertEqual(job.status, Status.FAILED)
        assert job.error is not None and "not JSON serializable" in job.error

    def test_stop(self) -> None:
        loop = asyncio.new_event_loop()
        queue = loop.run_until_complete(self.create_queue())
        worker = Worker(
            queue,
            functions=FUNCTIONS,
        )
        job = loop.run_until_complete(queue.enqueue("sleeper"))
        assert job is not None
        self.assertEqual(job.status, Status.QUEUED)
        worker.tasks.add(loop.create_task(worker.process()))

        loop.run_until_complete(asyncio.sleep(0.05))
        loop.run_until_complete(job.refresh())
        self.assertEqual(job.status, Status.ACTIVE)

        loop.run_until_complete(worker.stop())
        job = loop.run_until_complete(queue.job(job.key))
        assert job is not None
        loop.run_until_complete(cleanup_queue(queue))
        assert job.queued != 0
        assert job.started == 0
        assert job.completed == 0
        self.assertEqual(job.attempts, 1)
        self.assertEqual(job.status, Status.QUEUED)
        self.assertEqual(job.error, "cancelled")
        loop.close()

    @mock.patch("saq.worker.logger")
    async def test_hooks(self, _mock_logger: MagicMock) -> None:
        x = {"before": 0, "after": 0}

        async def before_process(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["before"] += 1

        async def after_process(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["after"] += 1

        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            before_process=before_process,
            after_process=after_process,
        )
        await self.queue.enqueue("noop")
        await worker.process()
        self.assertEqual(x["before"], 1)
        self.assertEqual(x["after"], 1)

        await self.queue.enqueue("error")
        await worker.process()
        self.assertEqual(x["before"], 2)
        self.assertEqual(x["after"], 2)

        task = asyncio.create_task(worker.process())
        await asyncio.sleep(0.05)
        task.cancel()
        self.assertEqual(x["before"], 2)
        self.assertEqual(x["after"], 2)

    @mock.patch("saq.worker.logger")
    async def test_hooks_many(self, _mock_logger: MagicMock) -> None:
        x = {"before_a": 0, "before_b": 0, "after_a": 0, "after_b": 0}

        async def before_process_a(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["before_a"] += 1

        def before_process_b(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["before_b"] += 1

        async def after_process_a(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["after_a"] += 1

        def after_process_b(ctx: Context) -> None:
            self.assertIsNotNone(ctx["job"])
            x["after_b"] += 1

        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            before_process=[before_process_a, before_process_b],
            after_process=[after_process_a, after_process_b],
        )
        await self.queue.enqueue("noop")
        await worker.process()
        self.assertEqual(x["before_a"], 1)
        self.assertEqual(x["before_b"], 1)
        self.assertEqual(x["after_a"], 1)
        self.assertEqual(x["after_b"], 1)

        await self.queue.enqueue("error")
        await worker.process()
        self.assertEqual(x["before_a"], 2)
        self.assertEqual(x["before_b"], 2)
        self.assertEqual(x["after_a"], 2)
        self.assertEqual(x["after_b"], 2)

        task = asyncio.create_task(worker.process())
        await asyncio.sleep(0.05)
        task.cancel()
        self.assertEqual(x["before_a"], 2)
        self.assertEqual(x["before_b"], 2)
        self.assertEqual(x["after_a"], 2)
        self.assertEqual(x["after_b"], 2)

    @mock.patch("saq.worker.logger")
    async def test_startup_shutdown_hooks_many(self, _mock_logger: MagicMock) -> None:
        x = {
            "startup_a": 0,
            "startup_b": 0,
            "shutdown_a": 0,
            "shutdown_b": 0,
            "dependent_start_at": 0.0,
            "dependent_exit_at": 0.0,
            "teardown_called_at": 0.0,
        }

        DEPENDENCY_VALUE = "test"

        class WorkerContext(Context):
            dependency: str | None

        async def startup_a(ctx: WorkerContext) -> None:
            x["startup_a"] += 1

        def startup_b(ctx: WorkerContext) -> None:
            x["startup_b"] += 1

        async def shutdown_a(ctx: WorkerContext) -> None:
            x["shutdown_a"] += 1

        def shutdown_b(ctx: WorkerContext) -> None:
            x["shutdown_b"] += 1

        async def dependency_setup(ctx: WorkerContext) -> None:
            ctx["dependency"] = DEPENDENCY_VALUE

        async def dependency_teardown(ctx: WorkerContext) -> None:
            x["teardown_called_at"] = time.monotonic()

        async def dependent_task(ctx: WorkerContext, sleep: float) -> str | None:
            x["dependent_start_at"] = time.monotonic()
            try:
                await asyncio.sleep(sleep)
                return ctx.get("dependency")
            finally:
                x["dependent_exit_at"] = time.monotonic()

        worker = Worker(
            self.queue,
            functions=FUNCTIONS + [(dependent_task.__name__, dependent_task)],
            startup=[startup_a, startup_b, dependency_setup],
            shutdown=[shutdown_a, shutdown_b, dependency_teardown],
        )

        asyncio.create_task(worker.start())
        job = await self.enqueue("noop")
        await job.refresh(0)
        self.assertEqual(job.result, 1)
        self.assertEqual(x["startup_a"], 1)
        self.assertEqual(x["startup_b"], 1)
        self.assertEqual(x["shutdown_a"], 0)
        self.assertEqual(x["shutdown_b"], 0)
        self.assertEqual(worker.context["dependency"], DEPENDENCY_VALUE)

        job = await self.enqueue(dependent_task.__name__, sleep=2)
        await wait_for_status(job, Status.ACTIVE)
        self.assertEqual(job.status, Status.ACTIVE)
        stop_called_at = time.monotonic()
        await worker.stop()
        await job.refresh()

        # since the worker is stopped while its running, the job is cancelled and requeued midway
        self.assertEqual(job.status, Status.QUEUED)
        self.assertEqual(job.error, "cancelled")

        self.assertTrue(x["dependent_start_at"] > 0)
        self.assertTrue(x["teardown_called_at"] > 0)
        self.assertTrue(x["dependent_exit_at"] > 0)
        # dependency starts -> worker is asked to stop -> dependency exits/is stopped -> teardown @ shutdown called
        self.assertTrue(x["dependent_start_at"] < stop_called_at)
        self.assertTrue(stop_called_at < x["dependent_exit_at"])
        self.assertTrue(x["dependent_exit_at"] < x["teardown_called_at"])

        self.assertEqual(x["startup_a"], 1)
        self.assertEqual(x["startup_b"], 1)
        self.assertEqual(x["shutdown_a"], 1)
        self.assertEqual(x["shutdown_b"], 1)

    async def test_abort_status_after_process(self) -> None:
        status = None
        event = asyncio.Event()

        async def function(_ctx: Context) -> None:
            event.set()
            await asyncio.sleep(float("inf"))

        async def after_process(ctx: Context) -> None:
            nonlocal status
            status = ctx["job"].status

        worker = Worker(
            self.queue,
            functions=[("function", function)],
            after_process=after_process,
        )
        job = await self.enqueue("function")

        task = asyncio.create_task(worker.process())
        await event.wait()
        await job.abort("aborted")
        await worker.abort(0)
        await task
        self.assertEqual(Status.ABORTED, status)

    @mock.patch("saq.utils.time")
    async def test_schedule(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("noop", scheduled=2)
        self.assertEqual(await self.queue.count("queued"), 0)
        mock_time.time.return_value = 3
        await self.queue.schedule()
        await self.worker.process()
        await job.refresh()
        self.assertEqual(job.result, 1)

    async def test_cron_unset_fields_use_the_job_defaults(self) -> None:
        worker = Worker(
            self.queue, functions=FUNCTIONS, cron_jobs=[CronJob(sleeper, cron="* * * * *")]
        )
        await worker.schedule()
        job = await self.queue.job("cron:sleeper")
        assert job is not None
        self.assertEqual(job.timeout, 10)
        self.assertEqual(job.retries, 1)
        self.assertEqual(job.ttl, 600)
        self.assertIsNone(job.kwargs)

    @mock.patch("saq.worker.logger")
    async def test_cron(self, mock_logger: MagicMock) -> None:
        with self.assertRaises(ValueError):
            Worker(
                self.queue,
                functions=FUNCTIONS,
                cron_jobs=[CronJob(sleeper, cron="x")],
            )

        with travel(datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC), tick=True) as traveller:
            worker = Worker(
                self.queue,
                functions=FUNCTIONS,
                cron_jobs=[CronJob(sleeper, cron="* 12 * * *", kwargs={"sleep": 3})],
                cron_tz=timezone(offset=timedelta(hours=-3)),  # 3 hours behind (UTC-3)
            )
            await worker.queue.connect()
            self.assertEqual(await self.queue.count("incomplete"), 0)
            self.assertEqual(await self.queue.count("queued"), 0)
            asyncio.create_task(worker.start())
            await asyncio.sleep(0.5)
            self.assertEqual(await self.queue.count("incomplete"), 1)
            self.assertEqual(await self.queue.count("queued"), 0)

            traveller.move_to(datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC))  # noon UTC
            await asyncio.sleep(2)
            self.assertEqual(await self.queue.count("active"), 0)

            traveller.move_to(datetime(2025, 1, 1, 15, 0, 0, tzinfo=UTC))  # noon in tz
            await wait_for_count(self.queue, "active", 1)
            self.assertEqual(await self.queue.count("active"), 1)

            # Redis only: on Postgres, schedule() surfaces a job only while a consumer is
            # waiting, so this log races the dequeue poll (return value covered by test_schedule)
            if isinstance(self.queue, RedisQueue):
                mock_logger.info.assert_any_call("Scheduled %s", ["saq:job:default:cron:sleeper"])

            await worker.stop()

    @mock.patch("saq.worker.logger")
    async def test_abort(self, mock_logger: MagicMock) -> None:
        aborted = False

        async def takes_time_to_cancel(_ctx: Context, sleep: float, time_to_abort: float) -> None:
            "This task tries to take time_to_abort seconds to abort, but it won't defend against a second cancellation signal"
            try:
                await asyncio.sleep(sleep)
            except asyncio.CancelledError:
                await asyncio.sleep(time_to_abort)
            finally:
                nonlocal aborted
                aborted = True

        self.worker = Worker(self.queue, functions=FUNCTIONS)
        worker = Worker(
            self.queue,
            functions=FUNCTIONS
            + [
                (takes_time_to_cancel.__name__, takes_time_to_cancel),
            ],
        )

        async def assert_queues(
            *, active: int | None, queued: int | None, incomplete: int | None
        ) -> None:
            if queued is not None:
                self.assertEqual(await self.queue.count("queued"), queued)
            if incomplete is not None:
                self.assertEqual(await self.queue.count("incomplete"), incomplete)
            if active is not None:
                self.assertEqual(await self.queue.count("active"), active)

        TIME_TO_ABORT = 0.5
        job = await self.enqueue(
            takes_time_to_cancel.__name__, sleep=60, time_to_abort=TIME_TO_ABORT
        )

        # wait for the job to actually start
        def listen_cb(job_key: str, status: Status) -> bool:
            self.assertEqual(job.key, job_key)
            return status == Status.ACTIVE

        listen = asyncio.create_task(self.queue.listen([job.key], listen_cb))
        await asyncio.sleep(0)
        process_task = asyncio.create_task(worker.process())
        await listen

        await assert_queues(active=1, incomplete=1, queued=0)
        await job.abort("test")
        await assert_queues(active=0, incomplete=0, queued=0)

        # ensure job doesn't get requeued
        await job.enqueue()
        await assert_queues(active=0, incomplete=0, queued=0)

        aborted = False
        start = time.monotonic()
        await worker.abort(0.0001)
        time_to_abort = time.monotonic() - start
        await asyncio.sleep(0.01)
        self.assertTrue(process_task.done())
        self.assertGreaterEqual(time_to_abort, TIME_TO_ABORT)
        self.assertTrue(aborted)
        mock_logger.info.assert_any_call("Aborting %s", job.id)
        await job.refresh()
        await assert_queues(active=0, incomplete=0, queued=0)
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(job.error, "test")

        await job.enqueue()
        await assert_queues(active=0, incomplete=1, queued=1)

        await job.abort("test")
        await assert_queues(active=0, incomplete=0, queued=0)

    async def test_sync_function(self) -> None:
        async def before_process(*_: t.Any, **__: t.Any) -> None:
            ctx_var.set("123")

        self.worker.before_process = [before_process]
        task = asyncio.create_task(self.worker.start())
        self.assertEqual(await self.queue.apply("sync_echo_ctx"), "123")
        task.cancel()

    async def test_propagation(self) -> None:
        async def before_process(ctx: Context) -> None:
            correlation_id = ctx["job"].meta.get("correlation_id")
            ctx_var.set(correlation_id)  # type: ignore
            ctx["queue"] = self.queue

        async def before_enqueue(job: Job) -> None:
            job.meta["correlation_id"] = ctx_var.get(None) or uuid1()

        self.worker.before_process = [before_process]
        self.queue.register_before_enqueue(before_enqueue)
        asyncio.create_task(self.worker.start())
        correlation_ids = await self.queue.apply("recurse", n=2)
        self.assertEqual(len(correlation_ids), 3)
        self.assertTrue(all(cid == correlation_ids[0] for cid in correlation_ids[1:]))

    async def test_sweep_abort(self) -> None:
        state = {"counter": 0, "attempts": 0}
        second_attempt = asyncio.Event()

        async def handler(_ctx: Context) -> None:
            state["attempts"] += 1
            if state["attempts"] == 2:
                second_attempt.set()
            await asyncio.sleep(8)
            state["counter"] += 1

        self.worker = Worker(
            self.queue,
            functions=[("handler", handler)],
            timers={"sweep": 1},  # type: ignore
        )
        asyncio.create_task(self.worker.start())
        await self.queue.enqueue("handler", heartbeat=1, retries=2)

        # a heartbeat of 1s makes the job stuck a second after it starts, so the
        # sweep aborts the first attempt and retries it: reaching a second attempt
        # is the signal that the stuck attempt was cancelled instead of finishing
        await asyncio.wait_for(second_attempt.wait(), timeout=10)
        self.assertEqual(state["counter"], 0)

    async def test_process_survives_same_key_concurrent_attempts(self) -> None:
        # Sweep can re-enqueue a job whose original attempt is still winding
        # down, leaving the worker with two concurrent ``process()`` calls
        # for the same ``job.key``. Their ``job_task_contexts`` slots
        # collide because ``Job.__hash__`` is keyed on ``.key``; without the
        # scoped finally-pop the first attempt's cleanup removes the
        # second's entry and the second crashes at the completion check.
        a_entered = asyncio.Event()
        b_entered = asyncio.Event()
        a_finish = asyncio.Event()
        b_finish = asyncio.Event()
        calls = 0

        async def handler(_ctx: Context) -> int:
            nonlocal calls
            calls += 1
            if calls == 1:
                a_entered.set()
                await a_finish.wait()
            else:
                b_entered.set()
                await b_finish.wait()
            return 1

        self.worker.functions["slow_handler"] = handler

        job_a = await self.enqueue("slow_handler", key="shared-key")
        job_b = self.queue.copy(job_a)
        self.assertEqual(job_a, job_b)
        self.assertIsNot(job_a, job_b)

        dequeue_mock = mock.AsyncMock(side_effect=[job_a, job_b])
        with mock.patch.object(self.worker.queue, "dequeue", dequeue_mock):
            task_a = asyncio.create_task(self.worker.process())
            await a_entered.wait()
            task_b = asyncio.create_task(self.worker.process())
            await b_entered.wait()

            # Finish A first so its ``finally`` runs before B's completion
            # check -- the interleaving that crashes at worker.py:374.
            a_finish.set()
            await task_a

            b_finish.set()
            await task_b

        self.assertEqual(self.worker.job_task_contexts, {})
        await job_a.refresh()
        self.assertEqual(job_a.status, Status.COMPLETE)

    async def test_cron_solo_worker(self) -> None:
        state = {"counter": 0}

        async def handler(_ctx: Context) -> None:
            state["counter"] += 1

        self.worker = Worker(
            self.queue,
            functions=[],
            cron_jobs=[CronJob(handler, cron="* * * * * */1")],
            concurrency=1,
        )
        asyncio.create_task(self.worker.start())
        await asyncio.sleep(2)
        self.assertGreater(state["counter"], 0)

    async def test_info(self) -> None:
        info = await self.queue.info()
        assert info

    async def test_burst(self) -> None:
        with self.assertRaises(ValueError):
            # dequeue_timeout must be set when burst is True
            Worker(self.queue, functions=FUNCTIONS, burst=True)

        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            burst=True,
            dequeue_timeout=0.1,
            concurrency=1,
        )
        worker_task = asyncio.create_task(worker.start())
        job_a = await self.enqueue("noop")
        job_b = await self.enqueue("noop")
        await job_a.refresh(0)
        await job_b.refresh(0)
        self.assertEqual(job_a.status, Status.COMPLETE)
        self.assertEqual(job_b.status, Status.COMPLETE)

        await asyncio.sleep(0.5)
        self.assertTrue(worker.event.is_set())
        await worker_task

    async def test_burst_poll_interval(self) -> None:
        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            burst=True,
            dequeue_timeout=0.3,
            poll_interval=0.1,
            concurrency=1,
        )
        worker_task = asyncio.create_task(worker.start())
        job_a = await self.enqueue("noop")
        job_b = await self.enqueue("noop")
        await job_a.refresh(0)
        await job_b.refresh(0)
        self.assertEqual(job_a.status, Status.COMPLETE)
        self.assertEqual(job_b.status, Status.COMPLETE)

        await asyncio.sleep(0.5)
        self.assertTrue(worker.event.is_set())
        await worker_task

    async def test_max_burst_jobs(self) -> None:
        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            burst=True,
            max_burst_jobs=1,
            dequeue_timeout=0.5,
            # poll instead of listen: a listen timeout can report an empty dequeue
            # while jobs are still queued, which stops the burst early
            poll_interval=0.1,
        )
        # enqueue before starting: a burst worker that dequeues into an empty queue
        # stops before it ever sees a job
        job_a = await self.enqueue("noop")
        job_b = await self.enqueue("noop")
        job_c = await self.enqueue("noop")

        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(worker_task, timeout=10)
        self.assertTrue(worker.event.is_set())

        statuses = []
        for job in (job_a, job_b, job_c):
            await job.refresh()
            statuses.append(job.status)
        self.assertEqual(statuses.count(Status.COMPLETE), 1, statuses)
        self.assertEqual(statuses.count(Status.QUEUED), 2, statuses)

    async def test_max_burst_jobs_with_concurrency(self) -> None:
        """The cap counts started jobs, so parallel slots cannot overshoot it (#316)."""
        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            burst=True,
            max_burst_jobs=2,
            concurrency=2,
            # poll instead of listen: a listen timeout can report an empty dequeue
            # while jobs are still queued, which stops the burst early
            dequeue_timeout=0.5,
            poll_interval=0.1,
        )
        jobs = [await self.enqueue("sleeper") for _ in range(3)]

        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(worker_task, timeout=10)

        statuses = []
        for job in jobs:
            await job.refresh()
            statuses.append(job.status)
        self.assertEqual(statuses.count(Status.COMPLETE), 2, statuses)
        self.assertEqual(statuses.count(Status.QUEUED), 1, statuses)

    async def test_sync_cancel(self) -> None:
        state = {"counter": 0}

        def work(ctx=None):
            time.sleep(1.5)
            if ctx:
                job = ctx["job"]
                asyncio.run(job.refresh())
                if job.status not in ACTIVE_STATUSES:
                    return
            state["counter"] += 1

        def no_cancel(ctx):
            work()

        def yes_cancel(ctx):
            work(ctx)

        worker = Worker(
            self.queue,
            functions=[
                ("no_cancel", no_cancel),
                ("yes_cancel", yes_cancel),
            ],
        )

        async def abort_active_job(job: Job) -> None:
            # wait for pickup, then abort until the worker has actually
            # registered and cancelled the job: worker.abort is a no-op for
            # jobs it hasn't started processing yet
            await wait_for_status(job, Status.ACTIVE)
            await job.update(status=Status.ABORTING)
            deadline = time.monotonic() + 10
            while job.status != Status.ABORTED and time.monotonic() < deadline:
                await worker.abort(0)
                await asyncio.sleep(0.05)
                await job.refresh()

        job = await self.enqueue("yes_cancel")
        asyncio.create_task(worker.process())
        await abort_active_job(job)
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(state["counter"], 0)

        job = await self.enqueue("no_cancel")
        asyncio.create_task(worker.process())
        await abort_active_job(job)
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(state["counter"], 1)

    @mock.patch("saq.worker.logger")
    async def test_worker_id(self, _mock_logger: MagicMock) -> None:
        task = asyncio.create_task(self.worker.start())
        job = await self.enqueue("sleeper", sleep=60)
        # dequeue marks the job active queue-side before the worker's own update
        # writes worker_id, so wait for both
        await wait_for_job(job, lambda j: j.status == Status.ACTIVE and bool(j.worker_id))
        self.assertEqual(job.status, Status.ACTIVE)
        self.assertEqual(self.worker.id, job.worker_id)
        task.cancel()
        await task


class TestWorkerRedisQueue(TestWorker):
    async def asyncSetUp(self) -> None:
        self.create_queue = create_redis_queue
        self.queue = await self.create_queue()
        self.worker = Worker(self.queue, functions=FUNCTIONS)

    async def test_sweep_runs_a_job_once_when_it_reads_it_before_it_is_active(self) -> None:
        # The worker moves the job to the active list, then marks it active: hold that write
        # until a sweep has read the job, as a sweep landing in between would.
        runs: list[int] = []

        async def handler(ctx: Context) -> None:
            runs.append(ctx["job"].attempts)
            await asyncio.sleep(0.2)

        self.worker.functions["handler"] = handler
        moved, swept = asyncio.Event(), asyncio.Event()
        update = self.queue.update

        async def held(job: Job, **kwargs: t.Any) -> None:
            if kwargs.get("status") == Status.ACTIVE and not swept.is_set():
                moved.set()
                await swept.wait()
            await update(job, **kwargs)

        job = await self.enqueue("handler", retries=2)
        with mock.patch.object(self.queue, "update", held):
            first = asyncio.create_task(self.worker.process())
            await moved.wait()
            try:
                await self.queue.sweep(abort=0.1)
            finally:
                swept.set()
            second = asyncio.create_task(self.worker.process())
            await first
            await job.refresh(0)
            second.cancel()
        self.assertEqual((runs, job.status), ([1], Status.COMPLETE))


class TestWorkerPostgresQueue(TestWorker):
    async def asyncSetUp(self) -> None:
        await setup_postgres()
        self.create_queue = create_postgres_queue
        self.queue = await self.create_queue()
        self.worker = Worker(self.queue, functions=FUNCTIONS)

    async def asyncTearDown(self) -> None:
        await teardown_postgres()
        await super().asyncTearDown()

    @mock.patch("saq.utils.time")
    async def test_schedule(self, mock_time: MagicMock) -> None:
        self.skipTest("Not implemented")

    @mock.patch("saq.worker.logger")
    async def test_cron(self, mock_logger: MagicMock) -> None:
        with self.assertRaises(ValueError):
            Worker(
                self.queue,
                functions=FUNCTIONS,
                cron_jobs=[CronJob(cron, cron="x")],
            )

        worker = Worker(
            self.queue,
            functions=FUNCTIONS,
            cron_jobs=[CronJob(cron, cron="* * * * * *")],
        )
        self.assertEqual(await self.queue.count("queued"), 0)
        self.assertEqual(await self.queue.count("incomplete"), 0)
        await worker.schedule()
        self.assertEqual(await self.queue.count("incomplete"), 1)
        await asyncio.sleep(1)

        self.assertEqual(await self.queue.count("queued"), 1)
        self.assertEqual(await self.queue.count("incomplete"), 1)


class TestHttpRedis(AioHTTPTestCase, TestWorker):
    async def create_server_queue(self) -> None:
        self.server_queue = await create_redis_queue()

    async def asyncSetUp(self) -> None:
        await self.create_server_queue()
        await super().asyncSetUp()

        async def create_http_queue():
            queue = Queue.from_url("http://")
            queue.session = self.client
            return queue

        self.create_queue = create_http_queue
        self.queue = await self.create_queue()
        # bound the proxied dequeue: an unbounded one blocks the backing queue
        # server-side and cannot be cancelled with the request
        self.worker = Worker(
            self.queue, functions=FUNCTIONS, dequeue_timeout=0.5, poll_interval=0.1
        )

    async def asyncTearDown(self) -> None:
        await self.worker.stop()
        await self.server_queue.disconnect()
        await super().asyncTearDown()

    async def get_application(self):
        """
        Override the get_app method to return your application.
        """
        proxy = HttpProxy(self.server_queue)

        async def startup(_app) -> None:
            await self.server_queue.connect()

        async def process(request):
            result = await proxy.process(await request.text())
            return web.json_response(text=result)

        app = web.Application()
        app.add_routes([web.post("/", process)])
        app.on_startup.append(startup)
        return app

    def test_stop(self) -> None:
        self.skipTest("Not working")


class TestHttpPoll(TestHttpRedis):
    async def create_server_queue(self) -> None:
        await setup_postgres()
        self.server_queue = await create_postgres_queue()

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        await teardown_postgres()
