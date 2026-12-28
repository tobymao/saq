from __future__ import annotations

import asyncio
import contextlib
import json
import pickle
import time
import typing as t
import unittest
import uuid
from functools import partial
from unittest import mock

from aiohttp import ClientResponseError
from psycopg.sql import SQL

from saq.errors import InvalidUrlError
from saq.job import Job, Status
from saq.queue import JobError, Queue
from saq.queue.postgres import PostgresQueue
from saq.utils import now, uuid1
from saq.worker import Worker
from tests.helpers import (
    cleanup_queue,
    create_http_queue,
    create_postgres_queue,
    create_redis_queue,
    serve_http_proxy,
    setup_postgres,
    teardown_postgres,
    wait_for_status,
)

if t.TYPE_CHECKING:
    from unittest.mock import MagicMock

    from saq.queue.redis import RedisQueue
    from saq.types import Context, CountKind, Function


async def echo(_ctx: Context, *, a: int) -> int:
    return a


async def error(_ctx: Context) -> None:
    raise ValueError("oops")


functions: list[Function[Context]] = [echo, error]


class TestQueueError(unittest.IsolatedAsyncioTestCase):
    queue: Queue
    create_queue: t.Callable

    async def asyncSetUp(self) -> None:
        self.create_queue = partial(create_redis_queue, "scheme://localhost")

    async def test_queue(self) -> None:
        with self.assertRaises(InvalidUrlError):
            self.queue: RedisQueue = await self.create_queue()


class TestQueue(unittest.IsolatedAsyncioTestCase):
    queue: Queue
    create_queue: t.Callable

    async def asyncSetUp(self) -> None:
        self.skipTest("Skipping base test case")

    async def asyncTearDown(self) -> None:
        await cleanup_queue(self.queue)

    async def enqueue(self, job: Job | str, **kwargs: t.Any) -> Job:
        enqueued = await self.queue.enqueue(job, **kwargs)
        assert enqueued is not None
        return enqueued

    async def dequeue(self, **kwargs: t.Any) -> Job:
        dequeued = await self.queue.dequeue(**kwargs)
        assert dequeued is not None
        return dequeued

    async def count(self, kind: CountKind) -> int:
        return await self.queue.count(kind)

    async def finish(self, job: Job, status: Status, **kwargs: t.Any) -> None:
        await self.queue.finish(job, status, **kwargs)

    async def notify_until_observed(self, job: Job, observed: asyncio.Event) -> None:
        """A backend that polls its own store needs no notification to see the job."""

    async def test_enqueue_job(self) -> None:
        job = Job("test")
        self.assertEqual(await self.enqueue(job), await self.queue.job(job.key))
        self.assertEqual(await self.count("queued"), 1)
        await self.queue.enqueue(job)
        self.assertEqual(await self.count("queued"), 1)
        await self.enqueue(Job("test"))
        self.assertEqual(await self.count("queued"), 2)

    async def test_enqueue_job_str(self) -> None:
        job = await self.enqueue("test")
        self.assertIsNotNone(job)
        self.assertEqual(await self.queue.job(job.key), job)
        job = await self.enqueue("test", y=1, timeout=1)
        self.assertEqual(job.kwargs, {"y": 1})
        self.assertEqual(job.timeout, 1)
        self.assertEqual(job.heartbeat, 0)

    async def test_enqueue_none_keeps_the_default(self) -> None:
        job = await self.enqueue("test", timeout=None, heartbeat=None, retries=None, ttl=None)
        self.assertEqual(job.timeout, 10)
        self.assertEqual(job.heartbeat, 0)
        self.assertEqual(job.retries, 1)
        self.assertEqual(job.ttl, 600)
        self.assertIsNone(job.kwargs)
        job = await self.enqueue("test", timeout=0)
        self.assertEqual(job.timeout, 0)

    async def test_enqueue_none_still_sets_a_nullable_field(self) -> None:
        job = await self.enqueue(Job("test", timeout=30, error="oops"), error=None, timeout=None)
        self.assertIsNone(job.error)
        self.assertEqual(job.timeout, 30)

    async def test_map_does_not_impose_a_job_timeout_by_default(self) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self.queue.map("test", [{"key": "mapped"}]), 0.2)
        job = await self.queue.job("mapped")
        assert job is not None
        self.assertEqual(job.timeout, 0)

    async def test_enqueue_dup(self) -> None:
        job = await self.enqueue("test", key="1")
        self.assertEqual(job.id, "saq:job:default:1")
        self.assertIsNone(await self.queue.enqueue("test", key="1"))
        self.assertIsNone(await self.queue.enqueue(job))

    async def test_dequeue(self) -> None:
        job = await self.enqueue("test")
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 0)
        dequeued = await self.dequeue()
        self.assertEqual(job, dequeued)
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 1)

        task = asyncio.get_running_loop().create_task(self.dequeue())
        await asyncio.sleep(0.1)
        await self.enqueue("test")
        await task
        self.assertEqual(await self.count("queued"), 0)

    async def test_dequeue_fifo(self) -> None:
        await cleanup_queue(self.queue)
        self.queue = await self.create_queue()
        job = await self.enqueue("test")
        job_second = await self.enqueue("test_second")
        self.assertEqual(await self.count("queued"), 2)
        self.assertEqual(await self.count("incomplete"), 2)
        self.assertEqual(await self.count("active"), 0)
        dequeued = await self.dequeue()
        self.assertEqual(job, dequeued)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 2)
        self.assertEqual(await self.count("active"), 1)

        await self.enqueue("test")
        self.assertEqual(await self.count("queued"), 2)
        dequeued = await self.dequeue()
        self.assertEqual(job_second, dequeued)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 3)
        self.assertEqual(await self.count("active"), 2)
        task = asyncio.get_running_loop().create_task(self.dequeue())
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 3)
        await asyncio.sleep(0.05)
        self.assertEqual(await self.count("active"), 3)
        await task
        self.assertEqual(await self.count("incomplete"), 3)
        self.assertEqual(await self.count("queued"), 0)

    async def test_dequeue_timeout(self) -> None:
        dequeued = await self.queue.dequeue(timeout=1)
        self.assertEqual(None, dequeued)
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        self.assertEqual(await self.count("active"), 0)

    async def test_finish(self) -> None:
        job = await self.enqueue("test")
        await self.dequeue()
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 1)
        await self.finish(job, Status.COMPLETE, result=1)
        self.assertEqual(job.status, Status.COMPLETE)
        self.assertEqual(job.result, 1)
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        self.assertEqual(await self.count("active"), 0)

    async def test_retry(self) -> None:
        job = await self.enqueue("test", retries=2)
        await self.dequeue()
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 1)
        self.assertEqual(self.queue.retried, 0)
        await self.queue.retry(job, None)
        self.assertEqual(self.queue.retried, 1)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 0)

    async def test_retry_delay(self) -> None:
        # Let's first verify how things work without a retry delay
        worker = Worker(self.queue, functions=functions, dequeue_timeout=0.1)
        job = await self.enqueue("error", retries=2)
        await worker.process()
        await job.refresh()
        self.assertEqual(job.status, Status.QUEUED)
        await worker.process()
        await job.refresh()
        self.assertEqual(job.status, Status.FAILED)

        # Now with the delay
        job = await self.enqueue("error", retries=2, retry_delay=100.0)
        await worker.process()
        await job.refresh()
        self.assertEqual(job.status, Status.QUEUED)
        await worker.process()
        await job.refresh()
        self.assertEqual(job.status, Status.QUEUED)

    async def test_stats(self) -> None:
        worker = Worker(self.queue, functions=functions)
        for _ in range(10):
            await self.enqueue("test")
            job = await self.dequeue()
            await job.retry(None)
            await job.finish(Status.ABORTED)
            await job.finish(Status.FAILED)
            await job.finish(Status.COMPLETE)
        worker_info = await worker.worker_info()
        self.assertEqual(worker_info["stats"]["complete"], 10)
        self.assertEqual(worker_info["stats"]["failed"], 10)
        self.assertEqual(worker_info["stats"]["retried"], 10)
        self.assertEqual(worker_info["stats"]["aborted"], 10)
        self.assertGreater(worker_info["stats"]["uptime"], 0)

    async def test_info(self) -> None:
        queue2 = await self.create_queue(name=self.queue.name)
        self.addAsyncCleanup(cleanup_queue, queue2)
        worker = Worker(
            self.queue,
            functions=functions,
            metadata={"foo": "bar"},
        )
        info = await self.queue.info(jobs=True)
        self.assertEqual(info["workers"], {})
        self.assertEqual(info["active"], 0)
        self.assertEqual(info["queued"], 0)
        self.assertEqual(info["scheduled"], 0)
        self.assertEqual(info["jobs"], [])

        await self.enqueue("echo", a=1)
        await queue2.enqueue("echo", a=1)
        await worker.process()
        await worker.worker_info(3)

        info = await self.queue.info(jobs=True)
        self.assertEqual(set(info["workers"].keys()), {worker.id})
        self.assertEqual(info["workers"][worker.id]["metadata"], {"foo": "bar"})
        self.assertEqual(info["workers"][worker.id]["queue_key"], self.queue.name)
        assert info["workers"][worker.id]["stats"] is not None
        self.assertEqual(info["active"], 0)
        self.assertEqual(info["queued"], 1)
        self.assertEqual(len(info["jobs"]), 1)

        time.sleep(4)  # noqa: ASYNC251
        info = await self.queue.info(jobs=True)
        self.assertEqual(info["workers"], {})
        await worker.queue.sweep()
        info = await self.queue.info(jobs=True)
        self.assertEqual(info["workers"], {})

    async def test_info_jobs_json_safe(self) -> None:
        # Queues that pickle payloads can carry kwargs/results that aren't JSON-native
        # (dates, UUIDs, etc). info(jobs=True) must still produce a JSON-serializable
        # payload, mirroring the safety conversion applied to the single-job route.
        self.queue = await self.create_queue(dump=pickle.dumps, load=pickle.loads)
        await self.enqueue("echo", a=uuid.uuid4())

        info = await self.queue.info(jobs=True)
        self.assertEqual(len(info["jobs"]), 1)
        json.dumps(info)  # must not raise TypeError
        self.assertIsInstance(info["jobs"][0]["kwargs"], str)

    async def info_page(self, offset: int, limit: int) -> list[str]:
        info = await self.queue.info(jobs=True, offset=offset, limit=limit)
        return [job["key"] for job in info["jobs"]]

    async def test_info_jobs_offset(self) -> None:
        for i in range(25):
            await self.enqueue("test", key=f"job-{i:02}")

        keys = [f"job-{i:02}" for i in range(25)]
        self.assertEqual(await self.info_page(0, 10), keys[0:10])
        self.assertEqual(await self.info_page(5, 10), keys[5:15])
        self.assertEqual(await self.info_page(10, 10), keys[10:20])
        self.assertEqual(await self.info_page(20, 10), keys[20:25])
        self.assertEqual(await self.info_page(25, 10), [])

    async def test_info_jobs_offset_orders_by_scheduled_then_key(self) -> None:
        # schedule order is deliberately the reverse of key order, with a same-schedule tie
        for key, scheduled in (
            ("job-00", 3000),
            ("job-03", 2000),
            ("job-01", 2000),
            ("job-02", 1000),
        ):
            await self.enqueue("test", key=key, scheduled=scheduled)

        keys = ["job-02", "job-01", "job-03", "job-00"]
        self.assertEqual(await self.info_page(0, 4), keys)
        for offset in range(5):
            self.assertEqual(await self.info_page(offset, 10), keys[offset:])
        self.assertEqual(await self.info_page(1, 2), keys[1:3])

    async def test_info_jobs_limit_zero_is_empty(self) -> None:
        for i in range(3):
            await self.enqueue("test", key=f"job-{i:02}")
        self.assertEqual(await self.info_page(0, 0), [])

    async def test_info_jobs_negative_paging_raises(self) -> None:
        await self.enqueue("test", key="job-00")
        for offset, limit in ((-1, 10), (0, -1)):
            with self.assertRaises(ValueError):
                await self.info_page(offset, limit)

    async def test_info_jobs_offset_covers_active(self) -> None:
        for i in range(25):
            await self.enqueue("test", key=f"started-{i:02}")
        for _ in range(25):
            await self.dequeue()
        for i in range(25):
            await self.enqueue("test", key=f"queued-{i:02}")

        seen: list[str] = []
        for offset in range(0, 50, 10):
            page = await self.info_page(offset, 10)
            self.assertLessEqual(len(page), 10)
            seen += page

        self.assertEqual(len(seen), len(set(seen)))
        expected = [f"started-{i:02}" for i in range(25)] + [f"queued-{i:02}" for i in range(25)]
        self.assertEqual(sorted(seen), sorted(expected))

    @mock.patch("saq.utils.time")
    async def test_schedule(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 2
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        await self.enqueue("test")
        job1 = await self.enqueue("test", scheduled=1)
        job2 = await self.enqueue("test", scheduled=2)
        await self.enqueue("test", scheduled=3)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 4)
        jobs1 = await self.queue.schedule()
        jobs2 = await self.queue.schedule()
        self.assertEqual(jobs1, [job1.id, job2.id])
        self.assertEqual(jobs2, [])
        self.assertEqual(await self.count("queued"), 3)
        self.assertEqual(await self.count("incomplete"), 4)

    async def test_update(self) -> None:
        job = await self.enqueue("test")
        counter = {"x": 0}

        def listen(job_key: str, status: Status) -> bool:
            self.assertEqual(job.key, job_key)
            self.assertEqual(status, Status.QUEUED)
            counter["x"] += 1
            return counter["x"] == 2

        task = asyncio.create_task(self.queue.listen([job.key], listen, timeout=1))
        await asyncio.sleep(0.1)
        await self.queue.update(job)
        self.assertEqual(job.status, Status.QUEUED)
        job.status = Status.ACTIVE
        await self.queue.update(job)
        # job shouldn't mutate
        self.assertEqual(job.status, Status.ACTIVE)
        # status is actually queued
        self.assertEqual((await self.queue.job(job.key)).status, Status.QUEUED)
        await task
        self.assertEqual(counter["x"], 2)

    async def test_apply(self) -> None:
        worker = Worker(self.queue, functions=functions)
        task = asyncio.create_task(worker.start())

        self.assertEqual(await self.queue.apply("echo", a=1, ttl=-1), None)

        self.assertEqual(await self.queue.apply("echo", a=1), 1)
        with self.assertRaises(JobError):
            await self.queue.apply("error")

        task.cancel()

    async def test_listen_with_generator_keys(self) -> None:
        job = await self.enqueue("test")
        observed = asyncio.Event()
        statuses = []

        async def listen(job_key: str, status: Status) -> bool:
            self.assertEqual(job.key, job_key)
            statuses.append(status)
            if status == Status.QUEUED:
                observed.set()
                await self.finish(job, Status.COMPLETE, result=42)
                return False
            return status == Status.COMPLETE

        notifier = asyncio.create_task(self.notify_until_observed(job, observed))
        try:
            await self.queue.listen(iter([job.key]), listen, timeout=2, poll_interval=0.01)
        finally:
            notifier.cancel()
            await asyncio.gather(notifier, return_exceptions=True)

        self.assertIn(Status.QUEUED, statuses)
        self.assertEqual(statuses[-1], Status.COMPLETE)
        self.assertEqual((await self.queue.job(job.key)).result, 42)

    async def test_map(self) -> None:
        worker = Worker(self.queue, functions=functions)
        task = asyncio.create_task(worker.start())

        self.assertEqual(await self.queue.map("echo", []), [])
        self.assertEqual(await self.queue.map("echo", [{"a": 1}]), [1])
        self.assertEqual(await self.queue.map("echo", [{"a": 1}, {"a": 2}]), [1, 2])
        self.assertEqual(await self.queue.map("echo", [{}, {"a": 2}], timeout=10, a=3), [3, 2])
        # timeout=0 means no limit, as documented
        self.assertEqual(await self.queue.map("echo", [{"a": 1}], timeout=0), [1])
        self.assertEqual(await self.queue.apply("echo", a=1, timeout=0), 1)
        with self.assertRaises(JobError):
            await self.queue.map("error", [{}, {}])

        results = await self.queue.map("error", [{}, {}], return_exceptions=True)
        self.assertTrue(all(isinstance(r, JobError) for r in results))

        key = uuid1()
        await self.enqueue("echo", key=key, a=3)
        self.assertEqual(await self.queue.map("echo", [{"a": 1, "key": key}]), [3])

        task.cancel()

    async def test_map_timeout(self) -> None:
        with self.assertRaises((asyncio.CancelledError, asyncio.TimeoutError)):
            await self.queue.map("echo", [{}], timeout=0.1)

    async def test_poll_interval(self) -> None:
        # Create a job object directly without enqueuing
        job = Job(function="echo", kwargs={"a": 42}, key="poll-test", queue=self.queue)

        # Mock asyncio.sleep to verify poll_interval is used
        # This is leaking implementation details, but it also allows us to avoid
        # actually sleeping during the test.
        with mock.patch("asyncio.sleep") as mock_sleep:
            call_count = 0

            # Create a side effect that completes the job after second poll
            async def sleep_side_effect(delay):
                nonlocal call_count
                call_count += 1
                if call_count == 2:
                    # After second sleep, finish the job
                    await self.queue.finish(job, Status.COMPLETE, result=42)

            mock_sleep.side_effect = sleep_side_effect

            # Test apply with custom poll_interval on the job object
            result = await self.queue.apply(job, poll_interval=0.123)
            self.assertEqual(result, 42)

            # Verify sleep was called with our custom poll_interval at least twice
            self.assertGreaterEqual(mock_sleep.call_count, 2)
            mock_sleep.assert_called_with(0.123)

    async def test_batch(self) -> None:
        with contextlib.suppress(ValueError):
            async with self.queue.batch():
                job = await self.enqueue("echo", a=1)
                raise ValueError()

        await job.refresh()
        self.assertEqual(job.status, Status.ABORTED)

    async def test_batch_cancelled(self) -> None:
        enqueued = asyncio.Event()
        jobs = []

        async def producer() -> None:
            async with self.queue.batch():
                jobs.append(await self.enqueue("echo", a=1))
                enqueued.set()
                await asyncio.sleep(10)

        task = asyncio.create_task(producer())
        await enqueued.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        await jobs[0].refresh()
        self.assertEqual(jobs[0].status, Status.ABORTED)

    async def test_before_enqueue(self) -> None:
        called_with_job = None

        async def callback(job: Job) -> None:
            nonlocal called_with_job
            called_with_job = job

        self.queue.register_before_enqueue(callback)
        await self.enqueue("test")
        self.assertIsNotNone(called_with_job)

        called_with_job = None
        self.queue.unregister_before_enqueue(callback)
        await self.enqueue("test")
        self.assertIsNone(called_with_job)

    async def test_iter_jobs(self) -> None:
        for _ in range(9):
            await self.queue.enqueue("test")

        async for job in self.queue.iter_jobs(batch_size=1):
            await job.update(status=Status.ACTIVE)
            break

        self.assertEqual(9, len([job async for job in self.queue.iter_jobs()]))
        self.assertEqual(9, len([job async for job in self.queue.iter_jobs(batch_size=1)]))
        self.assertEqual(9, len([job async for job in self.queue.iter_jobs(batch_size=2)]))
        self.assertEqual(9, len([job async for job in self.queue.iter_jobs(batch_size=3)]))
        self.assertEqual(
            1,
            len([job async for job in self.queue.iter_jobs(statuses=[Status.ACTIVE])]),
        )

    async def test_update_refresh(self) -> None:
        # checks for a race condition in refresh which replaces the jobs data against an update
        # we want to make sure the update doesn't get overriden halfway in the async flow
        job = await self.queue.enqueue("test")
        self.assertEqual(job.touched, 0)
        asyncio.create_task(job.refresh())
        await job.update()
        job = await self.queue.job(job.key)
        self.assertGreater(job.touched, 0)


class TestRedisQueue(TestQueue):
    async def asyncSetUp(self) -> None:
        self.create_queue = create_redis_queue
        self.queue: RedisQueue = await self.create_queue()

    async def notify_until_observed(self, job: Job, observed: asyncio.Event) -> None:
        # Redis listen() only sees a job once it is notified after subscribing, so keep
        # notifying until the listener has reported the job.
        while not observed.is_set():
            await self.queue.notify(job)
            await asyncio.sleep(0.01)

    async def test_disconnect_without_listening_does_not_wait_for_redis(self) -> None:
        # A server that accepts connections and never answers, like a Redis that hangs
        # without closing its sockets.
        writers: list[asyncio.StreamWriter] = []

        async def never_answer(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            writers.append(writer)
            await reader.read()

        server = await asyncio.start_server(never_answer, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        async def stop_server() -> None:
            for writer in writers:
                writer.close()
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(stop_server)
        queue = t.cast("RedisQueue", Queue.from_url(f"redis://127.0.0.1:{port}"))

        await asyncio.wait_for(queue.disconnect(), timeout=5)

        # nothing needed a connection, so none was opened
        self.assertEqual(writers, [])

    async def test_enqueue_scheduled(self) -> None:
        scheduled = time.time() + 10
        job = await self.enqueue("test", scheduled=scheduled)
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(
            await self.queue.redis.zscore(self.queue.namespace("incomplete"), job.id),
            scheduled,
        )

    async def test_finish_ttl_positive(self) -> None:
        job = await self.enqueue("test", ttl=5)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        ttl = await self.queue.redis.ttl(job.id)

        self.assertLessEqual(ttl, 5)

    async def test_finish_ttl_neutral(self) -> None:
        job = await self.enqueue("test", ttl=0)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        ttl = await self.queue.redis.ttl(job.id)

        self.assertEqual(ttl, -1)

    async def test_finish_ttl_negative(self) -> None:
        job = await self.enqueue("test", ttl=-1)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        ttl = await self.queue.redis.ttl(job.id)

        self.assertEqual(ttl, -2)

    async def test_abort(self) -> None:
        job = await self.enqueue("test", retries=2)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 1)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)

        job = await self.enqueue("test", retries=2)
        await self.dequeue()
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 1)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        self.assertEqual(await self.count("active"), 0)
        self.assertEqual(await self.queue.redis.get(job.abort_id), b"test")

    async def test_abort_scheduled(self) -> None:
        job = await self.enqueue("test", scheduled=time.time() + 3600)
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("incomplete"), 0)
        await job.refresh()
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(job.error, "test")
        self.assertIsNone(await self.queue.redis.get(job.abort_id))

        job = await self.enqueue("test", retries=2, retry_delay=3600)
        await self.dequeue()
        await self.queue.retry(job, "error")
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("active"), 0)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("incomplete"), 0)
        await job.refresh()
        self.assertEqual(job.status, Status.ABORTED)

    async def test_abort_active_retried_scheduled(self) -> None:
        # A retried job keeps its scheduled time as its score, even while active.
        job = await self.enqueue("test", scheduled=time.time() - 1, retries=2)
        await self.queue.schedule()
        await self.dequeue()
        await self.queue.retry(job, "error")
        await self.dequeue()
        self.assertEqual(await self.count("active"), 1)
        self.assertGreater(await self.queue.redis.zscore(self.queue._incomplete, job.id), 0)
        await self.queue.abort(job, "test")
        await job.refresh()
        self.assertEqual(job.status, Status.ABORTING)
        self.assertEqual(await self.queue.redis.get(job.abort_id), b"test")

    @mock.patch("saq.utils.time")
    async def test_sweep(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job1 = await self.enqueue("test", heartbeat=1, retries=0)
        job2 = await self.enqueue("test", timeout=1)
        await self.enqueue("test", timeout=2)
        await self.enqueue("test", heartbeat=2)
        job3 = await self.enqueue("test", timeout=1)
        for _ in range(4):
            job = await self.dequeue()
            job.started = 1000
            await self.queue.update(job, status=Status.ACTIVE)
        await self.dequeue()

        # missing job
        job4 = Job(function="", queue=self.queue)

        await self.queue.redis.lpush(self.queue._active, job4.id)

        mock_time.time.return_value = 3
        self.assertEqual(await self.count("active"), 6)
        swept = await self.queue.sweep(abort=0.01)
        self.assertEqual(
            set(swept),
            {
                job1.id,
                job2.id,
                job4.id,
            },
        )
        await job1.refresh()
        await job2.refresh()
        self.assertEqual(job1.status, Status.ABORTED)
        self.assertEqual(job1.error, "swept")
        self.assertEqual(job2.status, Status.QUEUED)
        self.assertEqual(await self.count("active"), 3)

        # job3 was dequeued but never marked active: it is swept once a second sweep finds
        # it unchanged.
        await self.queue.redis.delete(self.queue._sweep)
        self.assertEqual(await self.queue.sweep(abort=0.01), [job3.id])
        await job3.refresh()
        self.assertEqual(job3.status, Status.QUEUED)
        self.assertEqual(await self.count("active"), 2)

    async def test_sweep_skips_a_job_its_worker_is_marking_active(self) -> None:
        # A worker moves a job to the active list, then marks it active: a sweep in between
        # must leave it alone.
        job = await self.enqueue("test", retries=2)
        dequeued = await self.dequeue()
        self.assertEqual(await self.queue.sweep(abort=0.01), [])
        dequeued.started = now()
        dequeued.attempts += 1
        await self.queue.update(dequeued, status=Status.ACTIVE)
        await self.queue.redis.delete(self.queue._sweep)
        self.assertEqual(await self.queue.sweep(abort=0.01), [])
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.ACTIVE, 1))
        self.assertEqual(await self.count("active"), 1)
        self.assertEqual(await self.count("queued"), 0)

    @mock.patch("saq.utils.time")
    async def test_sweep_skips_a_job_that_changed_since_it_was_read(
        self, mock_time: MagicMock
    ) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", heartbeat=1, retries=2)
        running = await self.dequeue()
        running.attempts += 1
        await self.queue.update(running, status=Status.ACTIVE)
        mock_time.time.return_value = 3

        # The job is stuck when the sweep reads it, and its worker heartbeats before the
        # sweep aborts it.
        abort_swept = self.queue._abort_job

        async def heartbeat_first(*args: t.Any, **kwargs: t.Any) -> t.Any:
            await self.queue.update(running)
            return await abort_swept(*args, **kwargs)

        with mock.patch.object(self.queue, "_abort_job", heartbeat_first):
            self.assertEqual(await self.queue.sweep(abort=0.01), [])
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.ACTIVE, 1))
        self.assertIsNone(await self.queue.redis.get(job.abort_id))
        self.assertEqual(await self.count("active"), 1)

    @mock.patch("saq.utils.time")
    async def test_sweep_leaves_a_job_its_worker_completed(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", heartbeat=1, retries=2)
        running = await self.dequeue()
        running.attempts += 1
        await self.queue.update(running, status=Status.ACTIVE)
        mock_time.time.return_value = 3

        # The worker completes the job while the sweep waits for its abort.
        sweep = asyncio.create_task(self.queue.sweep(abort=5))
        await wait_for_status(job, Status.ABORTING)
        await self.queue.finish(running, Status.COMPLETE, result=1)

        self.assertEqual(await sweep, [job.id])
        await job.refresh()
        self.assertEqual((job.status, job.result, job.attempts), (Status.COMPLETE, 1, 1))
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)

    async def test_sweep_leaves_a_job_its_worker_marks_active_during_the_abort(self) -> None:
        # A worker stalled between the move and its active write past two sweeps resumes while
        # the sweep waits for the abort: it marks the job active and runs it.
        job = await self.enqueue("test", retries=2)
        running = await self.dequeue()
        self.assertEqual(await self.queue.sweep(abort=0.01), [])
        await self.queue.redis.delete(self.queue._sweep)

        async def resume() -> None:
            await wait_for_status(self.queue.copy(job), Status.ABORTING)
            running.started = now()
            running.attempts += 1
            await self.queue.update(running, status=Status.ACTIVE)

        resumed = asyncio.create_task(resume())
        self.assertEqual(await self.queue.sweep(abort=0.5), [job.id])
        await resumed
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.ACTIVE, 1))
        self.assertEqual(await self.count("queued"), 0)

    async def test_sweep_retries_the_stored_record(self) -> None:
        # A dead worker's job is retried from its stored record, so its attempts are counted.
        job = await self.enqueue("test", retries=3)
        await self.dequeue()
        stored = await self.queue.job(job.key)
        assert stored is not None
        stored.attempts = 2
        await self.queue.redis.set(job.id, self.queue.serialize(stored))
        self.assertEqual(await self.queue.sweep(abort=0.01), [])
        await self.queue.redis.delete(self.queue._sweep)

        abort_swept = self.queue._abort_job

        async def worker_aborts(swept: Job, *args: t.Any, **kwargs: t.Any) -> t.Any:
            aborted = await abort_swept(swept, *args, **kwargs)
            swept.attempts = 0  # what the sweep holds must not be what it retries
            return aborted

        with mock.patch.object(self.queue, "_abort_job", worker_aborts):
            self.assertEqual(await self.queue.sweep(abort=0.01), [job.id])
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.QUEUED, 2))

    async def test_job_key(self) -> None:
        self.assertEqual("a", self.queue.job_key_from_id(self.queue.job_id("a")))
        self.assertEqual("a:b", self.queue.job_key_from_id(self.queue.job_id("a:b")))


class TestHttpQueue(TestQueue):
    async def asyncSetUp(self) -> None:
        self.backend = await create_redis_queue()
        self.addAsyncCleanup(cleanup_queue, self.backend)
        runner, url = await serve_http_proxy(self.backend)
        self.addAsyncCleanup(runner.cleanup)
        self.create_queue = partial(create_http_queue, url, max_retries=0)
        self.queue = await self.create_queue()

    async def test_enqueue_dup(self) -> None:
        job = await self.enqueue("test", key="1")
        # the proxy's ids are the backing queue's ids, not this client's
        self.assertEqual(job.id, "1")
        self.assertIsNone(await self.queue.enqueue("test", key="1"))
        self.assertIsNone(await self.queue.enqueue(job))

    async def test_schedule(self) -> None:
        self.skipTest("schedule() returns ids from the backing queue")

    async def test_info_jobs_json_safe(self) -> None:
        self.skipTest("HttpQueue always serializes with json")

    async def test_info_jobs_negative_paging_raises(self) -> None:
        await self.enqueue("test", key="job-00")
        for offset, limit in ((-1, 10), (0, -1)):
            with self.assertRaises(ClientResponseError):
                await self.info_page(offset, limit)


class TestPostgresQueue(TestQueue):
    async def asyncSetUp(self) -> None:
        await setup_postgres()
        self.create_queue = create_postgres_queue
        self.queue: PostgresQueue = await self.create_queue()

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        await teardown_postgres()

    @unittest.skip("Not implemented")
    async def test_job_key(self) -> None:
        pass

    async def test_dequeue_takes_job_buffered_while_waiting(self) -> None:
        # a concurrent fetch (a schedule tick serving this waiter) can land a job
        # in the buffer after the notification wait started; a dequeue that times
        # out must still take it instead of reporting an empty queue
        queued = Job("test", queue=self.queue)

        async def buffer_late() -> None:
            await asyncio.sleep(0.05)
            self.queue._job_queue.put_nowait(queued)

        task = asyncio.create_task(buffer_late())
        job = await asyncio.wait_for(self.queue.dequeue(timeout=0.1), timeout=2)
        await task
        self.assertIs(job, queued)

    @mock.patch("saq.utils.time")
    async def test_schedule(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 2
        # schedule() only dequeues while a consumer is waiting
        self.queue._waiting = 10
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("active"), 0)
        await self.enqueue("test")
        job1 = await self.enqueue("test", scheduled=1)
        job2 = await self.enqueue("test", scheduled=2)
        await self.enqueue("test", scheduled=3)
        self.assertEqual(await self.count("queued"), 3)
        self.assertEqual(await self.count("active"), 0)
        jobs1 = await self.queue.schedule()
        jobs2 = await self.queue.schedule()
        # the unscheduled job is dequeued too, but only jobs with an explicit
        # scheduled time are reported, matching RedisQueue.schedule
        self.assertEqual(jobs1, [job1.id, job2.id])
        self.assertEqual(jobs2, [])
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("active"), 3)

    async def test_enqueue_dup(self) -> None:
        job = await self.enqueue("test", key="1")
        self.assertEqual(job.id, "1")
        self.assertIsNone(await self.queue.enqueue("test", key="1"))
        self.assertIsNone(await self.queue.enqueue(job))

    async def test_abort(self) -> None:
        job = await self.enqueue("test", retries=2)
        self.assertEqual(await self.count("queued"), 1)
        self.assertEqual(await self.count("incomplete"), 1)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        await job.refresh()
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(await self.queue.get_job_status(job.key), Status.ABORTED)

        job = await self.enqueue("test", retries=2)
        await self.dequeue()
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 1)
        self.assertEqual(await self.count("active"), 1)
        await self.queue.abort(job, "test")
        self.assertEqual(await self.count("queued"), 0)
        self.assertEqual(await self.count("incomplete"), 0)
        self.assertEqual(await self.count("active"), 0)
        self.assertEqual(await self.queue.get_job_status(job.key), Status.ABORTING)

    async def test_abort_scheduled(self) -> None:
        job = await self.enqueue("test", scheduled=time.time() + 3600)
        await self.queue.abort(job, "test")
        await job.refresh()
        self.assertEqual(job.status, Status.ABORTED)
        self.assertEqual(job.error, "test")
        self.assertEqual(await self.queue.get_job_status(job.key), Status.ABORTED)

    @mock.patch("saq.utils.time")
    async def test_sweep(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job1 = await self.enqueue("test", heartbeat=1, retries=0)
        job2 = await self.enqueue("test", timeout=1)
        await self.enqueue("test", timeout=2)
        await self.enqueue("test", heartbeat=2)
        job3 = await self.enqueue("test", timeout=1)
        for _ in range(4):
            job = await self.dequeue()
            job.started = 1000
            await self.queue.update(job, status=Status.ACTIVE)

        # job3 has been dequeued but the job state hasn't been updated
        await self.dequeue()

        mock_time.time.return_value = 3
        self.assertEqual(await self.count("active"), 5)
        swept = await self.queue.sweep(abort=0.01)
        self.assertEqual(
            set(swept),
            {
                job1.key,
                job2.key,
                job3.key,
            },
        )
        await job1.refresh()
        await job2.refresh()
        await job3.refresh()
        self.assertEqual(job1.status, Status.ABORTED)
        self.assertEqual(job1.error, "swept")
        self.assertEqual(job2.status, Status.QUEUED)
        self.assertEqual(job3.status, Status.QUEUED)
        self.assertEqual(await self.count("active"), 2)

    @mock.patch("saq.utils.time")
    async def test_sweep_skips_a_job_that_changed_since_it_was_read(
        self, mock_time: MagicMock
    ) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", heartbeat=1, retries=2)
        running = await self.dequeue()
        mock_time.time.return_value = 3

        # The job is stuck when the sweep reads it, and its worker heartbeats before the
        # sweep aborts it.
        abort_swept = self.queue._abort_swept

        async def heartbeat_first(*args: t.Any, **kwargs: t.Any) -> bool:
            await self.queue.update(running)
            return await abort_swept(*args, **kwargs)

        with mock.patch.object(self.queue, "_abort_swept", heartbeat_first):
            self.assertEqual(await self.queue.sweep(abort=0.01), [])
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.ACTIVE, 0))
        self.assertEqual(await self.count("active"), 1)

    @mock.patch("saq.utils.time")
    async def test_sweep_leaves_a_job_its_worker_completed(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", heartbeat=1, retries=2)
        running = await self.dequeue()
        mock_time.time.return_value = 3

        # The worker completes the job while the sweep waits for its abort.
        sweep = asyncio.create_task(self.queue.sweep(abort=5))
        await wait_for_status(job, Status.ABORTING)
        await self.queue.finish(running, Status.COMPLETE, result=1)

        self.assertEqual(await sweep, [job.key])
        await job.refresh()
        self.assertEqual((job.status, job.result), (Status.COMPLETE, 1))
        self.assertEqual(await self.count("active"), 0)
        self.assertEqual(await self.count("incomplete"), 0)

    @mock.patch("saq.utils.time")
    async def test_sweep_retries_the_stored_record(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", timeout=1, retries=3)
        await self.dequeue()
        mock_time.time.return_value = 3
        stored = await self.queue.job(job.key)
        assert stored is not None
        stored.attempts = 2
        await self.queue.update(stored, status=Status.ACTIVE)

        self.assertEqual(await self.queue.sweep(abort=0.01), [job.key])
        await job.refresh()
        self.assertEqual((job.status, job.attempts), (Status.QUEUED, 2))

    async def test_sweep_jobs(self) -> None:
        job1 = await self.enqueue("test", ttl=1)
        job2 = await self.enqueue("test", ttl=60)
        await self.queue.finish(job1, Status.COMPLETE)
        await self.queue.finish(job2, Status.COMPLETE)
        await asyncio.sleep(1.5)

        await self.queue.sweep()
        with self.assertRaisesRegex(RuntimeError, "doesn't exist"):
            await job1.refresh()
        await job2.refresh()
        self.assertEqual(job2.status, Status.COMPLETE)

    async def test_sweep_stats(self) -> None:
        worker = Worker(self.queue, functions=functions)
        # Stats are deleted
        await worker.worker_info(ttl=1)
        await asyncio.sleep(1.5)
        await self.queue.sweep()
        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT stats
                FROM {}
                WHERE worker_id = %s
                """
                ).format(self.queue.stats_table),
                (worker.id,),
            )
            self.assertIsNone(await cursor.fetchone())

        # Stats are not deleted
        await worker.worker_info(ttl=60)
        await asyncio.sleep(1)
        await self.queue.sweep()
        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT stats
                FROM {}
                WHERE worker_id = %s
                """
                ).format(self.queue.stats_table),
                (worker.id,),
            )
            self.assertIsNotNone(await cursor.fetchone())

    async def test_load_dump_pickle(self) -> None:
        self.queue = await self.create_queue(dump=pickle.dumps, load=pickle.loads)
        job = await self.enqueue("test")

        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT job
                FROM {}
                WHERE key = %s
                """
                ).format(self.queue.jobs_table),
                (job.key,),
            )
            result = await cursor.fetchone()
            assert result
            fetched_job = pickle.loads(result[0])
            self.assertIsInstance(fetched_job, dict)
            self.assertEqual(fetched_job["key"], job.key)

        dequeued_job = await self.dequeue()
        self.assertEqual(dequeued_job, job)

    @mock.patch("saq.utils.time")
    async def test_finish_ttl_positive(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 0
        job = await self.enqueue("test", ttl=5)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT expire_at
                FROM {}
                WHERE key = %s
                """
                ).format(self.queue.jobs_table),
                (job.key,),
            )
            result = await cursor.fetchone()
            self.assertEqual(result, (5,))

    @mock.patch("saq.utils.time")
    async def test_finish_ttl_neutral(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 0
        job = await self.enqueue("test", ttl=0)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT expire_at
                FROM {}
                WHERE key = %s
                """
                ).format(self.queue.jobs_table),
                (job.key,),
            )
            result = await cursor.fetchone()
            self.assertEqual(result, (None,))

    @mock.patch("saq.utils.time")
    async def test_finish_ttl_negative(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 0
        job = await self.enqueue("test", ttl=-1)
        await self.dequeue()
        await self.finish(job, Status.COMPLETE)
        async with self.queue.pool.connection() as conn, conn.cursor() as cursor:
            await cursor.execute(
                SQL(
                    """
                SELECT expire_at
                FROM {}
                WHERE key = %s
                """
                ).format(self.queue.jobs_table),
                (job.key,),
            )
            result = await cursor.fetchone()
            self.assertIsNone(result)

    @mock.patch("saq.utils.time")
    async def test_cron_job_close_to_target(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1000.5
        await self.enqueue("test", scheduled=1001)
        # The job is scheduled to run at 1001, but we're running at 1000.5
        # so it should not be picked up
        job = await self.queue.dequeue(timeout=1)
        assert not job

    async def test_group_key(self) -> None:
        job1 = await self.enqueue("test", group_key=1)
        assert job1
        job2 = await self.enqueue("test", group_key=1)
        assert job2
        self.assertEqual(await self.count("queued"), 2)

        assert await self.dequeue()
        self.assertEqual(await self.count("queued"), 1)
        assert not await self.queue.dequeue(0.01)
        await job1.update(status=Status.COMPLETE)
        assert await self.dequeue()

    async def test_priority(self) -> None:
        assert await self.enqueue("test", priority=-1)
        self.assertEqual(await self.count("queued"), 1)
        assert not await self.queue.dequeue(0.01)

    async def test_repeated_connect_disconnect(self) -> None:
        mock_pool = mock.AsyncMock()
        queue = PostgresQueue(url="fake_url")
        queue.pool = mock_pool

        with mock.patch.object(queue, "init_db", return_value=None) as mock_init_db:
            await queue.connect()
            await queue.connect()

            mock_pool.open.assert_called_once()
            mock_init_db.assert_called_once()

            await queue.disconnect()
            await queue.disconnect()

            mock_pool.close.assert_called_once()

    async def test_lock_skip(self) -> None:
        await self.queue.enqueue("test")
        job = await self.queue.dequeue()
        await self.queue.retry(job, "")

        queue2 = await self.create_queue()
        await queue2.enqueue("test")
        job2 = await queue2.dequeue()
        assert job2.key == job.key

    async def test_dequeue_sweep(self) -> None:
        await self.queue.enqueue("test")
        await self.queue.dequeue()
        self.assertEqual(await self.queue.sweep(), [])

    @mock.patch("saq.utils.time")
    async def test_sweep_lock(self, mock_time: MagicMock) -> None:
        mock_time.time.return_value = 1
        job = await self.enqueue("test", timeout=1, retries=0)
        await self.queue.dequeue()
        mock_time.time.return_value = 3
        self.assertEqual(await self.queue.sweep(abort=0.01), [job.key])

        queue2 = await self.create_queue()
        job = await queue2.enqueue("test", timeout=1, retries=0)
        await queue2.dequeue()
        mock_time.time.return_value = 5
        self.assertEqual(await queue2.sweep(abort=0.01), [])
        self.assertEqual(await self.queue.sweep(abort=0.01), [job.key])
