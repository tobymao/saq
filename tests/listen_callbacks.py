"""Shared real-backend listener checks inherited by TestQueue's backend cases."""

from __future__ import annotations

import asyncio
import typing as t

from saq.job import Status


class ListenCallbackTests:
    """Requires the queue lifecycle and assertion helpers supplied by TestQueue."""

    async def test_listen_awaitable_callback_results(self) -> None:
        for kind in ("async-function", "async-object", "coroutine-wrapper", "future-wrapper"):
            with self.subTest(kind=kind):
                await self._check_awaitable_callback(kind)

    async def _check_awaitable_callback(self, kind: str) -> None:
        job = await self.enqueue("test")
        observed = asyncio.Event()
        statuses: list[Status] = []

        async def on_status(key: str, status: Status) -> bool:
            self.assertEqual(key, job.key)
            statuses.append(status)
            if status == Status.QUEUED:
                observed.set()
                await self.finish(job, Status.COMPLETE, result=42)
                return False
            return status == Status.COMPLETE

        class Callback:
            async def __call__(self, key: str, status: Status) -> bool:
                return await on_status(key, status)

        def wrapper(key: str, status: Status) -> t.Awaitable[bool]:
            return on_status(key, status)

        def future_wrapper(key: str, status: Status) -> t.Awaitable[bool]:
            return asyncio.create_task(on_status(key, status))

        callback = {
            "async-function": on_status,
            "async-object": Callback(),
            "coroutine-wrapper": wrapper,
            "future-wrapper": future_wrapper,
        }[kind]
        notifier = asyncio.create_task(self.notify_until_observed(job, observed))
        try:
            await self.queue.listen([job.key], callback, timeout=2, poll_interval=0.01)
        finally:
            notifier.cancel()
            await asyncio.gather(notifier, return_exceptions=True)
        self.assertEqual(statuses, [Status.QUEUED, Status.COMPLETE])
        self.assertEqual((await self.queue.job(job.key)).result, 42)

    async def test_listen_synchronous_callback(self) -> None:
        job = await self.enqueue("test")
        observed = asyncio.Event()
        calls: list[tuple[str, Status]] = []

        def callback(key: str, status: Status) -> bool:
            calls.append((key, status))
            observed.set()
            return True

        notifier = asyncio.create_task(self.notify_until_observed(job, observed))
        try:
            await self.queue.listen([job.key], callback, timeout=2, poll_interval=0.01)
        finally:
            notifier.cancel()
            await asyncio.gather(notifier, return_exceptions=True)
        self.assertEqual(calls, [(job.key, Status.QUEUED)])

    async def test_listen_callback_exception_propagates(self) -> None:
        job = await self.enqueue("test")
        observed = asyncio.Event()
        calls = 0

        class Callback:
            async def __call__(_, key: str, status: Status) -> bool:
                nonlocal calls
                calls += 1
                observed.set()
                raise ValueError("callback failed")

        notifier = asyncio.create_task(self.notify_until_observed(job, observed))
        try:
            with self.assertRaisesRegex(ValueError, "callback failed"):
                await self.queue.listen([job.key], Callback(), timeout=2, poll_interval=0.01)
        finally:
            notifier.cancel()
            await asyncio.gather(notifier, return_exceptions=True)
        self.assertEqual(calls, 1)

    async def test_listen_cancels_awaitable_callback(self) -> None:
        job = await self.enqueue("test")
        observed, cancelled = asyncio.Event(), asyncio.Event()

        class Callback:
            async def __call__(_, key: str, status: Status) -> bool:
                observed.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
                return True

        notifier = asyncio.create_task(self.notify_until_observed(job, observed))
        task = asyncio.create_task(
            self.queue.listen([job.key], Callback(), timeout=2, poll_interval=0.01)
        )
        try:
            await asyncio.wait_for(observed.wait(), 1)
            self.assertFalse(task.done())
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(cancelled.is_set())
        finally:
            task.cancel()
            notifier.cancel()
            await asyncio.gather(task, notifier, return_exceptions=True)
