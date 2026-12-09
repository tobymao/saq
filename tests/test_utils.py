import asyncio
import inspect
import sys
import time
import unittest

from saq.utils import exponential_backoff, iscoroutinefunction, wait_for


class TestUtils(unittest.IsolatedAsyncioTestCase):
    async def test_exponential_backoff(self) -> None:
        self.assertAlmostEqual(
            exponential_backoff(attempts=1, base_delay=0, max_delay=0, jitter=False), 0
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=1, base_delay=1, max_delay=0, jitter=False), 0
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=1, base_delay=1, max_delay=1, jitter=False), 1
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=2, base_delay=1, max_delay=10, jitter=False), 2
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=3, base_delay=1, max_delay=10, jitter=False), 4
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=4, base_delay=1, max_delay=10, jitter=False), 8
        )
        self.assertAlmostEqual(
            exponential_backoff(attempts=5, base_delay=1, max_delay=10, jitter=False),
            10,
        )

        backoff = exponential_backoff(attempts=1, base_delay=1, max_delay=1, jitter=True)
        self.assertTrue(0 <= backoff < 1)

    async def test_exponential_backoff_many_attempts(self) -> None:
        self.assertEqual(
            exponential_backoff(attempts=2000, base_delay=1.0, max_delay=60.0, jitter=False),
            60.0,
        )

    async def test_wait_for(self) -> None:
        async def value() -> int:
            return 42

        self.assertEqual(await wait_for(value(), 1), 42)

        async def boom() -> None:
            raise ValueError("boom")

        with self.assertRaises(ValueError):
            await wait_for(boom(), 1)

        async def slow() -> int:
            await asyncio.sleep(0.05)
            return 42

        # A timeout of 0 means no limit, the same as None.
        self.assertEqual(await wait_for(slow(), 0), 42)
        self.assertEqual(await wait_for(slow(), None), 42)

    async def test_wait_for_swallowed_cancellation(self) -> None:
        """wait_for must not hang when the task swallows its first cancellation.

        Before Python 3.12, a nested asyncio.wait_for racing a completing future
        swallows the cancellation that stdlib asyncio.wait_for sends on timeout
        (bpo-42130), which deadlocked Queue.listen via stdlib wait_for.
        """

        async def swallows_first_cancel() -> None:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                pass
            await asyncio.sleep(30)

        start = time.monotonic()
        with self.assertRaises(asyncio.TimeoutError):
            await wait_for(swallows_first_cancel(), 0.01)
        self.assertLess(time.monotonic() - start, 5)

    def test_iscoroutinefunction_marked_callable(self) -> None:
        # saq must await callables marked as async (e.g. asgiref's sync_to_async),
        # but on 3.11 inspect.iscoroutinefunction doesn't recognize the marker
        def marked() -> None: ...

        if sys.version_info >= (3, 12):
            inspect.markcoroutinefunction(marked)
        else:
            marked._is_coroutine = asyncio.coroutines._is_coroutine

        self.assertTrue(iscoroutinefunction(marked))
