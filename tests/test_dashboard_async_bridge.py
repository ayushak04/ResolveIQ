"""Offline bridge tests; isolate dashboard helpers from top-level UI/client imports."""

import ast
import asyncio
from concurrent.futures import Future
from contextlib import contextmanager
import gc
import inspect
from pathlib import Path
import threading
import unittest
from unittest.mock import Mock, patch
import warnings

import streamlit as st


DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard.py"


def bridge_namespace():
    # Compile the actual helpers, including the real resource-cache decorator,
    # without importing the dashboard and its module-level database clients.
    names = {"_event_loop", "run_async", "load_requests", "load_overview", "recompute_overview"}
    source = ast.parse(DASHBOARD.read_text(encoding="utf-8"), filename=str(DASHBOARD))
    helpers = [node for node in source.body if isinstance(node, ast.FunctionDef) and node.name in names]
    module = ast.Module(body=[
        ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0),
        *helpers,
    ], type_ignores=[])
    namespace = {"__name__": "_resolveiq_offline_bridge_tests", "asyncio": asyncio,
                 "threading": threading, "st": st}
    exec(compile(ast.fix_missing_locations(module), str(DASHBOARD), "exec"), namespace)
    return namespace


class ObservedLock:
    """Observe contention on a real lock, with a deadline to expose deadlocks."""

    def __init__(self, lock):
        self.lock = lock
        self.waiting = threading.Event()
        self.attempts = 0

    def __enter__(self):
        self.attempts += 1
        if not self.lock.acquire(blocking=False):
            self.waiting.set()
            if not self.lock.acquire(timeout=5):
                raise AssertionError("Bridge lock did not become available")
        return self

    def __exit__(self, *exc):
        self.lock.release()


class DashboardAsyncBridgeTests(unittest.TestCase):
    def setUp(self):
        self.namespace = bridge_namespace()
        self.resource = self.namespace["_event_loop"]
        self.resource.clear()
        self.loop, self.raw_lock, self.state = self.resource()
        self.lock = ObservedLock(self.raw_lock)
        self.namespace["_event_loop"] = Mock(return_value=(self.loop, self.lock, self.state))
        self.run_async = self.namespace["run_async"]
        self.addCleanup(self.close_test_resource)

    def close_test_resource(self):
        # These resources belong only to this helper namespace, never the app.
        if not self.loop.is_closed():
            pending = asyncio.all_tasks(self.loop)
            for task in pending:
                task.cancel()
            if pending:
                self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            self.loop.close()
        self.resource.clear()

    @contextmanager
    def no_unawaited_warning(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            yield
            gc.collect()
        self.assertEqual([str(w.message) for w in caught if "was never awaited" in str(w.message)], [])

    async def value(self):
        return asyncio.get_running_loop()

    def assert_reusable(self):
        self.assertFalse(self.raw_lock.locked())
        self.assertFalse(getattr(self.state, "active", False))
        self.assertIs(self.run_async(self.value), self.loop)

    def test_loop_lock_and_reentry_state_survive_helper_redefinition(self):
        rerun = bridge_namespace()
        for before, after in zip(self.resource(), rerun["_event_loop"]()):
            self.assertIs(before, after)
        self.assertIs(self.run_async(self.value), self.loop)
        self.assertIs(rerun["run_async"](self.value), self.loop)
        self.assertFalse(self.loop.is_closed())

    def test_overlapping_callers_wait_before_creating_second_coroutine(self):
        entered = threading.Event()
        gate = self.loop.create_future()
        results = [Future(), Future()]
        calls = []
        original_run = self.loop.run_until_complete

        async def first():
            calls.append(("first", asyncio.get_running_loop()))
            entered.set()
            await gate
            return "first"

        async def second():
            calls.append(("second", asyncio.get_running_loop()))
            return "second"

        second_factory = Mock(side_effect=second)

        def execute(task):
            self.assertFalse(self.loop.is_running())
            return original_run(task)

        def call(index, factory):
            try:
                results[index].set_result(self.run_async(factory))
            except BaseException as error:
                results[index].set_exception(error)

        threads = [threading.Thread(target=call, args=(0, first), daemon=True),
                   threading.Thread(target=call, args=(1, second_factory), daemon=True)]
        with patch.object(self.loop, "run_until_complete", side_effect=execute):
            try:
                threads[0].start()
                self.assertTrue(entered.wait(5), "First coroutine did not start")
                threads[1].start()
                self.assertTrue(self.lock.waiting.wait(5), "Second caller did not reach the held lock")
                second_factory.assert_not_called()
                self.assertTrue(self.loop.is_running())
            finally:
                self.loop.call_soon_threadsafe(gate.set_result, None)
                for thread in threads:
                    if thread.ident is not None:
                        thread.join(5)
                        self.assertFalse(thread.is_alive(), "Bridge caller did not finish")
        self.assertEqual([result.result(timeout=1) for result in results], ["first", "second"])
        self.assertEqual(calls, [("first", self.loop), ("second", self.loop)])
        self.assert_reusable()

    def test_loop_affine_resource_cleanup_and_reuse_after_operation_exceptions(self):
        test = self

        class Resource:
            owner = None
            exits = 0

            async def __aenter__(self):
                loop = asyncio.get_running_loop()
                if self.owner is None:
                    self.owner = loop
                test.assertIs(loop, self.owner)
                return self

            async def __aexit__(self, *exc):
                test.assertIs(asyncio.get_running_loop(), self.owner)
                self.exits += 1

            async def read(self):
                future = self.owner.create_future()
                self.owner.call_soon(future.set_result, "stored result")
                return await future

        resource = Resource()

        async def operation(error=None):
            async with resource:
                value = await resource.read()
                if error is not None:
                    raise error
                return value

        self.assertEqual(self.run_async(operation), "stored result")
        for error in (ValueError("offline failure"), asyncio.CancelledError(), KeyboardInterrupt()):
            with self.subTest(exception=type(error).__name__):
                with self.assertRaises(type(error)) as caught:
                    self.run_async(lambda: operation(error))
                self.assertIs(caught.exception, error)
                self.assert_reusable()
                self.assertEqual(self.run_async(operation), "stored result")
        self.assertIs(resource.owner, self.loop)
        self.assertEqual(resource.exits, 7)

    def test_factory_exception_releases_lock_and_reentry_state(self):
        factory = Mock(side_effect=ValueError("factory failed"))
        with self.assertRaisesRegex(ValueError, "factory failed"):
            self.run_async(factory)
        self.assert_reusable()

    def test_cache_timeout_and_next_read_keep_loop_affinity_and_cleanup(self):
        from services.cache_policy import cache_call

        loops = []
        cancelled = []

        async def read_cache(stall):
            loops.append(asyncio.get_running_loop())
            if stall:
                try:
                    await asyncio.Future()
                finally:
                    cancelled.append(True)
            return "cached result"

        async def operation(stall):
            try:
                return await cache_call(read_cache(stall))
            except TimeoutError:
                return "durable result"

        with self.no_unawaited_warning(), patch("services.cache_policy.CACHE_TIMEOUT_SECONDS", 0.01):
            self.assertEqual(self.run_async(lambda: operation(True)), "durable result")
            self.assertEqual(self.run_async(lambda: operation(False)), "cached result")
        self.assertEqual(cancelled, [True])
        self.assertEqual(loops, [self.loop, self.loop])
        self.assertEqual(asyncio.all_tasks(self.loop), set())
        self.assert_reusable()

    def test_scheduling_failure_closes_unowned_coroutine_and_releases_lock(self):
        coroutine = self.value()
        error = KeyboardInterrupt()
        factory = Mock(return_value=coroutine)
        with self.no_unawaited_warning():
            with patch.object(self.loop, "create_task", side_effect=error):
                with self.assertRaises(KeyboardInterrupt) as caught:
                    self.run_async(factory)
            self.assertIs(caught.exception, error)
            self.assertEqual(inspect.getcoroutinestate(coroutine), inspect.CORO_CLOSED)
            del coroutine
            factory.reset_mock(return_value=True)
        self.assert_reusable()

    def test_dispatch_failure_cancels_and_drains_task_before_reuse(self):
        original_run = self.loop.run_until_complete
        tasks = []
        error = RuntimeError("dispatch rejected")

        def dispatch(future):
            if not tasks:
                tasks.append(future)
                raise error
            return original_run(future)

        with self.no_unawaited_warning():
            with patch.object(self.loop, "run_until_complete", side_effect=dispatch):
                with self.assertRaises(RuntimeError) as caught:
                    self.run_async(self.value)
            self.assertIs(caught.exception, error)
            self.assertTrue(tasks[0].cancelled())
            self.assertEqual(inspect.getcoroutinestate(tasks[0].get_coro()), inspect.CORO_CLOSED)
            self.assertEqual(asyncio.all_tasks(self.loop), set())
        self.assert_reusable()

    def test_async_nested_call_is_rejected_before_lock_without_creating_coroutine(self):
        nested_factory = Mock(side_effect=self.value)

        async def outer():
            with self.assertRaisesRegex(RuntimeError, "Nested async bridge"):
                self.run_async(nested_factory)
            return "outer result"

        with self.no_unawaited_warning():
            self.assertEqual(self.run_async(outer), "outer result")
        nested_factory.assert_not_called()
        self.assertEqual(self.lock.attempts, 1)
        self.assert_reusable()

    def test_sync_factory_reentry_is_rejected_before_lock(self):
        nested_factory = Mock(side_effect=self.value)

        def outer_factory():
            with self.assertRaisesRegex(RuntimeError, "Nested async bridge"):
                self.run_async(nested_factory)
            return self.value()

        with self.no_unawaited_warning():
            self.assertIs(self.run_async(outer_factory), self.loop)
        nested_factory.assert_not_called()
        self.assertEqual(self.lock.attempts, 1)
        self.assert_reusable()

    def test_external_running_loop_is_rejected_before_coroutine_creation(self):
        factory = Mock(side_effect=self.value)
        with self.no_unawaited_warning():
            with patch.object(self.loop, "is_running", return_value=True):
                with self.assertRaisesRegex(RuntimeError, "running outside the async bridge"):
                    self.run_async(factory)
        factory.assert_not_called()
        self.assert_reusable()

    def test_closed_loop_fails_explicitly_without_replacement_or_coroutine_creation(self):
        self.loop.close()
        factory = Mock(side_effect=self.value)
        with self.no_unawaited_warning():
            with patch.object(asyncio, "new_event_loop") as create_loop:
                with self.assertRaisesRegex(RuntimeError, "closed; restart the Streamlit process"):
                    self.run_async(factory)
                create_loop.assert_not_called()
        factory.assert_not_called()
        self.assertIs(self.resource()[0], self.loop)
        self.assertFalse(self.raw_lock.locked())
        self.assertFalse(self.state.active)

    def test_all_loaders_share_loop_and_keep_fresh_session_boundaries(self):
        sessions = []
        test = self

        class Session:
            def __init__(self):
                sessions.append(self)
                self.closed = False

            async def __aenter__(self):
                test.assertIs(asyncio.get_running_loop(), test.loop)
                return self

            async def __aexit__(self, *exc):
                test.assertIs(asyncio.get_running_loop(), test.loop)
                self.closed = True

        class Service:
            async def load(self):
                return asyncio.get_running_loop()

            get_overview = load
            refresh_overview = load

        self.namespace.update(SessionLocal=Session, TicketRepository=Mock(),
                              TriageCacheRepository=Mock(), AnalysisRepository=Mock(),
                              DashboardService=Mock(return_value=Service()),
                              OverviewService=Mock(return_value=Service()), redis_client=object())
        for _ in range(2):
            for name in ("load_requests", "load_overview", "recompute_overview"):
                self.assertIs(self.namespace[name](), self.loop)
        self.assertEqual(len(sessions), 6)
        self.assertTrue(all(session.closed for session in sessions))
        self.assertEqual([call.args[0] for call in self.namespace["TicketRepository"].call_args_list], sessions)
        self.assert_reusable()


if __name__ == "__main__":
    unittest.main()
