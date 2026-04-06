import asyncio

import pytest

from beanie_batteries_queue.runner import (
    Runner,
    resolve_task_class,
    _to_module_path,
)
from beanie_batteries_queue import State
from tests.tasks import (
    SimpleTask,
    AnotherSimpleTask,
    SimpleTaskWithLongProcessingTime,
)

MONGO_URI = "mongodb://localhost:27017"


class TestResolveTaskClass:
    """Unit tests for resolve_task_class and _to_module_path."""

    def test_resolve_valid_class(self):
        cls = resolve_task_class("tests.tasks.SimpleTask")
        assert cls is SimpleTask

    def test_resolve_invalid_module(self):
        with pytest.raises(ImportError):
            resolve_task_class("nonexistent.module.Foo")

    def test_resolve_invalid_attribute(self):
        with pytest.raises(AttributeError):
            resolve_task_class("tests.tasks.DoesNotExist")

    def test_resolve_non_task_class(self):
        with pytest.raises(TypeError, match="not a Task subclass"):
            # asyncio is a valid module, but 'sleep' is not a Task
            resolve_task_class("asyncio.sleep")

    def test_to_module_path_from_class(self):
        assert _to_module_path(SimpleTask) == "tests.tasks.SimpleTask"

    def test_to_module_path_from_string(self):
        assert (
            _to_module_path("tests.tasks.SimpleTask")
            == "tests.tasks.SimpleTask"
        )


class TestRunner:
    async def test_runner_starts_and_stops_workers(self, db_name):
        # Set up tasks for testing
        task1 = SimpleTask(s="task1")
        await task1.push()
        task2 = AnotherSimpleTask(s="task2")
        await task2.push()

        # Initialize the runner with two worker processes
        runner = Runner(
            [SimpleTask, AnotherSimpleTask],
            mongo_uri=MONGO_URI,
            db_name=db_name,
            worker_count=2,
        )

        # Start the runner (non-blocking)
        runner.start(run_indefinitely=False)
        await asyncio.sleep(2)

        # Stop the runner
        runner.stop()

        # Verify that tasks have been processed
        assert (
            await SimpleTask.find_one({"s": "task1".upper()})
        ).state == State.FINISHED
        assert (
            await AnotherSimpleTask.find_one({"s": "task2".upper()})
        ).state == State.FINISHED

    async def test_runner_processes_tasks_in_parallel(self, db_name):
        # Set up multiple tasks
        tasks = [
            SimpleTaskWithLongProcessingTime(s=f"task{i}") for i in range(5)
        ]
        for task in tasks:
            await task.push()

        # Initialize and start the runner with multiple workers
        runner = Runner(
            [SimpleTaskWithLongProcessingTime],
            mongo_uri=MONGO_URI,
            db_name=db_name,
            worker_count=5,
        )
        runner.start(run_indefinitely=False)
        await asyncio.sleep(6)

        # Stop the runner
        runner.stop()

        # Verify that all tasks have been processed
        for i in range(5):
            assert (
                await SimpleTaskWithLongProcessingTime.find_one(
                    {"s": f"task{i}".upper()}
                )
            ).state == State.FINISHED

    async def test_status_check(self, db_name):
        # Set up tasks for testing
        task1 = SimpleTask(s="task1")
        await task1.push()
        task2 = AnotherSimpleTask(s="task2")
        await task2.push()

        # Initialize the runner with two worker processes
        runner = Runner(
            [SimpleTask, AnotherSimpleTask],
            mongo_uri=MONGO_URI,
            db_name=db_name,
            worker_count=2,
        )

        # Start the runner
        runner.start(run_indefinitely=False)
        await asyncio.sleep(2)
        status = runner.check_status()
        assert status is True

        # Stop the runner
        runner.stop()

        status = runner.check_status()
        assert status is False

    async def test_runner_accepts_module_path_strings(self, db_name):
        """Runner should accept dotted import path strings."""
        task1 = SimpleTask(s="task1")
        await task1.push()

        runner = Runner(
            ["tests.tasks.SimpleTask"],
            mongo_uri=MONGO_URI,
            db_name=db_name,
            worker_count=1,
        )

        runner.start(run_indefinitely=False)
        await asyncio.sleep(2)
        runner.stop()

        assert (
            await SimpleTask.find_one({"s": "task1".upper()})
        ).state == State.FINISHED
