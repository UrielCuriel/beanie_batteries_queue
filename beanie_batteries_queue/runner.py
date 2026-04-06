import asyncio
import importlib
import logging
import multiprocessing
from multiprocessing import Process
from multiprocessing.synchronize import Event

from beanie_batteries_queue.task import Task
from beanie_batteries_queue.worker import Worker

logger = logging.getLogger(__name__)


def resolve_task_class(module_path: str) -> type[Task]:
    """Import and return a Task subclass from a dotted module path.

    :param module_path: Fully qualified class name,
        e.g. ``"myapp.tasks.SendEmail"``.
    :returns: The resolved Task subclass.
    :raises ImportError: If the module cannot be imported.
    :raises AttributeError: If the class is not found in the module.
    :raises TypeError: If the resolved object is not a Task subclass.
    """
    module_name, class_name = module_path.rsplit(".", 1)
    module = importlib.import_module(module_name)
    cls = getattr(module, class_name)
    if not (isinstance(cls, type) and issubclass(cls, Task)):
        raise TypeError(
            f"{module_path!r} resolved to {cls!r}, "
            f"which is not a Task subclass"
        )
    return cls


def _to_module_path(task: type[Task] | str) -> str:
    """Convert a Task class or string to a dotted module path."""
    if isinstance(task, str):
        return task
    return f"{task.__module__}.{task.__qualname__}"


def _run_worker_process(  # pragma: no cover
    task_paths: list[str],
    mongo_uri: str,
    db_name: str,
    sleep_time: int,
    stop_event: Event,
) -> None:
    """Entry point for each worker subprocess.

    This is a **module-level** function so it can be pickled by
    ``multiprocessing.spawn`` on Windows. It:

    1. Resolves task classes from their module paths.
    2. Opens a fresh MongoDB connection and initialises Beanie.
    3. Creates a :class:`Worker` and runs it until *stop_event* is set.

    .. note::
        Covered by integration tests but executed in child processes
        where the coverage instrumentation of the parent does not apply.
    """
    asyncio.run(
        _async_run_worker(
            task_paths, mongo_uri, db_name, sleep_time, stop_event
        )
    )


async def _async_run_worker(  # pragma: no cover
    task_paths: list[str],
    mongo_uri: str,
    db_name: str,
    sleep_time: int,
    stop_event: Event,
) -> None:
    from beanie import init_beanie
    from pymongo import AsyncMongoClient

    task_classes = [resolve_task_class(p) for p in task_paths]

    client = AsyncMongoClient(mongo_uri)
    db = client.get_database(db_name)
    await init_beanie(database=db, document_models=task_classes)

    worker = Worker(
        task_classes,
        sleep_time=sleep_time,
        stop_event=stop_event,
    )
    try:
        await worker.start()
    finally:
        client.close()


class Runner:
    """Multi-process task runner.

    Spawns *worker_count* subprocesses, each running a
    :class:`~beanie_batteries_queue.worker.Worker` that polls for
    tasks and executes them.

    Parameters
    ----------
    task_classes:
        Task subclasses **or** dotted import-path strings
        (e.g. ``"myapp.tasks.SendEmail"``).  Strings are safe to use
        with ``multiprocessing.spawn`` (Windows) because they avoid
        pickling Beanie Document classes.
    mongo_uri:
        MongoDB connection string used by every worker subprocess.
    db_name:
        Name of the database where the tasks live.
    worker_count:
        Number of concurrent worker subprocesses.
    sleep_time:
        Seconds each worker sleeps between queue polls.
    """

    def __init__(
        self,
        task_classes: list[type[Task] | str],
        mongo_uri: str,
        db_name: str,
        worker_count: int = 1,
        sleep_time: int = 1,
    ):
        self.task_paths: list[str] = [_to_module_path(t) for t in task_classes]
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.worker_count = worker_count
        self.sleep_time = sleep_time
        self.processes: list[Process] = []
        self.stop_events: list[Event] = []

    def start(self, run_indefinitely: bool = True) -> None:
        """Start the task runner.

        :param run_indefinitely: Block and keep running while any
            worker is alive.
        """
        for _ in range(self.worker_count):
            stop_event = multiprocessing.Event()
            process = multiprocessing.Process(
                target=_run_worker_process,
                args=(
                    self.task_paths,
                    self.mongo_uri,
                    self.db_name,
                    self.sleep_time,
                    stop_event,
                ),
            )
            process.start()
            logger.info(f"Started worker process {process.pid}")
            self.processes.append(process)
            self.stop_events.append(stop_event)
        if run_indefinitely:
            self._block_until_done()

    def check_status(self) -> bool:
        """Return ``True`` if any worker subprocess is still alive."""
        return any(p.is_alive() for p in self.processes)

    def _block_until_done(self) -> None:
        """Block the main process until all workers finish or ^C."""
        import time

        while True:
            try:
                if not self.check_status():
                    break
                time.sleep(1)
            except KeyboardInterrupt:
                logger.info("Keyboard interrupt detected")
                self.stop()
                break

    def stop(self) -> None:
        """Signal all workers to stop and wait for them to finish."""
        logger.info("Stopping workers...")
        for stop_event in self.stop_events:
            stop_event.set()
        for process in self.processes:
            process.join()
