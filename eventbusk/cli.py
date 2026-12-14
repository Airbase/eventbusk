"""Command Line Interface."""

from __future__ import annotations

import importlib
import logging
import multiprocessing
import platform
import sys
import threading
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING

import click
import cotyledon
from cotyledon.types import WorkerId

from .bus import EventBus

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from multiprocessing.context import BaseContext

logger = logging.getLogger(__name__)


@contextmanager
def cwd_in_path() -> Generator[str | None]:
    """Context adding the current working directory to sys.path."""
    cwd = str(Path.cwd())
    if cwd in sys.path:
        yield None
    else:
        sys.path.insert(0, cwd)
        try:
            yield cwd
        finally:
            with suppress(ValueError):
                sys.path.remove(cwd)


def find_app(app: str, attr_name: str = "app") -> EventBus:
    """Import an EventBus instance based on a path name.

    Arguments:
    ---------
    app: str
        Path to a module containing an EventBus instance.

    Keyword Arguments:
    -----------------
    attr_name: str
       Name of the EventBus instance inside the app. Defaults to 'app'.

    """
    if ":" in app:
        module_name, attr_name = app.split(":")
    else:
        module_name = app

    with cwd_in_path():
        module = importlib.import_module(module_name, package=None)

    # Find bus instance within the module
    found = getattr(module, attr_name)
    if not isinstance(found, EventBus):
        msg = f"EventBus instance {attr_name} not found in {module_name}"
        raise AttributeError(
            msg,
        )

    return found


@click.group()
def cli() -> None:
    """Main entry point."""


def _mp_context() -> BaseContext | None:
    """Return the multiprocessing context used to start workers.

    Python 3.14 changed the Linux default from 'fork' to 'forkserver', which
    requires receivers to be picklable and re-imports modules in each worker, so
    'fork' is pinned explicitly. macOS keeps its default ('spawn') because
    forking there is unsafe.
    """
    if platform.system() == "Darwin":
        return None
    return multiprocessing.get_context("fork")


class Worker(cotyledon.Service):
    """Process handling an event receiver."""

    def __init__(self, worker_id: int, receiver: Callable[..., None]) -> None:
        super().__init__(WorkerId(worker_id))
        self._shutdown = threading.Event()
        self.receiver = receiver
        # cotyledon.Service declares `name` as a ClassVar, but sets it
        # per-instance in __init_subclass__; mirroring that here is safe.
        self.name = EventBus.to_fqn(receiver)  # type: ignore[misc]

    def run(self) -> None:
        logger.info(f"{self.name} running.")
        self.receiver()
        self._shutdown.wait()

    def terminate(self) -> None:
        logger.info(f"{self.name} terminating.")
        self._shutdown.set()
        sys.exit(0)

    def reload(self) -> None:
        logger.info(f"{self.name} reloading.")


@cli.command()
@click.option("--app", "-A", help="Path to EventBus instance. eg. 'mymodule:app'")
def worker(app: str) -> None:
    """Start consumer workers."""
    bus = find_app(app)
    receivers = bus.receivers
    if not receivers:
        logger.error("No registered receivers to run.")
        return

    num_workers = len(receivers)
    logger.info(f"Found {num_workers} receivers.")

    manager = cotyledon.ServiceManager(mp_context=_mp_context())
    if bus.on_worker_start is not None:
        on_worker_start = bus.on_worker_start

        def _on_new_worker(*_args: object) -> None:
            # cotyledon passes (service_id, worker_id, service_obj); none are needed.
            on_worker_start()

        manager.register_hooks(on_new_worker=_on_new_worker)
    with cwd_in_path():
        for receiver in receivers:
            manager.add(Worker, args=(receiver,))
        manager.run()
