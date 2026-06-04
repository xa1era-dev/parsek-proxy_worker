import asyncio
import importlib.util
import inspect
import logging
from pathlib import Path

from proxy_worker import ProxyWorker


def _has_unset_attrs(cls: type) -> bool:
    annotated: set[str] = set()
    provided: set[str] = set()
    for base in cls.__mro__:
        if base is object:
            continue
        for attr in base.__dict__.get("__annotations__", {}):
            if not attr.startswith("_"):
                annotated.add(attr)
    for base in cls.__mro__:
        for attr in base.__dict__:
            if not attr.startswith("_") and attr in annotated:
                provided.add(attr)
    return bool(annotated - provided)


def _is_valid_worker_class(cls: type) -> bool:
    return (
        hasattr(cls, "name")
        and hasattr(cls, "get_proxies")
        and hasattr(cls, "check")
        and not _has_unset_attrs(cls)
    )


def discover_worker_classes(proxies_dir: Path) -> list[type]:
    workers: list[type] = []
    for file in sorted(proxies_dir.glob("*.py")):
        if file.name.startswith("_"):
            continue
        spec = importlib.util.spec_from_file_location(file.stem, file)
        if spec is None or spec.loader is None:
            continue
        module = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(module)
        except Exception as e:
            logging.error("Failed to load %s: %s", file.name, e)
            continue
        for _, obj in inspect.getmembers(module, inspect.isclass):
            if obj.__module__ != module.__name__:
                continue
            if _is_valid_worker_class(obj):
                workers.append(obj)
    return workers


class WorkerRegistry:
    def __init__(self, proxies_dir: Path):
        self._proxies_dir = proxies_dir
        self._workers: dict[str, ProxyWorker] = {}
        self._tasks: dict[str, asyncio.Task] = {}

    @property
    def workers(self) -> dict[str, ProxyWorker]:
        return self._workers

    def status(self) -> list[dict]:
        return [
            {
                "name": name,
                "active": w.active,
                "running": name in self._tasks and not self._tasks[name].done(),
            }
            for name, w in self._workers.items()
        ]

    async def bootstrap(self) -> None:
        classes = discover_worker_classes(self._proxies_dir)
        if not classes:
            logging.warning("No proxy workers found in %s", self._proxies_dir)
        for cls in classes:
            await self._register_class(cls)

    async def _register_class(self, cls: type) -> ProxyWorker:
        worker = ProxyWorker(proxy_worker=cls)
        name = worker.name
        if name in self._workers:
            await self._cancel_task(name)
        self._workers[name] = worker
        await self._launch(worker)
        return worker

    async def _launch(self, worker: ProxyWorker) -> None:
        try:
            await worker.start()
        except Exception as e:
            logging.error("Worker %s start() failed: %s", worker.name, e)
            return
        task = asyncio.create_task(worker.check(), name=f"check-{worker.name}")
        self._tasks[worker.name] = task
        task.add_done_callback(lambda t, n=worker.name: self._on_task_done(n, t))

    def _on_task_done(self, name: str, task: asyncio.Task) -> None:
        self._tasks.pop(name, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logging.error("Worker %s task raised unexpectedly: %s", name, exc)

    async def _cancel_task(self, name: str) -> None:
        task = self._tasks.pop(name, None)
        if task and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

    async def activate(self, name: str) -> bool:
        worker = self._workers.get(name)
        if worker is None:
            return False
        worker.activate()
        if name not in self._tasks or self._tasks[name].done():
            task = asyncio.create_task(worker.check(), name=f"check-{name}")
            self._tasks[name] = task
            task.add_done_callback(lambda t, n=name: self._on_task_done(n, t))
        return True

    async def deactivate(self, name: str) -> bool:
        worker = self._workers.get(name)
        if worker is None:
            return False
        worker.deactivate()
        return True

    async def reload(self) -> dict:
        classes = discover_worker_classes(self._proxies_dir)
        discovered: dict[str, type] = {cls.name: cls for cls in classes}

        existing_names = set(self._workers.keys())
        discovered_names = set(discovered.keys())
        gone_names = existing_names - discovered_names
        new_names = discovered_names - existing_names
        common_names = existing_names & discovered_names

        for name in gone_names:
            await self._cancel_task(name)
            del self._workers[name]
            logging.info("Worker removed: %s", name)

        for name in common_names:
            worker = self._workers[name]
            try:
                await worker.start()
                logging.info("Worker reloaded: %s", name)
            except Exception as e:
                logging.error("Worker %s reload failed: %s", name, e)

        for name in new_names:
            await self._register_class(discovered[name])
            logging.info("Worker added: %s", name)

        return {
            "reloaded": sorted(common_names),
            "added": sorted(new_names),
            "removed": sorted(gone_names),
        }