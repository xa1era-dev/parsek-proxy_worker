import asyncio
import functools
import logging
from typing import Any, AsyncIterator, Callable, Coroutine

from core.redis.connection import r
from core.redis.selectors import ProxySelector
from core.types_.proxy_worker import AnyNamedProxyWorker


def repeat_every(seconds: int):
    def decorator(func: Callable[..., Coroutine[Any, Any, None]]):
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any):
            while True:
                try:
                    await func(*args, **kwargs)
                except Exception as e:
                    logging.error("Error in %s: %s", func.__name__, e)
                await asyncio.sleep(seconds)

        return wrapper

    return decorator


class ProxyWorker:
    concurrency: int = 10
    timeout: float = 10.0

    def __init__(self, *, proxy_worker: type[AnyNamedProxyWorker]):
        self.worker = proxy_worker()
        self.name = self.worker.name
        self.active: bool = True
        self.task = None

    def activate(self) -> None:
        self.active = True

    def deactivate(self) -> None:
        self.active = False

    async def start(self):
        logging.debug("Clearing loaded proxies for worker: %s", self.name)
        await r.unlink(ProxySelector.loaded.select(self.name))

        proxy_iterator = self.worker.get_proxies()

        if isinstance(proxy_iterator, AsyncIterator):
            async for proxy in proxy_iterator:
                await r.sadd(ProxySelector.loaded.select(self.name), proxy.geturl())
        else:
            for proxy in proxy_iterator:
                await r.sadd(ProxySelector.loaded.select(self.name), proxy.geturl())

    @repeat_every(60)
    async def check(self):
        if not self.active:
            return
        logging.info("Running proxy check for worker: %s", self.name)

        async def worker(queue: asyncio.Queue[str]) -> None:
            while queue.qsize() > 0:
                proxy = await queue.get()
                try:
                    proxy_status = self.worker.check(proxy)
                    if isinstance(proxy_status, Coroutine):
                        proxy_status = await proxy_status

                    if proxy_status:
                        await r.sadd(
                            ProxySelector.available.select(self.name),
                            proxy,
                        )  # pyright: ignore[reportGeneralTypeIssues]
                    else:
                        await r.srem(
                            ProxySelector.available.select(self.name),
                            proxy,
                        )  # pyright: ignore[reportGeneralTypeIssues]
                finally:
                    queue.task_done()

        try:
            proxies_to_check: set[str] = set()
            async for proxy in r.sscan_iter(ProxySelector.loaded.select(self.name)):
                proxies_to_check.add(proxy)

            async for proxy in r.sscan_iter(ProxySelector.available.select(self.name)):
                proxies_to_check.add(proxy)

            queue: asyncio.Queue[str] = asyncio.Queue()
            workers = [worker(queue) for _ in range(self.concurrency)]

            for proxy in proxies_to_check:
                await queue.put(proxy)

            await asyncio.gather(*workers, return_exceptions=True)

        finally:
            logging.info("Proxy check completed for worker: %s", self.name)
