import asyncio
import logging
import math

from redis.asyncio import Redis

from core.redis.connection import r
from core.redis.selectors import ProxySelector
from core.schemas.proxy_manager.task import TaskSchema
from core.types_.enums import ProxyGetStrategy


class ContextPipeline:
    def __init__(self, redis_connection: Redis):
        self.redis = redis_connection

    async def __aenter__(self):
        self.pipeline = self.redis.pipeline()
        return self.pipeline

    async def __aexit__(self, exc_type, exc, tb):
        await self.pipeline.execute()


class ProxyPool:
    def __init__(self, task: TaskSchema):
        self.task_info = task
        self.async_task: "asyncio.Task[None] | None" = None

    async def start(self):
        await r.copy(
            ProxySelector.available.select(self.task_info.proxy),
            ProxySelector.available.select(self.task_info.selector),
        )

    async def add(self, proxies: list[str]) -> None:
        if not proxies:
            return
        await r.sadd(ProxySelector.available.select(self.task_info.selector), *proxies)

    async def get(self) -> str | None:
        func = (
            r.spop
            if str(self.task_info.pickup_strategy).lower() == ProxyGetStrategy.POP
            else r.srandmember
        )
        return await func(ProxySelector.available.select(self.task_info.selector))

    async def return_proxy(self, proxy: str) -> None:
        await r.sadd(ProxySelector.available.select(self.task_info.selector), proxy)

    async def ban(self, proxy: str) -> None:
        if self.async_task is None:
            logging.debug(
                "Starting restore loop for selector: %s", self.task_info.selector
            )
            self.async_task = self.start_restore_loop()
        timestamp, _ = await r.time()
        async with ContextPipeline(r) as pipeline:
            pipeline.srem(
                ProxySelector.available.select(self.task_info.selector), proxy
            )
            pipeline.zadd(
                ProxySelector.banned.select(self.task_info.selector),
                {proxy: timestamp + self.task_info.ban_seconds},
            )

    async def restore_banned(self) -> None:
        current_time, _ = await r.time()
        proxies = await r.zrangebyscore(
            ProxySelector.banned.select(self.task_info.selector),
            -math.inf,
            current_time,
            withscores=True,
        )
        for proxy, _ in proxies:
            async with ContextPipeline(r) as pipeline:
                pipeline.sadd(
                    ProxySelector.available.select(self.task_info.selector), proxy
                )
                pipeline.zrem(
                    ProxySelector.banned.select(self.task_info.selector), proxy
                )

    async def _restore_loop(self, interval: int) -> None:
        while True:
            try:
                await self.restore_banned()
            except Exception as e:
                logging.error(
                    "Error in restore_banned for selector %s: %s",
                    self.task_info.selector,
                    e,
                )
            await asyncio.sleep(interval)

    def start_restore_loop(self, interval: int = 30) -> "asyncio.Task[None]":
        return asyncio.create_task(self._restore_loop(interval))

    async def stats(self) -> dict[str, int]:
        return {
            "available": await r.scard(
                ProxySelector.available.select(self.task_info.selector)
            ),
            "banned": await r.zcard(
                ProxySelector.banned.select(self.task_info.selector)
            ),
        }
