import asyncio
import json
import logging
import time

import grpclib.server
from grpclib.reflection.service import ServerReflection

from core.gen.proxy_manager import (
    BanProxyRequest,
    BanProxyResponse,
    GetProxyResponse,
    HealthRequest,
    HealthResponse,
    RegisterTaskRequest,
    RegisterTaskResponse,
    ReturnProxyRequest,
    ReturnProxyResponse,
    ServiceBase,
    UnregisterTaskResponse,
)
from core.gen.shared import TaskData
from core.redis.connection import r
from core.redis.selectors import ProxySelector
from core.schemas.proxy_manager.task import TaskSchema
from proxy_pool import ProxyPool

HOST = "0.0.0.0"
PORT = 50051


class ProxyManagerService(ServiceBase):
    def __init__(self) -> None:
        self._pools: dict[str, ProxyPool] = {}

    async def health(self, health_request: HealthRequest) -> HealthResponse:
        return HealthResponse(status=True)

    async def register_task(
        self, register_task_request: RegisterTaskRequest
    ) -> RegisterTaskResponse:
        task_data = TaskSchema.from_proto(register_task_request.task_data)
        if await r.exists(ProxySelector.tasks.select(task_data.uuid)):
            logging.warning("Task already registered: %s", task_data.uuid)
            return RegisterTaskResponse(
                success=False, message="Task already registered"
            )
        if not await r.exists(ProxySelector.loaded.select(task_data.proxy)):
            logging.warning("Proxies not found: %s", task_data.proxy)
            return RegisterTaskResponse(success=False, message="Proxies not found")
        task_data_dict = task_data.to_dict()
        await r.set(
            ProxySelector.tasks.select(task_data.uuid), json.dumps(task_data_dict)
        )
        pool = ProxyPool(task_data)
        self._pools[task_data.uuid] = pool
        await pool.start()
        logging.info("Task registered: %s", task_data.uuid)
        return RegisterTaskResponse(success=True, message="")

    async def unregister_task(
        self, shared_task_data: TaskData
    ) -> UnregisterTaskResponse:
        pool = self._pools.pop(shared_task_data.task_uuid, None)
        if pool is None:
            logging.warning(
                "Task not found for unregister: %s", shared_task_data.task_uuid
            )
            return UnregisterTaskResponse(success=False, message="Task not found")
        if not bool(await r.delete(ProxySelector.tasks.select(pool.task_info.uuid))):
            logging.warning("Cannot delete from redis: %s", shared_task_data.task_uuid)
            return UnregisterTaskResponse(success=False, message="Task not found")
        await r.delete(ProxySelector.banned.select(pool.task_info.uuid))
        await r.delete(ProxySelector.available.select(pool.task_info.uuid))
        if pool.async_task is not None:
            pool.async_task.cancel()
        logging.info("Task unregistered: %s", shared_task_data.task_uuid)
        return UnregisterTaskResponse(success=True, message="")

    async def get_proxy(self, shared_task_data: TaskData) -> GetProxyResponse:
        pool = self._pools.get(shared_task_data.task_uuid)
        if pool is None:
            logging.warning("get_proxy: task not found: %s", shared_task_data.task_uuid)
            return GetProxyResponse(success=False, proxy="", message="Task not found")
        proxy = await pool.get()
        if proxy is None:
            logging.debug(
                "get_proxy: no proxies available for task: %s",
                shared_task_data.task_uuid,
            )
            return GetProxyResponse(
                success=False, proxy="", message="No proxies available"
            )
        logging.debug(
            "get_proxy: returning proxy for task %s", shared_task_data.task_uuid
        )
        return GetProxyResponse(success=True, proxy=proxy, message="")

    async def return_proxy(
        self, return_proxy_request: ReturnProxyRequest
    ) -> ReturnProxyResponse:
        pool = self._pools.get(return_proxy_request.task_uuid)
        if pool is None:
            logging.warning(
                "get_proxy: task not found: %s", return_proxy_request.task_uuid
            )
            return ReturnProxyResponse(success=False, message="Task not found")
        await pool.return_proxy(return_proxy_request.proxy)
        return ReturnProxyResponse(success=True, message="Proxy returned to pool")

    async def ban_proxy(self, ban_proxy_request: BanProxyRequest) -> BanProxyResponse:
        pool = self._pools.get(ban_proxy_request.task_uuid)
        if pool is None:
            logging.warning(
                "ban_proxy: task not found: %s", ban_proxy_request.task_uuid
            )
            return BanProxyResponse(success=False, ban_until_ts=0)
        ban_until_ts = int(time.time()) + pool.task_info.ban_seconds
        await pool.ban(ban_proxy_request.proxy)
        logging.info(
            "Proxy banned for task %s until %d: %s",
            ban_proxy_request.task_uuid,
            ban_until_ts,
            ban_proxy_request.proxy,
        )
        return BanProxyResponse(success=True, ban_until_ts=ban_until_ts)


async def serve() -> None:
    services = ServerReflection.extend([ProxyManagerService()])
    server = grpclib.server.Server(services)
    await server.start(HOST, PORT)
    logging.info("Proxy manager listening on %s:%d", HOST, PORT)
    try:
        await server.wait_closed()
    finally:
        server.close()


if __name__ == "__main__":
    asyncio.run(serve())
