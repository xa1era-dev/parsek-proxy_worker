import asyncio
import logging

from aiohttp import web

from worker_registry import WorkerRegistry

HOST = "0.0.0.0"
PORT = 8070


def _make_app(registry: WorkerRegistry) -> web.Application:
    app = web.Application()
    app["registry"] = registry

    async def list_workers(request: web.Request) -> web.Response:
        return web.json_response(request.app["registry"].status())

    async def activate_worker(request: web.Request) -> web.Response:
        name = request.match_info["name"]
        ok = await request.app["registry"].activate(name)
        if not ok:
            return web.json_response(
                {"error": f"Worker '{name}' not found"}, status=404
            )
        return web.json_response({"name": name, "active": True})

    async def deactivate_worker(request: web.Request) -> web.Response:
        name = request.match_info["name"]
        ok = await request.app["registry"].deactivate(name)
        if not ok:
            return web.json_response(
                {"error": f"Worker '{name}' not found"}, status=404
            )
        return web.json_response({"name": name, "active": False})

    async def reload_workers(request: web.Request) -> web.Response:
        result = await request.app["registry"].reload()
        return web.json_response(result)

    app.router.add_get("/workers", list_workers)
    app.router.add_post("/workers/{name}/activate", activate_worker)
    app.router.add_post("/workers/{name}/deactivate", deactivate_worker)
    app.router.add_post("/workers/reload", reload_workers)

    return app


async def serve_management(registry: WorkerRegistry) -> None:
    app = _make_app(registry)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, HOST, PORT)
    await site.start()
    logging.info("Management API listening on %s:%d", HOST, PORT)
    await asyncio.Event().wait()
