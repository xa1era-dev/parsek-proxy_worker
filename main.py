import asyncio
from pathlib import Path

from core.logger import setup_logging
from management_api import serve_management
from server import serve
from worker_registry import WorkerRegistry

setup_logging()

PROXIES_DIR = Path("./proxies")


async def main() -> None:
    registry = WorkerRegistry(PROXIES_DIR)
    await registry.bootstrap()

    await asyncio.gather(
        serve(),
        serve_management(registry),
    )


if __name__ == "__main__":
    asyncio.run(main())
