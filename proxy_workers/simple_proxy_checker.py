import logging

import aiohttp

from core.mixins import ProxyValidaterMixin
from core.types_.proxy_worker import AsyncProxyChecker


class SimpleProxyChecker(AsyncProxyChecker, ProxyValidaterMixin):
    url_to_check_proxies: str

    async def check(self, proxy: str) -> bool:
        logging.debug("Checking proxy: %s", proxy)
        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(
                    self.url_to_check_proxies, proxy=proxy, timeout=timeout
                ) as response:
                    if response.status == 200:
                        logging.debug("Proxy OK: %s", proxy)
                        return True
                    else:
                        logging.debug(
                            "Proxy failed (status %d): %s", response.status, proxy
                        )
            except Exception as e:
                logging.debug("Proxy unreachable: %s — %s", proxy, e)
            return False
