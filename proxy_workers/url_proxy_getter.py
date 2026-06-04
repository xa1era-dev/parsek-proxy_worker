import logging
from typing import AsyncIterator
from urllib.parse import ParseResult, urlparse

import aiohttp

from core.mixins import ProxyValidaterMixin
from core.types_.proxy_worker import AsyncProxyGetter


class UrlProxyGetter(AsyncProxyGetter, ProxyValidaterMixin):
    url_to_get_proxies: str

    async def get_proxies(self) -> AsyncIterator[ParseResult]:
        logging.info("Fetching proxies from URL: %s", self.url_to_get_proxies)
        async with aiohttp.ClientSession() as session:
            response = await session.get(self.url_to_get_proxies)
            response.raise_for_status()
            text = await response.text()
            count = 0
            for i, line in enumerate(text.splitlines()):
                line = line.strip()
                parsed_url = urlparse(line)
                if self._is_proxy_line(parsed_url):
                    count += 1
                    yield ParseResult(
                        scheme=parsed_url.scheme,
                        netloc=parsed_url.netloc,
                        path="",
                        params="",
                        query="",
                        fragment="",
                    )
            logging.info("Fetched %d proxies from %s", count, self.url_to_get_proxies)
