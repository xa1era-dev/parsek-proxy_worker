import logging
from typing import Iterator
from urllib.parse import ParseResult, urlparse

from core.mixins import ProxyValidaterMixin
from core.types_.proxy_worker import ProxyGetter


class FileProxyGetter(ProxyGetter, ProxyValidaterMixin):
    file_path: str

    def get_proxies(self) -> Iterator[ParseResult]:
        logging.info("Loading proxies from file: %s", self.file_path)
        count = 0
        with open(self.file_path) as f:
            for line in f:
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
        logging.info("Loaded %d proxies from %s", count, self.file_path)
