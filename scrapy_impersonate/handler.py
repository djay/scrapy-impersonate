import logging
import time
from typing import Type, TypeVar

from scrapy.core.downloader.handlers.http11 import (
    HTTP11DownloadHandler as HTTPDownloadHandler,
)
from scrapy.crawler import Crawler
from scrapy.http.headers import Headers
from scrapy.http.request import Request
from scrapy.http.response import Response
from scrapy.responsetypes import responsetypes
from scrapy.spiders import Spider
from scrapy.utils.defer import deferred_f_from_coro_f, maybe_deferred_to_future
from scrapy.utils.reactor import verify_installed_reactor
from twisted.internet.defer import CancelledError, Deferred

from scrapy_impersonate.parser import RequestParser

logger = logging.getLogger(__name__)

# Map curl_cffi browser names to primp browser names
PRIMP_BROWSER_MAP = {
    "chrome110": "chrome_145",
    "chrome120": "chrome_145",
    "chrome": "chrome_145",
    "safari15_5": "safari_18.5",
    "safari": "safari_18.5",
    "firefox": "firefox_140",
    "edge": "edge_144",
}
DEFAULT_PRIMP_BROWSER = "chrome_145"

try:
    import primp
    HAS_PRIMP = True
    logger.info("Using primp for TLS impersonation")
except ImportError:
    HAS_PRIMP = False


def build_headers(response):
    """Build Scrapy Headers from a primp/curl_cffi response, preserving duplicate Set-Cookie."""
    raw_headers = response.headers.multi_items() if hasattr(response.headers, 'multi_items') else list(response.headers.items())
    if hasattr(response, 'cookies') and response.cookies and not hasattr(response.headers, 'multi_items'):
        raw_headers = [(k, v) for k, v in raw_headers if k.lower() != 'set-cookie']
        raw_headers.extend(('Set-Cookie', f'{name}={value}') for name, value in response.cookies.items())
    return Headers(raw_headers)


async def async_fetch(url: str, timeout: int = 60, browser: str = None) -> 'primp.Response':
    """Async fetch using primp with TLS impersonation. Reusable outside Scrapy."""
    client = primp.AsyncClient(
        impersonate=browser or DEFAULT_PRIMP_BROWSER,
        timeout=timeout,
        follow_redirects=True,
    )
    return await client.get(url)

class DownloadSizeExceeded(CancelledError):
    """A body over its max size: a fixed fact about the response, unlike a
    timeout or connection error, so callers must not treat it as transient."""


class SizeLimit:
    """DOWNLOAD_MAXSIZE / DOWNLOAD_WARNSIZE accounting with scrapy's HTTP11
    handler messages, shared by every reader that streams a body: cancel on
    a Content-Length over maxsize before reading, cancel once the bytes
    received pass it, warn once past warnsize. 0 disables either."""

    def __init__(self, url: str, maxsize: int, warnsize: int, content_length: int | None):
        self.url = url
        self.maxsize = maxsize
        self.warnsize = warnsize
        self.received = 0
        self.warned = False
        if content_length is None:
            return
        if maxsize and content_length > maxsize:
            raise DownloadSizeExceeded(
                f"Cancelling download of {url}: expected response size "
                f"({content_length}) larger than download max size ({maxsize}).")
        if warnsize and content_length > warnsize:
            self.warned = True
            logger.warning(
                f"Expected response size ({content_length}) larger than download "
                f"warn size ({warnsize}) in request {url}.")

    def add(self, chunk: bytes) -> None:
        self.received += len(chunk)
        if self.maxsize and self.received > self.maxsize:
            raise DownloadSizeExceeded(
                f"Received ({self.received}) bytes larger than download max size "
                f"({self.maxsize}) in request {self.url}.")
        if self.warnsize and self.received > self.warnsize and not self.warned:
            self.warned = True
            logger.warning(
                f"Received more bytes than download warn size ({self.warnsize}) "
                f"in request {self.url}.")


def content_length(headers) -> int | None:
    value = headers.get("content-length")
    return None if value is None else int(value)


async def read_limited(stream, request: Request, maxsize: int, warnsize: int
                       ) -> tuple[bytes, bool]:
    """Read a primp async stream, warning once past warnsize (SizeLimit).
    Past maxsize keep the first maxsize bytes and stop reading: unlike
    scrapy's HTTP11 handler, which cancels, a truncated page can still be
    fingerprinted (its <head> survives) while memory stays bounded.
    request.meta download_maxsize / download_warnsize override the
    defaults. Returns (body, truncated)."""
    maxsize = request.meta.get("download_maxsize", maxsize)
    limit = SizeLimit(request.url, 0,
                      request.meta.get("download_warnsize", warnsize),
                      content_length(stream.headers))
    chunks: list[bytes] = []
    async for chunk in stream.aiter_bytes():
        if maxsize and limit.received + len(chunk) > maxsize:
            chunks.append(chunk[:maxsize - limit.received])
            logger.warning(
                f"Response truncated at download max size ({maxsize}) "
                f"in request {request}.")
            return b"".join(chunks), True
        limit.add(chunk)
        chunks.append(chunk)
    return b"".join(chunks), False


if not HAS_PRIMP:
    try:
        from curl_cffi.requests import AsyncSession
        from curl_cffi import CurlOpt
        from scrapy_impersonate.parser import CurlOptionsParser
        HAS_CURL_CFFI = True
        logger.info("Using curl_cffi for TLS impersonation")
    except ImportError:
        HAS_CURL_CFFI = False
else:
    HAS_CURL_CFFI = False

ImpersonateHandler = TypeVar("ImpersonateHandler", bound="ImpersonateDownloadHandler")


class ImpersonateDownloadHandler(HTTPDownloadHandler):
    def __init__(self, crawler) -> None:
        try:
            super().__init__(settings=crawler.settings, crawler=crawler)
        except TypeError:
            super().__init__(crawler=crawler)

        verify_installed_reactor("twisted.internet.asyncioreactor.AsyncioSelectorReactor")
        self._download_timeout = crawler.settings.getfloat("DOWNLOAD_TIMEOUT", 180)
        self._primp_client: primp.AsyncClient | None = None if HAS_PRIMP else None

    @classmethod
    def from_crawler(cls: Type[ImpersonateHandler], crawler: Crawler) -> ImpersonateHandler:
        return cls(crawler)

    def download_request(self, request: Request, spider: Spider = None) -> Deferred:
        # Default to impersonate unless explicitly disabled with meta={'impersonate': False}
        if request.meta.get("impersonate") is not False:
            if "impersonate" not in request.meta:
                request.meta["impersonate"] = "chrome110"
            if HAS_PRIMP:
                return self._download_primp(request)
            elif HAS_CURL_CFFI:
                return self._download_curl_cffi(request)

        return self._fallback_download(request, spider)

    @deferred_f_from_coro_f
    async def _fallback_download(self, request: Request, spider: Spider = None) -> Response:
        import asyncio
        try:
            result = super().download_request(request, spider)
        except TypeError:
            result = super().download_request(request)
        if asyncio.iscoroutine(result):
            return await result
        return await maybe_deferred_to_future(result)

    @deferred_f_from_coro_f
    async def _download_primp(self, request: Request) -> Response:
        browser = request.meta.get("impersonate", "chrome110")
        primp_browser = PRIMP_BROWSER_MAP.get(browser, DEFAULT_PRIMP_BROWSER)
        timeout = request.meta.get("download_timeout", self._download_timeout)

        try:
            # verify=False: we read the page whatever its certificate says, as the standard
            # downloader (the fallback) does - an expired or misnamed one failed primp and
            # fetched the page twice (user 2026-11-04).
            client = primp.AsyncClient(
                impersonate=primp_browser,
                timeout=timeout,
                follow_redirects=False,
                verify=False,
            )

            headers = request.headers.to_unicode_dict()
            start_time = time.time()
            response = await client.request(
                method=request.method,
                url=request.url,
                headers=dict(headers),
                content=request.body if request.body else None,
                stream=True,
            )
            try:
                body, truncated = await read_limited(
                    response, request, self._default_maxsize, self._default_warnsize)
            finally:
                await response.aclose()
            download_latency = time.time() - start_time

            return self._build_response(request, response, download_latency, body,
                                        ["truncated"] if truncated else [])
        except primp.PrimpError as e:
            # Any primp failure is retried with the standard downloader: a result matters more
            # than the impersonation (user 2026-11-04) - primp 2's RequestError 'malformed
            # headers' was not retried and lost every https live page. Only a fetch with no
            # result at all is a warning: the fallback reads the page.
            logger.info(f"primp failed for {request.url}, retrying with fallback: {e}")
            import asyncio
            request.meta["impersonate"] = False
            try:
                result = super().download_request(request)
                if asyncio.iscoroutine(result):
                    return await result
                return await maybe_deferred_to_future(result)
            except Exception as fallback_err:
                logger.warning(f"primp and the fallback both failed for {request.url}: "
                               f"primp {e}; fallback {fallback_err!r}")
                raise fallback_err.with_traceback(None)

    @deferred_f_from_coro_f
    async def _download_curl_cffi(self, request: Request) -> Response:
        curl_options = CurlOptionsParser(request.copy()).as_dict()
        timeout = request.meta.get("download_timeout", self._download_timeout)
        curl_options[CurlOpt.CONNECTTIMEOUT] = int(timeout)
        curl_options[CurlOpt.DNS_CACHE_TIMEOUT] = 300
        curl_options[CurlOpt.DNS_SERVERS] = "8.8.8.8,1.1.1.1"

        async with AsyncSession(max_clients=1, curl_options=curl_options) as session:
            request_args = RequestParser(request).as_dict()
            request_args["timeout"] = timeout
            start_time = time.time()
            response = await session.request(**request_args)
        download_latency = time.time() - start_time

        return self._build_response(request, response, download_latency, response.content, [])

    def _build_response(self, request: Request, response, download_latency: float,
                        body: bytes, flags: list[str]) -> Response:
        headers = build_headers(response)
        headers.pop("Content-Encoding", None)

        respcls = responsetypes.from_args(
            headers=headers,
            url=str(response.url),
            body=body,
        )

        resp = respcls(
            url=str(response.url),
            status=response.status_code,
            headers=headers,
            body=body,
            flags=["impersonate"] + flags,
            request=request,
        )

        resp.meta["download_latency"] = download_latency
        return resp
