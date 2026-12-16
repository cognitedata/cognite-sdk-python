from __future__ import annotations

import asyncio
import logging
import warnings
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
)
from contextlib import asynccontextmanager, nullcontext
from http.cookiejar import Cookie, CookieJar
from typing import Any, Literal, TypeAlias

import httpx2

from cognite.client._constants import _RUNNING_IN_PYODIDE
from cognite.client.config import _DEFAULT_MAX_CONNECTION_POOL_SIZE, global_config
from cognite.client.exceptions import (
    CogniteConnectionError,
    CogniteConnectionRefused,
    CogniteHTTPStatusError,
    CogniteReadTimeout,
    CogniteRequestError,
)
from cognite.client.response import CogniteHTTPResponse
from cognite.client.utils._retry import Backoff

logger = logging.getLogger(__name__)


HTTPResponseCoro: TypeAlias = Coroutine[Any, Any, httpx2.Response]


class NoCookiesPlease(CookieJar):
    def set_cookie(self, cookie: Cookie) -> None:
        pass


# One httpx2.AsyncClient per event loop to avoid sharing connections (and their
# loop-bound asyncio primitives) across different loops. This matters when a sync
# CogniteClient (background loop) and an AsyncCogniteClient (e.g. Jupyter's loop)
# coexist in the same process:
_global_async_httpx_clients: dict[asyncio.AbstractEventLoop, httpx2.AsyncClient] = {}


def get_global_async_httpx_client() -> httpx2.AsyncClient:
    loop = asyncio.get_running_loop()
    try:
        return _global_async_httpx_clients[loop]
    except KeyError:
        pass

    if _RUNNING_IN_PYODIDE:
        client = _build_pyodide_httpx_client()
    else:
        client = _build_httpx_client()

    _global_async_httpx_clients[loop] = client
    return client


def _build_httpx_client() -> httpx2.AsyncClient:
    return httpx2.AsyncClient(
        proxy=global_config.proxy,
        verify=False if global_config.disable_ssl else (global_config.ssl_context or True),
        limits=httpx2.Limits(
            max_connections=global_config.max_connection_pool_size,
            max_keepalive_connections=None,
            keepalive_expiry=5,
        ),
        follow_redirects=global_config.follow_redirects,
        cookies=NoCookiesPlease(),
    )


def _build_pyodide_httpx_client() -> httpx2.AsyncClient:
    # In Pyodide/Emscripten, networking is handled by browser's JS runtime, so we can't control any of
    # 'verify', 'proxy' or 'limits' parameters ourselves. We warn the user if they have customized any
    # of these settings.
    # We also don't pass any of them to httpx2.AsyncClient() as httpx2-jsfetch will throw warnings using
    # differently named settings, e.g. 'verify' instead of 'disable_ssl' or 'ssl_context' (which is confusing).
    settings = (
        ("disable_ssl", global_config.disable_ssl),
        ("ssl_context", global_config.ssl_context is not None),
        ("proxy", global_config.proxy is not None),
        ("max_connection_pool_size", global_config.max_connection_pool_size != _DEFAULT_MAX_CONNECTION_POOL_SIZE),
    )
    if ignored := [name for name, is_customized in settings if is_customized]:
        settings_str = ", ".join(f"global_config.{name}" for name in ignored)
        warnings.warn(
            f"{settings_str} {'has' if len(ignored) == 1 else 'have'} no effect when running in a browser "
            "(Pyodide/JupyterLite/Streamlit): networking there is handled by the browser itself, not by the SDK.",
            RuntimeWarning,
            stacklevel=2,
        )
    return httpx2.AsyncClient(follow_redirects=global_config.follow_redirects, cookies=NoCookiesPlease())


class AsyncHTTPClientWithRetryConfig:
    def __init__(
        self,
        status_codes_to_retry: set[int] | None = None,
        backoff_factor: float = 0.5,
        max_backoff_seconds: int | None = None,
        max_retries_total: int | None = None,
        max_retries_status: int | None = None,
        max_retries_read: int | None = None,
        max_retries_connect: int | None = None,
    ) -> None:
        self._status_codes_to_retry = status_codes_to_retry
        self.backoff_factor = backoff_factor
        self._max_backoff_seconds = max_backoff_seconds
        self._max_retries_total = max_retries_total
        self._max_retries_status = max_retries_status
        self._max_retries_read = max_retries_read
        self._max_retries_connect = max_retries_connect

    @property
    def status_codes_to_retry(self) -> set[int]:
        if self._status_codes_to_retry is None:
            # Changes to the global config need to take effect immediately
            return global_config.status_forcelist
        return self._status_codes_to_retry

    @property
    def max_backoff_seconds(self) -> int:
        if self._max_backoff_seconds is None:
            return global_config.max_retry_backoff
        return self._max_backoff_seconds

    @property
    def max_retries_total(self) -> int:
        if self._max_retries_total is None:
            return global_config.max_retries
        return self._max_retries_total

    @property
    def max_retries_status(self) -> int:
        if self._max_retries_status is None:
            return global_config.max_retries
        return self._max_retries_status

    @property
    def max_retries_read(self) -> int:
        if self._max_retries_read is None:
            return global_config.max_retries
        return self._max_retries_read

    @property
    def max_retries_connect(self) -> int:
        if self._max_retries_connect is None:
            return global_config.max_retries_connect
        return self._max_retries_connect


_NO_RETRIES_CONFIG = AsyncHTTPClientWithRetryConfig(max_retries_total=0)


class RetryTracker:
    def __init__(self, url: str, config: AsyncHTTPClientWithRetryConfig) -> None:
        self.url = url
        self.config = config
        self.status = self.read = self.connect = 0
        self.last_failed_reason = ""
        self.total_time_in_backoff = 0.0
        self._backoff = Backoff(
            multiplier=config.backoff_factor,
            max_wait=float(config.max_backoff_seconds),
            min_wait=0.1,
        )

    @property
    def total(self) -> int:
        return self.status + self.read + self.connect

    async def back_off(self) -> None:
        backoff_time = next(self._backoff)
        self.total_time_in_backoff += backoff_time
        # We put logging here, since this is always called before retrying
        logger.debug(
            f"Retrying failed request, attempt #{self.total}, backoff wait: {backoff_time:.4f} sec "
            f"(total: {self.total_time_in_backoff:.4f} sec), reason: {self.last_failed_reason!r}, url: {self.url}"
        )
        await asyncio.sleep(backoff_time)

    @property
    def should_retry_total(self) -> bool:
        # We use 'less than or equal' because should_retry_total is always checked after we have bumped
        # one of [status, read, connect] += 1. Said differently, do last retry when 'total = max':
        return self.total <= self.config.max_retries_total

    def should_retry_status_code(self, response: httpx2.Response, is_auto_retryable: bool = False) -> bool:
        self.status += 1
        status_code = response.status_code
        error_type = CogniteHTTPStatusError.get_error_type(status_code)
        self.last_failed_reason = f"HTTPStatusError({status_code} - {error_type}: {response.reason_phrase})"
        return (
            self.should_retry_total
            and self.status <= self.config.max_retries_status
            and (is_auto_retryable or status_code in self.config.status_codes_to_retry)
        )

    def should_retry_connect_error(self, error: httpx2.TransportError | httpx2.DecodingError) -> bool:
        self.connect += 1
        self.last_failed_reason = f"{type(error).__name__}({error!s})"
        return self.should_retry_total and self.connect <= self.config.max_retries_connect

    def should_retry_timeout(self, error: httpx2.TimeoutException) -> bool:
        self.read += 1
        self.last_failed_reason = f"{type(error).__name__}({error!s})"
        return self.should_retry_total and self.read <= self.config.max_retries_read


class AsyncHTTPClientWithRetry:
    def __init__(
        self,
        config: AsyncHTTPClientWithRetryConfig,
        refresh_auth_header: Callable[[MutableMapping[str, str]], None],
        httpx_async_client: httpx2.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self.refresh_auth_header = refresh_auth_header
        self._httpx_async_client = httpx_async_client

    @property
    def httpx_async_client(self) -> httpx2.AsyncClient:
        return self._httpx_async_client or get_global_async_httpx_client()

    async def request(
        self,
        method: Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],
        /,
        url: str,
        *,
        content: str | bytes | Iterable[bytes] | AsyncIterable[bytes] | None = None,
        data: Mapping[str, Any] | None = None,
        json: Any = None,
        params: Mapping[str, str] | None = None,
        headers: MutableMapping[str, str] | None = None,
        follow_redirects: bool = False,
        timeout: float | None = None,
        semaphore: asyncio.BoundedSemaphore | None,
        refresh_content: Callable[[], Awaitable[str | bytes]] | None = None,
    ) -> CogniteHTTPResponse:
        # Iterators (e.g. user-provided async generators) are consumed while being sent and can't be replayed, so
        # retrying would send a truncated or empty body. Re-iterable bodies, like our AsyncFileChunker, are fine:
        allow_retries = not isinstance(content, (Iterator, AsyncIterator))
        current_content = content

        async def before_retry() -> None:
            nonlocal current_content
            if refresh_content is not None:
                current_content = await refresh_content()

        def coro_factory() -> HTTPResponseCoro:
            return self.httpx_async_client.request(
                method,
                url,
                content=current_content,
                data=data,
                json=json,
                params=params,
                headers=headers,
                follow_redirects=follow_redirects,
                timeout=timeout,
            )

        return await self._with_retry(
            coro_factory,
            url=url,
            headers=headers,
            semaphore=semaphore,
            allow_retries=allow_retries,
            before_retry=before_retry if refresh_content is not None else None,
        )

    @asynccontextmanager
    async def stream(
        self,
        method: Literal["GET", "POST"],
        /,
        url: str,
        *,
        json: Any = None,
        headers: MutableMapping[str, str] | None = None,
        timeout: float | None = None,
        semaphore: asyncio.BoundedSemaphore | None,
    ) -> AsyncIterator[CogniteHTTPResponse]:
        # This method is basically a clone of httpx2.AsyncClient.stream() so that we may add our own retry logic.
        def coro_factory() -> HTTPResponseCoro:
            request = self.httpx_async_client.build_request(
                method=method, url=url, json=json, headers=headers, timeout=timeout
            )
            return self.httpx_async_client.send(request, stream=True)

        response: CogniteHTTPResponse | None = None
        try:
            yield (response := await self._with_retry(coro_factory, url=url, headers=headers, semaphore=semaphore))
        finally:
            if response:
                await response.aclose()

    async def _with_retry(
        self,
        coro_factory: Callable[[], HTTPResponseCoro],
        *,
        url: str,
        headers: MutableMapping[str, str] | None,
        semaphore: asyncio.BoundedSemaphore | None,
        allow_retries: bool = True,
        before_retry: Callable[[], Awaitable[None]] | None = None,
    ) -> CogniteHTTPResponse:
        # When no semaphore is passed, we use nullcontext to skip concurrency limiting. These come from
        # custom top-level POST or GET calls directly on the (Async)Cogniteclient. All normal API calls
        # will be assigned a semaphore in the APIClient layer.
        concurrency_control = semaphore or nullcontext()

        retry_tracker = RetryTracker(url, self.config if allow_retries else _NO_RETRIES_CONFIG)
        while True:
            # Only true when we know the server did not process the request, which makes it safe to change the body:
            request_not_processed = False
            try:
                async with concurrency_control:
                    # Ensure our credentials are not about to expire right before making the request:
                    if headers is not None:
                        self.refresh_auth_header(headers)
                    response = await coro_factory()

                if not response.is_success:
                    # Every non-success response is fully read before we decide to raise or retry. This is because
                    # streamed requests otherwise would not release their pooled connection (noop for non-stream responses)
                    await response.aread()

            except httpx2.ConnectError as err:
                request_not_processed = True
                if not retry_tracker.should_retry_connect_error(err):
                    raise CogniteConnectionRefused from err

            except (httpx2.NetworkError, httpx2.ConnectTimeout, httpx2.DecodingError) as err:
                request_not_processed = isinstance(err, httpx2.ConnectTimeout)
                if not retry_tracker.should_retry_connect_error(err):
                    raise CogniteConnectionError from err

            except httpx2.TimeoutException as err:
                if not retry_tracker.should_retry_timeout(err):
                    raise CogniteReadTimeout from err

            except httpx2.RequestError as err:
                # We want to avoid raising a non-Cognite error (from the underlying library). httpx2.RequestError is the
                # base class for all exceptions that can be raised during a request, so we use it here as a fallback.
                raise CogniteRequestError from err

            else:
                # Note: this try-else only runs if the try-block did not raise anything. Exceptions raised here are
                # thus not caught by the excepts above and CogniteHTTPStatusError can escape (as we want it to):
                if response.is_success:
                    return CogniteHTTPResponse(response)

                is_auto_retryable = response.headers.get("cdf-is-auto-retryable", "").lower() == "true"
                request_not_processed = response.status_code == 429 or is_auto_retryable
                if not retry_tracker.should_retry_status_code(response, is_auto_retryable):
                    raise CogniteHTTPStatusError(
                        response.status_code, request=response.request, response=CogniteHTTPResponse(response)
                    )

            # If we got here, it means we have decided to retry the request!
            await retry_tracker.back_off()
            if before_retry is not None and request_not_processed:
                # Note: if this fails (e.g. session creation), its error is raised instead of the one we retried on
                await before_retry()
