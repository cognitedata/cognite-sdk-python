from __future__ import annotations

import asyncio
import ssl
import warnings
from collections.abc import AsyncIterator, Callable, Iterator
from io import BytesIO
from typing import Any

import httpx2
import pytest
from pytest_httpx2 import HTTPXMock

from cognite.client._http_client import (
    AsyncHTTPClientWithRetry,
    AsyncHTTPClientWithRetryConfig,
    NoCookiesPlease,
    RetryTracker,
    _global_async_httpx_clients,
    get_global_async_httpx_client,
)
from cognite.client.config import global_config
from cognite.client.exceptions import CogniteFileUploadError, CogniteHTTPStatusError
from cognite.client.response import CogniteHTTPResponse
from cognite.client.utils._uploading import AsyncFileChunker


@pytest.fixture
def default_config() -> AsyncHTTPClientWithRetryConfig:
    return AsyncHTTPClientWithRetryConfig(
        status_codes_to_retry={429},
        backoff_factor=0.5,
        max_backoff_seconds=30,
        max_retries_total=10,
        max_retries_read=5,
        max_retries_connect=4,
        max_retries_status=10,
    )


URL = "https://example.com"


def make_error_response(status_code: int) -> httpx2.Response:
    return httpx2.Response(status_code=status_code, request=httpx2.Request("GET", URL))


@pytest.fixture
def timeout_error() -> httpx2.TimeoutException:
    return httpx2.ReadTimeout("read timeout")


@pytest.fixture
def connect_error() -> httpx2.ConnectError:
    return httpx2.ConnectError("connection error")


@pytest.fixture
def response_429() -> httpx2.Response:
    return make_error_response(429)


@pytest.fixture
async def retry_http_client(
    default_config: AsyncHTTPClientWithRetryConfig,
) -> AsyncIterator[AsyncHTTPClientWithRetry]:
    default_config._max_retries_status = 1
    async with httpx2.AsyncClient() as httpx_client:
        yield AsyncHTTPClientWithRetry(
            default_config,
            refresh_auth_header=lambda headers: None,
            httpx_async_client=httpx_client,
        )


class TestRetryTracker:
    def test_total_retries_exceeded(
        self, default_config: AsyncHTTPClientWithRetryConfig, response_429: httpx2.Response
    ) -> None:
        default_config._max_retries_total = 10
        rt = RetryTracker(URL, default_config)
        rt.status = 4
        rt.connect = 4
        rt.read = 4

        assert rt.total == 12
        assert rt.should_retry_total is False
        assert rt.should_retry_status_code(response_429) is False

    def test_status_retries_exceeded(
        self, default_config: AsyncHTTPClientWithRetryConfig, response_429: httpx2.Response
    ) -> None:
        default_config._max_retries_status = 1
        rt = RetryTracker(URL, default_config)
        assert rt.should_retry_total is True
        assert rt.should_retry_status_code(response_429) is True
        assert rt.should_retry_status_code(response_429) is False
        assert rt.last_failed_reason is not None
        assert "429" in rt.last_failed_reason

    def test_read_retries_exceeded(
        self, default_config: AsyncHTTPClientWithRetryConfig, timeout_error: httpx2.TimeoutException
    ) -> None:
        default_config._max_retries_read = 1
        rt = RetryTracker(URL, default_config)
        assert rt.should_retry_timeout(timeout_error) is True
        assert rt.should_retry_timeout(timeout_error) is False
        assert rt.last_failed_reason is not None
        assert "ReadTimeout" in rt.last_failed_reason

    def test_connect_retries_exceeded(
        self, default_config: AsyncHTTPClientWithRetryConfig, connect_error: httpx2.ConnectError
    ) -> None:
        default_config._max_retries_connect = 1
        rt = RetryTracker(URL, default_config)
        assert rt.should_retry_connect_error(connect_error) is True
        assert rt.should_retry_connect_error(connect_error) is False
        assert rt.last_failed_reason is not None
        assert "ConnectError" in rt.last_failed_reason

    def test_correct_retry_of_status(self, default_config: AsyncHTTPClientWithRetryConfig) -> None:
        rt = RetryTracker(URL, default_config)
        assert rt.should_retry_status_code(make_error_response(500)) is False
        rt.config.status_codes_to_retry.add(500)
        assert rt.should_retry_status_code(make_error_response(500)) is True

    def test_is_auto_retryable(self, default_config: AsyncHTTPClientWithRetryConfig) -> None:
        default_config._max_retries_status = 1
        rt = RetryTracker(URL, default_config)

        # 409 is not in the list of status codes to retry, but we set is_auto_retryable=True, which should override it
        assert rt.should_retry_status_code(make_error_response(409), is_auto_retryable=True) is True
        assert rt.should_retry_status_code(make_error_response(409), is_auto_retryable=False) is False


class TestAsyncHTTPClientWithRetry:
    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"cdf-is-auto-retryable": "false"},
            {"cdf-is-auto-retryable": "False"},
        ],
    )
    async def test_auto_retryable_header_does_not_retry(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        headers: dict[str, str],
    ) -> None:
        httpx2_mock.add_response(method="GET", url=URL, status_code=409, headers=headers)

        with pytest.raises(CogniteHTTPStatusError):
            await retry_http_client.request("GET", URL, headers={}, semaphore=asyncio.BoundedSemaphore(1))

        assert len(httpx2_mock.get_requests()) == 1

    @pytest.mark.parametrize(
        "headers",
        [
            {"cdf-is-auto-retryable": "true"},
            {"cdf-is-auto-retryable": "True"},
        ],
    )
    async def test_auto_retryable_true_header_retries(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        headers: dict[str, str],
    ) -> None:
        httpx2_mock.add_response(method="GET", url=URL, status_code=409, headers=headers)
        httpx2_mock.add_response(method="GET", url=URL, status_code=200)

        resp = await retry_http_client.request("GET", URL, headers={}, semaphore=asyncio.BoundedSemaphore(1))

        assert resp.status_code == 200
        assert len(httpx2_mock.get_requests()) == 2

    async def test_refresh_content_is_used_for_each_retry_but_not_the_first_attempt(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
    ) -> None:
        retry_http_client.config._max_retries_status = 2
        retry_http_client.config.backoff_factor = 0.0
        for status_code in (429, 429, 200):
            httpx2_mock.add_response(method="POST", url=URL, status_code=status_code)
        refreshed: list[bytes] = []

        async def refresh_content() -> bytes:
            refreshed.append(body := f"body-{len(refreshed) + 2}".encode())
            return body

        await retry_http_client.request(
            "POST",
            URL,
            content=b"body-1",
            headers={},
            semaphore=asyncio.BoundedSemaphore(1),
            refresh_content=refresh_content,
        )

        assert [req.content for req in httpx2_mock.get_requests()] == [b"body-1", b"body-2", b"body-3"]
        assert len(refreshed) == 2

    async def test_refresh_content_is_not_called_when_error_is_not_retried(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
    ) -> None:
        httpx2_mock.add_response(method="POST", url=URL, status_code=400)
        refreshed = False

        async def refresh_content() -> bytes:
            nonlocal refreshed
            refreshed = True
            return b"new"

        with pytest.raises(CogniteHTTPStatusError):
            await retry_http_client.request(
                "POST",
                URL,
                content=b"old",
                headers={},
                semaphore=asyncio.BoundedSemaphore(1),
                refresh_content=refresh_content,
            )

        assert refreshed is False
        assert [req.content for req in httpx2_mock.get_requests()] == [b"old"]

    @pytest.mark.parametrize(
        "failure, expected_bodies",
        [
            pytest.param((429, {}), [b"old", b"new"], id="429"),
            pytest.param((409, {"cdf-is-auto-retryable": "true"}), [b"old", b"new"], id="auto-retryable"),
            pytest.param(httpx2.ConnectError("connect error"), [b"old", b"new"], id="connect error"),
            pytest.param(httpx2.ConnectTimeout("connect timeout"), [b"old", b"new"], id="connect timeout"),
            pytest.param((502, {}), [b"old", b"old"], id="502"),
            pytest.param(httpx2.ReadError("read error"), [b"old", b"old"], id="read error"),
            pytest.param(httpx2.ReadTimeout("read timeout"), [b"old", b"old"], id="read timeout"),
        ],
    )
    async def test_refresh_content_is_only_used_when_request_was_not_processed(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        failure: httpx2.TransportError | tuple[int, dict[str, str]],
        expected_bodies: list[bytes],
    ) -> None:
        retry_http_client.config._status_codes_to_retry = {429, 502}
        retry_http_client.config.backoff_factor = 0.0
        if isinstance(failure, Exception):
            httpx2_mock.add_exception(failure, method="POST", url=URL)
        else:
            status_code, headers = failure
            httpx2_mock.add_response(method="POST", url=URL, status_code=status_code, headers=headers)
        httpx2_mock.add_response(method="POST", url=URL, status_code=200)

        async def refresh_content() -> bytes:
            return b"new"

        await retry_http_client.request(
            "POST",
            URL,
            content=b"old",
            headers={},
            semaphore=asyncio.BoundedSemaphore(1),
            refresh_content=refresh_content,
        )

        assert [req.content for req in httpx2_mock.get_requests()] == expected_bodies

    @pytest.mark.parametrize(
        "make_content, expected_body",
        [
            pytest.param(lambda: AsyncFileChunker(BytesIO(b"abcdef")), b"abcdef", id="file chunker"),
            pytest.param(lambda: AsyncFileChunker(BytesIO(b"abcdef"), offset=2, size=3), b"cde", id="multipart chunk"),
            pytest.param(lambda: b"abcdef", b"abcdef", id="bytes"),
        ],
    )
    async def test_retried_upload_resends_full_body(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        make_content: Callable[[], Any],
        expected_body: bytes,
    ) -> None:
        httpx2_mock.add_response(method="PUT", url=URL, status_code=429)
        httpx2_mock.add_response(method="PUT", url=URL, status_code=200)
        await retry_http_client.request(
            "PUT",
            URL,
            content=make_content(),
            headers={"content-length": str(len(expected_body))},
            semaphore=asyncio.BoundedSemaphore(1),
        )
        assert [req.content for req in httpx2_mock.get_requests()] == [expected_body] * 2

    async def test_upload_with_iterator_body_is_not_retried(
        self, retry_http_client: AsyncHTTPClientWithRetry, httpx2_mock: HTTPXMock
    ) -> None:
        async def one_shot() -> AsyncIterator[bytes]:
            yield b"abcdef"

        httpx2_mock.add_response(method="PUT", url=URL, status_code=429)
        with pytest.raises(CogniteHTTPStatusError):
            await retry_http_client.request("PUT", URL, content=one_shot(), semaphore=asyncio.BoundedSemaphore(1))
        assert len(httpx2_mock.get_requests()) == 1

    @pytest.mark.parametrize(
        "offset, expected_sent",
        [
            pytest.param(0, [b"abcdef"], id="retry needs to resend"),
            pytest.param(2, [], id="non-zero offset"),
        ],
    )
    async def test_upload_from_non_seekable_file_raises_when_seeking_is_needed(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        offset: int,
        expected_sent: list[bytes],
    ) -> None:
        class NonSeekable(BytesIO):
            def seekable(self) -> bool:
                return False

        if expected_sent:
            httpx2_mock.add_response(method="PUT", url=URL, status_code=429)
        content = AsyncFileChunker(NonSeekable(b"abcdef"), offset=offset)
        with pytest.raises(CogniteFileUploadError, match="not seekable"):
            await retry_http_client.request("PUT", URL, content=content, semaphore=asyncio.BoundedSemaphore(1))
        assert [req.content for req in httpx2_mock.get_requests()] == expected_sent

    async def test_stream_closes_failed_responses_before_retrying(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Streamed responses have unread bodies, so unless we close the failed ones, the pooled connection leaks
        closed_status_codes: list[int] = []
        original_aclose = httpx2.Response.aclose

        async def spy_aclose(self: httpx2.Response) -> None:
            closed_status_codes.append(self.status_code)
            await original_aclose(self)

        monkeypatch.setattr(httpx2.Response, "aclose", spy_aclose)
        retry_header = {"cdf-is-auto-retryable": "true"}
        httpx2_mock.add_response(method="GET", url=URL, status_code=409, headers=retry_header)
        httpx2_mock.add_response(method="GET", url=URL, status_code=200)

        async with retry_http_client.stream("GET", URL, semaphore=asyncio.BoundedSemaphore(1)) as resp:
            assert resp.status_code == 200
            # The failed response must already be closed while the successful one is still open:
            assert closed_status_codes == [409]

        assert closed_status_codes == [409, 200]

    async def test_stream_closes_failed_responses_on_non_retryable_error(
        self,
        retry_http_client: AsyncHTTPClientWithRetry,
        httpx2_mock: HTTPXMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        closed_status_codes: list[int] = []
        original_aclose = httpx2.Response.aclose

        async def spy_aclose(self: httpx2.Response) -> None:
            closed_status_codes.append(self.status_code)
            await original_aclose(self)

        monkeypatch.setattr(httpx2.Response, "aclose", spy_aclose)
        httpx2_mock.add_response(method="GET", url=URL, status_code=404, text="not found body")

        with pytest.raises(CogniteHTTPStatusError) as exc_info:
            async with retry_http_client.stream("GET", URL, semaphore=asyncio.BoundedSemaphore(1)):
                pass

        assert closed_status_codes == [404]
        # The error body must still be readable by callers:
        assert exc_info.value.response.text == "not found body"


@pytest.fixture
def _clean_global_httpx_clients() -> Iterator[None]:
    _global_async_httpx_clients.clear()
    yield
    _global_async_httpx_clients.clear()


@pytest.mark.usefixtures("_clean_global_httpx_clients")
class TestGetGlobalAsyncHttpxClient:
    async def test_no_proxy_when_env_unset_and_config_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Ensure test env does not randomly have these set:
        monkeypatch.delenv("HTTPS_PROXY", raising=False)
        monkeypatch.delenv("HTTP_PROXY", raising=False)

        client = get_global_async_httpx_client()

        assert not client._mounts

    async def test_env_proxy_is_respected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://magicenvproxy:666")

        client = get_global_async_httpx_client()

        assert len(client._mounts) == 1

        # If the below asserts fail due to httpx2/httpcore2 private API changes, just keep the assert above.
        (transport,) = client._mounts.values()
        assert transport._pool._proxy_url.host == b"magicenvproxy"  # type: ignore[union-attr]
        assert transport._pool._proxy_url.port == 666  # type: ignore[union-attr]

    async def test_explicit_proxy_config_still_works(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(global_config, "proxy", "http://explicit:1234")

        client = get_global_async_httpx_client()

        assert client._mounts

    async def test_client_settings_match_global_config(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify pool limits, SSL, redirect, and cookie settings are forwarded correctly."""
        monkeypatch.setattr(global_config, "max_connection_pool_size", 42)
        monkeypatch.setattr(global_config, "disable_ssl", True)
        monkeypatch.setattr(global_config, "follow_redirects", True)
        client = get_global_async_httpx_client()

        assert client.follow_redirects is True
        assert isinstance(client._cookies.jar, NoCookiesPlease)

        pool = client._transport._pool  # type: ignore[attr-defined]
        assert pool._max_connections == 42
        assert pool._keepalive_expiry == 5
        assert pool._ssl_context.verify_mode == ssl.CERT_NONE  # disable_ssl should cause this
        assert pool._ssl_context.check_hostname is False

    async def test_pyodide_client_never_passes_ignored_options(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # when using pyodide, we should not pass any of the unsupported options to httpx2.AsyncClient
        monkeypatch.setattr("cognite.client._http_client._RUNNING_IN_PYODIDE", True)
        monkeypatch.setattr(global_config, "max_connection_pool_size", 69)
        monkeypatch.setattr(global_config, "disable_ssl", True)
        monkeypatch.setattr(global_config, "proxy", "http://explicit:1234")

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # actual warnings are tested separately
            client = get_global_async_httpx_client()

        assert not client._mounts  # proxy was not forwarded

        pool = client._transport._pool  # type: ignore[attr-defined]
        assert pool._max_connections != 69  # limits was not forwarded
        assert pool._ssl_context.verify_mode == ssl.CERT_REQUIRED  # verify was not forwarded

    async def test_pyodide_client_warns_about_settings_with_no_effect(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("cognite.client._http_client._RUNNING_IN_PYODIDE", True)
        monkeypatch.setattr(global_config, "disable_ssl", True)
        monkeypatch.setattr(global_config, "proxy", "http://explicit:1234")

        with pytest.warns(
            RuntimeWarning,
            match="global_config.disable_ssl.*global_config.proxy.*no effect when running in a browser",
        ):
            get_global_async_httpx_client()

    async def test_pyodide_client_no_warning_at_default_settings(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("cognite.client._http_client._RUNNING_IN_PYODIDE", True)

        with warnings.catch_warnings():
            warnings.simplefilter("error")  # fail the test if anything warns
            get_global_async_httpx_client()


def make_response(status_code: int) -> CogniteHTTPResponse:
    request = httpx2.Request("GET", URL)
    return CogniteHTTPResponse(httpx2.Response(status_code=status_code, request=request))


class TestCogniteHTTPResponseRepr:
    @pytest.mark.parametrize(
        "status_code, expected",
        [
            (200, "<CogniteHTTPResponse [200 OK]>"),
            (404, "<CogniteHTTPResponse [404 Not Found]>"),
            (500, "<CogniteHTTPResponse [500 Internal Server Error]>"),
        ],
    )
    def test_repr_format(self, status_code: int, expected: str) -> None:
        assert repr(make_response(status_code)) == expected
