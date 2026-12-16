from __future__ import annotations

import asyncio
import functools
import gzip
import logging
import platform
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, NoReturn, Self, cast

import httpx2

from cognite.client._http_client import AsyncHTTPClientWithRetry, AsyncHTTPClientWithRetryConfig
from cognite.client.config import global_config
from cognite.client.exceptions import (
    CogniteAPIError,
    CogniteDuplicatedError,
    CogniteHTTPStatusError,
    CogniteNotFoundError,
    CogniteProjectAccessError,
)
from cognite.client.utils import _json_extended as _json
from cognite.client.utils._auxiliary import append_url_path, drop_none_values
from cognite.client.utils._redaction import redact, redact_headers, redact_response_body
from cognite.client.utils._url import resolve_url

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient
    from cognite.client.config import ClientConfig
    from cognite.client.response import CogniteHTTPResponse


logger = logging.getLogger(__name__)


@dataclass
class FailedRequestHandler:
    message: str
    status_code: int
    missing: list[str] | None
    duplicated: list[str] | None
    x_request_id: str | None
    headers: dict[str, str] | httpx2.Headers
    response_headers: dict[str, str] | httpx2.Headers
    extra: dict[str, Any]
    cause: CogniteHTTPStatusError
    stream: bool

    def __post_init__(self) -> None:
        self.headers = redact_headers(self.headers)
        self.response_headers = redact_headers(self.response_headers)

    @classmethod
    async def from_status_error(cls, err: CogniteHTTPStatusError, stream: bool) -> Self:
        response = err.response
        error, missing, duplicated = {}, None, None

        if stream:
            await response.aread()
        try:
            error = response.json()["error"]
        except (_json.JSONDecodeError, KeyError):
            message = response.text
        else:
            match error:
                case str():
                    message = error
                case dict():
                    error.pop("code", None)  # some APIs also return status code here
                    message = error.pop("message")
                    missing = error.pop("missing", None) or None  # no empty lists wanted
                    duplicated = error.pop("duplicated", None) or None
                case _:
                    message = response.text

        return cls(
            message=message,
            status_code=response.status_code,
            missing=missing,
            duplicated=duplicated,
            x_request_id=response.headers.get("x-request-id"),
            headers=err.request.headers,
            response_headers=response.headers,
            extra=error,
            cause=err,
            stream=stream,
        )

    def log_failed_request(self, payload: dict | None = None) -> None:
        if not logger.isEnabledFor(logging.DEBUG):
            return

        response, request = self.cause.response, self.cause.request
        extra: dict[str, Any] = {
            "payload": redact(payload),
            "missing": self.missing,
            "duplicated": self.duplicated,
            "headers": self.headers,
            "response-headers": self.response_headers,
        }
        if not self.stream:
            extra["response-payload"] = redact_response_body(response.text, 1_000)

        if response.history:
            for res_hist in response.history:
                logger.debug(
                    f"REDIRECT AFTER HTTP Error {res_hist.status_code} {res_hist.request.method} "
                    f"{res_hist.request.url}: {redact_response_body(res_hist.text)}"
                )
        logger.debug(
            f"HTTP Error {self.status_code} {request.method} {request.url}: {self.message}",
            extra=drop_none_values(extra),
        )

    async def raise_api_error(self, cognite_client: AsyncCogniteClient) -> NoReturn:
        cluster = cognite_client._config._attempt_to_get_cdf_cluster()
        project = cognite_client._config.project

        match self.status_code, self.duplicated, self.missing:
            case 401, *_:
                await self._raise_no_project_access_error(cognite_client, cluster, project)
            case 409, list(), None:
                self._raise_api_error(CogniteDuplicatedError, cluster, project)
            case 400 | 404 | 422, None, list():
                self._raise_api_error(CogniteNotFoundError, cluster, project)
            case 404, None, None:
                self.missing = []  # Some recent APIs return 404 without a missing list when a resource is not found
                self._raise_api_error(CogniteNotFoundError, cluster, project)
            case _:
                self._raise_api_error(CogniteAPIError, cluster, project)

    async def _raise_no_project_access_error(
        self, cognite_client: AsyncCogniteClient, cluster: str | None, project: str
    ) -> NoReturn:
        maybe_projects = await CogniteProjectAccessError._attempt_to_get_projects(cognite_client, project)
        raise CogniteProjectAccessError(
            project=project,
            x_request_id=self.x_request_id,
            maybe_projects=maybe_projects,
            cluster=cluster,
        ) from None  # we don't surface the underlying CogniteHTTPStatusError

    def _raise_api_error(self, err_type: type[CogniteAPIError], cluster: str | None, project: str) -> NoReturn:
        raise err_type(
            message=self.message,
            code=self.status_code,
            x_request_id=self.x_request_id,
            missing=self.missing,
            duplicated=self.duplicated,
            extra=self.extra,
            cluster=cluster,
            project=project,
        ) from None

    @staticmethod
    def classify_error(err: BaseException) -> Literal["failed", "unknown"]:
        if isinstance(err, CogniteAPIError) and err.code >= 500:
            return "unknown"
        return "failed"


@functools.cache
def get_user_agent() -> str:
    from cognite.client import __version__

    try:
        from httpx2._client import USER_AGENT
    except ImportError:
        USER_AGENT = "python-httpx2/<unknown>"

    sdk_version = f"CognitePythonSDK/{__version__}"
    python_version = (
        f"{platform.python_implementation()}/{platform.python_version()} "
        f"({platform.python_build()};{platform.python_compiler()})"
    )
    os_version_info = [platform.release(), platform.machine(), platform.architecture()[0]]
    operating_system = f"{platform.system()}/{'-'.join(s for s in os_version_info if s)}"

    return f"{USER_AGENT} {sdk_version} {python_version} {operating_system}"


def get_user_agent_header() -> dict[str, str]:
    return {"user-agent": get_user_agent()}


class BasicAsyncAPIClient:
    def __init__(self, config: ClientConfig, api_version: str | None, cognite_client: AsyncCogniteClient) -> None:
        self._config = config
        self._api_version = api_version
        self.__api_subversion_override: str | None = None
        self._cognite_client = cognite_client
        self._init_async_http_clients()

        self._CREATE_LIMIT = 1000
        self._LIST_LIMIT = 1000
        self._RETRIEVE_LIMIT = 1000
        self._DELETE_LIMIT = 1000
        self._UPDATE_LIMIT = 1000

    def _init_async_http_clients(self) -> None:
        self._http_client = AsyncHTTPClientWithRetry(
            config=AsyncHTTPClientWithRetryConfig(status_codes_to_retry={429}, max_retries_read=0),
            refresh_auth_header=self._refresh_auth_header,
        )
        self._http_client_with_retry = AsyncHTTPClientWithRetry(
            config=AsyncHTTPClientWithRetryConfig(),
            refresh_auth_header=self._refresh_auth_header,
        )

    @property
    def _api_subversion(self) -> str:
        """Get the API subversion to use for this API class.

        Uses the API subversion from the ClientConfig, unless specifically overridden. To reset the override,
        simply set `_api_subversion` to None.
        """
        if self.__api_subversion_override is None:
            return self._config.api_subversion
        return self.__api_subversion_override

    @_api_subversion.setter
    def _api_subversion(self, value: str | None) -> None:
        self.__api_subversion_override = value

    def __getstate__(self) -> dict[str, Any]:
        """Prepare object for pickling by removing unpicklable async clients."""
        state = self.__dict__.copy()
        state.pop("_http_client")
        state.pop("_http_client_with_retry")
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        """Restore object after unpickling."""
        self.__dict__.update(state)
        self._init_async_http_clients()

    def _select_async_http_client(self, is_retryable: bool) -> AsyncHTTPClientWithRetry:
        return self._http_client_with_retry if is_retryable else self._http_client

    def _maturity_version_header(self, maturity: Literal["alpha", "beta"]) -> dict[str, str]:
        sub = self._api_subversion
        if maturity in sub:
            return {"cdf-version": sub}
        elif sub.isdecimal():  # default is something like "20230101" (see __api_subversion__ in _version.py)
            return {"cdf-version": f"{sub}-{maturity}"}
        else:
            # Maybe the user has set a different maturity or something else, whatever the case, we just return `maturity`:
            return {"cdf-version": maturity}

    def _alpha_version_header(self) -> dict[str, str]:
        return self._maturity_version_header("alpha")

    def _beta_version_header(self) -> dict[str, str]:
        return self._maturity_version_header("beta")

    @property
    def _base_url_with_base_path(self) -> str:
        if self._api_version:
            base_path = f"/api/{self._api_version}/projects/{self._config.project}"
            return append_url_path(self._config.base_url, base_path)
        return self._config.base_url

    async def _request(
        self,
        method: Literal["GET", "PUT", "HEAD"],
        /,
        full_url: str,
        content: bytes | AsyncIterable[bytes] | None = None,
        headers: dict[str, Any] | None = None,
        timeout: float | None = None,
        include_cdf_headers: bool = False,
        api_subversion: str | None = None,
        *,
        semaphore: asyncio.BoundedSemaphore | None,
    ) -> CogniteHTTPResponse:
        """
        Make a request to something that is outside Cognite Data Fusion, with retry enabled.
        Requires the caller to handle errors coming from non-2xx response status codes.

        Args:
            method (Literal['GET', 'PUT', 'HEAD']): HTTP method.
            full_url (str): Full URL to make the request to.
            content (bytes | AsyncIterable[bytes] | None): Optional body content to send along with the request.
            headers (dict[str, Any] | None): Optional headers to include in the request.
            timeout (float | None): Override the default timeout for this request.
            include_cdf_headers (bool): Whether to include Cognite Data Fusion headers in the request. Defaults to False.
            api_subversion (str | None): When include_cdf_headers=True, override the API subversion to use for the request. Has no effect otherwise.
            semaphore (asyncio.BoundedSemaphore | None): Semaphore to limit concurrent requests. Pass None for no limit.

        Returns:
            CogniteHTTPResponse: The response from the server.

        Raises:
            CogniteHTTPStatusError: If the response status code is 4xx or 5xx.
        """
        http_client = self._select_async_http_client(method in {"GET", "PUT", "HEAD"})
        if include_cdf_headers:
            headers = self._configure_headers(additional_headers=headers, api_subversion=api_subversion)
        try:
            res = await http_client.request(
                method,
                full_url,
                content=content,
                headers=headers,
                timeout=timeout or self._config.timeout,
                semaphore=semaphore,
            )
            self._log_successful_request(res)
            return res

        except CogniteHTTPStatusError as err:
            handler = await FailedRequestHandler.from_status_error(err, stream=False)
            handler.log_failed_request()
            raise

    @asynccontextmanager
    async def _stream(
        self,
        method: Literal["GET", "POST"],
        /,
        *,
        url_path: str | None = None,
        full_url: str | None = None,
        json: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        full_headers: dict[str, Any] | None = None,
        timeout: float | None = None,
        api_subversion: str | None = None,
        semaphore: asyncio.BoundedSemaphore | None,
    ) -> AsyncIterator[CogniteHTTPResponse]:
        assert url_path or full_url, "Either url_path or full_url must be provided"
        full_url = full_url or resolve_url(self, method, cast(str, url_path))[1]
        if full_headers is None:
            full_headers = self._configure_headers(headers, api_subversion)

        ctx = self._http_client_with_retry.stream(
            method,
            full_url,
            json=json,
            headers=full_headers,
            timeout=timeout or self._config.timeout,
            semaphore=semaphore,
        )
        try:
            async with ctx as resp:
                # Request is sent when entering the context manager, so if we get here, it was successful:
                self._log_successful_request(resp, payload=json, stream=True)
                yield resp

        except CogniteHTTPStatusError as err:
            await self._handle_status_error(err, payload=json, stream=True)

    async def _get(
        self,
        url_path: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        follow_redirects: bool = False,
        api_subversion: str | None = None,
        *,
        semaphore: asyncio.BoundedSemaphore | None,
    ) -> CogniteHTTPResponse:
        _, full_url = resolve_url(self, "GET", url_path)
        full_headers = self._configure_headers(additional_headers=headers, api_subversion=api_subversion)
        try:
            res = await self._http_client_with_retry.request(
                "GET",
                full_url,
                params=params,
                headers=full_headers,
                follow_redirects=follow_redirects,
                timeout=self._config.timeout,
                semaphore=semaphore,
            )
        except CogniteHTTPStatusError as err:
            await self._handle_status_error(err)

        self._log_successful_request(res)
        return res

    async def _post(
        self,
        url_path: str,
        json: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        follow_redirects: bool = False,
        api_subversion: str | None = None,
        *,
        semaphore: asyncio.BoundedSemaphore | None,
        content: str | bytes | AsyncIterable[bytes] | None = None,
        refresh_json: Callable[[], Awaitable[dict[str, Any]]] | None = None,
    ) -> CogniteHTTPResponse:
        if content is not None and json is not None:
            raise ValueError("Only one of 'content' and 'json' can be passed to '_post'")
        is_retryable, full_url = resolve_url(self, "POST", url_path)
        full_headers = self._configure_headers(additional_headers=headers, api_subversion=api_subversion)
        if content is None:
            # We want to control json dumping, so we pass it along to httpx2.Client.post as 'content'
            content = self._handle_json_dump(json, full_headers)

        refresh_content: Callable[[], Awaitable[str | bytes]] | None = None
        if refresh_json is not None:
            get_new_json = refresh_json

            async def dump_new_json() -> str | bytes:
                # We keep 'json' in sync with what is actually sent, so that error handling and logging show it:
                nonlocal json
                json = await get_new_json()
                new_content = self._handle_json_dump(json, full_headers)
                assert new_content is not None
                return new_content

            refresh_content = dump_new_json

        http_client = self._select_async_http_client(is_retryable)
        try:
            res = await http_client.request(
                "POST",
                full_url,
                content=content,
                params=params,
                headers=full_headers,
                follow_redirects=follow_redirects,
                timeout=self._config.timeout,
                semaphore=semaphore,
                refresh_content=refresh_content,
            )
        except CogniteHTTPStatusError as err:
            await self._handle_status_error(err, payload=json)

        self._log_successful_request(res, payload=json)
        return res

    async def _put(
        self,
        url_path: str,
        json: dict[str, Any] | None = None,
        content: str | bytes | AsyncIterable[bytes] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        follow_redirects: bool = False,
        api_subversion: str | None = None,
        timeout: float | None = None,
        *,
        semaphore: asyncio.BoundedSemaphore | None,
    ) -> CogniteHTTPResponse:
        if content is not None and json is not None:
            raise ValueError("Only one of 'content' and 'json' can be passed to '_put'")
        _, full_url = resolve_url(self, "PUT", url_path)

        full_headers = self._configure_headers(additional_headers=headers, api_subversion=api_subversion)
        if content is None:
            content = self._handle_json_dump(json, full_headers)
        try:
            res = await self._http_client_with_retry.request(
                "PUT",
                full_url,
                content=content,
                params=params,
                headers=full_headers,
                follow_redirects=follow_redirects,
                timeout=timeout or self._config.timeout,
                semaphore=semaphore,
            )
        except CogniteHTTPStatusError as err:
            await self._handle_status_error(err, payload=json)

        self._log_successful_request(res, payload=json)
        return res

    def _configure_headers(
        self, additional_headers: dict[str, str] | None, api_subversion: str | None
    ) -> dict[str, str]:
        from cognite.client import __version__

        # We use latin-1 to mimic requests' behavior and avoid UnicodeEncodeError; httpx2 flat out
        # refuses non-ascii (which is correct per RFC 7230). We cast because the rest of the code
        # base expects str, not bytes, but bytes is perfectly fine
        client_name = cast(str, self._config.client_name.encode("latin-1"))
        headers = {
            "content-type": "application/json",
            "accept": "application/json",
            "x-cdp-sdk": "CognitePythonSDK:" + __version__,
            "x-cdp-app": client_name,
            "cdf-version": api_subversion or self._api_subversion,
            **get_user_agent_header(),
            **self._config.headers,
            **(additional_headers or {}),
        }
        self._refresh_auth_header(headers)
        return headers

    def _refresh_auth_header(self, headers: MutableMapping[str, Any]) -> None:
        auth_header_name, auth_header_value = self._config.credentials.authorization_header()
        headers[auth_header_name] = auth_header_value

    async def _handle_status_error(
        self, error: CogniteHTTPStatusError, payload: dict[str, Any] | None = None, stream: bool = False
    ) -> NoReturn:
        """The response had an HTTP status code of 4xx or 5xx"""
        handler = await FailedRequestHandler.from_status_error(error, stream=stream)
        handler.log_failed_request(payload)
        await handler.raise_api_error(self._cognite_client)

    def _log_successful_request(
        self, res: CogniteHTTPResponse, payload: dict[str, Any] | None = None, stream: bool = False
    ) -> None:
        if not logger.isEnabledFor(logging.DEBUG):
            return

        extra: dict[str, Any] = {
            "headers": redact_headers(res.request.headers),
            "payload": redact(payload),
            "response-headers": redact_headers(res.headers),
        }
        if not stream and self._config.debug:
            extra["response-payload"] = redact_response_body(res.text, 1_000)

        logger.debug(
            f"{res.http_version} {res.request.method} {res.url} {res.status_code}",
            extra=drop_none_values(extra),
        )

    @staticmethod
    def _handle_json_dump(json: dict[str, Any] | None, full_headers: MutableMapping[str, str]) -> bytes | str | None:
        if json is None:
            return None

        content = _json.dumps_no_nan_or_inf(json)
        if global_config.disable_gzip:
            return content

        full_headers["Content-Encoding"] = "gzip"
        return gzip.compress(content.encode())
