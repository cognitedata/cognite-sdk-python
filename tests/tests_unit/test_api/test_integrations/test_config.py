from __future__ import annotations

import re

import pytest
from pytest_httpx2 import HTTPXMock

from cognite.client import AsyncCogniteClient, CogniteClient
from cognite.client.data_classes.integrations import ConfigRevision, ConfigRevisionMetadataList, ConfigRevisionWrite
from cognite.client.exceptions import CogniteAPIError
from tests.utils import get_url, jsgz_load

CONFIG_REVISION_RESPONSE = {
    "externalId": "my-integration",
    "revision": 1,
    "config": "my config contents",
    "createdTime": 0,
    "lastUpdatedTime": 0,
}
CONFIG_REVISION_METADATA_RESPONSE = {
    "externalId": "my-integration",
    "revision": 1,
    "createdTime": 0,
    "lastUpdatedTime": 0,
}


@pytest.fixture
def config_url(async_client: AsyncCogniteClient) -> re.Pattern[str]:
    return re.compile(re.escape(get_url(async_client.integrations.config, "/integrations/config")) + r"(?:\?.*)?$")


@pytest.fixture
def revisions_url(async_client: AsyncCogniteClient) -> re.Pattern[str]:
    return re.compile(
        re.escape(get_url(async_client.integrations.config, "/integrations/config/revisions")) + r"(?:\?.*)?$"
    )


class TestIntegrationConfig:
    def test_create(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.integrations.config, "/integrations/config"),
            json=CONFIG_REVISION_RESPONSE,
        )

        res = cognite_client.integrations.config.create(
            ConfigRevisionWrite(external_id="my-integration", config="my config contents")
        )

        assert isinstance(res, ConfigRevision)
        assert res.revision == 1
        assert res.config == "my config contents"

        body = jsgz_load(httpx2_mock.get_requests()[0].content)
        assert body == {"externalId": "my-integration", "config": "my config contents"}

    @pytest.mark.parametrize("revision", [None, 1])
    def test_retrieve(
        self,
        cognite_client: CogniteClient,
        httpx2_mock: HTTPXMock,
        config_url: re.Pattern[str],
        revision: int | None,
    ) -> None:
        httpx2_mock.add_response(method="GET", url=config_url, json=CONFIG_REVISION_RESPONSE)

        res = cognite_client.integrations.config.retrieve("my-integration", revision=revision)

        assert isinstance(res, ConfigRevision)
        assert res.revision == 1

        params = httpx2_mock.get_requests()[0].url.params
        assert params["externalId"] == "my-integration"
        if revision is None:
            assert "revision" not in params
        else:
            assert params["revision"] == str(revision)

    def test_retrieve_not_found_returns_none(
        self, cognite_client: CogniteClient, httpx2_mock: HTTPXMock, config_url: re.Pattern[str]
    ) -> None:
        # The real API responds with 404 and no 'missing' list for an unknown external id or revision
        httpx2_mock.add_response(
            method="GET",
            url=config_url,
            status_code=404,
            json={"error": {"code": 404, "message": "Config revision not found for missing-integration"}},
        )

        assert cognite_client.integrations.config.retrieve("missing-integration", revision=99) is None

    def test_retrieve_other_errors_still_raise(
        self, cognite_client: CogniteClient, httpx2_mock: HTTPXMock, config_url: re.Pattern[str]
    ) -> None:
        httpx2_mock.add_response(
            method="GET", url=config_url, status_code=403, json={"error": {"code": 403, "message": "Forbidden"}}
        )

        with pytest.raises(CogniteAPIError) as exc_info:
            cognite_client.integrations.config.retrieve("my-integration")

        assert exc_info.value.code == 403

    @pytest.mark.parametrize("limit, expected_limit", [(25, "25"), (100, "100")])
    def test_list(
        self,
        cognite_client: CogniteClient,
        httpx2_mock: HTTPXMock,
        revisions_url: re.Pattern[str],
        limit: int,
        expected_limit: str,
    ) -> None:
        httpx2_mock.add_response(method="GET", url=revisions_url, json={"items": [CONFIG_REVISION_METADATA_RESPONSE]})

        res = cognite_client.integrations.config.list(external_id="my-integration", limit=limit)

        assert isinstance(res, ConfigRevisionMetadataList)
        assert len(res) == 1
        assert res[0].revision == 1

        requests = httpx2_mock.get_requests()
        assert len(requests) == 1
        assert requests[0].url.params["externalId"] == "my-integration"
        assert requests[0].url.params["limit"] == expected_limit

    def test_list_truncates_to_limit(
        self, cognite_client: CogniteClient, httpx2_mock: HTTPXMock, revisions_url: re.Pattern[str]
    ) -> None:
        # The API may return more items than the requested limit
        items = [{**CONFIG_REVISION_METADATA_RESPONSE, "revision": rev} for rev in (3, 2, 1)]
        httpx2_mock.add_response(method="GET", url=revisions_url, json={"items": items})

        res = cognite_client.integrations.config.list(external_id="my-integration", limit=2)

        assert isinstance(res, ConfigRevisionMetadataList)
        assert [r.revision for r in res] == [3, 2]

    @pytest.mark.parametrize("limit", [-1, float("inf"), None, 101])
    def test_list_invalid_limit_raises_without_request(
        self, cognite_client: CogniteClient, httpx2_mock: HTTPXMock, limit: int | float | None
    ) -> None:
        with pytest.raises(ValueError, match="limit must be at most 100"):
            cognite_client.integrations.config.list(external_id="my-integration", limit=limit)  # type: ignore[arg-type]

        assert httpx2_mock.get_requests() == []
