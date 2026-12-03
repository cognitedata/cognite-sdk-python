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

    def test_retrieve(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json=CONFIG_REVISION_RESPONSE)

        res = cognite_client.integrations.config.retrieve("my-integration", revision=1)

        assert isinstance(res, ConfigRevision)
        assert res.revision == 1

        request = httpx2_mock.get_requests()[0]
        assert "externalId=my-integration" in str(request.url)
        assert "revision=1" in str(request.url)

    def test_list(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config/revisions")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json={"items": [CONFIG_REVISION_METADATA_RESPONSE]})

        res = cognite_client.integrations.config.list(external_id="my-integration")

        assert isinstance(res, ConfigRevisionMetadataList)
        assert len(res) == 1
        assert res[0].revision == 1

        request = httpx2_mock.get_requests()[0]
        assert "externalId=my-integration" in str(request.url)
        assert "limit=25" in str(request.url)

    def test_list_all(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config/revisions")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json={"items": [CONFIG_REVISION_METADATA_RESPONSE]})

        res = cognite_client.integrations.config.list(external_id="my-integration", limit=-1)

        assert len(res) == 1
        requests = httpx2_mock.get_requests()
        assert len(requests) == 1
        assert "limit=100" in str(requests[0].url)

    def test_retrieve_without_revision_sends_no_revision_param(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json=CONFIG_REVISION_RESPONSE)

        res = cognite_client.integrations.config.retrieve("my-integration")

        assert isinstance(res, ConfigRevision)
        request = httpx2_mock.get_requests()[0]
        assert "externalId=my-integration" in str(request.url)
        assert "revision" not in request.url.params

    def test_list_empty_response(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config/revisions")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json={"items": []})

        res = cognite_client.integrations.config.list(external_id="my-integration")

        assert isinstance(res, ConfigRevisionMetadataList)
        assert len(res) == 0

    def test_retrieve_not_found_raises(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(
            method="GET",
            url=url_pattern,
            status_code=404,
            json={"error": {"code": 404, "message": "Config revision not found"}},
        )

        with pytest.raises(CogniteAPIError) as exc_info:
            cognite_client.integrations.config.retrieve("missing-integration", revision=99)

        assert exc_info.value.code == 404
        assert len(httpx2_mock.get_requests()) == 1

    def test_list_limit_above_max_is_capped(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        url_pattern = re.compile(
            re.escape(get_url(async_client.integrations.config, "/integrations/config/revisions")) + r"(?:\?.*)?$"
        )
        httpx2_mock.add_response(method="GET", url=url_pattern, json={"items": [CONFIG_REVISION_METADATA_RESPONSE]})

        res = cognite_client.integrations.config.list(external_id="my-integration", limit=150)

        assert len(res) == 1
        requests = httpx2_mock.get_requests()
        assert len(requests) == 1
        assert requests[0].url.params["limit"] == "100"
