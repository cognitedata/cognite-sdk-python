from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import pytest

from cognite.client.data_classes.hosted_extractors import JobDLQMessage
from tests.utils import get_url

if TYPE_CHECKING:
    from pytest_httpx2 import HTTPXMock

    from cognite.client import AsyncCogniteClient, CogniteClient

DLQ_ITEM: dict[str, Any] = {
    "key": "row-1",
    "columns": {
        "timestamp": "2026-11-01T12:00:00Z",
        "jobId": 123,
        "mappingExternalId": None,
        "rawPayload": "e30=",
        "decodedPayload": "{}",
        "error": "boom",
        "errorCategory": "transform_error",
    },
}


@pytest.mark.parametrize(
    "method, kwargs, path, expected_params",
    [
        pytest.param(
            "list",
            {"source": "my-source", "mapping": "my-mapping"},
            "",
            {"source": "my-source", "mapping": "my-mapping"},
            id="list jobs with filters",
        ),
        pytest.param(
            "list_dlq_messages",
            {"job": "my-job", "min_last_updated_time": 10},
            "/dlq",
            {"job": "my-job", "minLastUpdatedTime": "10"},
            id="list DLQ messages",
        ),
    ],
)
def test_list_sends_filters_as_query_params(
    method: str,
    kwargs: dict[str, Any],
    path: str,
    expected_params: dict[str, str],
    httpx2_mock: HTTPXMock,
    cognite_client: CogniteClient,
    async_client: AsyncCogniteClient,
) -> None:
    jobs_api = async_client.hosted_extractors.jobs
    httpx2_mock.add_response(
        method="GET",
        url=re.compile(re.escape(get_url(jobs_api) + jobs_api._RESOURCE_PATH + path) + r"\?"),
        json={"items": [DLQ_ITEM] if path == "/dlq" else []},
    )

    res = getattr(cognite_client.hosted_extractors.jobs, method)(**kwargs)

    params = dict(httpx2_mock.get_requests()[0].url.params)
    assert params.pop("limit") == "25"
    assert params == expected_params
    if path == "/dlq":
        assert isinstance(message := res[0], JobDLQMessage)
        assert (message.key, message.job_id, message.error_category) == ("row-1", 123, "transform_error")
        assert message.dump() == {"key": "row-1", "columns": {k: v for k, v in DLQ_ITEM["columns"].items() if v}}
