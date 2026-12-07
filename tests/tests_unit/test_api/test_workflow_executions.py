from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import pytest
from pytest_httpx import HTTPXMock

from cognite.client.utils._experimental import FeaturePreviewWarning
from tests.utils import get_url, jsgz_load

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient, CogniteClient

_RUN_RESPONSE = {
    "id": "000560bc-9080-4286-b242-a27bb4819253",
    "workflowExternalId": "foo",
    "version": "1",
    "status": "running",
    "createdTime": 0,
}


class TestWorkflowExecutionRun:
    @pytest.mark.parametrize("force_rerun", [True, False, None])
    def test_force_rerun_is_sent_only_when_true(
        self,
        force_rerun: bool | None,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx_mock: HTTPXMock,
    ) -> None:
        httpx_mock.add_response(
            method="POST",
            url=get_url(async_client.workflows.executions) + "/workflows/foo/versions/1/run",
            status_code=202,
            json=_RUN_RESPONSE,
        )

        kwargs: dict[str, object] = {"nonce": "nonce"}
        if force_rerun is not None:
            kwargs["force_rerun"] = force_rerun
        if force_rerun:
            with pytest.warns(FeaturePreviewWarning, match="force_rerun"):
                cognite_client.workflows.executions.run("foo", "1", **kwargs)
        else:
            with warnings.catch_warnings():
                warnings.simplefilter("error", FeaturePreviewWarning)
                cognite_client.workflows.executions.run("foo", "1", **kwargs)

        body = jsgz_load(httpx_mock.get_requests()[0].content)
        if force_rerun:
            assert body["forceRerun"] is True
        else:
            assert "forceRerun" not in body
