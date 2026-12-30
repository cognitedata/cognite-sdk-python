from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import pytest

from cognite.client.utils._experimental import FeaturePreviewWarning
from tests.utils import get_url, jsgz_load

if TYPE_CHECKING:
    from pytest_httpx2 import HTTPXMock

    from cognite.client import AsyncCogniteClient, CogniteClient

_RUN_RESPONSE = {
    "id": "000560bc-9080-4286-b242-a27bb4819253",
    "workflowExternalId": "foo",
    "version": "1",
    "status": "running",
    "createdTime": 0,
}


class TestWorkflowExecutionCancel:
    def test_reason_can_be_omitted(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
    ) -> None:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.workflows.executions) + "/workflows/executions/foo/cancel",
            json=_RUN_RESPONSE | {"status": "terminated"},
        )

        cognite_client.workflows.executions.cancel(id="foo")

        assert jsgz_load(httpx2_mock.get_requests()[0].content) == {}


class TestWorkflowExecutionRun:
    @pytest.mark.parametrize("force_rerun", [True, False, None])
    def test_force_rerun_is_sent_only_when_true(
        self,
        force_rerun: bool | None,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
    ) -> None:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.workflows.executions) + "/workflows/foo/versions/1/run",
            status_code=202,
            json=_RUN_RESPONSE,
        )

        def run() -> None:
            if force_rerun is None:
                cognite_client.workflows.executions.run("foo", "1", nonce="nonce")
            else:
                cognite_client.workflows.executions.run("foo", "1", nonce="nonce", force_rerun=force_rerun)

        if force_rerun:
            with pytest.warns(FeaturePreviewWarning, match="force_rerun.*API maturity=internal"):
                run()
        else:
            with warnings.catch_warnings():
                warnings.simplefilter("error", FeaturePreviewWarning)
                run()

        body = jsgz_load(httpx2_mock.get_requests()[0].content)
        if force_rerun:
            assert body["forceRerun"] is True
        else:
            assert "forceRerun" not in body
