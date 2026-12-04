from __future__ import annotations

from typing import Any

import pytest
from pytest_httpx2 import HTTPXMock

from cognite.client import AsyncCogniteClient, CogniteClient
from cognite.client.data_classes.simulators.filters import SimulationRunsSort
from tests.utils import get_url, jsgz_load


class TestSimulationRunsSort:
    @pytest.mark.parametrize(
        "list_kwargs, expected_sort",
        [
            pytest.param({}, None, id="sort omitted uses API default"),
            pytest.param({"sort": None}, None, id="sort=None uses API default"),
            pytest.param(
                {"sort": SimulationRunsSort(property="simulation_time", order="desc")},
                [{"property": "simulationTime", "order": "desc"}],
                id="custom sort",
            ),
        ],
    )
    def test_list_sort(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
        list_kwargs: dict[str, Any],
        expected_sort: list[dict[str, str]] | None,
    ) -> None:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.simulators.runs, "/simulators/runs/list"),
            json={"items": []},
        )

        cognite_client.simulators.runs.list(limit=1, **list_kwargs)

        assert jsgz_load(httpx2_mock.get_requests()[0].content).get("sort") == expected_sort
