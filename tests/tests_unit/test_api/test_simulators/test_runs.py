from unittest.mock import AsyncMock

import pytest

from cognite.client import AsyncCogniteClient, CogniteClient
from cognite.client.data_classes.simulators.runs import SimulationInputOverride, SimulationRunWrite
from cognite.client.exceptions import CogniteAPIError


class TestRuns:
    def test_create_with_null_override_surfaces_api_error(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        post = AsyncMock(side_effect=CogniteAPIError("Input override value cannot be null", 400))
        monkeypatch.setattr(async_client.simulators.runs, "_post", post)
        run = SimulationRunWrite(
            routine_external_id="test-routine",
            inputs=[SimulationInputOverride("input", None)],  # type: ignore[arg-type]
        )

        with pytest.raises(CogniteAPIError, match="Input override value cannot be null") as exc_info:
            cognite_client.simulators.runs.create(run)

        assert exc_info.value.code == 400
        assert exc_info.value.failed == [run]
        assert post.call_args.args[0] == "/simulators/run"
        assert post.call_args.args[1]["items"][0]["inputs"] == [{"referenceId": "input", "value": None}]
