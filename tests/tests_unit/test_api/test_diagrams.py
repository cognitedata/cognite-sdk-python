from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import MagicMock, Mock, patch

import pytest
from _pytest.monkeypatch import MonkeyPatch

from cognite.client import AsyncCogniteClient, CogniteClient
from cognite.client._api.diagrams import DiagramsAPI
from cognite.client.data_classes.contextualization import DetectJobBundle, DiagramDetectResults
from cognite.client.exceptions import CogniteModelFailedError

if TYPE_CHECKING:
    from cognite.client import CogniteClient


class TestPNIDParsingUnit:
    @patch.object(DiagramsAPI, "_post")
    @patch.object(DiagramsAPI, "_get")
    async def test_run_diagram_detect(
        self,
        mocked_diagrams_get: MagicMock,
        mocked_diagrams_post: MagicMock,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        monkeypatch: MonkeyPatch,
    ) -> None:
        entities: list[dict] = [{"name": "YT-96122"}, {"name": "XE-96125", "ee": 123}, {"name": "XWDW-9615"}]
        file_ids = [1, 2, 3]

        mock_response = {
            "createdTime": 1337,
            "items": [{"annotations": [], "fileId": 101, "status": "Completed"}],
            "jobId": 1,
            "status": "Completed",
            "statusCount": {"completed": 1},
            "statusTime": 1337,
            "startTime": 1337,
        }

        mocked_diagrams_post.return_value = Mock(json=lambda: mock_response)
        diagram_get_result = Mock(json=lambda: mock_response)

        # Single job
        job = cognite_client.diagrams.detect(file_ids=file_ids, entities=entities)
        assert isinstance(job, DiagramDetectResults)

        # Multiple jobs
        mocked_diagrams_get.return_value = diagram_get_result
        job_bundle, unposted_jobs = cognite_client.diagrams.detect(
            file_ids=file_ids, entities=entities, multiple_jobs=True
        )
        assert isinstance(job_bundle, DetectJobBundle)

        # Test empty file_ids
        with pytest.raises(ValueError):
            cognite_client.diagrams.detect(file_ids=[], entities=entities, multiple_jobs=True)
        with pytest.raises(ValueError):
            cognite_client.diagrams.detect(file_ids=None, entities=entities, multiple_jobs=True)

        # Provoking failing because num_posts > limit
        monkeypatch.setattr(async_client.diagrams, "_DETECT_API_FILE_LIMIT", 1)
        job_bundle, _unposted_jobs = cognite_client.diagrams.detect(
            file_ids=file_ids, entities=entities, multiple_jobs=True
        )
        assert job_bundle
        successes, failures = job_bundle.get_result()
        assert len(successes) == 3

        monkeypatch.setattr(async_client.diagrams, "_DETECT_API_STATUS_JOB_LIMIT", 1)
        with pytest.raises(ValueError):
            _, _unposted_jobs = cognite_client.diagrams.detect(file_ids=file_ids, entities=entities, multiple_jobs=True)

    @patch.object(DiagramsAPI, "_post")
    async def test_detect_multiple_jobs_posts_each_batch_once(
        self,
        mocked_diagrams_post: MagicMock,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        monkeypatch: MonkeyPatch,
    ) -> None:
        mock_response = {
            "createdTime": 1337,
            "items": [],
            "jobId": 1,
            "status": "Queued",
            "statusTime": 1337,
            "startTime": 1337,
        }
        mocked_diagrams_post.return_value = Mock(json=lambda: mock_response)
        monkeypatch.setattr(async_client.diagrams, "_DETECT_API_FILE_LIMIT", 2)

        cognite_client.diagrams.detect(file_ids=[1, 2, 3, 4, 5], entities=[{"name": "A"}], multiple_jobs=True)

        posted_items = [call.kwargs["json"]["items"] for call in mocked_diagrams_post.call_args_list]
        assert posted_items == [
            [{"fileId": 1}, {"fileId": 2}],
            [{"fileId": 3}, {"fileId": 4}],
            [{"fileId": 5}],
        ]


class TestJobStatus:
    async def test_wait_for_completion_raises_on_timeout_status(self) -> None:
        job = DiagramDetectResults(job_id=1, status="Running", status_time=0, created_time=0, items=[], start_time=0)

        async def set_timeout_status() -> None:
            job.status = "Timeout"

        with patch.object(job, "update_status_async", side_effect=set_timeout_status):
            with pytest.raises(CogniteModelFailedError, match="Timeout"):
                await job.wait_for_completion_async(interval=0)
