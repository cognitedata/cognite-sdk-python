from __future__ import annotations

import pytest

from cognite.client.data_classes.integrations import (
    Action,
    CheckinRequest,
    CheckinResponse,
    ConfigRevision,
    ConfigRevisionMetadata,
    ConfigRevisionMetadataList,
    ErrorWithTask,
    Extractor,
    Integration,
    IntegrationError,
    IntegrationUpdate,
    StartupRequest,
    Task,
    TaskUpdate,
)
from cognite.client.data_classes.integrations.tasks import SyncResult, TaskHistory

INTEGRATION_DUMPED = {
    "externalId": "my-integration",
    "extractor": {"externalId": "cognite-simple-influxdb-extractor", "version": "1.0.0"},
    "name": "My integration",
    "description": "A test integration",
    "metadata": {"key": "value"},
    "allowedNotSeenMinutes": 60,
    "lastSeen": 123,
    "lastConfigRevision": 2,
    "activeConfigRevision": "local",
    "tasks": [{"type": "continuous", "name": "poll", "action": True, "description": "Polls for data"}],
    "createdTime": 1,
    "lastUpdatedTime": 2,
}


class TestIntegration:
    def test_load_properties(self) -> None:
        loaded = Integration._load(INTEGRATION_DUMPED)

        assert loaded.external_id == "my-integration"
        assert loaded.extractor.external_id == "cognite-simple-influxdb-extractor"
        assert loaded.tasks[0].name == "poll"
        assert loaded.tasks[0].action is True
        assert loaded.active_config_revision == "local"

    def test_load_with_explicit_null_tasks(self) -> None:
        dumped = {**INTEGRATION_DUMPED, "tasks": None}
        loaded = Integration._load(dumped)

        assert loaded.tasks == []
        assert loaded.dump(camel_case=True)["tasks"] == []

    def test_as_write(self) -> None:
        loaded = Integration._load(INTEGRATION_DUMPED)
        write = loaded.as_write()

        assert write.external_id == loaded.external_id
        assert write.extractor.external_id == loaded.extractor.external_id
        assert write.dump(camel_case=True) == {
            "externalId": "my-integration",
            "extractor": {"externalId": "cognite-simple-influxdb-extractor", "version": "1.0.0"},
            "name": "My integration",
            "description": "A test integration",
            "metadata": {"key": "value"},
            "allowedNotSeenMinutes": 60,
        }


class TestIntegrationUpdate:
    def test_set_and_set_null(self) -> None:
        update = IntegrationUpdate(external_id="my-integration")
        update.name.set("New name")
        update.description.set(None)

        assert update.dump() == {
            "externalId": "my-integration",
            "update": {"name": {"set": "New name"}, "description": {"setNull": True}},
        }

    def test_metadata_add_remove(self) -> None:
        update = IntegrationUpdate(external_id="my-integration")
        update.metadata.add({"key": "value"})

        assert update.dump() == {
            "externalId": "my-integration",
            "update": {"metadata": {"add": {"key": "value"}}},
        }

    def test_metadata_set(self) -> None:
        update = IntegrationUpdate(external_id="my-integration")
        update.metadata.set({"key": "value"})

        assert update.dump() == {
            "externalId": "my-integration",
            "update": {"metadata": {"set": {"key": "value"}}},
        }


class TestAction:
    def test_load_dump_round_trip(self) -> None:
        dumped = {
            "externalId": "my-action",
            "actionName": "restart",
            "status": "succeeded",
            "callMetadata": {"reason": "manual"},
            "resultMessage": "Done",
            "resultMetadata": {"durationMs": "42"},
            "createdTime": 1,
            "lastUpdatedTime": 2,
        }
        loaded = Action._load(dumped)

        assert loaded.status == "succeeded"
        assert loaded.dump(camel_case=True) == dumped

    def test_as_write(self) -> None:
        loaded = Action._load(
            {
                "externalId": "my-action",
                "actionName": "restart",
                "status": "pending",
                "createdTime": 1,
                "lastUpdatedTime": 2,
            }
        )
        write = loaded.as_write()

        assert write.dump(camel_case=True) == {"externalId": "my-action", "actionName": "restart"}


class TestSyncResult:
    def test_load_dump_round_trip(self) -> None:
        dumped = {
            "nextCursor": "abc123",
            "moreData": True,
            "history": [
                {
                    "externalId": "my-integration",
                    "taskName": "poll",
                    "startTime": 100,
                    "errorCount": 0,
                    "warningCount": 0,
                    "fatalCount": 0,
                }
            ],
            "errors": [
                {
                    "externalId": "my-integration",
                    "level": "warning",
                    "description": "Slow response",
                    "startTime": 100,
                    "type": "general",
                }
            ],
        }
        loaded = SyncResult._load(dumped)

        assert loaded.next_cursor == "abc123"
        assert loaded.more_data is True
        assert loaded.history is not None
        assert loaded.errors is not None
        assert isinstance(loaded.history[0], TaskHistory)
        assert isinstance(loaded.errors[0], IntegrationError)

        assert loaded.dump(camel_case=True) == dumped

    def test_load_with_explicit_null_history_and_errors(self) -> None:
        loaded = SyncResult._load({"nextCursor": "abc123", "moreData": False, "history": None, "errors": None})

        assert loaded.history is None
        assert loaded.errors is None


class TestConfigRevision:
    def test_as_write(self) -> None:
        loaded = ConfigRevision(
            external_id="my-integration",
            revision=3,
            created_time=1,
            last_updated_time=2,
            config="key: value",
            description="A config revision",
        )
        write = loaded.as_write()
        assert write.external_id == "my-integration"
        assert write.config == "key: value"
        assert write.description == "A config revision"


class TestConfigRevisionMetadataList:
    @staticmethod
    def _make() -> ConfigRevisionMetadataList:
        return ConfigRevisionMetadataList(
            [
                ConfigRevisionMetadata(external_id="a", revision=2, created_time=0, last_updated_time=0),
                ConfigRevisionMetadata(external_id="a", revision=1, created_time=0, last_updated_time=0),
                ConfigRevisionMetadata(external_id="b", revision=7, created_time=0, last_updated_time=0),
            ]
        )

    def test_get_defaults_to_latest_revision(self) -> None:
        found = self._make().get(external_id="a")
        assert found is not None and found.revision == 2

    def test_get_specific_revision(self) -> None:
        found = self._make().get(external_id="a", revision=1)
        assert found is not None and found.revision == 1

    def test_get_missing_returns_none(self) -> None:
        lst = self._make()
        assert lst.get(external_id="missing") is None
        assert lst.get(external_id="a", revision=99) is None

    def test_get_requires_external_id_and_rejects_ids(self) -> None:
        lst = self._make()
        with pytest.raises(ValueError, match="external_id"):
            lst.get(revision=1)
        with pytest.raises(ValueError, match="only be looked up"):
            lst.get(id=1)


def test_extractor_load_dump() -> None:
    dumped = {"externalId": "cognite-simple-influxdb-extractor", "version": "1.0.0"}
    assert Extractor._load(dumped).dump(camel_case=True) == dumped


def test_task_load_dump() -> None:
    dumped = {
        "type": "batch",
        "name": "sync",
        "action": True,
        "description": "Syncs data",
        "sources": ["cdf://cluster/project/service/resource"],
        "targets": ["cdf://cluster/project/timeseries/my-ts"],
    }
    assert Task._load(dumped).dump(camel_case=True) == dumped


def test_task_update_load_dump() -> None:
    dumped = {"type": "started", "name": "poll", "timestamp": 100, "message": "Task started"}
    assert TaskUpdate._load(dumped).dump(camel_case=True) == dumped


def test_error_with_task_load_dump() -> None:
    dumped = {
        "level": "fatal",
        "description": "Something went very wrong",
        "startTime": 100,
        "details": "Traceback ...",
        "task": "poll",
        "endTime": 200,
        "activeConfigRevision": 2,
    }
    assert ErrorWithTask._load(dumped).dump(camel_case=True) == dumped


def test_startup_request_load_dump() -> None:
    dumped = {
        "externalId": "my-integration",
        "extractor": {"externalId": "cognite-simple-influxdb-extractor", "version": "1.0.0"},
        "tasks": [{"type": "continuous", "name": "poll", "action": False}],
        "activeConfigRevision": "local",
        "timestamp": 100,
    }
    loaded = StartupRequest._load(dumped)

    assert loaded.tasks is not None
    assert loaded.tasks[0].name == "poll"
    assert loaded.dump(camel_case=True) == dumped


def test_checkin_request_load_dump() -> None:
    dumped = {
        "externalId": "my-integration",
        "taskEvents": [{"type": "ended", "name": "poll", "timestamp": 200}],
        "errors": [{"level": "error", "description": "Oops", "startTime": 100}],
    }
    loaded = CheckinRequest._load(dumped)

    assert loaded.task_events is not None
    assert loaded.errors is not None
    assert loaded.task_events[0].type == "ended"
    assert loaded.dump(camel_case=True) == dumped


def test_checkin_response_load_dump() -> None:
    dumped = {"externalId": "my-integration", "lastConfigRevision": 5}
    assert CheckinResponse._load(dumped).dump(camel_case=True) == dumped
