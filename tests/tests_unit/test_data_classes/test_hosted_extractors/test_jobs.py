from __future__ import annotations

import textwrap

import pytest
import yaml

from cognite.client.data_classes.hosted_extractors.jobs import CustomFormat, Job, JobFormat, SparkplugFormat


class TestJob:
    def test_load_yaml_dump_unknown_config(self) -> None:
        raw_yaml = textwrap.dedent(
            """\
            externalId: myJob
            sourceId: my_eventhub
            destinationId: EventHubTarget
            targetStatus: running
            status: running
            createdTime: 123
            lastUpdatedTime: 1234
            format:
              type: value
              encoding: utf16
              compression: gzip
            config:
              some: new_config
              that: has not been seen before
            """
        )
        assert Job.load(raw_yaml).dump() == yaml.safe_load(raw_yaml)


@pytest.mark.parametrize(
    "raw_format, expected_cls, expected_write_format",
    [
        pytest.param(
            {"type": "sparkplug", "encoding": "utf8", "dataModels": {"space": "my-space"}},
            SparkplugFormat,
            {"type": "sparkplug", "encoding": "utf8", "dataModels": {"space": "my-space"}},
            id="sparkplug with data models",
        ),
        pytest.param(
            {"type": "custom", "mappingId": "my-mapping", "expression": "input"},
            CustomFormat,
            {"type": "custom", "mappingId": "my-mapping"},
            id="custom, read-only expression not written back",
        ),
    ],
)
def test_job_formats(raw_format: dict, expected_cls: type[JobFormat], expected_write_format: dict) -> None:
    job = Job._load(
        {
            "externalId": "myJob",
            "sourceId": "src",
            "destinationId": "dst",
            "format": raw_format,
            "targetStatus": "running",
            "status": "running",
            "createdTime": 1,
            "lastUpdatedTime": 1,
        }
    )
    assert isinstance(job.format, expected_cls)
    assert job.dump()["format"] == raw_format
    assert job.as_write().dump()["format"] == expected_write_format
