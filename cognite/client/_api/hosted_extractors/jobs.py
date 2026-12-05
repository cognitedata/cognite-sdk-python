from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, Literal, overload

from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.hosted_extractors.jobs import (
    Job,
    JobDLQMessage,
    JobDLQMessageList,
    JobList,
    JobLogs,
    JobLogsList,
    JobMetrics,
    JobMetricsList,
    JobUpdate,
    JobWrite,
)
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._identifier import IdentifierSequence
from cognite.client.utils.useful_types import SequenceNotStr

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient, ClientConfig


class JobsAPI(APIClient):
    _RESOURCE_PATH = "/hostedextractors/jobs"

    def __init__(self, config: ClientConfig, api_version: str | None, cognite_client: AsyncCogniteClient) -> None:
        super().__init__(config, api_version, cognite_client)
        self._warning = FeaturePreviewWarning(
            api_maturity="General Availability", sdk_maturity="alpha", feature_name="Hosted Extractors"
        )
        self._CREATE_LIMIT = 10
        self._LIST_LIMIT = 100
        self._RETRIEVE_LIMIT = 100
        self._DELETE_LIMIT = 100
        self._UPDATE_LIMIT = 10

    @overload
    def __call__(self, chunk_size: None = None, limit: int | None = None) -> AsyncIterator[Job]: ...

    @overload
    def __call__(self, chunk_size: int, limit: int | None = None) -> AsyncIterator[JobList]: ...

    async def __call__(
        self, chunk_size: int | None = None, limit: int | None = None
    ) -> AsyncIterator[Job] | AsyncIterator[JobList]:
        """Iterate over jobs

        Fetches jobs as they are iterated over, so you keep a limited number of jobs in memory.

        Args:
            chunk_size (int | None): Number of jobs to return in each chunk. Defaults to yielding one job a time.
            limit (int | None): Maximum number of jobs to return. Defaults to returning all items.

        Yields:
            Job | JobList: yields Job one by one if chunk_size is not specified, else JobList objects.
        """  # noqa: DOC404
        self._warning.warn()
        async for item in self._list_generator(
            list_cls=JobList,
            resource_cls=Job,
            method="GET",
            chunk_size=chunk_size,
            limit=limit,
        ):
            yield item

    @overload
    async def retrieve(self, external_ids: str, ignore_unknown_ids: bool = False) -> Job | None: ...

    @overload
    async def retrieve(self, external_ids: SequenceNotStr[str], ignore_unknown_ids: bool = False) -> JobList: ...

    async def retrieve(
        self, external_ids: str | SequenceNotStr[str], ignore_unknown_ids: bool = False
    ) -> Job | JobList | None:
        """`Retrieve one or more jobs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/retrieve_jobs>`_.

        Args:
            external_ids (str | SequenceNotStr[str]): The external ID provided by the client. Must be unique for the job type.
            ignore_unknown_ids (bool): Ignore external IDs that are not found

        Returns:
            Job | JobList | None: Requested jobs

        Examples:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.hosted_extractors.jobs.retrieve("myJob")

            Get multiple jobs by id:

                >>> res = client.hosted_extractors.jobs.retrieve(
                ...     ["myJob", "myOtherJob"], ignore_unknown_ids=True
                ... )

        """
        self._warning.warn()
        return await self._retrieve_multiple(
            list_cls=JobList,
            resource_cls=Job,
            identifiers=IdentifierSequence.load(external_ids=external_ids),
            ignore_unknown_ids=ignore_unknown_ids,
        )

    async def delete(
        self,
        external_ids: str | SequenceNotStr[str],
        ignore_unknown_ids: bool = False,
    ) -> None:
        """`Delete one or more jobs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/delete_jobs>`_.

        Args:
            external_ids (str | SequenceNotStr[str]): The external ID provided by the client. Must be unique for the resource type.
            ignore_unknown_ids (bool): Ignore external IDs that are not found
        Examples:

            Delete jobs by external id:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> client.hosted_extractors.jobs.delete(["myMQTTJob", "MyEventHubJob"])
        """
        self._warning.warn()
        extra_body_fields: dict[str, Any] = {}
        if ignore_unknown_ids:
            extra_body_fields["ignoreUnknownIds"] = True

        await self._delete_multiple(
            identifiers=IdentifierSequence.load(external_ids=external_ids),
            wrap_ids=True,
            returns_items=False,
            extra_body_fields=extra_body_fields,
        )

    @overload
    async def create(self, items: JobWrite) -> Job: ...

    @overload
    async def create(self, items: Sequence[JobWrite]) -> JobList: ...

    async def create(self, items: JobWrite | Sequence[JobWrite]) -> Job | JobList:
        """`Create one or more jobs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/create_jobs>`_.

        Args:
            items (JobWrite | Sequence[JobWrite]): Job(s) to create.

        Returns:
            Job | JobList: Created job(s)

        Examples:

            Create new job:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.hosted_extractors import (
                ...     JobWrite,
                ...     MQTTConfig,
                ...     ValueFormat,
                ... )
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> job_write = JobWrite(
                ...     "my_mqtt_job",
                ...     destination_id="my_destination",
                ...     source_id="my_mqtt_source",
                ...     format=ValueFormat(),
                ...     config=MQTTConfig(topic_filter="sensors/#"),
                ...     name="My MQTT job",
                ... )
                >>> job = client.hosted_extractors.jobs.create(job_write)
        """
        self._warning.warn()
        return await self._create_multiple(
            list_cls=JobList,
            resource_cls=Job,
            items=items,
            input_resource_cls=JobWrite,
        )

    @overload
    async def update(
        self,
        items: JobWrite | JobUpdate,
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> Job: ...

    @overload
    async def update(
        self,
        items: Sequence[JobWrite | JobUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> JobList: ...

    async def update(
        self,
        items: JobWrite | JobUpdate | Sequence[JobWrite | JobUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> Job | JobList:
        """`Update one or more jobs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/update_jobs>`_.

        Args:
            items (JobWrite | JobUpdate | Sequence[JobWrite | JobUpdate]): Job(s) to update.
            mode (Literal['replace_ignore_null', 'patch', 'replace']): How to update data when a non-update object is given (JobWrite). If you use 'replace_ignore_null', only the fields you have set will be used to replace existing (default). Using 'replace' will additionally clear all the fields that are not specified by you. Last option, 'patch', will update only the fields you have set and for container-like fields such as metadata or labels, add the values to the existing. For more details, see :ref:`appendix-update`.

        Returns:
            Job | JobList: Updated job(s)

        Examples:

            Update job:

                >>> from cognite.client import CogniteClient
                >>> from cognite.client.data_classes.hosted_extractors import EventHubSourceUpdate
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> job = EventHubSourceUpdate("my_event_hub").event_hub_name.set("My Updated EventHub")
                >>> updated_job = client.hosted_extractors.jobs.update(job)
        """
        self._warning.warn()
        return await self._update_multiple(
            items=items,
            list_cls=JobList,
            resource_cls=Job,
            update_cls=JobUpdate,
            mode=mode,
        )

    async def list(
        self,
        limit: int | None = DEFAULT_LIMIT_READ,
        source: str | None = None,
        destination: str | None = None,
        mapping: str | None = None,
    ) -> JobList:
        """`List jobs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/list_jobs>`_.

        Args:
            limit (int | None): Maximum number of jobs to return. Defaults to 25. Set to -1, float("inf") or None to return all items.
            source (str | None): Only return jobs reading from the source with this external ID.
            destination (str | None): Only return jobs writing to the destination with this external ID.
            mapping (str | None): Only return jobs using the mapping with this external ID.

        Returns:
            JobList: List of requested jobs

        Examples:

            List jobs:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> job_list = client.hosted_extractors.jobs.list(limit=5)

            List all jobs reading from a given source:

                >>> job_list = client.hosted_extractors.jobs.list(source="my_mqtt_source", limit=None)

            Iterate over jobs, one-by-one:

                >>> for job in client.hosted_extractors.jobs():
                ...     job  # do something with the job

            Iterate over chunks of jobs to reduce memory load:

                >>> for job_list in client.hosted_extractors.jobs(chunk_size=25):
                ...     job_list  # do something with the jobs
        """
        self._warning.warn()
        filter_ = {
            key: value
            for key, value in [("source", source), ("destination", destination), ("mapping", mapping)]
            if value is not None
        }
        return await self._list(
            list_cls=JobList,
            resource_cls=Job,
            method="GET",
            filter=filter_ or None,
            limit=limit,
        )

    async def list_logs(
        self,
        job: str | None = None,
        source: str | None = None,
        destination: str | None = None,
        limit: int | None = DEFAULT_LIMIT_READ,
    ) -> JobLogsList:
        """`List job logs <https://api-docs.cognite.com/20230101/tag/Jobs/operation/get_job_logs>`_.

        Args:
            job (str | None): Require returned logs to belong to the job given by this external ID.
            source (str | None): Require returned logs to belong to the any job with source given by this external ID.
            destination (str | None): Require returned logs to belong to the any job with destination given by this external ID.
            limit (int | None): Maximum number of logs to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            JobLogsList: List of requested job logs

        Examples:

            Requests logs for a specific job:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.hosted_extractors.jobs.list_logs(job="myJob")
        """
        self._warning.warn()
        filter_: dict[str, Any] = {}
        if job:
            filter_["job"] = job
        if source:
            filter_["source"] = source
        if destination:
            filter_["destination"] = destination

        return await self._list(
            url_path=self._RESOURCE_PATH + "/logs",
            list_cls=JobLogsList,
            resource_cls=JobLogs,
            filter=filter_ or None,
            method="GET",
            limit=limit,
        )

    async def list_metrics(
        self,
        job: str | None = None,
        source: str | None = None,
        destination: str | None = None,
        limit: int | None = DEFAULT_LIMIT_READ,
    ) -> JobMetricsList:
        """`List job metrics <https://api-docs.cognite.com/20230101/tag/Jobs/operation/get_job_metrics>`_.

        Args:
            job (str | None): Require returned metrics to belong to the job given by this external ID.
            source (str | None): Require returned metrics to belong to the any job with source given by this external ID.
            destination (str | None): Require returned metrics to belong to the any job with destination given by this external ID.
            limit (int | None): Maximum number of metrics to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            JobMetricsList: List of requested job metrics

        Examples:

            Requests metrics for a specific job:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.hosted_extractors.jobs.list_metrics(job="myJob")
        """
        self._warning.warn()
        filter_: dict[str, Any] = {}
        if job:
            filter_["job"] = job
        if source:
            filter_["source"] = source
        if destination:
            filter_["destination"] = destination

        return await self._list(
            url_path=self._RESOURCE_PATH + "/metrics",
            list_cls=JobMetricsList,
            resource_cls=JobMetrics,
            filter=filter_ or None,
            method="GET",
            limit=limit,
        )

    async def list_dlq_messages(
        self,
        job: str,
        min_last_updated_time: int | None = None,
        max_last_updated_time: int | None = None,
        limit: int | None = DEFAULT_LIMIT_READ,
    ) -> JobDLQMessageList:
        """`List the dead letter queue (DLQ) messages of a job <https://api-docs.cognite.com/20230101/tag/Jobs/operation/get_job_dlq_messages>`_.

        These are messages the job failed to transform. They are stored in CDF RAW, so this requires
        ``rawAcl:READ`` in addition to ``hostedExtractorsAcl:READ``. The dead letter queue must be enabled
        for the job, see ``JobUpdate.dlq_enabled``.

        Args:
            job (str): External ID of the job to return DLQ messages for.
            min_last_updated_time (int | None): Only return messages last updated at or after this time, in milliseconds since epoch.
            max_last_updated_time (int | None): Only return messages last updated at or before this time, in milliseconds since epoch.
            limit (int | None): Maximum number of messages to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            JobDLQMessageList: List of DLQ messages for the job.

        Examples:

            Enable the dead letter queue for a job, then list its messages:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.hosted_extractors import JobUpdate
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> client.hosted_extractors.jobs.update(JobUpdate("myJob").dlq_enabled.set(True))
                >>> res = client.hosted_extractors.jobs.list_dlq_messages("myJob")
        """
        self._warning.warn()
        filter_: dict[str, Any] = {"job": job}
        if min_last_updated_time is not None:
            filter_["minLastUpdatedTime"] = min_last_updated_time
        if max_last_updated_time is not None:
            filter_["maxLastUpdatedTime"] = max_last_updated_time
        return await self._list(
            url_path=self._RESOURCE_PATH + "/dlq",
            list_cls=JobDLQMessageList,
            resource_cls=JobDLQMessage,
            filter=filter_,
            method="GET",
            limit=limit,
        )
