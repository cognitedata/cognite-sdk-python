from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, overload

from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.transformations.externaldata import (
    ExternalDataSource,
    ExternalDataSourceFormat,
    ExternalDataSourceList,
    ExternalDataSourceRotatedKeys,
    ExternalDataSourceRotatedKeysList,
    ExternalDataSourceRotateKeys,
    ExternalDataSourceUsability,
    ExternalDataSourceWrite,
)
from cognite.client.utils._auxiliary import wrap_single
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._identifier import IdentifierSequence
from cognite.client.utils.useful_types import SequenceNotStr

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient
    from cognite.client.config import ClientConfig


class TransformationExternalDataSourcesAPI(APIClient):
    _RESOURCE_PATH = "/transformations/externaldata"
    _ROTATE_KEYS_LIMIT = 10

    def __init__(self, config: ClientConfig, api_version: str | None, cognite_client: AsyncCogniteClient) -> None:
        super().__init__(config, api_version, cognite_client)
        self._warning = FeaturePreviewWarning(
            api_maturity="beta", sdk_maturity="alpha", feature_name="Transformation External Data Sources"
        )
        self._retrieve_warning = FeaturePreviewWarning(
            api_maturity="beta",
            sdk_maturity="alpha",
            feature_name="Retrieving Transformation External Data Sources by external ID",
        )
        self._rotate_keys_warning = FeaturePreviewWarning(
            api_maturity="beta",
            sdk_maturity="alpha",
            feature_name="Rotating keys of Transformation External Data Sources",
        )
        self._RETRIEVE_LIMIT = 100  # ExternalDataSource.ByIds.maxItemsPerRequest

    @staticmethod
    def _list_params(
        format: ExternalDataSourceFormat | None, data_domain_external_ids: str | Sequence[str] | None
    ) -> dict[str, Any] | None:
        params: dict[str, Any] = {}
        if format:
            params["format"] = format
        if data_domain_external_ids:  # None or empty means no filter
            params["dataDomainExternalIds"] = wrap_single(data_domain_external_ids)
        return params or None

    @overload
    def __call__(
        self,
        chunk_size: None = None,
        limit: int | None = None,
        format: ExternalDataSourceFormat | None = None,
        data_domain_external_ids: str | Sequence[str] | None = None,
    ) -> AsyncIterator[ExternalDataSource]: ...

    @overload
    def __call__(
        self,
        chunk_size: int,
        limit: int | None = None,
        format: ExternalDataSourceFormat | None = None,
        data_domain_external_ids: str | Sequence[str] | None = None,
    ) -> AsyncIterator[ExternalDataSourceList]: ...

    async def __call__(
        self,
        chunk_size: int | None = None,
        limit: int | None = None,
        format: ExternalDataSourceFormat | None = None,
        data_domain_external_ids: str | Sequence[str] | None = None,
    ) -> AsyncIterator[ExternalDataSource] | AsyncIterator[ExternalDataSourceList]:
        """Iterate over external data sources

        Fetches data sources as they are iterated over, so you keep a limited number of them in memory.

        Args:
            chunk_size (int | None): Number of data sources to return in each chunk. Defaults to yielding one data source at a time.
            limit (int | None): Maximum number of data sources to return. Defaults to return all.
            format (ExternalDataSourceFormat | None): Only return data sources of this format ("one_lake" or "snowflake"). Defaults to all formats.
            data_domain_external_ids (str | Sequence[str] | None): Only return data sources in these data domains. "UNGOVERNED" is the default data domain. An empty list means no filter. Requires data domains to be enabled for the project.

        Yields:
            ExternalDataSource | ExternalDataSourceList: yields ExternalDataSource one by one if chunk_size is not specified, else ExternalDataSourceList objects.
        """  # noqa: DOC404
        self._warning.warn()

        async for item in self._list_generator(  # type: ignore [call-overload]
            list_cls=ExternalDataSourceList,
            resource_cls=ExternalDataSource,
            method="GET",
            chunk_size=chunk_size,
            limit=limit,
            other_params=self._list_params(format, data_domain_external_ids),
        ):
            yield item

    async def list(
        self,
        limit: int | None = DEFAULT_LIMIT_READ,
        format: ExternalDataSourceFormat | None = None,
        data_domain_external_ids: str | Sequence[str] | None = None,
    ) -> ExternalDataSourceList:
        """`List external data sources <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/listExternalDataSources>`_.

        Args:
            limit (int | None): Maximum number of data sources to return. Defaults to 25. Set to -1, float("inf") or None to return all items.
            format (ExternalDataSourceFormat | None): Only return data sources of this format ("one_lake" or "snowflake"). Defaults to all formats.
            data_domain_external_ids (str | Sequence[str] | None): Only return data sources in these data domains. "UNGOVERNED" is the default data domain. An empty list means no filter. Requires data domains to be enabled for the project.

        Returns:
            ExternalDataSourceList: List of external data sources.

        Examples:

            List data sources:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> data_sources = client.transformations.external_data_sources.list(limit=5)

            List only Snowflake data sources:

                >>> snowflake_sources = client.transformations.external_data_sources.list(
                ...     format="snowflake"
                ... )

            List only the data sources in some data domains:

                >>> in_domains = client.transformations.external_data_sources.list(
                ...     data_domain_external_ids=["my-domain", "other-domain"]
                ... )

            List only the data sources in ungoverned domain:

                >>> ungoverned = client.transformations.external_data_sources.list(
                ...     data_domain_external_ids="UNGOVERNED"
                ... )

            Iterate over data sources, one-by-one:

                >>> for data_source in client.transformations.external_data_sources():
                ...     data_source  # do something with the data source

            Iterate over chunks of data sources to reduce memory load:

                >>> for data_source_list in client.transformations.external_data_sources(chunk_size=25):
                ...     data_source_list  # do something with the data sources
        """
        self._warning.warn()
        return await self._list(
            method="GET",
            list_cls=ExternalDataSourceList,
            resource_cls=ExternalDataSource,  # type: ignore[type-abstract]
            limit=limit,
            other_params=self._list_params(format, data_domain_external_ids),
        )

    @overload
    async def retrieve(self, external_id: str, ignore_unknown_ids: bool = False) -> ExternalDataSource | None: ...

    @overload
    async def retrieve(
        self, external_id: SequenceNotStr[str], ignore_unknown_ids: bool = False
    ) -> ExternalDataSourceList: ...

    async def retrieve(
        self, external_id: str | SequenceNotStr[str], ignore_unknown_ids: bool = False
    ) -> ExternalDataSource | ExternalDataSourceList | None:
        """`Retrieve one or more external data sources by external ID <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/getExternalDataSourcesByExternalIds>`_.

        The API accepts at most 100 external IDs per request; larger inputs are split into several requests
        automatically. The external IDs must be unique. A data source you do not have access to is treated as missing.

        Args:
            external_id (str | SequenceNotStr[str]): External ID or list of external IDs of the data source(s).
            ignore_unknown_ids (bool): Ignore external IDs that are not found (or not accessible) rather than raise an exception.

        Returns:
            ExternalDataSource | ExternalDataSourceList | None: If a single external ID is specified: the requested data source, or None if it does not exist. If several external IDs are specified: the requested data sources.

        Examples:

            Retrieve a data source:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.transformations.external_data_sources.retrieve("fabric-lakehouse-prod")

            Retrieve several data sources, skipping unknown external IDs:

                >>> res = client.transformations.external_data_sources.retrieve(
                ...     ["fabric-lakehouse-prod", "snowflake-analytics-prod", "might-not-exist"],
                ...     ignore_unknown_ids=True,
                ... )
        """
        self._retrieve_warning.warn()
        return await self._retrieve_multiple(
            list_cls=ExternalDataSourceList,
            resource_cls=ExternalDataSource,  # type: ignore[type-abstract]
            identifiers=IdentifierSequence.load(external_ids=external_id),
            ignore_unknown_ids=ignore_unknown_ids,
        )

    @overload
    async def create(self, data_source: ExternalDataSourceWrite) -> ExternalDataSource: ...

    @overload
    async def create(self, data_source: Sequence[ExternalDataSourceWrite]) -> ExternalDataSourceList: ...

    async def create(
        self, data_source: ExternalDataSourceWrite | Sequence[ExternalDataSourceWrite]
    ) -> ExternalDataSource | ExternalDataSourceList:
        """`Create external data sources <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/createExternalDataSources>`_.

        Both OneLake and Snowflake data sources can be created, also in the same call. For Snowflake, the client sends
        no keys: the server generates the key pair and only the public key is returned, which you must register with
        the Snowflake user. ``expiry_time`` is required for Snowflake and not allowed for OneLake.

        To create a data source in a data domain, set ``data_domain_external_id`` instead of ``data_set_id``. This requires
        data domains to be enabled for the project and WRITE access to the data domain.

        Fails with a 409 if any external ID in the request already exists for the project; no items
        are created in that case. To modify an existing data source, delete it and create a replacement.

        Args:
            data_source (ExternalDataSourceWrite | Sequence[ExternalDataSourceWrite]): The data source(s) to create.

        Returns:
            ExternalDataSource | ExternalDataSourceList: The created data source(s).

        Raises:
            CogniteDuplicatedError: If an external ID in the request already exists for the project.

        Examples:

            Register a Fabric OneLake data source:

                >>> import os
                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.transformations.externaldata import (
                ...     OneLakeCredentialsWrite,
                ...     OneLakeExternalDataSourceWrite,
                ...     OneLakeLocationDescription,
                ...     OneLakeSettingsWrite,
                ... )
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> data_source = OneLakeExternalDataSourceWrite(
                ...     external_id="fabric-lakehouse-prod",
                ...     name="Production lakehouse",
                ...     data_set_id=123456,
                ...     settings=OneLakeSettingsWrite(
                ...         credentials=OneLakeCredentialsWrite(
                ...             client_id="<azure-app-id>",
                ...             tenant_id="<azure-tenant-uuid>",
                ...             client_secret=os.environ["ONELAKE_CLIENT_SECRET"],
                ...         ),
                ...         location_description=OneLakeLocationDescription(
                ...             workspace_id="<fabric-workspace-guid>",
                ...             container_id="<fabric-lakehouse-guid>",
                ...         ),
                ...     ),
                ... )
                >>> res = client.transformations.external_data_sources.create(data_source)

            Register a Snowflake data source, valid for 30 days:

                >>> from cognite.client.data_classes.transformations.externaldata import (
                ...     SnowflakeCredentialsWrite,
                ...     SnowflakeExternalDataSourceWrite,
                ...     SnowflakeLocationDescription,
                ...     SnowflakeSettingsWrite,
                ... )
                >>> from cognite.client.utils._time import timestamp_to_ms
                >>> snowflake_source = SnowflakeExternalDataSourceWrite(
                ...     external_id="snowflake-analytics-prod",
                ...     expiry_time=timestamp_to_ms("30d-ahead"),
                ...     settings=SnowflakeSettingsWrite(
                ...         credentials=SnowflakeCredentialsWrite(
                ...             account_identifier="org-account",
                ...             user_name="COGNITE_SVC",
                ...             role_name="COGNITE_READER",
                ...         ),
                ...         location_description=SnowflakeLocationDescription(
                ...             warehouse_name="COMPUTE_WH"
                ...         ),
                ...     ),
                ... )
                >>> created = client.transformations.external_data_sources.create(snowflake_source)
                >>> public_key = (
                ...     created.settings.credentials.public_key
                ... )  # register with the Snowflake user
        """
        self._warning.warn()
        return await self._create_multiple(
            items=data_source,  # type: ignore[arg-type]
            list_cls=ExternalDataSourceList,
            resource_cls=ExternalDataSource,  # type: ignore[type-abstract]
            input_resource_cls=ExternalDataSourceWrite,
        )

    async def delete(self, external_id: str | SequenceNotStr[str]) -> None:
        """`Delete external data sources <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/deleteExternalDataSources>`_.

        Transformations that still reference a deleted data source fail when they next run.

        Args:
            external_id (str | SequenceNotStr[str]): External ID or list of external IDs of the data source(s) to delete. Unknown external IDs are not silently ignored; the endpoint does not support an ignore-unknown-ids option.

        Examples:

            Delete data sources by external ID:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> client.transformations.external_data_sources.delete(
                ...     ["fabric-lakehouse-prod", "fabric-lakehouse-staging"]
                ... )
        """
        self._warning.warn()
        await self._delete_multiple(
            identifiers=IdentifierSequence.load(external_ids=external_id),
            wrap_ids=True,
        )

    @overload
    async def rotate_keys(self, rotation: ExternalDataSourceRotateKeys) -> ExternalDataSourceRotatedKeys: ...

    @overload
    async def rotate_keys(
        self, rotation: Sequence[ExternalDataSourceRotateKeys]
    ) -> ExternalDataSourceRotatedKeysList: ...

    async def rotate_keys(
        self, rotation: ExternalDataSourceRotateKeys | Sequence[ExternalDataSourceRotateKeys]
    ) -> ExternalDataSourceRotatedKeys | ExternalDataSourceRotatedKeysList:
        """`Rotate the keys of Snowflake external data sources <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/rotateExternalDataSourceKeys>`_.

        The server generates a new key pair for each data source and returns the new public key, which you must
        register with the Snowflake user. Only Snowflake data sources support this. The operation is atomic: if any
        item fails, no keys are rotated. At most 10 data sources can be rotated per call, with unique external IDs.

        Args:
            rotation (ExternalDataSourceRotateKeys | Sequence[ExternalDataSourceRotateKeys]): The rotation(s) to perform. Each ``expiry_time`` must be in the future and at most one year from now.

        Returns:
            ExternalDataSourceRotatedKeys | ExternalDataSourceRotatedKeysList: The new public key and expiry time of each rotated data source.

        Raises:
            ValueError: If more than 10 rotations are passed.

        Examples:

            Rotate the keys of a Snowflake data source, valid for 30 days:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.transformations.externaldata import (
                ...     ExternalDataSourceRotateKeys,
                ... )
                >>> from cognite.client.utils._time import timestamp_to_ms
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> expiry_time = timestamp_to_ms("30d-ahead")
                >>> res = client.transformations.external_data_sources.rotate_keys(
                ...     ExternalDataSourceRotateKeys("snowflake-analytics-prod", expiry_time)
                ... )
                >>> new_public_key = res.public_key
        """
        self._rotate_keys_warning.warn()
        items = [rotation] if isinstance(rotation, ExternalDataSourceRotateKeys) else list(rotation)
        if not items:
            return ExternalDataSourceRotatedKeysList([])
        if len(items) > self._ROTATE_KEYS_LIMIT:
            raise ValueError(
                f"At most {self._ROTATE_KEYS_LIMIT} data sources can be rotated per call (the operation is atomic "
                f"and cannot be split), got {len(items)}"
            )
        res = await self._post(
            url_path=self._RESOURCE_PATH + "/rotatekeys",
            json={"items": [item.dump(camel_case=True) for item in items]},
            semaphore=self._get_semaphore("write"),
        )
        rotated = ExternalDataSourceRotatedKeysList._load(res.json()["items"])
        return rotated[0] if isinstance(rotation, ExternalDataSourceRotateKeys) else rotated

    async def verify_usability(self, external_id: str) -> ExternalDataSourceUsability:
        """`Verify external data source usability <https://api-docs.cognite.com/20230101-beta/tag/Transformation-External-Data-Sources/operation/verifyExternalDataSourceUsability>`_.

        Args:
            external_id (str): External ID of the data source to check.

        Returns:
            ExternalDataSourceUsability: The usability status, holding the latest usable version of the data source. The version is not set if the data source is missing or inaccessible.

        Examples:

            Check a data source before running a transformation that reads from it:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> usability = client.transformations.external_data_sources.verify_usability(
                ...     "fabric-lakehouse-prod"
                ... )
                >>> usability.is_usable
        """
        self._warning.warn()
        res = await self._post(
            url_path=self._RESOURCE_PATH + "/usability",
            json={"externalId": external_id},
            semaphore=self._get_semaphore("read"),
        )
        return ExternalDataSourceUsability._load(res.json())
