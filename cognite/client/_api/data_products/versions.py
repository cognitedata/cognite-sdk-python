from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, overload

from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.data_products import (
    DataProductVersion,
    DataProductVersionList,
    DataProductVersionUpdate,
    DataProductVersionWrite,
)
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._identifier import DataProductVersionIdentifier, DataProductVersionIdentifierSequence
from cognite.client.utils._url import interpolate_and_url_encode
from cognite.client.utils.useful_types import SequenceNotStr

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient
    from cognite.client.config import ClientConfig


class DataProductVersionsAPI(APIClient):
    _RESOURCE_PATH = "/dataproducts/{}/versions"

    def __init__(self, config: ClientConfig, api_version: str | None, cognite_client: AsyncCogniteClient) -> None:
        super().__init__(config, api_version, cognite_client)
        self._warning = FeaturePreviewWarning(
            api_maturity="General Availability", sdk_maturity="alpha", feature_name="Data Products"
        )
        self._CREATE_LIMIT = 1
        self._UPDATE_LIMIT = 1
        self._DELETE_LIMIT = 10
        self._LIST_LIMIT = 10

    def _path(self, data_product_external_id: str) -> str:
        return interpolate_and_url_encode(self._RESOURCE_PATH, data_product_external_id)

    @overload
    def __call__(
        self, data_product_external_id: str, chunk_size: None = None, limit: int | None = None
    ) -> AsyncIterator[DataProductVersion]: ...

    @overload
    def __call__(
        self, data_product_external_id: str, chunk_size: int, limit: int | None = None
    ) -> AsyncIterator[DataProductVersionList]: ...

    async def __call__(
        self, data_product_external_id: str, chunk_size: int | None = None, limit: int | None = None
    ) -> AsyncIterator[DataProductVersion] | AsyncIterator[DataProductVersionList]:
        """Iterate over the versions of a data product

        Args:
            data_product_external_id (str): External ID of the data product.
            chunk_size (int | None): Number of versions to return in each chunk. Defaults to yielding one version at a time.
            limit (int | None): Maximum number of versions to return. Defaults to returning all items.

        Yields:
            DataProductVersion | DataProductVersionList: yields DataProductVersion one by one if chunk_size is not specified, else DataProductVersionList objects.
        """  # noqa: DOC404
        self._warning.warn()
        async for item in self._list_generator(
            list_cls=DataProductVersionList,
            resource_cls=DataProductVersion,
            method="GET",
            resource_path=self._path(data_product_external_id),
            chunk_size=chunk_size,
            limit=limit,
        ):
            yield item

    @overload
    async def create(self, data_product_external_id: str, item: DataProductVersionWrite) -> DataProductVersion: ...

    @overload
    async def create(
        self, data_product_external_id: str, item: Sequence[DataProductVersionWrite]
    ) -> DataProductVersionList: ...

    async def create(
        self, data_product_external_id: str, item: DataProductVersionWrite | Sequence[DataProductVersionWrite]
    ) -> DataProductVersion | DataProductVersionList:
        """`Create one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProductVersion>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            item (DataProductVersionWrite | Sequence[DataProductVersionWrite]): Version(s) to create.

        Returns:
            DataProductVersion | DataProductVersionList: The created version(s).

        Examples:

            Create the first version of a data product, with a single view:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> from cognite.client.data_classes.data_products import (
                ...     DataProductVersionWrite,
                ...     DataProductTerms,
                ... )
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> to_create = DataProductVersionWrite(
                ...     version="1.0.0",
                ...     views=[ViewId("my_data_product", "Pump", "v1")],
                ...     terms=DataProductTerms(usage="Internal use only"),
                ... )
                >>> res = client.data_products.versions.create("my_data_product", to_create)
        """
        self._warning.warn()
        return await self._create_multiple(
            list_cls=DataProductVersionList,
            resource_cls=DataProductVersion,
            items=item,
            input_resource_cls=DataProductVersionWrite,
            resource_path=self._path(data_product_external_id),
        )

    async def list(
        self, data_product_external_id: str, limit: int | None = DEFAULT_LIMIT_READ
    ) -> DataProductVersionList:
        """`List the versions of a data product <https://api-docs.cognite.com/20230101/tag/Data-products/operation/listDataProductVersions>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            limit (int | None): Maximum number of versions to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            DataProductVersionList: The versions of the data product.

        Examples:

            List all versions of a data product:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.data_products.versions.list("my_data_product", limit=None)

            Iterate over the versions of a data product, one-by-one:

                >>> for version in client.data_products.versions("my_data_product"):
                ...     version  # do something with the version
        """
        self._warning.warn()
        return await self._list(
            list_cls=DataProductVersionList,
            resource_cls=DataProductVersion,
            method="GET",
            resource_path=self._path(data_product_external_id),
            limit=limit,
        )

    async def retrieve(self, data_product_external_id: str, version: str) -> DataProductVersion | None:
        """`Retrieve a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/getDataProductVersion>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            version (str): The semantic version to retrieve, e.g. "1.0.0".

        Returns:
            DataProductVersion | None: The requested version, or None if it does not exist.

        Examples:

            Retrieve a specific version of a data product:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.data_products.versions.retrieve("my_data_product", "1.0.0")
        """
        self._warning.warn()
        return await self._retrieve(
            identifier=DataProductVersionIdentifier(version),
            cls=DataProductVersion,
            resource_path=self._path(data_product_external_id),
        )

    @overload
    async def update(self, data_product_external_id: str, item: DataProductVersionUpdate) -> DataProductVersion: ...

    @overload
    async def update(
        self, data_product_external_id: str, item: Sequence[DataProductVersionUpdate]
    ) -> DataProductVersionList: ...

    async def update(
        self, data_product_external_id: str, item: DataProductVersionUpdate | Sequence[DataProductVersionUpdate]
    ) -> DataProductVersion | DataProductVersionList:
        """`Update one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProductVersion>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            item (DataProductVersionUpdate | Sequence[DataProductVersionUpdate]): The changes to apply.

        Returns:
            DataProductVersion | DataProductVersionList: The updated version(s).

        Examples:

            Publish a version and add a view to it:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> from cognite.client.data_classes.data_products import DataProductVersionUpdate
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> update = (
                ...     DataProductVersionUpdate("1.0.0")
                ...     .status.set("published")
                ...     .views.add([ViewId("my_data_product", "Valve", "v1")])
                ... )
                >>> res = client.data_products.versions.update("my_data_product", update)
        """
        self._warning.warn()
        return await self._update_multiple(
            list_cls=DataProductVersionList,
            resource_cls=DataProductVersion,
            update_cls=DataProductVersionUpdate,
            items=item,
            resource_path=self._path(data_product_external_id),
            identifier_unwrap_fn=DataProductVersionIdentifierSequence.unwrap_identifier,
        )

    async def delete(self, data_product_external_id: str, version: str | SequenceNotStr[str]) -> None:
        """`Delete one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/deleteDataProductVersions>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            version (str | SequenceNotStr[str]): The semantic version(s) to delete.

        Examples:

            Delete a version of a data product:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> client.data_products.versions.delete("my_data_product", "1.0.0")
        """
        self._warning.warn()
        await self._delete_multiple(
            identifiers=DataProductVersionIdentifierSequence.load(version),
            wrap_ids=True,
            resource_path=self._path(data_product_external_id),
        )
