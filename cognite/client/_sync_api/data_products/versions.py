"""
===============================================================================
This file is auto-generated from the Async API modules, - do not edit manually!
===============================================================================
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import overload

from cognite.client import AsyncCogniteClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client._sync_api_client import SyncAPIClient
from cognite.client.data_classes.data_products import (
    DataProductVersion,
    DataProductVersionList,
    DataProductVersionUpdate,
    DataProductVersionWrite,
)
from cognite.client.utils._async_helpers import SyncIterator, run_sync
from cognite.client.utils.useful_types import SequenceNotStr


class SyncDataProductVersionsAPI(SyncAPIClient):
    """Auto-generated, do not modify manually."""

    def __init__(self, async_client: AsyncCogniteClient) -> None:
        self.__async_client = async_client

    @overload
    def __call__(
        self, data_product_external_id: str, chunk_size: None = None, limit: int | None = None
    ) -> Iterator[DataProductVersion]: ...

    @overload
    def __call__(
        self, data_product_external_id: str, chunk_size: int, limit: int | None = None
    ) -> Iterator[DataProductVersionList]: ...

    def __call__(
        self, data_product_external_id: str, chunk_size: int | None = None, limit: int | None = None
    ) -> Iterator[DataProductVersion] | Iterator[DataProductVersionList]:
        """
        Iterate over the versions of a data product

        Args:
            data_product_external_id (str): External ID of the data product.
            chunk_size (int | None): Number of versions to return in each chunk. Defaults to yielding one version at a time.
            limit (int | None): Maximum number of versions to return. Defaults to returning all items.

        Yields:
            DataProductVersion | DataProductVersionList: yields DataProductVersion one by one if chunk_size is not specified, else DataProductVersionList objects.
        """  # noqa: DOC404
        yield from SyncIterator(
            self.__async_client.data_products.versions(
                data_product_external_id=data_product_external_id, chunk_size=chunk_size, limit=limit
            )
        )  # type: ignore [misc]

    @overload
    def create(self, data_product_external_id: str, item: DataProductVersionWrite) -> DataProductVersion: ...

    @overload
    def create(
        self, data_product_external_id: str, item: Sequence[DataProductVersionWrite]
    ) -> DataProductVersionList: ...

    def create(
        self, data_product_external_id: str, item: DataProductVersionWrite | Sequence[DataProductVersionWrite]
    ) -> DataProductVersion | DataProductVersionList:
        """
        `Create one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProductVersion>`_.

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
        return run_sync(
            self.__async_client.data_products.versions.create(
                data_product_external_id=data_product_external_id, item=item
            )
        )

    def list(self, data_product_external_id: str, limit: int | None = DEFAULT_LIMIT_READ) -> DataProductVersionList:
        """
        `List the versions of a data product <https://api-docs.cognite.com/20230101/tag/Data-products/operation/listDataProductVersions>`_.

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
        return run_sync(
            self.__async_client.data_products.versions.list(
                data_product_external_id=data_product_external_id, limit=limit
            )
        )

    def retrieve(self, data_product_external_id: str, version: str) -> DataProductVersion | None:
        """
        `Retrieve a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/getDataProductVersion>`_.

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
        return run_sync(
            self.__async_client.data_products.versions.retrieve(
                data_product_external_id=data_product_external_id, version=version
            )
        )

    @overload
    def update(self, data_product_external_id: str, item: DataProductVersionUpdate) -> DataProductVersion: ...

    @overload
    def update(
        self, data_product_external_id: str, item: Sequence[DataProductVersionUpdate]
    ) -> DataProductVersionList: ...

    def update(
        self, data_product_external_id: str, item: DataProductVersionUpdate | Sequence[DataProductVersionUpdate]
    ) -> DataProductVersion | DataProductVersionList:
        """
        `Update one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProductVersion>`_.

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
        return run_sync(
            self.__async_client.data_products.versions.update(
                data_product_external_id=data_product_external_id, item=item
            )
        )

    def delete(self, data_product_external_id: str, version: str | SequenceNotStr[str]) -> None:
        """
        `Delete one or more data product versions <https://api-docs.cognite.com/20230101/tag/Data-products/operation/deleteDataProductVersions>`_.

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
        return run_sync(
            self.__async_client.data_products.versions.delete(
                data_product_external_id=data_product_external_id, version=version
            )
        )
