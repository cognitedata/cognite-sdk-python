"""
===============================================================================
This file is auto-generated from the Async API modules, - do not edit manually!
===============================================================================
"""

from __future__ import annotations

from cognite.client import AsyncCogniteClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client._sync_api_client import SyncAPIClient
from cognite.client.data_classes.data_products import (
    DataProductVersion,
    DataProductVersionList,
    DataProductVersionUpdate,
    DataProductVersionWrite,
)
from cognite.client.utils._async_helpers import run_sync
from cognite.client.utils.useful_types import SequenceNotStr


class SyncDataProductVersionsAPI(SyncAPIClient):
    """Auto-generated, do not modify manually."""

    def __init__(self, async_client: AsyncCogniteClient) -> None:
        self.__async_client = async_client

    def create(self, data_product_external_id: str, version: DataProductVersionWrite) -> DataProductVersion:
        """
        `Create a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProductVersion>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            version (DataProductVersionWrite): The version to create.

        Returns:
            DataProductVersion: The created version.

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
                >>> version = DataProductVersionWrite(
                ...     version="1.0.0",
                ...     views=[ViewId("my_data_product", "Pump", "v1")],
                ...     terms=DataProductTerms(usage="Internal use only"),
                ... )
                >>> res = client.data_products.versions.create("my_data_product", version)
        """
        return run_sync(
            self.__async_client.data_products.versions.create(
                data_product_external_id=data_product_external_id, version=version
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

    def update(self, data_product_external_id: str, update: DataProductVersionUpdate) -> DataProductVersion:
        """
        `Update a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProductVersion>`_.

        Args:
            data_product_external_id (str): External ID of the data product.
            update (DataProductVersionUpdate): The changes to apply.

        Returns:
            DataProductVersion: The updated version.

        Examples:

            Publish a version and add a view to it:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> from cognite.client.data_classes.data_products import DataProductVersionUpdate
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> update = (
                ...     DataProductVersionUpdate("1.0.0")
                ...     .status("published")
                ...     .add_views([ViewId("my_data_product", "Valve", "v1")])
                ... )
                >>> res = client.data_products.versions.update("my_data_product", update)
        """
        return run_sync(
            self.__async_client.data_products.versions.update(
                data_product_external_id=data_product_external_id, update=update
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
