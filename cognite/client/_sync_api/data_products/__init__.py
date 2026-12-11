"""
===============================================================================
This file is auto-generated from the Async API modules, - do not edit manually!
===============================================================================
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Literal, overload

from cognite.client import AsyncCogniteClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client._sync_api.data_products.versions import SyncDataProductVersionsAPI
from cognite.client._sync_api_client import SyncAPIClient
from cognite.client.data_classes.data_products import DataProduct, DataProductList, DataProductUpdate, DataProductWrite
from cognite.client.utils._async_helpers import SyncIterator, run_sync
from cognite.client.utils.useful_types import SequenceNotStr


class SyncDataProductsAPI(SyncAPIClient):
    """Auto-generated, do not modify manually."""

    def __init__(self, async_client: AsyncCogniteClient) -> None:
        self.__async_client = async_client
        self.versions = SyncDataProductVersionsAPI(async_client)

    @overload
    def __call__(self, chunk_size: None = None, limit: int | None = None) -> Iterator[DataProduct]: ...

    @overload
    def __call__(self, chunk_size: int, limit: int | None = None) -> Iterator[DataProductList]: ...

    def __call__(
        self, chunk_size: int | None = None, limit: int | None = None
    ) -> Iterator[DataProduct] | Iterator[DataProductList]:
        """
        Iterate over data products

        Args:
            chunk_size (int | None): Number of data products to return in each chunk. Defaults to yielding one data product at a time.
            limit (int | None): Maximum number of data products to return. Defaults to returning all items.

        Yields:
            DataProduct | DataProductList: yields DataProduct one by one if chunk_size is not specified, else DataProductList objects.
        """  # noqa: DOC404
        yield from SyncIterator(self.__async_client.data_products(chunk_size=chunk_size, limit=limit))  # type: ignore [misc]

    def list(self, limit: int | None = DEFAULT_LIMIT_READ) -> DataProductList:
        """
        `List data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/listDataProducts>`_.

        Args:
            limit (int | None): Maximum number of data products to return. Defaults to 25. Set to -1, float("inf") or None to return all items.

        Returns:
            DataProductList: List of data products.

        Examples:

            List data products:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.data_products.list(limit=None)

            Iterate over data products, one-by-one:

                >>> for data_product in client.data_products():
                ...     data_product  # do something with the data product
        """
        return run_sync(self.__async_client.data_products.list(limit=limit))

    @overload
    def retrieve(self, external_id: str) -> DataProduct | None: ...

    @overload
    def retrieve(self, external_id: SequenceNotStr[str]) -> DataProductList: ...

    def retrieve(self, external_id: str | SequenceNotStr[str]) -> DataProduct | DataProductList | None:
        """
        `Retrieve one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/getDataProductsByIds>`_.

        Args:
            external_id (str | SequenceNotStr[str]): External ID or list of external IDs.

        Returns:
            DataProduct | DataProductList | None: The requested data product(s). None if a single external ID is given and it does not exist.

        Examples:

            Retrieve a data product:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> res = client.data_products.retrieve("my_data_product")

            Retrieve multiple data products:

                >>> res = client.data_products.retrieve(["data_prod", "other_dp"])
        """
        return run_sync(self.__async_client.data_products.retrieve(external_id=external_id))

    @overload
    def create(self, item: DataProductWrite) -> DataProduct: ...

    @overload
    def create(self, item: Sequence[DataProductWrite]) -> DataProductList: ...

    def create(self, item: DataProductWrite | Sequence[DataProductWrite]) -> DataProduct | DataProductList:
        """
        `Create one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProduct>`_.

        Args:
            item (DataProductWrite | Sequence[DataProductWrite]): Data product(s) to create.

        Returns:
            DataProduct | DataProductList: The created data product(s).

        Examples:

            Create a data product whose views may read instances from two spaces:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.data_modeling import ViewId
                >>> from cognite.client.data_classes.data_products import DataProductWrite, InstanceScope
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> data_product = DataProductWrite(
                ...     external_id="my_data_product",
                ...     name="My data product",
                ...     tags=["maintenance"],
                ...     instance_scope=[
                ...         InstanceScope(ViewId("my_data_product", "Pump"), read=["site_a", "site_b"])
                ...     ],
                ... )
                >>> res = client.data_products.create(data_product)
        """
        return run_sync(self.__async_client.data_products.create(item=item))

    @overload
    def update(
        self,
        item: DataProduct | DataProductWrite | DataProductUpdate,
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProduct: ...

    @overload
    def update(
        self,
        item: Sequence[DataProduct | DataProductWrite | DataProductUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProductList: ...

    def update(
        self,
        item: DataProduct
        | DataProductWrite
        | DataProductUpdate
        | Sequence[DataProduct | DataProductWrite | DataProductUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProduct | DataProductList:
        """
        `Update one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProduct>`_.

        Args:
            item (DataProduct | DataProductWrite | DataProductUpdate | Sequence[DataProduct | DataProductWrite | DataProductUpdate]): Data product(s) to update.
            mode (Literal['replace_ignore_null', 'patch', 'replace']): How to update data when a non-update object is given (DataProduct or -Write). If you use 'replace_ignore_null', only the fields you have set will be used to replace existing (default). Using 'replace' will additionally clear all the fields that are not specified by you. Last option, 'patch', will update only the fields you have set and for container-like fields such as tags, add the values to the existing. For more details, see :ref:`appendix-update`.

        Returns:
            DataProduct | DataProductList: The updated data product(s).

        Examples:

            Mark a data product as governed and add a tag:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> from cognite.client.data_classes.data_products import DataProductUpdate
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> update = (
                ...     DataProductUpdate("my_data_product")
                ...     .is_governed.set(True)
                ...     .tags.add(["certified"])
                ... )
                >>> res = client.data_products.update(update)
        """
        return run_sync(self.__async_client.data_products.update(item=item, mode=mode))

    def delete(self, external_id: str | SequenceNotStr[str]) -> None:
        """
        `Delete one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/deleteDataProduct>`_.

        Note:
            A data product can not be deleted while it has versions.

        Args:
            external_id (str | SequenceNotStr[str]): External ID or list of external IDs.

        Examples:

            Delete a data product, after deleting its versions:

                >>> from cognite.client import CogniteClient, AsyncCogniteClient
                >>> client = CogniteClient()
                >>> # async_client = AsyncCogniteClient()  # another option
                >>> versions = client.data_products.versions.list("my_data_product", limit=None)
                >>> client.data_products.versions.delete(
                ...     "my_data_product", [v.version for v in versions]
                ... )
                >>> client.data_products.delete("my_data_product")
        """
        return run_sync(self.__async_client.data_products.delete(external_id=external_id))
