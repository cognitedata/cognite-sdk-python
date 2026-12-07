from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Literal, overload

from cognite.client._api.data_products.versions import DataProductVersionsAPI
from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.data_products import (
    DataProduct,
    DataProductList,
    DataProductUpdate,
    DataProductWrite,
)
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._identifier import IdentifierSequence
from cognite.client.utils.useful_types import SequenceNotStr

if TYPE_CHECKING:
    from cognite.client import AsyncCogniteClient
    from cognite.client.config import ClientConfig


class DataProductsAPI(APIClient):
    _RESOURCE_PATH = "/dataproducts"

    def __init__(self, config: ClientConfig, api_version: str | None, cognite_client: AsyncCogniteClient) -> None:
        super().__init__(config, api_version, cognite_client)
        self.versions = DataProductVersionsAPI(config, api_version, cognite_client)
        self._warning = FeaturePreviewWarning(
            api_maturity="General Availability", sdk_maturity="alpha", feature_name="Data Products"
        )
        self._CREATE_LIMIT = 1
        self._UPDATE_LIMIT = 1
        self._DELETE_LIMIT = 1
        self._RETRIEVE_LIMIT = 100
        self._LIST_LIMIT = 100

    @overload
    def __call__(self, chunk_size: None = None, limit: int | None = None) -> AsyncIterator[DataProduct]: ...

    @overload
    def __call__(self, chunk_size: int, limit: int | None = None) -> AsyncIterator[DataProductList]: ...

    async def __call__(
        self, chunk_size: int | None = None, limit: int | None = None
    ) -> AsyncIterator[DataProduct] | AsyncIterator[DataProductList]:
        """Iterate over data products

        Args:
            chunk_size (int | None): Number of data products to return in each chunk. Defaults to yielding one data product at a time.
            limit (int | None): Maximum number of data products to return. Defaults to returning all items.

        Yields:
            DataProduct | DataProductList: yields DataProduct one by one if chunk_size is not specified, else DataProductList objects.
        """  # noqa: DOC404
        self._warning.warn()
        async for item in self._list_generator(
            list_cls=DataProductList,
            resource_cls=DataProduct,
            method="GET",
            chunk_size=chunk_size,
            limit=limit,
        ):
            yield item

    async def list(self, limit: int | None = DEFAULT_LIMIT_READ) -> DataProductList:
        """`List data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/listDataProducts>`_.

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
        self._warning.warn()
        return await self._list(list_cls=DataProductList, resource_cls=DataProduct, method="GET", limit=limit)

    @overload
    async def retrieve(self, external_id: str) -> DataProduct | None: ...

    @overload
    async def retrieve(self, external_id: SequenceNotStr[str]) -> DataProductList: ...

    async def retrieve(self, external_id: str | SequenceNotStr[str]) -> DataProduct | DataProductList | None:
        """`Retrieve one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/getDataProductsByIds>`_.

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
        self._warning.warn()
        return await self._retrieve_multiple(
            list_cls=DataProductList,
            resource_cls=DataProduct,
            identifiers=IdentifierSequence.load(external_ids=external_id),
        )

    @overload
    async def create(self, item: DataProductWrite) -> DataProduct: ...

    @overload
    async def create(self, item: Sequence[DataProductWrite]) -> DataProductList: ...

    async def create(self, item: DataProductWrite | Sequence[DataProductWrite]) -> DataProduct | DataProductList:
        """`Create one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProduct>`_.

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
        self._warning.warn()
        return await self._create_multiple(
            list_cls=DataProductList,
            resource_cls=DataProduct,
            items=item,
            input_resource_cls=DataProductWrite,
        )

    @overload
    async def update(
        self,
        item: DataProduct | DataProductWrite | DataProductUpdate,
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProduct: ...

    @overload
    async def update(
        self,
        item: Sequence[DataProduct | DataProductWrite | DataProductUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProductList: ...

    async def update(
        self,
        item: DataProduct
        | DataProductWrite
        | DataProductUpdate
        | Sequence[DataProduct | DataProductWrite | DataProductUpdate],
        mode: Literal["replace_ignore_null", "patch", "replace"] = "replace_ignore_null",
    ) -> DataProduct | DataProductList:
        """`Update one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProduct>`_.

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
        self._warning.warn()
        return await self._update_multiple(
            list_cls=DataProductList,
            resource_cls=DataProduct,
            update_cls=DataProductUpdate,
            items=item,
            mode=mode,
        )

    async def delete(self, external_id: str | SequenceNotStr[str]) -> None:
        """`Delete one or more data products <https://api-docs.cognite.com/20230101/tag/Data-products/operation/deleteDataProduct>`_.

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
        self._warning.warn()
        await self._delete_multiple(identifiers=IdentifierSequence.load(external_ids=external_id), wrap_ids=True)
