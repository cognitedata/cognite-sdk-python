from __future__ import annotations

from typing import TYPE_CHECKING

from cognite.client._api_client import APIClient
from cognite.client._constants import DEFAULT_LIMIT_READ
from cognite.client.data_classes.data_products import (
    DataProductVersion,
    DataProductVersionList,
    DataProductVersionUpdate,
    DataProductVersionWrite,
)
from cognite.client.exceptions import CogniteNotFoundError
from cognite.client.utils._experimental import FeaturePreviewWarning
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
        self._LIST_LIMIT = 10
        self._DELETE_LIMIT = 10

    def _path(self, data_product_external_id: str) -> str:
        return interpolate_and_url_encode(self._RESOURCE_PATH, data_product_external_id)

    async def create(self, data_product_external_id: str, version: DataProductVersionWrite) -> DataProductVersion:
        """`Create a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/createDataProductVersion>`_.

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
        self._warning.warn()
        res = await self._post(
            url_path=self._path(data_product_external_id),
            json={"items": [version.dump(camel_case=True)]},
            semaphore=self._get_semaphore("write"),
        )
        return DataProductVersion._load(res.json()["items"][0])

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
        path = interpolate_and_url_encode(self._RESOURCE_PATH + "/{}", data_product_external_id, version)
        try:
            res = await self._get(url_path=path, semaphore=self._get_semaphore("read"))
        except CogniteNotFoundError:
            return None
        return DataProductVersion._load(res.json())

    async def update(self, data_product_external_id: str, update: DataProductVersionUpdate) -> DataProductVersion:
        """`Update a data product version <https://api-docs.cognite.com/20230101/tag/Data-products/operation/updateDataProductVersion>`_.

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
        self._warning.warn()
        res = await self._post(
            url_path=self._path(data_product_external_id) + "/update",
            json={"items": [update.dump()]},
            semaphore=self._get_semaphore("write"),
        )
        return DataProductVersion._load(res.json()["items"][0])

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
        versions = [version] if isinstance(version, str) else list(version)
        for start in range(0, len(versions), self._DELETE_LIMIT):
            await self._post(
                url_path=self._path(data_product_external_id) + "/delete",
                json={"items": [{"version": v} for v in versions[start : start + self._DELETE_LIMIT]]},
                semaphore=self._get_semaphore("delete"),
            )
