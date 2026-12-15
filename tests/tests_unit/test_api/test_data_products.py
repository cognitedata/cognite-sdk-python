from __future__ import annotations

from typing import TYPE_CHECKING

from cognite.client.data_classes.data_products import DataProductWrite
from tests.utils import get_url, jsgz_load

if TYPE_CHECKING:
    from pytest_httpx2 import HTTPXMock

    from cognite.client import AsyncCogniteClient, CogniteClient

DATA_PRODUCT = {
    "externalId": "my/product",
    "name": "My product",
    "schemaSpace": "my_product",
    "isGoverned": False,
    "tags": ["a"],
    "domains": [],
    "createdTime": 1,
    "lastUpdatedTime": 2,
}


def test_update_with_write_object_in_patch_mode(
    cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
) -> None:
    httpx2_mock.add_response(
        method="POST", url=get_url(async_client.data_products) + "/dataproducts/update", json={"items": [DATA_PRODUCT]}
    )
    write = DataProductWrite("my/product", name="My product", tags=["b"])
    cognite_client.data_products.update(write, mode="patch")

    assert jsgz_load(httpx2_mock.get_requests()[0].content)["items"] == [
        {
            "externalId": "my/product",
            "update": {
                "name": {"set": "My product"},
                "tags": {"add": ["b"]},
            },
        }
    ]
