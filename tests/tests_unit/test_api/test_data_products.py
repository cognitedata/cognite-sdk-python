from __future__ import annotations

from typing import TYPE_CHECKING

from cognite.client.data_classes.data_modeling import ViewId
from cognite.client.data_classes.data_products import DataProductWrite, InstanceScope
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
    write = DataProductWrite(
        "my/product",
        name="My product",
        tags=["b"],
        instance_scope=[InstanceScope(ViewId("my_product", "Pump"), read=["site_a"])],
    )
    cognite_client.data_products.update(write, mode="patch")

    assert jsgz_load(httpx2_mock.get_requests()[0].content)["items"] == [
        {
            "externalId": "my/product",
            "update": {
                "name": {"set": "My product"},
                "tags": {"add": ["b"]},
                # Instance scope is always replaced, never added to:
                "instanceScope": {
                    "set": [
                        {"source": {"type": "view", "space": "my_product", "externalId": "Pump"}, "read": ["site_a"]}
                    ]
                },
            },
        }
    ]
