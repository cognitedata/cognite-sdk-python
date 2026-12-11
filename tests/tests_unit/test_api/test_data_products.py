from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from cognite.client.data_classes.data_modeling import ViewId
from cognite.client.data_classes.data_products import (
    DataProductVersionUpdate,
    DataProductVersionWrite,
    DataProductWrite,
    InstanceScope,
)
from cognite.client.exceptions import CogniteAPIError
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
VERSION = {
    "version": "1.0.0",
    "views": [{"space": "my_product", "externalId": "Pump", "version": "v1"}],
    "status": "draft",
    "terms": {},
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


@pytest.mark.parametrize(
    "method, args, http_method, path, response, expected_bodies",
    [
        pytest.param(
            "create",
            (DataProductVersionWrite("1.0.0", views=[ViewId("my_product", "Pump", "v1")]),),
            "POST",
            "",
            {"items": [VERSION]},
            [{"items": [{"version": "1.0.0", "views": VERSION["views"]}]}],
            id="create",
        ),
        pytest.param(
            "update",
            (DataProductVersionUpdate("1.0.0").status.set("published"),),
            "POST",
            "/update",
            {"items": [VERSION]},
            [{"items": [{"version": "1.0.0", "update": {"status": {"set": "published"}}}]}],
            id="update",
        ),
        pytest.param(
            "delete",
            ([f"1.0.{i}" for i in range(12)],),
            "POST",
            "/delete",
            {},
            [
                {"items": [{"version": f"1.0.{i}"} for i in range(10)]},
                {"items": [{"version": f"1.0.{i}"} for i in range(10, 12)]},
            ],
            id="delete in chunks of 10",
        ),
    ],
)
def test_versions(
    method: str,
    args: tuple,
    http_method: str,
    path: str,
    response: dict[str, Any],
    expected_bodies: list[dict[str, Any]],
    cognite_client: CogniteClient,
    async_client: AsyncCogniteClient,
    httpx2_mock: HTTPXMock,
) -> None:
    # The data product external ID is URL encoded in the path:
    url = get_url(async_client.data_products) + "/dataproducts/my%2Fproduct/versions" + path
    httpx2_mock.add_response(method=http_method, url=url, json=response, is_reusable=True)

    getattr(cognite_client.data_products.versions, method)("my/product", *args)

    assert [jsgz_load(request.content) for request in httpx2_mock.get_requests()] == expected_bodies


def test_retrieve_missing_version_returns_none(
    cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
) -> None:
    httpx2_mock.add_response(
        method="GET",
        url=get_url(async_client.data_products) + "/dataproducts/my_product/versions/9.9.9",
        status_code=404,
        json={"error": {"code": 404, "message": "Not found"}},
    )
    assert cognite_client.data_products.versions.retrieve("my_product", "9.9.9") is None


def test_failed_version_update_reports_version(
    cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
) -> None:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.data_products) + "/dataproducts/my_product/versions/update",
        status_code=400,
        json={"error": {"code": 400, "message": "Invalid"}},
    )
    with pytest.raises(CogniteAPIError) as err:
        cognite_client.data_products.versions.update(
            "my_product", DataProductVersionUpdate("1.0.0").status.set("published")
        )
    assert err.value.failed == ["1.0.0"]
