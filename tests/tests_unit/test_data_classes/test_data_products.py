from __future__ import annotations

from typing import Any

import pytest

from cognite.client.data_classes.data_modeling import ViewId
from cognite.client.data_classes.data_products import (
    DataProductTerms,
    DataProductUpdate,
    DataProductVersion,
    DataProductVersionList,
    DataProductVersionUpdate,
    DataProductWrite,
    InstanceScope,
)


@pytest.mark.parametrize(
    "update, expected",
    [
        pytest.param(
            DataProductVersionUpdate("1.0.0")
            .status.set("published")
            .description.set(None)
            .views.add([ViewId("s", "V", "v1")]),
            {
                "status": {"set": "published"},
                "description": {"setNull": True},
                "views": {"add": [{"space": "s", "externalId": "V", "version": "v1"}]},
            },
            id="status, clear description and add views",
        ),
        pytest.param(
            DataProductVersionUpdate("1.0.0").terms.usage.set("Internal").terms.limitations.set(None),
            {"terms": {"modify": {"usage": {"set": "Internal"}, "limitations": {"setNull": True}}}},
            id="terms are modified together",
        ),
    ],
)
def test_version_update_dump(update: DataProductVersionUpdate, expected: dict[str, Any]) -> None:
    assert update.dump() == {"version": "1.0.0", "update": expected}


def test_version_update_add_views_twice_raises() -> None:
    update = DataProductVersionUpdate("1.0.0").views.add([ViewId("s", "A", "v1")])
    with pytest.raises(RuntimeError, match="Can not call add twice"):
        update.views.add([ViewId("s", "B", "v1")])


def test_version_list_get_by_version() -> None:
    versions = DataProductVersionList(
        [
            DataProductVersion(
                v, views=[], status="draft", terms=DataProductTerms(), created_time=1, last_updated_time=2
            )
            for v in ("1.0.0", "2.0.0")
        ]
    )
    assert versions.get("2.0.0") is versions[1]
    assert versions.get("3.0.0") is None


def test_single_strings_are_wrapped_in_lists() -> None:
    scope = InstanceScope(ViewId("s", "V"), read="site_a", upsert="site_b")
    write = DataProductWrite("my_product", name="My product", tags="pumps")
    update = DataProductUpdate("my_product").tags.add("pumps")

    assert (scope.read, scope.upsert, scope.delete) == (["site_a"], ["site_b"], None)
    assert write.tags == ["pumps"]
    assert update.dump()["update"]["tags"] == {"add": ["pumps"]}
