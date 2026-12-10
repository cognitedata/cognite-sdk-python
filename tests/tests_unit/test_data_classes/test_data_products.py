from __future__ import annotations

from cognite.client.data_classes.data_modeling import ViewId
from cognite.client.data_classes.data_products import DataProductUpdate, DataProductWrite, InstanceScope


def test_single_strings_are_wrapped_in_lists() -> None:
    scope = InstanceScope(ViewId("s", "V"), read="site_a", upsert="site_b")
    write = DataProductWrite("my_product", name="My product", tags="pumps")
    update = DataProductUpdate("my_product").tags.add("pumps")

    assert (scope.read, scope.upsert, scope.delete) == (["site_a"], ["site_b"], None)
    assert write.tags == ["pumps"]
    assert update.dump()["update"]["tags"] == {"add": ["pumps"]}
