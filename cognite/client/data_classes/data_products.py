from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Self

from cognite.client.data_classes._base import (
    CogniteResource,
    CogniteResourceList,
)
from cognite.client.data_classes.data_modeling.ids import ViewId
from cognite.client.utils._auxiliary import wrap_single


@dataclass
class InstanceScope(CogniteResource):
    """The instances that may be accessed through a view of a data product, given as the spaces they live in.

    Args:
        source (ViewId): The view this scope applies to. The view version is ignored.
        read (str | Sequence[str]): Space ID(s) whose instances are in scope for read access through this view.
        upsert (str | Sequence[str] | None): Space ID(s) whose instances are in scope for upsert access through this view.
        delete (str | Sequence[str] | None): Space ID(s) whose instances are in scope for delete access through this view.
    """

    source: ViewId
    read: str | Sequence[str]
    upsert: str | Sequence[str] | None = None
    delete: str | Sequence[str] | None = None

    def __post_init__(self) -> None:
        self.read = wrap_single(self.read)
        if self.upsert is not None:
            self.upsert = wrap_single(self.upsert)
        if self.delete is not None:
            self.delete = wrap_single(self.delete)

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        source = resource["source"]
        return cls(
            source=ViewId(source["space"], source["externalId"]),
            read=resource["read"],
            upsert=resource.get("upsert"),
            delete=resource.get("delete"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output: dict[str, Any] = {
            "source": {
                "type": "view",
                "space": self.source.space,
                "externalId" if camel_case else "external_id": self.source.external_id,
            },
            "read": self.read,
        }
        if self.upsert is not None:
            output["upsert"] = self.upsert
        if self.delete is not None:
            output["delete"] = self.delete
        return output


class InstanceScopeList(CogniteResourceList[InstanceScope]):
    _RESOURCE = InstanceScope
