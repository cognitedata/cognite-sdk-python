from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Self

from cognite.client.data_classes._base import (
    CogniteListUpdate,
    CognitePrimitiveUpdate,
    CogniteResource,
    CogniteResourceList,
    CogniteUpdate,
    ExternalIDTransformerMixin,
    PropertySpec,
    WriteableCogniteResource,
    WriteableCogniteResourceList,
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


class DataProductWrite(WriteableCogniteResource["DataProductWrite"]):
    """A data product is a governance layer around data modeling: a curated set of views with clear ownership,
    metadata and access patterns. This is the write/request format of the data product.

    Args:
        external_id (str): Data product external identifier.
        name (str): Human-readable name of the data product.
        schema_space (str | None): The schema space where the data product's views will be located. The space is created if it doesn't exist. Defaults to the data product's external ID.
        description (str | None): A description of the data product.
        is_governed (bool | None): Whether the data product follows governance policies and standards. Defaults to False.
        tags (str | Sequence[str] | None): One or more distinct tags for categorization and filtering.
        instance_scope (Sequence[InstanceScope] | None): The instances that may be accessed through each view of this data product.
    """

    def __init__(
        self,
        external_id: str,
        name: str,
        schema_space: str | None = None,
        description: str | None = None,
        is_governed: bool | None = None,
        tags: str | Sequence[str] | None = None,
        instance_scope: Sequence[InstanceScope] | None = None,
    ) -> None:
        self.external_id = external_id
        self.name = name
        self.schema_space = schema_space
        self.description = description
        self.is_governed = is_governed
        self.tags = None if tags is None else wrap_single(tags)
        self.instance_scope = instance_scope

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            name=resource["name"],
            schema_space=resource.get("schemaSpace"),
            description=resource.get("description"),
            is_governed=resource.get("isGoverned"),
            tags=resource.get("tags"),
            instance_scope=InstanceScopeList._load_if(resource.get("instanceScope")),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if self.instance_scope is not None:
            output["instanceScope" if camel_case else "instance_scope"] = [
                scope.dump(camel_case) for scope in self.instance_scope
            ]
        return output

    def as_write(self) -> DataProductWrite:
        return self


class DataProduct(WriteableCogniteResource["DataProductWrite"]):
    """A data product is a governance layer around data modeling: a curated set of views with clear ownership,
    metadata and access patterns. This is the read/response format of the data product.

    Args:
        external_id (str): Data product external identifier.
        name (str): Human-readable name of the data product.
        schema_space (str): The schema space where the data product's views are located.
        is_governed (bool): Whether the data product follows governance policies and standards.
        tags (Sequence[str]): A list of distinct tags for categorization and filtering.
        domains (Sequence[str]): External IDs of the data domains this data product is derived from.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        description (str | None): A description of the data product.
        roles (Sequence[str] | None): External IDs of the roles defined for this data product.
        instance_scope (Sequence[InstanceScope] | None): The instances that may be accessed through each view of this data product.
    """

    def __init__(
        self,
        external_id: str,
        name: str,
        schema_space: str,
        is_governed: bool,
        tags: Sequence[str],
        domains: Sequence[str],
        created_time: int,
        last_updated_time: int,
        description: str | None = None,
        roles: Sequence[str] | None = None,
        instance_scope: Sequence[InstanceScope] | None = None,
    ) -> None:
        self.external_id = external_id
        self.name = name
        self.schema_space = schema_space
        self.is_governed = is_governed
        self.tags = tags
        self.domains = domains
        self.created_time = created_time
        self.last_updated_time = last_updated_time
        self.description = description
        self.roles = roles
        self.instance_scope = instance_scope

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            name=resource["name"],
            schema_space=resource["schemaSpace"],
            is_governed=resource["isGoverned"],
            tags=resource["tags"],
            domains=resource["domains"],
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            description=resource.get("description"),
            roles=resource.get("roles"),
            instance_scope=InstanceScopeList._load_if(resource.get("instanceScope")),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["tags"] = list(self.tags)
        if self.instance_scope is not None:
            output["instanceScope" if camel_case else "instance_scope"] = [
                scope.dump(camel_case) for scope in self.instance_scope
            ]
        return output

    def as_write(self) -> DataProductWrite:
        return DataProductWrite(
            external_id=self.external_id,
            name=self.name,
            schema_space=self.schema_space,
            description=self.description,
            is_governed=self.is_governed,
            tags=self.tags,
            instance_scope=self.instance_scope,
        )


class DataProductUpdate(CogniteUpdate):
    """Changes to apply to a data product.

    Args:
        external_id (str): The external ID of the data product to update.
    """

    def __init__(self, external_id: str) -> None:
        super().__init__(external_id=external_id)

    class _PrimitiveUpdate(CognitePrimitiveUpdate):
        def set(self, value: Any) -> DataProductUpdate:
            return self._set(value)

    class _ListUpdate(CogniteListUpdate):
        def set(self, value: str | Sequence[str]) -> DataProductUpdate:
            return self._set(wrap_single(value))

        def add(self, value: str | Sequence[str]) -> DataProductUpdate:
            return self._add(wrap_single(value))

        def remove(self, value: str | Sequence[str]) -> DataProductUpdate:
            return self._remove(wrap_single(value))

    class _InstanceScopeUpdate(CogniteListUpdate):
        def set(self, value: Sequence[InstanceScope]) -> DataProductUpdate:
            return self._set([scope.dump() for scope in value])

    @property
    def name(self) -> _PrimitiveUpdate:
        return DataProductUpdate._PrimitiveUpdate(self, "name")

    @property
    def description(self) -> _PrimitiveUpdate:
        return DataProductUpdate._PrimitiveUpdate(self, "description")

    @property
    def is_governed(self) -> _PrimitiveUpdate:
        return DataProductUpdate._PrimitiveUpdate(self, "isGoverned")

    @property
    def tags(self) -> _ListUpdate:
        return DataProductUpdate._ListUpdate(self, "tags")

    @property
    def instance_scope(self) -> _InstanceScopeUpdate:
        """Replaces the instance scope of all views of the data product. Views left out lose their instance scope."""
        return DataProductUpdate._InstanceScopeUpdate(self, "instanceScope")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("name", is_nullable=False),
            PropertySpec("description", is_nullable=True),
            PropertySpec("is_governed", is_nullable=False),
            PropertySpec("tags", is_list=True),
            # Always replaced, never patched with 'add':
            PropertySpec("instance_scope", is_nullable=False),
        ]


class DataProductWriteList(CogniteResourceList[DataProductWrite], ExternalIDTransformerMixin):
    _RESOURCE = DataProductWrite


class DataProductList(WriteableCogniteResourceList[DataProductWrite, DataProduct], ExternalIDTransformerMixin):
    _RESOURCE = DataProduct

    def as_write(self) -> DataProductWriteList:
        return DataProductWriteList([item.as_write() for item in self.data])
