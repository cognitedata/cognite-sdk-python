from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal, Self, TypeAlias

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

DataProductVersionStatus: TypeAlias = Literal["draft", "published", "deprecated"]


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


@dataclass
class RuleSetVersionReference(CogniteResource):
    """A reference to a version of a rule set.

    Args:
        external_id (str): Rule set external identifier.
        version (str): The semantic version of the rule set.
    """

    external_id: str
    version: str

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(external_id=resource["externalId"], version=resource["version"])


class RuleSetVersionReferenceList(CogniteResourceList[RuleSetVersionReference]):
    _RESOURCE = RuleSetVersionReference


@dataclass
class DataProductQuality(CogniteResource):
    """Data quality rules applied to a data product version.

    Args:
        rules (Sequence[RuleSetVersionReference] | None): References to the rule set versions applied to the data product version.
    """

    rules: Sequence[RuleSetVersionReference] | None = None

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(rules=RuleSetVersionReferenceList._load_if(resource.get("rules")))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        if self.rules is None:
            return {}
        return {"rules": [rule.dump(camel_case) for rule in self.rules]}


@dataclass
class DataProductTerms(CogniteResource):
    """Terms and conditions for using a data product version. The texts are interpreted as markdown.

    Args:
        usage (str | None): Permitted usage terms and conditions.
        limitations (str | None): Usage limitations and restrictions.
    """

    usage: str | None = None
    limitations: str | None = None

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(usage=resource.get("usage"), limitations=resource.get("limitations"))


class DataProductVersionWrite(WriteableCogniteResource["DataProductVersionWrite"]):
    """A version of a data product, referencing a collection of data modeling views. View references can be added
    later, but not removed or modified. This is the write/request format of the data product version.

    Args:
        version (str): The semantic version of this data product version, e.g. "1.0.0".
        views (Sequence[ViewId]): The views (with versions) of this data product version. They must be in the schema space of the data product.
        quality (DataProductQuality | None): Data quality rules applied to this data product version.
        status (DataProductVersionStatus | None): The status of this data product version. Defaults to "draft".
        description (str | None): A detailed description of this version, interpreted as markdown.
        terms (DataProductTerms | None): Terms and conditions for using this data product version.
    """

    def __init__(
        self,
        version: str,
        views: Sequence[ViewId],
        quality: DataProductQuality | None = None,
        status: DataProductVersionStatus | None = None,
        description: str | None = None,
        terms: DataProductTerms | None = None,
    ) -> None:
        self.version = version
        self.views = views
        self.quality = quality
        self.status = status
        self.description = description
        self.terms = terms

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            version=resource["version"],
            views=[ViewId.load(view) for view in resource["views"]],
            quality=DataProductQuality._load_if(resource.get("quality")),
            status=resource.get("status"),
            description=resource.get("description"),
            terms=DataProductTerms._load_if(resource.get("terms")),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["views"] = [view.dump(camel_case, include_type=False) for view in self.views]
        if self.quality is not None:
            output["quality"] = self.quality.dump(camel_case)
        if self.terms is not None:
            output["terms"] = self.terms.dump(camel_case)
        return output

    def as_write(self) -> DataProductVersionWrite:
        return self


class DataProductVersion(WriteableCogniteResource["DataProductVersionWrite"]):
    """A version of a data product, referencing a collection of data modeling views.
    This is the read/response format of the data product version.

    Args:
        version (str): The semantic version of this data product version.
        views (Sequence[ViewId]): The views (with versions) of this data product version.
        status (DataProductVersionStatus): The status of this data product version.
        terms (DataProductTerms): Terms and conditions for using this data product version.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        quality (DataProductQuality | None): Data quality rules applied to this data product version.
        description (str | None): A detailed description of this version, interpreted as markdown.
    """

    def __init__(
        self,
        version: str,
        views: Sequence[ViewId],
        status: DataProductVersionStatus,
        terms: DataProductTerms,
        created_time: int,
        last_updated_time: int,
        quality: DataProductQuality | None = None,
        description: str | None = None,
    ) -> None:
        self.version = version
        self.views = views
        self.status = status
        self.terms = terms
        self.created_time = created_time
        self.last_updated_time = last_updated_time
        self.quality = quality
        self.description = description

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            version=resource["version"],
            views=[ViewId.load(view) for view in resource["views"]],
            status=resource["status"],
            terms=DataProductTerms._load(resource["terms"]),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            quality=DataProductQuality._load_if(resource.get("quality")),
            description=resource.get("description"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["views"] = [view.dump(camel_case, include_type=False) for view in self.views]
        output["terms"] = self.terms.dump(camel_case)
        if self.quality is not None:
            output["quality"] = self.quality.dump(camel_case)
        return output

    def as_write(self) -> DataProductVersionWrite:
        return DataProductVersionWrite(
            version=self.version,
            views=self.views,
            quality=self.quality,
            status=self.status,
            description=self.description,
            terms=self.terms,
        )


class DataProductVersionUpdate(CogniteUpdate):
    """Changes to apply to a data product version.

    Args:
        version (str): The semantic version of the data product version to update.
    """

    def __init__(self, version: str) -> None:
        super().__init__()
        self.version = version

    class _StatusUpdate(CognitePrimitiveUpdate):
        def set(self, value: DataProductVersionStatus) -> DataProductVersionUpdate:
            return self._set(value)

    class _PrimitiveUpdate(CognitePrimitiveUpdate):
        def set(self, value: str | None) -> DataProductVersionUpdate:
            return self._set(value)

    class _ViewsUpdate(CogniteListUpdate):
        def add(self, value: Sequence[ViewId]) -> DataProductVersionUpdate:
            return self._add([view.dump(include_type=False) for view in value])

    class _TermUpdate:
        def __init__(self, update_object: DataProductVersionUpdate, name: str) -> None:
            self._update_object = update_object
            self._name = name

        def set(self, value: str | None) -> DataProductVersionUpdate:
            terms = self._update_object._update_object.setdefault("terms", {"modify": {}})
            terms["modify"][self._name] = {"setNull": True} if value is None else {"set": value}
            return self._update_object

    class _TermsUpdate:
        def __init__(self, update_object: DataProductVersionUpdate) -> None:
            self._update_object = update_object

        @property
        def usage(self) -> DataProductVersionUpdate._TermUpdate:
            return DataProductVersionUpdate._TermUpdate(self._update_object, "usage")

        @property
        def limitations(self) -> DataProductVersionUpdate._TermUpdate:
            return DataProductVersionUpdate._TermUpdate(self._update_object, "limitations")

    @property
    def status(self) -> _StatusUpdate:
        return DataProductVersionUpdate._StatusUpdate(self, "status")

    @property
    def description(self) -> _PrimitiveUpdate:
        return DataProductVersionUpdate._PrimitiveUpdate(self, "description")

    @property
    def terms(self) -> _TermsUpdate:
        return DataProductVersionUpdate._TermsUpdate(self)

    @property
    def views(self) -> _ViewsUpdate:
        """Views can only be added, not removed or modified."""
        return DataProductVersionUpdate._ViewsUpdate(self, "views")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("status", is_nullable=False),
            PropertySpec("description", is_nullable=True),
            PropertySpec("terms", is_object=True, is_nullable=False),
            PropertySpec("views", is_list=True),
        ]

    def dump(self, camel_case: Literal[True] = True) -> dict[str, Any]:
        return {"version": self.version, "update": self._update_object}


class DataProductVersionWriteList(CogniteResourceList[DataProductVersionWrite]):
    _RESOURCE = DataProductVersionWrite


class DataProductVersionList(WriteableCogniteResourceList[DataProductVersionWrite, DataProductVersion]):
    _RESOURCE = DataProductVersion

    def as_write(self) -> DataProductVersionWriteList:
        return DataProductVersionWriteList([item.as_write() for item in self.data])
