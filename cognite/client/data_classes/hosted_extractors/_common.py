from __future__ import annotations

from typing import ClassVar

from typing_extensions import Self

from cognite.client.data_classes._base import (
    CogniteObjectUpdate,
    CognitePrimitiveUpdate,
    CogniteUpdate,
    PropertySpec,
    T_CogniteUpdate,
)


class _NullableStrUpdate(CognitePrimitiveUpdate[T_CogniteUpdate]):
    def set(self, value: str | None) -> T_CogniteUpdate:
        return self._set(value)


class _MetadataUpdate(CogniteObjectUpdate[T_CogniteUpdate]):
    def set(self, value: dict[str, str]) -> T_CogniteUpdate:
        return self._set(value)

    def add(self, value: dict[str, str]) -> T_CogniteUpdate:
        return self._add(value)

    def remove(self, value: list[str]) -> T_CogniteUpdate:
        return self._remove(value)


class _NameDescriptionMetadataUpdate(CogniteUpdate):
    """Update properties shared by all hosted extractor resources (sources, destinations, jobs and mappings)."""

    _COMMON_UPDATE_PROPERTIES: ClassVar[tuple[PropertySpec, ...]] = (
        PropertySpec("name", is_nullable=True),
        PropertySpec("description", is_nullable=True),
        PropertySpec("metadata", is_object=True),
    )

    @property
    def name(self) -> _NullableStrUpdate[Self]:
        return _NullableStrUpdate(self, "name")

    @property
    def description(self) -> _NullableStrUpdate[Self]:
        return _NullableStrUpdate(self, "description")

    @property
    def metadata(self) -> _MetadataUpdate[Self]:
        return _MetadataUpdate(self, "metadata")
