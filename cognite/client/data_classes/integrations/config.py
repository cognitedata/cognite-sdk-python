from __future__ import annotations

from abc import ABC
from typing import Any, Self

from cognite.client.data_classes._base import (
    CogniteResource,
    CogniteResourceList,
    ExternalIDTransformerMixin,
    WriteableCogniteResource,
)
from cognite.client.utils._identifier import InstanceId


class ConfigRevisionCore(WriteableCogniteResource["ConfigRevisionWrite"], ABC):
    """A versioned configuration document associated with an integration.

    Every write creates a new, immutable revision rather than overwriting the previous one.

    Args:
        external_id (str): External id of the integration this config revision belongs to.
        config (str): Contents of this configuration revision.
        description (str | None): Short description of this configuration revision.
    """

    def __init__(self, external_id: str, config: str, description: str | None = None) -> None:
        self.external_id = external_id
        self.config = config
        self.description = description


class ConfigRevisionWrite(ConfigRevisionCore):
    """A new configuration revision to create for an integration.

    Args:
        external_id (str): External id of the integration to create the config revision for.
        config (str): Contents of this configuration revision.
        description (str | None): Short description of this configuration revision.
    """

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            config=resource["config"],
            description=resource.get("description"),
        )

    def as_write(self) -> ConfigRevisionWrite:
        return self


class ConfigRevision(ConfigRevisionCore):
    """A single configuration revision for an integration, including its contents.

    Args:
        external_id (str): External id of the integration this config revision belongs to.
        revision (int): The revision number of this config revision.
        config (str): Contents of this configuration revision.
        created_time (int): Time the config revision was created, in milliseconds since epoch.
        last_updated_time (int): Time the config revision was last updated, in milliseconds since epoch.
        description (str | None): Short description of this configuration revision.
    """

    def __init__(
        self,
        external_id: str,
        revision: int,
        config: str,
        created_time: int,
        last_updated_time: int,
        description: str | None = None,
    ) -> None:
        super().__init__(external_id=external_id, config=config, description=description)
        self.revision = revision
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            revision=resource["revision"],
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            config=resource["config"],
            description=resource.get("description"),
        )

    def as_write(self) -> ConfigRevisionWrite:
        """Returns this ConfigRevision as a ConfigRevisionWrite"""
        return ConfigRevisionWrite(external_id=self.external_id, config=self.config, description=self.description)


class ConfigRevisionMetadata(CogniteResource):
    """Metadata about a configuration revision, without the config contents itself.

    Args:
        external_id (str): External id of the integration this config revision belongs to.
        revision (int): The revision number of this config revision.
        created_time (int): Time the config revision was created, in milliseconds since epoch.
        last_updated_time (int): Time the config revision was last updated, in milliseconds since epoch.
        description (str | None): Short description of this configuration revision.
    """

    def __init__(
        self,
        external_id: str,
        revision: int,
        created_time: int,
        last_updated_time: int,
        description: str | None = None,
    ) -> None:
        self.external_id = external_id
        self.revision = revision
        self.created_time = created_time
        self.last_updated_time = last_updated_time
        self.description = description

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            revision=resource["revision"],
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            description=resource.get("description"),
        )


class ConfigRevisionMetadataList(CogniteResourceList[ConfigRevisionMetadata], ExternalIDTransformerMixin):
    _RESOURCE = ConfigRevisionMetadata

    def get(
        self,
        id: int | None = None,
        external_id: str | None = None,
        instance_id: InstanceId | tuple[str, str] | None = None,
        revision: int | None = None,
    ) -> ConfigRevisionMetadata | None:
        """Get a config revision from this list by external id and, optionally, revision number.

        An external id is not unique in this list, as it holds one entry per revision. If `revision` is not given,
        the latest revision for the external id is returned.

        Args:
            id (int | None): Not supported, config revisions have no internal id.
            external_id (str | None): The external id of the integration to get a config revision for.
            instance_id (InstanceId | tuple[str, str] | None): Not supported, config revisions have no instance id.
            revision (int | None): The revision number to get. Defaults to the latest revision for the external id.

        Raises:
            ValueError: If `id` or `instance_id` is given, or if neither `external_id` nor `revision` lookup is possible.

        Returns:
            ConfigRevisionMetadata | None: The requested config revision if present, otherwise None.
        """
        if id is not None or instance_id is not None:
            raise ValueError("Config revisions can only be looked up by 'external_id' (and optionally 'revision').")
        if external_id is None:
            raise ValueError("'external_id' is required to look up a config revision.")
        matches = [
            item
            for item in self.data
            if item.external_id == external_id and (revision is None or item.revision == revision)
        ]
        return max(matches, key=lambda item: item.revision, default=None)
