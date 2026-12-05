from __future__ import annotations

import itertools
import warnings
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar, Literal, NoReturn, Self, cast

from cognite.client.data_classes._base import (
    CognitePrimitiveUpdate,
    CogniteResource,
    CogniteResourceList,
    ExternalIDTransformerMixin,
    PropertySpec,
    T_WriteClass,
    UnknownCogniteResource,
    WriteableCogniteResource,
    WriteableCogniteResourceList,
)
from cognite.client.data_classes.hosted_extractors._common import _NameDescriptionMetadataUpdate


class SourceWrite(CogniteResource, ABC):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the write/request format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value. Limits: Maximum length of key is 32, value 512 characters, up to 16 key-value pairs. Maximum size of entire metadata is 4096 bytes.
    """

    _type: ClassVar[str]

    def __init__(
        self,
        external_id: str,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        self.external_id = external_id
        self.name = name
        self.description = description
        self.metadata = metadata

    @classmethod
    @abstractmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        raise NotImplementedError

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        type_ = resource.get("type")
        if type_ is None and hasattr(cls, "_type"):
            type_ = cls._type
        elif type_ is None:
            raise KeyError("type")
        try:
            source_cls = _SOURCE_WRITE_CLASS_BY_TYPE[type_]
        except KeyError:
            raise TypeError(f"Unknown source type: {type_}")
        return cast(Self, source_cls._load_source(resource))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["type"] = self._type
        return output


class Source(WriteableCogniteResource[T_WriteClass], ABC):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the read/response format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type: ClassVar[str]

    def __init__(
        self,
        external_id: str,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        self.external_id = external_id
        self.name = name
        self.description = description
        self.metadata = metadata

    @classmethod
    @abstractmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        raise NotImplementedError

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        type_ = resource.get("type")
        if type_ is None and hasattr(cls, "_type"):
            type_ = cls._type
        elif type_ is None:
            raise KeyError("type")
        source_class = _SOURCE_CLASS_BY_TYPE.get(type_)
        if source_class is None:
            return UnknownCogniteResource(resource)  # type: ignore[return-value]
        return cast(Self, source_class._load_source(resource))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["type"] = self._type
        return output


class SourceUpdate(_NameDescriptionMetadataUpdate, ABC):
    _type: ClassVar[str]

    def __init__(self, external_id: str) -> None:
        super().__init__(external_id=external_id)

    def dump(self, camel_case: Literal[True] = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["type"] = self._type
        return output

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        if item is None or not isinstance(item, SourceWrite):
            return []
        return _SOURCE_UPDATE_BY_TYPE[item._type]._get_update_properties(item)


class SourceWriteList(CogniteResourceList[SourceWrite], ExternalIDTransformerMixin):
    _RESOURCE = SourceWrite


class SourceList(WriteableCogniteResourceList[SourceWrite, Source], ExternalIDTransformerMixin):
    _RESOURCE = Source

    def as_write(self) -> NoReturn:
        raise TypeError(f"{type(self).__name__} cannot be converted to write")


class EventHubSourceWrite(SourceWrite):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the write/request format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        host (str): URL of the event hub consumer endpoint.
        event_hub_name (str): Name of the event hub
        key_name (str | None): Deprecated, use ``authentication`` with ``BasicAuthenticationWrite`` (username) instead. The name of the Event Hub key to use.
        key_value (str | None): Deprecated, use ``authentication`` with ``BasicAuthenticationWrite`` (password) instead. Value of the Event Hub key to use for authentication.
        consumer_group (str | None): The event hub consumer group to use. Microsoft recommends having a distinct consumer group for each application consuming data from event hub. If left out, this uses the default consumer group.
        authentication (AuthenticationWrite | None): Authentication details for the event hub. Either basic authentication (key name and key value) or client credentials.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "eventhub"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"key_value"})

    def __init__(
        self,
        external_id: str,
        host: str,
        event_hub_name: str,
        key_name: str | None = None,
        key_value: str | None = None,
        consumer_group: str | None = None,
        authentication: AuthenticationWrite | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        if key_name is not None or key_value is not None:
            warnings.warn(
                "Setting key_name and key_value on EventHubSourceWrite is deprecated by the API. "
                "Use authentication=BasicAuthenticationWrite(username=<key name>, password=<key value>) instead.",
                DeprecationWarning,
                stacklevel=2,
            )
        self.host = host
        self.event_hub_name = event_hub_name
        self.key_name = key_name
        self.key_value = key_value
        self.consumer_group = consumer_group
        self.authentication = authentication

    def as_write(self) -> SourceWrite:
        return self

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            event_hub_name=resource["eventHubName"],
            key_name=resource.get("keyName"),
            key_value=resource.get("keyValue"),
            consumer_group=resource.get("consumerGroup"),
            authentication=AuthenticationWrite._load_if(resource.get("authentication")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if isinstance(self.authentication, AuthenticationWrite):
            output["authentication"] = self.authentication.dump(camel_case)
        return output


class EventHubSource(Source):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the read/response format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        host (str): URL of the event hub consumer endpoint.
        event_hub_name (str): Name of the event hub
        key_name (str | None): Deprecated, see ``authentication``. The name of the Event Hub key to use.
        created_time (int): No description.
        last_updated_time (int): No description.
        consumer_group (str | None): The event hub consumer group to use. Microsoft recommends having a distinct consumer group for each application consuming data from event hub. If left out, this uses the default consumer group.
        authentication (Authentication | None): Authentication details for the event hub.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "eventhub"

    def __init__(
        self,
        external_id: str,
        host: str,
        event_hub_name: str,
        key_name: str | None,
        created_time: int,
        last_updated_time: int,
        consumer_group: str | None = None,
        authentication: Authentication | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.event_hub_name = event_hub_name
        self.key_name = key_name
        self.consumer_group = consumer_group
        self.authentication = authentication
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    def as_write(self) -> NoReturn:
        raise TypeError(f"{type(self).__name__} cannot be converted to write as id does not contain the secrets")

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            event_hub_name=resource["eventHubName"],
            key_name=resource.get("keyName"),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            consumer_group=resource.get("consumerGroup"),
            authentication=Authentication._load_if(resource.get("authentication")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if self.authentication is not None:
            output["authentication"] = self.authentication.dump(camel_case)
        return output


class EventHubSourceUpdate(SourceUpdate):
    _type = "eventhub"

    class _PrimitiveEventHubSourceUpdate(CognitePrimitiveUpdate):
        def set(self, value: str) -> EventHubSourceUpdate:
            return self._set(value)

    class _PrimitiveNullableEventHubSourceUpdate(CognitePrimitiveUpdate):
        def set(self, value: str | None) -> EventHubSourceUpdate:
            return self._set(value)

    class _AuthenticationUpdate(CognitePrimitiveUpdate):
        def set(self, value: AuthenticationWrite) -> EventHubSourceUpdate:
            return self._set(value.dump())

    @property
    def host(self) -> _PrimitiveEventHubSourceUpdate:
        return EventHubSourceUpdate._PrimitiveEventHubSourceUpdate(self, "host")

    @property
    def event_hub_name(self) -> _PrimitiveEventHubSourceUpdate:
        return EventHubSourceUpdate._PrimitiveEventHubSourceUpdate(self, "eventHubName")

    @property
    def key_name(self) -> _PrimitiveEventHubSourceUpdate:
        """Deprecated by the API, use ``authentication`` instead."""
        return EventHubSourceUpdate._PrimitiveEventHubSourceUpdate(self, "keyName")

    @property
    def key_value(self) -> _PrimitiveEventHubSourceUpdate:
        """Deprecated by the API, use ``authentication`` instead."""
        return EventHubSourceUpdate._PrimitiveEventHubSourceUpdate(self, "keyValue")

    @property
    def consumer_group(self) -> _PrimitiveNullableEventHubSourceUpdate:
        return EventHubSourceUpdate._PrimitiveNullableEventHubSourceUpdate(self, "consumerGroup")

    @property
    def authentication(self) -> _AuthenticationUpdate:
        return EventHubSourceUpdate._AuthenticationUpdate(self, "authentication")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("host", is_nullable=False),
            PropertySpec("event_hub_name", is_nullable=False),
            PropertySpec("key_name", is_nullable=False),
            PropertySpec("key_value", is_nullable=False),
            PropertySpec("consumer_group", is_nullable=True),
            PropertySpec("authentication", is_nullable=False),
            *cls._COMMON_UPDATE_PROPERTIES,
        ]


class _MQTTSource(Source, ABC):
    _type = "mqtt"

    def __init__(
        self,
        external_id: str,
        host: str,
        created_time: int,
        last_updated_time: int,
        port: int | None = None,
        authentication: Authentication | None = None,
        use_tls: bool = False,
        ca_certificate: CACertificate | None = None,
        auth_certificate: AuthCertificate | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.port = port
        self.authentication = authentication
        self.use_tls = use_tls
        self.ca_certificate = ca_certificate
        self.auth_certificate = auth_certificate
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            port=resource.get("port"),
            authentication=Authentication._load_if(resource.get("authentication")),
            use_tls=resource.get("useTls", False),
            ca_certificate=CACertificate._load_if(resource.get("caCertificate")),
            auth_certificate=AuthCertificate._load_if(resource.get("authCertificate")),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def as_write(self) -> NoReturn:
        raise TypeError(f"{type(self).__name__} cannot be converted to write as id does not contain the secrets")

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if self.authentication is not None:
            output["authentication"] = self.authentication.dump(camel_case)
        if self.ca_certificate is not None:
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if self.auth_certificate is not None:
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class _MQTTUpdate(SourceUpdate, ABC):
    _type = "mqtt"

    class _HostUpdate(CognitePrimitiveUpdate):
        def set(self, value: str) -> _MQTTUpdate:
            return self._set(value)

    class _PortUpdate(CognitePrimitiveUpdate):
        def set(self, value: int | None) -> _MQTTUpdate:
            return self._set(value)

    class _AuthenticationUpdate(CognitePrimitiveUpdate):
        def set(self, value: Authentication | None) -> _MQTTUpdate:
            return self._set(value.dump() if value else None)

    class _UseTlsUpdate(CognitePrimitiveUpdate):
        def set(self, value: bool) -> _MQTTUpdate:
            return self._set(value)

    class _CACertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: CACertificate | None) -> _MQTTUpdate:
            return self._set(value.dump() if value else None)

    class _AuthCertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: AuthCertificate | None) -> _MQTTUpdate:
            return self._set(value.dump() if value else None)

    @property
    def host(self) -> _HostUpdate:
        return _MQTTUpdate._HostUpdate(self, "host")

    @property
    def port(self) -> _PortUpdate:
        return _MQTTUpdate._PortUpdate(self, "port")

    @property
    def authentication(self) -> _AuthenticationUpdate:
        return _MQTTUpdate._AuthenticationUpdate(self, "authentication")

    @property
    def use_tls(self) -> _UseTlsUpdate:
        return _MQTTUpdate._UseTlsUpdate(self, "useTls")

    @property
    def ca_certificate(self) -> _CACertificateUpdate:
        return _MQTTUpdate._CACertificateUpdate(self, "caCertificate")

    @property
    def auth_certificate(self) -> _AuthCertificateUpdate:
        return _MQTTUpdate._AuthCertificateUpdate(self, "authCertificate")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("host", is_nullable=False),
            PropertySpec("port", is_nullable=True),
            PropertySpec("authentication", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("use_tls", is_nullable=False),
            PropertySpec("ca_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("auth_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            *cls._COMMON_UPDATE_PROPERTIES,
        ]


class _MQTTSourceWrite(SourceWrite, ABC):
    _type = "mqtt"

    def __init__(
        self,
        external_id: str,
        host: str,
        port: int | None = None,
        authentication: AuthenticationWrite | None = None,
        use_tls: bool = False,
        ca_certificate: CACertificateWrite | None = None,
        auth_certificate: AuthCertificateWrite | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.port = port
        self.authentication = authentication
        self.use_tls = use_tls
        self.ca_certificate = ca_certificate
        self.auth_certificate = auth_certificate

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            port=resource.get("port"),
            authentication=AuthenticationWrite._load_if(resource.get("authentication")),
            use_tls=resource.get("useTls", False),
            ca_certificate=CACertificateWrite._load_if(resource.get("caCertificate")),
            auth_certificate=AuthCertificateWrite._load_if(resource.get("authCertificate")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if isinstance(self.authentication, AuthenticationWrite):
            output["authentication"] = self.authentication.dump(camel_case)
        if isinstance(self.ca_certificate, CACertificateWrite):
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if isinstance(self.auth_certificate, AuthCertificateWrite):
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class MQTT3SourceWrite(_MQTTSourceWrite):
    _type = "mqtt3"


class MQTT5SourceWrite(_MQTTSourceWrite):
    _type = "mqtt5"


class MQTT3Source(_MQTTSource):
    _type = "mqtt3"


class MQTT5Source(_MQTTSource):
    _type = "mqtt5"


class MQTT3SourceUpdate(_MQTTUpdate):
    _type = "mqtt3"


class MQTT5SourceUpdate(_MQTTUpdate):
    _type = "mqtt5"


@dataclass
class KafkaBroker(CogniteResource):
    host: str
    port: int

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(host=resource["host"], port=resource["port"])


class KafkaSourceWrite(SourceWrite):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the write/request format of the kafka resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        bootstrap_brokers (Sequence[KafkaBroker]): List of redundant kafka brokers to connect to.
        authentication (AuthenticationWrite | None): Authentication information for the kafka source.
        use_tls (bool): If true, use TLS when connecting to the broker.
        ca_certificate (CACertificateWrite | None): Custom certificate authority certificate to let the source use a self signed certificate.
        auth_certificate (AuthCertificateWrite | None): Authentication certificate (if configured) used to authenticate to source.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "kafka"

    def __init__(
        self,
        external_id: str,
        bootstrap_brokers: Sequence[KafkaBroker],
        authentication: AuthenticationWrite | None = None,
        use_tls: bool = False,
        ca_certificate: CACertificateWrite | None = None,
        auth_certificate: AuthCertificateWrite | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.bootstrap_brokers = bootstrap_brokers
        self.authentication = authentication
        self.use_tls = use_tls
        self.ca_certificate = ca_certificate
        self.auth_certificate = auth_certificate

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            bootstrap_brokers=[KafkaBroker._load(broker) for broker in resource["bootstrapBrokers"]],
            authentication=AuthenticationWrite._load_if(resource.get("authentication")),
            use_tls=resource.get("useTls", False),
            ca_certificate=CACertificateWrite._load_if(resource.get("caCertificate")),
            auth_certificate=AuthCertificateWrite._load_if(resource.get("authCertificate")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["bootstrapBrokers" if camel_case else "bootstrap_brokers"] = [
            broker.dump(camel_case) for broker in self.bootstrap_brokers
        ]
        if isinstance(self.authentication, AuthenticationWrite):
            output["authentication"] = self.authentication.dump(camel_case)
        if isinstance(self.ca_certificate, CACertificateWrite):
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if isinstance(self.auth_certificate, AuthCertificateWrite):
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class KafkaSource(Source):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the read/response format of the kafka resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        bootstrap_brokers (Sequence[KafkaBroker]): List of redundant kafka brokers to connect to.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        authentication (Authentication | None): Authentication information for the kafka source.
        use_tls (bool): If true, use TLS when connecting to the broker.
        ca_certificate (CACertificate | None): Custom certificate authority certificate to let the source use a self signed certificate.
        auth_certificate (AuthCertificate | None): Authentication certificate (if configured) used to authenticate to source.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "kafka"

    def __init__(
        self,
        external_id: str,
        bootstrap_brokers: Sequence[KafkaBroker],
        created_time: int,
        last_updated_time: int,
        authentication: Authentication | None = None,
        use_tls: bool = False,
        ca_certificate: CACertificate | None = None,
        auth_certificate: AuthCertificate | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.bootstrap_brokers = bootstrap_brokers
        self.authentication = authentication
        self.use_tls = use_tls
        self.ca_certificate = ca_certificate
        self.auth_certificate = auth_certificate
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            bootstrap_brokers=[KafkaBroker._load(broker) for broker in resource["bootstrapBrokers"]],
            authentication=Authentication._load_if(resource.get("authentication")),
            use_tls=resource.get("useTls", False),
            ca_certificate=CACertificate._load_if(resource.get("caCertificate")),
            auth_certificate=AuthCertificate._load_if(resource.get("authCertificate")),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def as_write(self) -> KafkaSourceWrite:
        raise TypeError(f"{type(self).__name__} cannot be converted to write as id does not contain the secrets")

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["bootstrapBrokers" if camel_case else "bootstrap_brokers"] = [
            broker.dump(camel_case) for broker in self.bootstrap_brokers
        ]
        if self.authentication is not None:
            output["authentication"] = self.authentication.dump(camel_case)
        if self.ca_certificate is not None:
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if self.auth_certificate is not None:
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class KafkaSourceUpdate(SourceUpdate):
    _type = "kafka"

    class _BootstrapBrokersUpdate(CognitePrimitiveUpdate):
        def set(self, value: Sequence[KafkaBroker]) -> KafkaSourceUpdate:
            return self._set([broker.dump() for broker in value])

    class _AuthenticationUpdate(CognitePrimitiveUpdate):
        def set(self, value: Authentication | None) -> KafkaSourceUpdate:
            return self._set(value.dump() if value else None)

    class _UseTlsUpdate(CognitePrimitiveUpdate):
        def set(self, value: bool) -> KafkaSourceUpdate:
            return self._set(value)

    class _CACertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: CACertificate | None) -> KafkaSourceUpdate:
            return self._set(value.dump() if value else None)

    class _AuthCertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: AuthCertificate | None) -> KafkaSourceUpdate:
            return self._set(value.dump() if value else None)

    @property
    def bootstrap_brokers(self) -> _BootstrapBrokersUpdate:
        return KafkaSourceUpdate._BootstrapBrokersUpdate(self, "bootstrapBrokers")

    @property
    def authentication(self) -> _AuthenticationUpdate:
        return KafkaSourceUpdate._AuthenticationUpdate(self, "authentication")

    @property
    def use_tls(self) -> _UseTlsUpdate:
        return KafkaSourceUpdate._UseTlsUpdate(self, "useTls")

    @property
    def ca_certificate(self) -> _CACertificateUpdate:
        return KafkaSourceUpdate._CACertificateUpdate(self, "caCertificate")

    @property
    def auth_certificate(self) -> _AuthCertificateUpdate:
        return KafkaSourceUpdate._AuthCertificateUpdate(self, "authCertificate")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("bootstrap_brokers", is_nullable=False),
            PropertySpec("authentication", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("use_tls", is_nullable=False),
            PropertySpec("ca_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("auth_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            *cls._COMMON_UPDATE_PROPERTIES,
        ]


class RestSourceWrite(SourceWrite):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the write/request format of the rest resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        host (str): Host or IP address to connect to.
        scheme (Literal['http', 'https']): Type of connection to establish.
        port (int | None): Port on server to connect to. Uses default ports based on the scheme if omitted.
        ca_certificate (CACertificateWrite | None): Custom certificate authority certificate to let the source use a self signed certificate.
        authentication (AuthenticationWrite | None): Authentication details for source.
        auth_certificate (AuthCertificateWrite | None): Authentication certificate (if configured) used to authenticate to source.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "rest"

    def __init__(
        self,
        external_id: str,
        host: str,
        scheme: Literal["http", "https"] = "https",
        port: int | None = None,
        ca_certificate: CACertificateWrite | None = None,
        authentication: AuthenticationWrite | None = None,
        auth_certificate: AuthCertificateWrite | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.scheme = scheme
        self.port = port
        self.ca_certificate = ca_certificate
        self.authentication = authentication
        self.auth_certificate = auth_certificate

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        # Using args to avoid repeating the default value for 'scheme'
        args = dict(
            external_id=resource["externalId"],
            host=resource["host"],
            port=resource.get("port"),
            ca_certificate=CACertificateWrite._load_if(resource.get("caCertificate")),
            authentication=AuthenticationWrite._load_if(resource.get("authentication")),
            auth_certificate=AuthCertificateWrite._load_if(resource.get("authCertificate")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )
        if "scheme" in resource:
            args["scheme"] = resource["scheme"]

        return cls(**args)

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if isinstance(self.ca_certificate, CACertificateWrite):
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if isinstance(self.authentication, AuthenticationWrite):
            output["authentication"] = self.authentication.dump(camel_case)
        if isinstance(self.auth_certificate, AuthCertificateWrite):
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class RestSource(Source):
    """A hosted extractor source represents an external source system on the internet.
    The source resource in CDF contains all the information the extractor needs to
    connect to the external source system.

    This is the read/response format of the rest resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        host (str): Host or IP address to connect to.
        scheme (Literal['http', 'https']): Type of connection to establish.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        port (int | None): Port on server to connect to. Uses default ports based on the scheme if omitted.
        ca_certificate (CACertificate | None): Custom certificate authority certificate to let the source use a self signed certificate.
        authentication (Authentication | None): Authentication details for source.
        auth_certificate (AuthCertificate | None): Authentication certificate (if configured) used to authenticate to source.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "rest"

    def __init__(
        self,
        external_id: str,
        host: str,
        scheme: Literal["http", "https"],
        created_time: int,
        last_updated_time: int,
        port: int | None = None,
        ca_certificate: CACertificate | None = None,
        authentication: Authentication | None = None,
        auth_certificate: AuthCertificate | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.scheme = scheme
        self.port = port
        self.ca_certificate = ca_certificate
        self.authentication = authentication
        self.auth_certificate = auth_certificate
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            scheme=resource["scheme"],
            port=resource.get("port"),
            ca_certificate=CACertificate._load_if(resource.get("caCertificate")),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            authentication=Authentication._load_if(resource.get("authentication")),
            auth_certificate=AuthCertificate._load_if(resource.get("authCertificate")),
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def as_write(self) -> RestSourceWrite:
        raise TypeError(f"{type(self).__name__} cannot be converted to write as id does not contain the secrets")

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        if self.ca_certificate is not None:
            output["caCertificate" if camel_case else "ca_certificate"] = self.ca_certificate.dump(camel_case)
        if self.authentication is not None:
            output["authentication"] = self.authentication.dump(camel_case)
        if self.auth_certificate is not None:
            output["authCertificate" if camel_case else "auth_certificate"] = self.auth_certificate.dump(camel_case)
        return output


class RestSourceUpdate(SourceUpdate):
    _type = "rest"

    class _HostUpdate(CognitePrimitiveUpdate):
        def set(self, value: str) -> RestSourceUpdate:
            return self._set(value)

    class _SchemeUpdate(CognitePrimitiveUpdate):
        def set(self, value: Literal["http", "https"]) -> RestSourceUpdate:
            return self._set(value)

    class _PortUpdate(CognitePrimitiveUpdate):
        def set(self, value: int) -> RestSourceUpdate:
            return self._set(value)

    class _CACertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: CACertificate | None) -> RestSourceUpdate:
            return self._set(value.dump() if value else None)

    class _AuthenticationUpdate(CognitePrimitiveUpdate):
        def set(self, value: Authentication | None) -> RestSourceUpdate:
            return self._set(value.dump() if value else None)

    class _AuthCertificateUpdate(CognitePrimitiveUpdate):
        def set(self, value: AuthCertificate | None) -> RestSourceUpdate:
            return self._set(value.dump() if value else None)

    @property
    def host(self) -> _HostUpdate:
        return RestSourceUpdate._HostUpdate(self, "host")

    @property
    def scheme(self) -> _SchemeUpdate:
        return RestSourceUpdate._SchemeUpdate(self, "scheme")

    @property
    def port(self) -> _PortUpdate:
        return RestSourceUpdate._PortUpdate(self, "port")

    @property
    def ca_certificate(self) -> _CACertificateUpdate:
        return RestSourceUpdate._CACertificateUpdate(self, "caCertificate")

    @property
    def authentication(self) -> _AuthenticationUpdate:
        return RestSourceUpdate._AuthenticationUpdate(self, "authentication")

    @property
    def auth_certificate(self) -> _AuthCertificateUpdate:
        return RestSourceUpdate._AuthCertificateUpdate(self, "authCertificate")

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return [
            PropertySpec("host", is_nullable=False),
            PropertySpec("scheme", is_nullable=False),
            PropertySpec("port", is_nullable=False),
            PropertySpec("ca_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("authentication", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            PropertySpec("auth_certificate", is_nullable=True, is_object=True, is_explicit_nullable_object=True),
            *cls._COMMON_UPDATE_PROPERTIES,
        ]


class MQTTBrokerSourceWrite(SourceWrite):
    """A source that lets clients publish data to an MQTT broker hosted in CDF. CDF generates the
    host, port and credentials clients use to connect, which are returned on the read format of the source.

    This is the write/request format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "mqtt_broker"

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )


@dataclass
class MQTTBrokerAuthentication(CogniteResource):
    """Credentials for connecting to an MQTT broker hosted in CDF.

    Args:
        username (str): Username to use when connecting to the MQTT broker in CDF.
        password (str | None): Password to use when connecting to the MQTT broker in CDF. Only returned when the source is created, or when the password is reset.
    """

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"password"})

    username: str
    password: str | None = field(default=None, repr=False)

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"], password=resource.get("password"))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        return {"type": "basic", **super().dump(camel_case)}


class MQTTBrokerSource(Source):
    """A source that lets clients publish data to an MQTT broker hosted in CDF.

    This is the read/response format of the source resource.

    Args:
        external_id (str): The external ID provided by the client. Must be unique for the resource type.
        host (str): Hostname of the MQTT broker in CDF. Clients should connect to this host.
        port (int): Port number of the MQTT broker in CDF. Clients should connect to this port.
        authentication (MQTTBrokerAuthentication): Credentials to use when connecting to the MQTT broker in CDF.
        created_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        last_updated_time (int): The number of milliseconds since 00:00:00 Thursday, 1 January 1970, Coordinated Universal Time (UTC), minus leap seconds.
        name (str | None): Human readable name of the source.
        description (str | None): Description of the source.
        metadata (dict[str, str] | None): Custom, application specific metadata. String key -> String value.
    """

    _type = "mqtt_broker"

    def __init__(
        self,
        external_id: str,
        host: str,
        port: int,
        authentication: MQTTBrokerAuthentication,
        created_time: int,
        last_updated_time: int,
        name: str | None = None,
        description: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> None:
        super().__init__(external_id, name=name, description=description, metadata=metadata)
        self.host = host
        self.port = port
        self.authentication = authentication
        self.created_time = created_time
        self.last_updated_time = last_updated_time

    @classmethod
    def _load_source(cls, resource: dict[str, Any]) -> Self:
        return cls(
            external_id=resource["externalId"],
            host=resource["host"],
            port=resource["port"],
            authentication=MQTTBrokerAuthentication._load(resource["authentication"]),
            created_time=resource["createdTime"],
            last_updated_time=resource["lastUpdatedTime"],
            name=resource.get("name"),
            description=resource.get("description"),
            metadata=resource.get("metadata"),
        )

    def as_write(self) -> MQTTBrokerSourceWrite:
        return MQTTBrokerSourceWrite(
            external_id=self.external_id,
            name=self.name,
            description=self.description,
            metadata=self.metadata,
        )

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["authentication"] = self.authentication.dump(camel_case)
        return output


class MQTTBrokerSourceUpdate(SourceUpdate):
    _type = "mqtt_broker"

    def reset_password(self) -> MQTTBrokerSourceUpdate:
        """Generate a new password for connecting to the MQTT broker. Connected clients are disconnected shortly after.
        The new password is returned in the response.

        Returns:
            MQTTBrokerSourceUpdate: The update object, for chaining.
        """
        self._update_object["password"] = {"reset": True}
        return self

    @classmethod
    def _get_update_properties(cls, item: CogniteResource | None = None) -> list[PropertySpec]:
        return list(cls._COMMON_UPDATE_PROPERTIES)


@dataclass
class AuthenticationWrite(CogniteResource, ABC):
    _type: ClassVar[str]

    @classmethod
    @abstractmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        raise NotImplementedError

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        type_ = resource.get("type")
        if type_ is None and hasattr(cls, "_type"):
            type_ = cls._type
        elif type_ is None:
            raise KeyError("type")  # is required
        try:
            authentication_cls = _AUTHENTICATION_WRITE_CLASS_BY_TYPE[type_]
        except KeyError:
            raise TypeError(f"Unknown authentication type: {type_}")
        return cast(Self, authentication_cls._load_authentication(resource))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["type"] = self._type
        return output


@dataclass
class BasicAuthenticationWrite(AuthenticationWrite):
    _type = "basic"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"password"})

    username: str
    password: str = field(repr=False)

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"], password=resource["password"])


@dataclass
class RESTHeaderAuthenticationWrite(AuthenticationWrite):
    _type = "header"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"value"})
    # 'value' only means a credential in an object that reports this type:
    _SENSITIVE_TYPES: ClassVar[frozenset[str]] = frozenset({"header"})

    key: str
    value: str = field(repr=False)

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(
            key=resource["key"],
            value=resource["value"],
        )


@dataclass
class RESTQueryAuthenticationWrite(AuthenticationWrite):
    _type = "query"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"value"})
    _SENSITIVE_TYPES: ClassVar[frozenset[str]] = frozenset({"query"})

    key: str
    value: str = field(repr=False)

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(
            key=resource["key"],
            value=resource["value"],
        )


@dataclass
class RESTClientCredentialsAuthenticationWrite(AuthenticationWrite):
    _type = "clientCredentials"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"client_secret"})

    client_id: str
    client_secret: str = field(repr=False)
    token_url: str
    scopes: str | None = None
    default_expires_in: int | None = None
    audience: str | None = None
    resource: str | None = None

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(
            client_id=resource["clientId"],
            client_secret=resource["clientSecret"],
            token_url=resource["tokenUrl"],
            scopes=resource.get("scopes"),
            default_expires_in=resource.get("defaultExpiresIn"),
            audience=resource.get("audience"),
            resource=resource.get("resource"),
        )


@dataclass
class ScramSha256AuthenticationWrite(AuthenticationWrite):
    _type = "scramSha256"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"password"})

    username: str
    password: str = field(repr=False)

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"], password=resource["password"])


@dataclass
class ScramSha512AuthenticationWrite(AuthenticationWrite):
    _type = "scramSha512"

    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"password"})

    username: str
    password: str = field(repr=False)

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"], password=resource["password"])


@dataclass
class CACertificateWrite(CogniteResource):
    type: Literal["der", "pem"]
    certificate: str

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(type=resource["type"], certificate=resource["certificate"])


@dataclass
class AuthCertificateWrite(CogniteResource):
    _SENSITIVE_FIELDS: ClassVar[frozenset[str]] = frozenset({"key", "key_password"})
    # The field 'key' holds the private key, but that is a very generic name which we can't redact
    # everywhere automatically without a lot of false positives. Thus, we only do so for...:
    _SENSITIVE_TYPES: ClassVar[frozenset[str]] = frozenset({"der", "pem"})

    type: Literal["der", "pem"]
    certificate: str
    key: str = field(repr=False)
    key_password: str | None = field(repr=False)

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(
            type=resource["type"],
            certificate=resource["certificate"],
            key=resource["key"],
            key_password=resource.get("keyPassword"),
        )


@dataclass
class Authentication(CogniteResource, ABC):
    _type: ClassVar[str]

    @classmethod
    @abstractmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        raise NotImplementedError

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        type_ = resource.get("type")
        if type_ is None and hasattr(cls, "_type"):
            type_ = cls._type
        elif type_ is None:
            raise KeyError("type")

        authentication_class = _AUTHENTICATION_CLASS_BY_TYPE.get(type_)
        if authentication_class is None:
            return UnknownCogniteResource(resource)  # type: ignore[return-value]
        return cast(Self, authentication_class._load_authentication(resource))

    def dump(self, camel_case: bool = True) -> dict[str, Any]:
        output = super().dump(camel_case)
        output["type"] = self._type
        return output


@dataclass
class BasicAuthentication(Authentication):
    _type = "basic"
    username: str

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"])


@dataclass
class RESTHeaderAuthentication(Authentication):
    _type = "header"
    key: str

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(key=resource["key"])


@dataclass
class RESTQueryAuthentication(Authentication):
    _type = "query"
    key: str

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(key=resource["key"])


@dataclass
class RESTClientCredentialsAuthentication(Authentication):
    _type = "clientCredentials"
    client_id: str
    tokenUrl: str
    scopes: str | None = None
    defaultExpiresIn: int | None = None
    audience: str | None = None
    resource: str | None = None

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(
            client_id=resource["clientId"],
            tokenUrl=resource["tokenUrl"],
            scopes=resource.get("scopes"),
            defaultExpiresIn=resource.get("defaultExpiresIn"),
            audience=resource.get("audience"),
            resource=resource.get("resource"),
        )


@dataclass
class ScramSha256Authentication(Authentication):
    _type = "scramSha256"
    username: str

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"])


@dataclass
class ScramSha512Authentication(Authentication):
    _type = "scramSha512"
    username: str

    @classmethod
    def _load_authentication(cls, resource: dict[str, Any]) -> Self:
        return cls(username=resource["username"])


@dataclass
class CACertificate(CogniteResource):
    thumbprint: str
    expires_at: str

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(thumbprint=resource["thumbprint"], expires_at=resource["expiresAt"])


@dataclass
class AuthCertificate(CogniteResource):
    thumbprint: str
    expires_at: str

    @classmethod
    def _load(cls, resource: dict[str, Any]) -> Self:
        return cls(thumbprint=resource["thumbprint"], expires_at=resource["expiresAt"])


_SOURCE_WRITE_CLASS_BY_TYPE: dict[str, type[SourceWrite]] = {
    subclass._type: subclass
    for subclass in itertools.chain(SourceWrite.__subclasses__(), _MQTTSourceWrite.__subclasses__())
}

_SOURCE_CLASS_BY_TYPE: dict[str, type[Source]] = {
    subclass._type: subclass for subclass in itertools.chain(Source.__subclasses__(), _MQTTSource.__subclasses__())
}

_SOURCE_UPDATE_BY_TYPE: dict[str, type[SourceUpdate]] = {
    subclass._type: subclass
    for subclass in itertools.chain(SourceUpdate.__subclasses__(), _MQTTUpdate.__subclasses__())
}

_AUTHENTICATION_WRITE_CLASS_BY_TYPE: dict[str, type[AuthenticationWrite]] = {
    subclass._type: subclass for subclass in AuthenticationWrite.__subclasses__()
}

_AUTHENTICATION_CLASS_BY_TYPE: dict[str, type[Authentication]] = {
    subclass._type: subclass for subclass in Authentication.__subclasses__()
}
