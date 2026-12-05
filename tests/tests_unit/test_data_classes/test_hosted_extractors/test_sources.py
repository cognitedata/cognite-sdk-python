from __future__ import annotations

import inspect
import textwrap

import pytest

from cognite.client.data_classes.hosted_extractors.mappings import Mapping
from cognite.client.data_classes.hosted_extractors.sources import (
    _SOURCE_CLASS_BY_TYPE,
    _SOURCE_UPDATE_BY_TYPE,
    _SOURCE_WRITE_CLASS_BY_TYPE,
    Authentication,
    AuthenticationWrite,
    BasicAuthentication,
    BasicAuthenticationWrite,
    MQTTBrokerSource,
    MQTTBrokerSourceUpdate,
    MQTTBrokerSourceWrite,
    RESTClientCredentialsAuthentication,
    RESTClientCredentialsAuthenticationWrite,
    RESTHeaderAuthentication,
    RESTHeaderAuthenticationWrite,
    RESTQueryAuthentication,
    RESTQueryAuthenticationWrite,
    RestSourceWrite,
    ScramSha256Authentication,
    ScramSha256AuthenticationWrite,
    ScramSha512Authentication,
    ScramSha512AuthenticationWrite,
    Source,
    SourceWrite,
)


class TestSource:
    def test_load_yaml_set_default_scheme(self) -> None:
        raw_yaml = textwrap.dedent(
            """\
            type: rest
            externalId: apim-sap_rest_source
            host: "<http://gateway.api.company.com|gateway.api.company.com>"
            port: 443
            authentication:
              type: "header"
              key: "Ocp-Apim-Subscription-Key"
              value: "super-secret-key"
            """
        )
        loaded = SourceWrite.load(raw_yaml)
        assert isinstance(loaded, RestSourceWrite)
        assert loaded.scheme == "https"


@pytest.fixture(
    params=[
        (
            {
                "source": "mqtt3",
                "externalId": "mqtt-source",
                "host": "mqtt-broker",
                "port": 1883,
                "authentication": {"type": "basic", "username": "user", "password": "pass"},
            },
            BasicAuthentication,
            BasicAuthenticationWrite,
        ),
        (
            {
                "source": "rest",
                "externalId": "rest-source",
                "host": "rest-host",
                "port": 443,
                "authentication": {"type": "basic", "username": "user", "password": "pass"},
            },
            BasicAuthentication,
            BasicAuthenticationWrite,
        ),
        (
            {
                "source": "rest",
                "externalId": "rest-source",
                "host": "rest-host",
                "port": 443,
                "authentication": {"type": "header", "key": "key", "value": "value"},
            },
            RESTHeaderAuthentication,
            RESTHeaderAuthenticationWrite,
        ),
        (
            {
                "source": "rest",
                "externalId": "rest-source",
                "host": "rest-host",
                "port": 443,
                "authentication": {"type": "query", "key": "key", "value": "value"},
            },
            RESTQueryAuthentication,
            RESTQueryAuthenticationWrite,
        ),
        (
            {
                "source": "rest",
                "externalId": "rest-source",
                "host": "rest-host",
                "port": 443,
                "authentication": {
                    "type": "clientCredentials",
                    "clientId": "client-id",
                    "clientSecret": "client-secret",
                    "tokenUrl": "https://token.url",
                    "scopes": ["scope1", "scope2"],
                },
            },
            RESTClientCredentialsAuthentication,
            RESTClientCredentialsAuthenticationWrite,
        ),
        (
            {
                "source": "eventhub",
                "externalId": "eventhub-source",
                "host": "myhub.servicebus.windows.net",
                "eventHubName": "hub",
                "authentication": {"type": "basic", "username": "key-name", "password": "key-value"},
            },
            BasicAuthentication,
            BasicAuthenticationWrite,
        ),
        *(
            (
                {
                    "source": "kafka",
                    "externalId": "kafka-source",
                    "bootstrapBrokers": [{"host": "broker", "port": 9092}],
                    "authentication": {"type": scram_type, "username": "user", "password": "pass"},
                },
                auth_cls,
                auth_write_cls,
            )
            for scram_type, auth_cls, auth_write_cls in [
                ("scramSha256", ScramSha256Authentication, ScramSha256AuthenticationWrite),
                ("scramSha512", ScramSha512Authentication, ScramSha512AuthenticationWrite),
            ]
        ),
    ]
)
def sample_sources(request: pytest.FixtureRequest) -> tuple[dict, type[Authentication], type[AuthenticationWrite]]:
    return request.param


def test_auth_loaders_auth_cls(sample_sources: tuple[dict, type[Authentication], type[AuthenticationWrite]]) -> None:
    resource, expected_auth_cls, expected_auth_write_cls = sample_sources

    source_cls = _SOURCE_CLASS_BY_TYPE[resource["source"]]
    resource["createdTime"] = "1970-01-01T00:00:00Z"
    resource["lastUpdatedTime"] = "1970-01-01T00:00:01Z"
    if resource.get("port", "") == 443:
        resource["scheme"] = "https"

    obj: Source = source_cls._load(resource=resource)
    assert isinstance(obj.authentication, expected_auth_cls)  # type: ignore[attr-defined]


def test_auth_loaders(sample_sources: tuple[dict, type[Authentication], type[AuthenticationWrite]]) -> None:
    resource, expected_auth_cls, expected_auth_write_cls = sample_sources

    source_write_cls = _SOURCE_WRITE_CLASS_BY_TYPE[resource["source"]]
    obj: SourceWrite = source_write_cls._load(resource=resource)
    assert isinstance(obj.authentication, expected_auth_write_cls)  # type: ignore[attr-defined]


@pytest.mark.parametrize("source_type, source_write_class", _SOURCE_WRITE_CLASS_BY_TYPE.items())
def test_source_update_properties_match(source_type: str, source_write_class: type[SourceWrite]) -> None:
    source_write_cls = source_write_class
    source_update_cls = _SOURCE_UPDATE_BY_TYPE[source_type]

    write_properties = [
        param.name
        for param in inspect.signature(source_write_cls.__init__).parameters.values()
        if param.name not in ["self", "external_id"]
    ]
    update_properties = [property_spec.name for property_spec in source_update_cls._get_update_properties(None)]

    assert set(write_properties) == set(update_properties)


@pytest.mark.parametrize(
    "resource_cls, raw",
    [
        pytest.param(
            Source,
            {
                "type": "kafka",
                "externalId": "kafka-cc-no-scopes",
                "bootstrapBrokers": [{"host": "broker", "port": 9092}],
                "authentication": {"type": "clientCredentials", "clientId": "x", "tokenUrl": "https://idp/token"},
                "createdTime": 1,
                "lastUpdatedTime": 1,
            },
            id="client credentials without scopes",
        ),
        pytest.param(
            Source,
            {
                "type": "eventhub",
                "externalId": "eventhub-cc",
                "host": "myhub.servicebus.windows.net",
                "eventHubName": "hub",
                "authentication": {"type": "clientCredentials", "clientId": "x", "tokenUrl": "https://idp/token"},
                "createdTime": 1,
                "lastUpdatedTime": 1,
            },
            id="eventhub without keyName",
        ),
        pytest.param(
            Mapping,
            {
                "externalId": "protobuf-mapping",
                "mapping": {"expression": "input"},
                "published": False,
                "input": {"type": "protobuf", "messageName": "Msg", "files": [{"fileName": "msg.proto"}]},
                "createdTime": 1,
                "lastUpdatedTime": 1,
            },
            id="protobuf files without content",
        ),
    ],
)
def test_load_api_responses_omitting_optional_fields(resource_cls: type[Source] | type[Mapping], raw: dict) -> None:
    # Payloads are shaped like actual API responses, where fields optional in the API spec are left out
    assert resource_cls._load(raw).external_id == raw["externalId"]


def test_mqtt_broker_source() -> None:
    source: Source = Source._load(
        {
            "type": "mqtt_broker",
            "externalId": "broker",
            "host": "mqtt.cognite.ai",
            "port": 8883,
            "authentication": {"type": "basic", "username": "user", "password": "generated"},
            "name": "My broker",
            "createdTime": 1,
            "lastUpdatedTime": 1,
        }
    )
    assert isinstance(source, MQTTBrokerSource)
    assert source.authentication.password == "generated"
    assert source.as_write().dump() == MQTTBrokerSourceWrite("broker", name="My broker").dump()

    update = MQTTBrokerSourceUpdate("broker").reset_password().metadata.add({"a": "b"}).description.set(None)
    assert update.dump() == {
        "type": "mqtt_broker",
        "externalId": "broker",
        "update": {"password": {"reset": True}, "metadata": {"add": {"a": "b"}}, "description": {"setNull": True}},
    }
