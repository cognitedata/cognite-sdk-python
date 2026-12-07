from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest

from cognite.client.credentials import OAuthClientCredentials
from cognite.client.data_classes import TransformationDestination
from cognite.client.data_classes.iam import ClientCredentials
from cognite.client.data_classes.transformations.common import (
    DataModelInfo,
    Edges,
    EdgeType,
    Instances,
    Nodes,
    OidcCredentials,
    SequenceRowsDestination,
    ViewInfo,
)
from tests.utils import get_url

if TYPE_CHECKING:
    from pytest_httpx2 import HTTPXMock

    from cognite.client import AsyncCogniteClient, CogniteClient


@pytest.fixture
def oidc_credentials() -> OidcCredentials:
    return OidcCredentials(
        client_id="id", client_secret="secret", scopes=["impersonation"], token_uri="url", cdf_project_name="xyz"
    )


@pytest.mark.parametrize("scopes", ("comma,separated,scopes", ["comma", "separated", "scopes"]))
def test_oidc_credentials(scopes: list[str] | str) -> None:
    oidc_credentials = OidcCredentials(
        client_id="id", client_secret="secret", scopes=scopes, token_uri="url", cdf_project_name="zyx"
    )
    assert oidc_credentials.scopes == "comma,separated,scopes"


def test_oidc_credentials_no_scope() -> None:
    no_scopes = dict(
        clientId="the-id", clientSecret="the-secret", tokenUri="https://the-token-uri", cdfProjectName="my-project"
    )
    oidc_credentials = OidcCredentials.load(no_scopes)

    assert oidc_credentials.scopes is None
    with pytest.raises(ValueError) as e:
        oidc_credentials.as_credential_provider()
    assert isinstance(e.value, ValueError)
    assert str(e.value) == "Scopes must be provided to create OAuthClientCredentials"


def test_oidc_credentials_as_credential_provider(oidc_credentials: OidcCredentials) -> None:
    client_creds = oidc_credentials.as_credential_provider()

    assert isinstance(client_creds, OAuthClientCredentials)
    assert client_creds.token_url == oidc_credentials.token_uri
    assert client_creds.scopes == [oidc_credentials.scopes]
    assert client_creds.token_custom_args["audience"] is oidc_credentials.audience is None


def test_oidc_credentials_as_client_credentials(oidc_credentials: OidcCredentials) -> None:
    client_creds = oidc_credentials.as_client_credentials()

    assert isinstance(client_creds, ClientCredentials)
    assert client_creds == ClientCredentials("id", "secret")


@pytest.mark.parametrize(
    "destination, expected_path, expected_params",
    [
        pytest.param(TransformationDestination.assets(), "assets", {}, id="classic"),
        pytest.param(SequenceRowsDestination("my-seq"), "sequence_rows", {"externalId": "my-seq"}, id="sequence_rows"),
        pytest.param(
            Nodes(view=ViewInfo("sp", "MyView", "v1"), instance_space=None),
            "instances",
            {
                "instanceType": "nodes",
                "withInstanceSpace": "false",
                "viewSpace": "sp",
                "viewExternalId": "MyView",
                "viewVersion": "v1",
            },
            id="nodes",
        ),
        pytest.param(
            Edges(view=None, instance_space="sp", edge_type=EdgeType("sp", "type")),
            "instances",
            {"instanceType": "edges", "withInstanceSpace": "true", "isConnectionDefinition": "true"},
            id="edges connection definition",
        ),
        pytest.param(
            Instances(DataModelInfo("sp", "MyModel", "v1", destination_type="MyView"), instance_space="sp"),
            "instances",
            {
                "withInstanceSpace": "true",
                "dataModelSpace": "sp",
                "dataModelExternalId": "MyModel",
                "dataModelVersion": "v1",
                "type": "MyView",
            },
            id="data model instances",
        ),
    ],
)
def test_schema_retrieve_sends_destination_params(
    destination: TransformationDestination,
    expected_path: str,
    expected_params: dict[str, str],
    httpx2_mock: HTTPXMock,
    cognite_client: CogniteClient,
    async_client: AsyncCogniteClient,
) -> None:
    url = get_url(async_client.transformations.schema, f"/transformations/schema/{expected_path}")
    httpx2_mock.add_response(method="GET", url=re.compile(re.escape(url) + r"\?"), json={"items": []})

    cognite_client.transformations.schema.retrieve(destination)

    params = dict(httpx2_mock.get_requests()[0].url.params)
    params.pop("limit", None)
    assert params == expected_params
