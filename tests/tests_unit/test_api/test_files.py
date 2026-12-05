from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Callable, Iterator
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, NoReturn
from unittest.mock import AsyncMock, patch

import pytest
from httpx2 import Request, Response
from pytest_httpx2 import HTTPXMock

from cognite.client import CogniteClient
from cognite.client._api.files import FilesAPI
from cognite.client._constants import FILE_MAX_MULTIPART_COUNT, FILE_MAX_MULTIPART_SIZE, FILE_MIN_MULTIPART_SIZE
from cognite.client.config import global_config
from cognite.client.data_classes import GeoLocation, GeoLocationFilter, Geometry, GeometryFilter, TimestampRange
from cognite.client.data_classes._base import UnknownCogniteResource
from cognite.client.data_classes.data_modeling.ids import NodeId
from cognite.client.data_classes.files import (
    FileMetadata,
    FileMetadataFilter,
    FileMetadataList,
    FileMetadataUpdate,
    FileMetadataWrite,
)
from cognite.client.data_classes.labels import Label, LabelFilter
from cognite.client.exceptions import CogniteAPIError, CogniteAuthorizationError, CogniteFileUploadError
from tests.tests_unit.conftest import DefaultResourceGenerator
from tests.utils import get_or_raise, get_url, jsgz_load

if TYPE_CHECKING:
    from pytest_httpx2 import HTTPXMock

    from cognite.client import AsyncCogniteClient, CogniteClient


@pytest.fixture
def mock_geo_location() -> GeoLocation:
    geometry = Geometry(type="Point", coordinates=[35, 10])
    return GeoLocation(type="Feature", geometry=geometry)


@pytest.fixture
def mock_files_response(
    httpx2_mock: HTTPXMock,
    cognite_client: CogniteClient,
    mock_geo_location: GeoLocation,
    async_client: AsyncCogniteClient,
) -> dict[str, Any]:
    response_body = {
        "items": [
            {
                "externalId": "string",
                "name": "string",
                "source": "string",
                "mimeType": "string",
                "metadata": {"metadata-key": "metadata-value"},
                "assetIds": [1],
                "labels": [{"externalId": "WELL LOG"}],
                "geoLocation": mock_geo_location.dump(camel_case=True),
                "id": 1,
                "uploaded": True,
                "uploadedTime": 0,
                "createdTime": 0,
                "lastUpdatedTime": 0,
            }
        ]
    }
    url_pattern = re.compile(re.escape(get_url(async_client.files)) + "/.+")

    httpx2_mock.add_response(method="POST", url=url_pattern, status_code=200, json=response_body, is_optional=True)
    httpx2_mock.add_response(method="GET", url=url_pattern, status_code=200, json=response_body, is_optional=True)
    return response_body


@pytest.fixture
def example_file(mock_geo_location: GeoLocation) -> dict[str, Any]:
    return {
        "externalId": "string",
        "name": "string",
        "source": "string",
        "mimeType": "string",
        "metadata": {},
        "assetIds": [1],
        "labels": [{"externalId": "WELL LOG"}],
        "geoLocation": mock_geo_location.dump(camel_case=True),
        "id": 1,
        "uploaded": True,
        "uploadedTime": 0,
        "createdTime": 0,
        "lastUpdatedTime": 0,
        "uploadUrl": "https://upload.here",
    }


@pytest.fixture
def mock_file_upload_response(
    httpx2_mock: HTTPXMock, example_file: dict[str, Any], async_client: AsyncCogniteClient
) -> Iterator[dict[str, Any]]:
    multipart_response = {
        **example_file,
        "uploadUrls": ["https://upload.here/part0"],
        "uploadId": "test-upload-id",
    }
    httpx2_mock.add_response(
        method="POST",
        url=re.compile(re.escape(get_url(async_client.files) + "/files/initmultipartupload") + r"\?.*"),
        status_code=200,
        json=multipart_response,
        is_reusable=True,
    )
    httpx2_mock.add_response(method="PUT", url="https://upload.here/part0", status_code=200, is_reusable=True)
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.files) + "/files/completemultipartupload",
        status_code=200,
        json={},
        is_reusable=True,
    )
    yield example_file


@pytest.fixture
def mock_upload_bytes_response(
    httpx2_mock: HTTPXMock, example_file: dict[str, Any], async_client: AsyncCogniteClient
) -> Iterator[dict[str, Any]]:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.files) + "/files?overwrite=false",
        status_code=200,
        json=example_file,
        is_reusable=True,
    )
    httpx2_mock.add_response(method="PUT", url="https://upload.here", status_code=200, is_reusable=True)
    yield example_file


@pytest.fixture
def mock_file_upload_response_without_netloc_in_upload_url(
    httpx2_mock: HTTPXMock,
    mock_geo_location: GeoLocation,
    async_client: AsyncCogniteClient,
) -> Iterator[dict[str, Any]]:
    response_body = {
        "externalId": "string",
        "name": "string",
        "source": "string",
        "mimeType": "string",
        "metadata": {},
        "assetIds": [1],
        "labels": [{"externalId": "WELL LOG"}],
        "geoLocation": mock_geo_location.dump(camel_case=True),
        "id": 1,
        "uploaded": True,
        "uploadedTime": 0,
        "createdTime": 0,
        "lastUpdatedTime": 0,
        "uploadUrl": "upload/here/to/some/path",
    }
    httpx2_mock.add_response(
        method="POST", url=get_url(async_client.files) + "/files?overwrite=false", status_code=200, json=response_body
    )
    httpx2_mock.add_response(
        method="PUT", url=async_client.config.base_url + "/upload/here/to/some/path", status_code=200
    )
    yield response_body


@pytest.fixture
def mock_file_create_response(
    httpx2_mock: HTTPXMock,
    cognite_client: CogniteClient,
    mock_geo_location: GeoLocation,
    async_client: AsyncCogniteClient,
) -> Iterator[dict[str, Any]]:
    response_body = {
        "externalId": "string",
        "name": "string",
        "source": "string",
        "mimeType": "string",
        "metadata": {},
        "assetIds": [1],
        "labels": [{"externalId": "WELL LOG"}],
        "geoLocation": mock_geo_location.dump(camel_case=True),
        "id": 1,
        "uploaded": False,
        "uploadedTime": 0,
        "createdTime": 0,
        "lastUpdatedTime": 0,
        "uploadUrl": "https://upload.here",
    }
    httpx2_mock.add_response(
        method="POST", url=get_url(async_client.files) + "/files?overwrite=false", status_code=200, json=response_body
    )
    yield response_body


@pytest.fixture
def mock_file_download_response(
    httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
) -> HTTPXMock:
    for _ in range(2):
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.files) + "/files/byids",
            status_code=200,
            json={
                "items": [
                    {"id": 1, "name": "file1", "uploaded": False, "createdTime": 123, "lastUpdatedTime": 123},
                    {
                        "id": 10,
                        "externalId": "2",
                        "name": "file2",
                        "uploaded": False,
                        "createdTime": 123,
                        "lastUpdatedTime": 123,
                    },
                ]
            },
            is_optional=True,
        )

    def download_link_callback(request: Request) -> Response:
        identifier = jsgz_load(request.content)["items"][0]
        response = {}
        if identifier.get("id") == 1:
            response = {"items": [{"id": 1, "downloadUrl": "https://download.file1.here"}]}
        if identifier.get("id") == 10:
            response = {"items": [{"id": 10, "externalId": "2", "downloadUrl": "https://download.file2.here"}]}
        return Response(status_code=200, json=response)

    httpx2_mock.add_callback(
        download_link_callback,
        method="POST",
        url=get_url(async_client.files) + "/files/downloadlink",
        match_headers={"content-type": "application/json"},
        is_optional=True,
    )
    httpx2_mock.add_callback(
        download_link_callback,
        method="POST",
        url=get_url(async_client.files) + "/files/downloadlink",
        match_headers={"content-type": "application/json"},
        is_optional=True,
    )
    httpx2_mock.add_response(
        method="GET", url="https://download.file1.here", status_code=200, text="content1", is_optional=True
    )
    httpx2_mock.add_response(
        method="GET", url="https://download.file2.here", status_code=200, text="content2", is_optional=True
    )
    return httpx2_mock


@pytest.fixture
def mock_file_download_response_with_folder_structure_same_name(
    httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.files) + "/files/byids",
        status_code=200,
        json={
            "items": [
                {
                    "id": 1,
                    "name": "file_a",
                    "directory": "/rootdir/subdir",
                    "uploaded": False,
                    "createdTime": 123,
                    "lastUpdatedTime": 123,
                },
                {
                    "id": 10,
                    "externalId": "2",
                    "name": "file_a",
                    "uploaded": False,
                    "createdTime": 123,
                    "lastUpdatedTime": 123,
                },
            ]
        },
    )

    def download_link_callback(request: Request) -> Response:
        identifier = jsgz_load(request.content)["items"][0]
        response = {}
        if identifier.get("id") == 1:
            response = {"items": [{"id": 1, "downloadUrl": "https://download.fileFromSubdir.here"}]}
        if identifier.get("id") == 10:
            response = {"items": [{"id": 10, "externalId": "2", "downloadUrl": "https://download.fileNoDir.here"}]}
        return Response(status_code=200, json=response)

    for _ in range(2):
        httpx2_mock.add_callback(
            download_link_callback,
            method="POST",
            url=get_url(async_client.files) + "/files/downloadlink",
            match_headers={"content-type": "application/json"},
        )
    httpx2_mock.add_response(
        method="GET", url="https://download.fileFromSubdir.here", status_code=200, text="contentSubDir"
    )
    httpx2_mock.add_response(method="GET", url="https://download.fileNoDir.here", status_code=200, text="contentNoDir")
    return httpx2_mock


@pytest.fixture
def mock_file_download_response_one_fails(
    httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.files) + "/files/byids",
        status_code=200,
        json={
            "items": [
                {
                    "id": 1,
                    "externalId": "success",
                    "name": "file1",
                    "uploaded": False,
                    "createdTime": 123,
                    "lastUpdatedTime": 123,
                },
                {
                    "externalId": "fail",
                    "id": 2,
                    "name": "file2",
                    "uploaded": False,
                    "createdTime": 123,
                    "lastUpdatedTime": 123,
                },
            ]
        },
    )

    def download_link_callback(request: Request) -> Response:
        identifier = jsgz_load(request.content)["items"][0]
        if identifier.get("id") == 1:
            return Response(status_code=200, json={"items": [{"id": 1, "downloadUrl": "https://download.file1.here"}]})
        elif identifier.get("id") == 2:
            return Response(status_code=400, json={"error": {"message": "User error", "code": 400}})
        raise RuntimeError("Unknown id")

    for _ in range(2):
        httpx2_mock.add_callback(
            download_link_callback,
            method="POST",
            url=get_url(async_client.files) + "/files/downloadlink",
            match_headers={"content-type": "application/json"},
        )
    httpx2_mock.add_response(method="GET", url="https://download.file1.here", status_code=200, text="content1")
    return httpx2_mock


class TestFilesAPI:
    def test_create(self, cognite_client: CogniteClient, mock_file_create_response: dict[str, Any]) -> None:
        file_metadata = FileMetadataWrite(name="bla")
        returned_file_metadata, upload_url = cognite_client.files.create(file_metadata)
        assert FileMetadata.load(mock_file_create_response) == returned_file_metadata
        assert mock_file_create_response["uploadUrl"] == upload_url

    def test_create_with_label(self, cognite_client: CogniteClient, mock_file_create_response: dict[str, Any]) -> None:
        file_metadata = FileMetadataWrite(name="bla", labels=[Label(external_id="WELL LOG")])
        returned_file_metadata, upload_url = cognite_client.files.create(file_metadata)
        assert FileMetadata.load(mock_file_create_response) == returned_file_metadata
        assert mock_file_create_response["uploadUrl"] == upload_url
        assert mock_file_create_response["labels"][0]["externalId"] == "WELL LOG"

    def test_create_with_label_request(
        self, cognite_client: CogniteClient, mock_file_create_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        file_metadata = FileMetadataWrite(name="bla", labels=[Label(external_id="WELL LOG")])
        returned_file_metadata, _ = cognite_client.files.create(file_metadata)
        request_body = jsgz_load(httpx2_mock.get_requests()[0].content)
        assert FileMetadata.load(mock_file_create_response) == returned_file_metadata
        assert all(body["labels"][0]["externalId"] == "WELL LOG" for body in [request_body, mock_file_create_response])

    def test_create_with_geoLocation(
        self, cognite_client: CogniteClient, mock_file_create_response: dict[str, Any], mock_geo_location: GeoLocation
    ) -> None:
        file_metadata = FileMetadataWrite(name="bla", geo_location=mock_geo_location)
        returned_file_metadata, upload_url = cognite_client.files.create(file_metadata)
        assert FileMetadata.load(mock_file_create_response) == returned_file_metadata
        assert mock_file_create_response["geoLocation"] == mock_geo_location.dump(camel_case=True)

    def test_create_geo_location_with_invalid_geometry_type(self) -> None:
        # TODO: Move? This is a test of the Geometry class
        with pytest.raises(ValueError):
            Geometry(type="someInvalidType", coordinates=[1, 2])  # type: ignore[arg-type]

    def test_create_geo_location_with_invalid_geojson_type(self) -> None:
        # TODO: Move? This is a test of the GeoLocation class
        g = Geometry(type="Point", coordinates=[1, 2])
        with pytest.raises(ValueError):
            GeoLocation(type="FeatureCollection", geometry=g)  # type: ignore[arg-type]

    def test_create_with_geo_location_request(
        self,
        cognite_client: CogniteClient,
        mock_file_create_response: dict[str, Any],
        mock_geo_location: GeoLocation,
        httpx2_mock: HTTPXMock,
    ) -> None:
        file_metadata = FileMetadataWrite(name="bla", geo_location=mock_geo_location)
        returned_file_metadata, _ = cognite_client.files.create(file_metadata)
        request_body = jsgz_load(httpx2_mock.get_requests()[0].content)
        assert FileMetadata.load(mock_file_create_response) == returned_file_metadata
        assert request_body["geoLocation"] == mock_geo_location.dump(camel_case=True)
        assert mock_file_create_response["geoLocation"] == mock_geo_location.dump(camel_case=True)

    def test_retrieve_single(self, cognite_client: CogniteClient, mock_files_response: dict[str, Any]) -> None:
        res = cognite_client.files.retrieve(id=1)
        assert isinstance(res, FileMetadata)
        assert mock_files_response["items"][0] == res.dump(camel_case=True)

    def test_create_with_invalid_geo_location(self, cognite_client: CogniteClient) -> None:
        invalid_geo_location = {"foo": "bar"}
        file_metadata = FileMetadata(
            id=1,
            uploaded=False,
            created_time=0,
            last_updated_time=0,
            name="bla",
            geo_location=invalid_geo_location,  # type: ignore[arg-type]
        )
        assert isinstance(file_metadata.geo_location, UnknownCogniteResource)

    def test_retrieve_multiple(self, cognite_client: CogniteClient, mock_files_response: dict[str, Any]) -> None:
        res = cognite_client.files.retrieve_multiple(ids=[1])
        assert isinstance(res, FileMetadataList)
        assert mock_files_response["items"] == res.dump(camel_case=True)

    def test_list(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.list(source="bla", limit=10)
        assert isinstance(res, FileMetadataList)
        assert mock_files_response["items"] == res.dump(camel_case=True)
        assert "bla" == jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["source"]
        assert 10 == jsgz_load(httpx2_mock.get_requests()[0].content)["limit"]

    def test_list_params(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(data_set_external_ids=["x"], limit=10)
        calls = httpx2_mock.get_requests()
        assert 1 == len(calls)
        expected = {
            "limit": 10,
            "filter": {
                "dataSetIds": [{"externalId": "x"}],
            },
        }
        assert expected == jsgz_load(calls[0].content)

    def test_list_subtrees(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(asset_subtree_ids=[1], asset_subtree_external_ids=["a"], limit=10)
        calls = httpx2_mock.get_requests()
        assert 1 == len(calls)
        expected = {"limit": 10, "filter": {"assetSubtreeIds": [{"id": 1}, {"externalId": "a"}]}}
        assert expected == jsgz_load(calls[0].content)

    def test_filter_directory(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(directory_prefix="/test", limit=10)
        calls = httpx2_mock.get_requests()
        assert len(calls) == 1
        assert jsgz_load(calls[0].content) == {"filter": {"directoryPrefix": "/test"}, "limit": 10}

    def test_filter_geo_location(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(
            geo_location=GeoLocationFilter(relation="within", shape=GeometryFilter(type="Point", coordinates=[35, 10])),
            limit=10,
        )
        calls = httpx2_mock.get_requests()
        assert len(calls) == 1
        assert jsgz_load(calls[0].content) == {
            "filter": {"geoLocation": {"relation": "within", "shape": {"type": "Point", "coordinates": [35, 10]}}},
            "limit": 10,
        }

    def test_list_with_time_dict(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(created_time={"min": 20})
        assert 20 == jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["createdTime"]["min"]
        assert "max" not in jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["createdTime"]

    def test_list_with_timestamp_range(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.list(created_time=TimestampRange(min=20))
        assert 20 == jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["createdTime"]["min"]
        assert "max" not in jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["createdTime"]

    def test_delete_single(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.delete(id=1)
        expected = {"items": [{"id": 1}], "ignoreUnknownIds": False}
        assert expected == jsgz_load(httpx2_mock.get_requests()[0].content)
        assert res is None

    def test_delete_multiple(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.delete(id=[1])
        assert res is None
        exp = {"items": [{"id": 1}], "ignoreUnknownIds": False}
        assert exp == jsgz_load(httpx2_mock.get_requests()[0].content)

    def test_update_with_resource_class(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.update(DefaultResourceGenerator.file_metadata(source="bla"))
        assert isinstance(res, FileMetadata)
        assert {"items": [{"id": 1, "update": {"source": {"set": "bla"}}}]} == jsgz_load(
            httpx2_mock.get_requests()[0].content
        )

    def test_update_with_update_class(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.update(FileMetadataUpdate(id=1).source.set("bla"))
        assert isinstance(res, FileMetadata)
        assert {"items": [{"id": 1, "update": {"source": {"set": "bla"}}}]} == jsgz_load(
            httpx2_mock.get_requests()[0].content
        )

    def test_update_with_update_class_using_instance_id(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.update(FileMetadataUpdate(instance_id=NodeId("foo", "bar")).source.set("bla"))
        assert isinstance(res, FileMetadata)
        assert {
            "items": [{"instanceId": {"space": "foo", "externalId": "bar"}, "update": {"source": {"set": "bla"}}}]
        } == jsgz_load(httpx2_mock.get_requests()[0].content)

    @pytest.mark.parametrize("extra_identifiers", (dict(id=1), dict(external_id="a"), dict(id=1, external_id="a")))
    def test_update_with_update_class_using_instance_id_and_other_identifier(
        self,
        extra_identifiers: dict[str, Any],
        cognite_client: CogniteClient,
        mock_files_response: dict[str, Any],
        httpx2_mock: HTTPXMock,
    ) -> None:
        with pytest.raises(ValueError, match=r"Exactly one of 'id', 'external_id' or 'instance_id' must be provided."):
            FileMetadataUpdate(instance_id=NodeId("foo", "bar"), **extra_identifiers)

    def test_update_labels_single(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.update([FileMetadataUpdate(id=1).labels.add("PUMP").labels.remove("WELL LOG")])
        expected = {"labels": {"add": [{"externalId": "PUMP"}], "remove": [{"externalId": "WELL LOG"}]}}
        assert jsgz_load(httpx2_mock.get_requests()[0].content)["items"][0]["update"] == expected

    def test_update_labels_multiple(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.update(
            [FileMetadataUpdate(id=1).labels.add(["PUMP", "ROTATING_EQUIPMENT"]).labels.remove(["WELL LOG"])]
        )
        expected = {
            "labels": {
                "add": [{"externalId": "PUMP"}, {"externalId": "ROTATING_EQUIPMENT"}],
                "remove": [{"externalId": "WELL LOG"}],
            }
        }
        assert jsgz_load(httpx2_mock.get_requests()[0].content)["items"][0]["update"] == expected

    def test_update_labels_resource_class(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        cognite_client.files.update(
            DefaultResourceGenerator.file_metadata(id=1, labels=[Label(external_id="Pump")], external_id="newId")
        )
        expected = {"externalId": {"set": "newId"}, "labels": {"set": [{"externalId": "Pump"}]}}
        assert expected == jsgz_load(httpx2_mock.get_requests()[0].content)["items"][0]["update"]

    def test_labels_filter_contains_all(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        my_label_filter = LabelFilter(contains_all=["WELL LOG", "VERIFIED"])
        cognite_client.files.list(labels=my_label_filter)
        assert jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["labels"] == {
            "containsAll": [{"externalId": "WELL LOG"}, {"externalId": "VERIFIED"}]
        }

    def test_labels_filter_contains_any(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        my_label_filter = LabelFilter(contains_any=["WELL LOG", "WELL REPORT"])
        cognite_client.files.list(labels=my_label_filter)
        assert jsgz_load(httpx2_mock.get_requests()[0].content)["filter"]["labels"] == {
            "containsAny": [{"externalId": "WELL LOG"}, {"externalId": "WELL REPORT"}]
        }

    def test_update_multiple(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.update(
            [FileMetadataUpdate(id=1).source.set(None), DefaultResourceGenerator.file_metadata(id=2, source="bla")]
        )
        assert isinstance(res, FileMetadataList)
        assert {
            "items": [
                {"id": 1, "update": {"source": {"setNull": True}}},
                {"id": 2, "update": {"source": {"set": "bla"}}},
            ]
        } == jsgz_load(httpx2_mock.get_requests()[0].content)

    def test_iter_chunk(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        for file in cognite_client.files(chunk_size=1):
            assert isinstance(file, FileMetadataList)
            assert mock_files_response["items"] == file.dump(camel_case=True)

    def test_search(
        self, cognite_client: CogniteClient, mock_files_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.search(filter=FileMetadataFilter(external_id_prefix="abc"))
        assert mock_files_response["items"] == res.dump(camel_case=True)
        assert {"search": {"name": None}, "filter": {"externalIdPrefix": "abc"}, "limit": 25} == jsgz_load(
            httpx2_mock.get_requests()[0].content
        )

    @pytest.mark.parametrize("filter_field", ["external_id_prefix", "externalIdPrefix"])
    def test_search_dict_filter(
        self,
        cognite_client: CogniteClient,
        mock_files_response: dict[str, Any],
        filter_field: str,
        httpx2_mock: HTTPXMock,
    ) -> None:
        res = cognite_client.files.search(filter={filter_field: "abc"})
        assert mock_files_response["items"] == res.dump(camel_case=True)
        assert {"search": {"name": None}, "filter": {"externalIdPrefix": "abc"}, "limit": 25} == jsgz_load(
            httpx2_mock.get_requests()[0].content
        )

    @pytest.mark.filterwarnings("error::DeprecationWarning")  # uses no deprecated endpoint internally
    def test_upload(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_file_upload_response: dict[str, Any],
        httpx2_mock: HTTPXMock,
    ) -> None:
        directory = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        path = os.path.join(directory, "file_for_test_upload_1.txt")
        res = cognite_client.files.upload(Path(path), name="bla", directory=directory)
        del mock_file_upload_response["uploadUrl"]
        assert FileMetadata.load(mock_file_upload_response) == res
        requests = httpx2_mock.get_requests()
        # Request 0: POST /files/initmultipartupload
        assert "/files/initmultipartupload" in str(requests[0].url)
        assert {"name": "bla", "directory": directory} == jsgz_load(requests[0].content)
        # Request 1: PUT part0
        assert "https://upload.here/part0" == str(requests[1].url)
        assert f"content1{os.linesep}".encode() == requests[1].content
        # Request 2: POST /files/completemultipartupload
        assert "/files/completemultipartupload" in str(requests[2].url)

    def test_upload_with_external_id(
        self, cognite_client: CogniteClient, mock_file_upload_response: dict[str, Any]
    ) -> None:
        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload", "file_for_test_upload_1.txt")
        cognite_client.files.upload(Path(path), external_id="blabla", name="bla", data_set_id=42)

    def test_upload_with_label(self, cognite_client: CogniteClient, mock_file_upload_response: dict[str, Any]) -> None:
        """
        Uploading a file with a label gave a `ValueError: Could not parse label: {'external_id': 'foo-bar'}` from v7.0.0
        """
        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload", "file_for_test_upload_1.txt")
        cognite_client.files.upload(Path(path), name="bla", labels=[Label("PUMP")])

    def test_upload_no_name(
        self, cognite_client: CogniteClient, mock_file_upload_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        directory = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        path = os.path.join(directory, "file_for_test_upload_1.txt")
        cognite_client.files.upload(Path(path), directory=directory)
        init_request = next(r for r in httpx2_mock.get_requests() if "/initmultipartupload" in str(r.url))
        assert {"name": "file_for_test_upload_1.txt", "directory": directory} == jsgz_load(init_request.content)

    def test_upload_set_directory(
        self, cognite_client: CogniteClient, mock_file_upload_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        set_dir = "/Some/custom/directory"
        directory = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        path = os.path.join(directory, "file_for_test_upload_1.txt")
        cognite_client.files.upload(Path(path), directory=set_dir)
        init_request = next(r for r in httpx2_mock.get_requests() if "/initmultipartupload" in str(r.url))
        assert {"name": "file_for_test_upload_1.txt", "directory": set_dir} == jsgz_load(init_request.content)

    def test_upload_from_directory(
        self, cognite_client: CogniteClient, mock_file_upload_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        res = cognite_client.files.upload(path=Path(path), asset_ids=[1, 2])
        del mock_file_upload_response["uploadUrl"]
        assert (
            FileMetadataList(
                [FileMetadata.load(mock_file_upload_response), FileMetadata.load(mock_file_upload_response)]
            )
            == res
        )
        # 2 files * 3 requests (init + put + complete) = 6
        assert 6 == len(httpx2_mock.get_requests())
        init_requests = [r for r in httpx2_mock.get_requests() if "/initmultipartupload" in str(r.url)]
        assert len(init_requests) == 2
        for request in init_requests:
            payload = jsgz_load(request.content)
            assert [1, 2] == payload["assetIds"]
            assert payload["name"] in ["file_for_test_upload_1.txt", "file_for_test_upload_2.txt"]

    def test_upload_from_directory_fails(
        self, cognite_client: CogniteClient, httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient
    ) -> None:
        for _ in range(2):
            httpx2_mock.add_response(
                method="POST",
                url=re.compile(re.escape(get_url(async_client.files) + "/files/initmultipartupload") + r"\?.*"),
                status_code=400,
                json={},
            )

        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        with pytest.raises(CogniteAPIError) as e:
            cognite_client.files.upload(path=Path(path))

        assert "file_for_test_upload_1.txt" in e.value.failed
        assert "file_for_test_upload_2.txt" in e.value.failed

    def test_upload_from_directory_recursively(
        self,
        cognite_client: CogniteClient,
        httpx2_mock: HTTPXMock,
        example_file: dict[str, Any],
        async_client: AsyncCogniteClient,
    ) -> None:
        multipart_response = {
            **example_file,
            "uploadUrls": ["https://upload.here/part0"],
            "uploadId": "test-upload-id",
        }
        httpx2_mock.add_response(
            method="POST",
            url=re.compile(re.escape(get_url(async_client.files) + "/files/initmultipartupload") + r"\?.*"),
            status_code=200,
            json=multipart_response,
            is_reusable=True,
        )
        httpx2_mock.add_response(
            method="PUT",
            url="https://upload.here/part0",
            status_code=200,
            is_reusable=True,
        )
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.files) + "/files/completemultipartupload",
            status_code=200,
            json={},
            is_reusable=True,
        )
        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload")
        res = cognite_client.files.upload(path=Path(path), recursive=True, asset_ids=[1, 2])
        del example_file["uploadUrl"]
        assert FileMetadataList([FileMetadata.load(example_file) for _ in range(3)]) == res
        # 3 files * 3 requests (init + put + complete) = 9
        assert 9 == len(httpx2_mock.get_requests())
        init_requests = [r for r in httpx2_mock.get_requests() if "/initmultipartupload" in str(r.url)]
        assert len(init_requests) == 3
        for request in init_requests:
            payload = jsgz_load(request.content)
            assert payload["name"] in [
                "file_for_test_upload_1.txt",
                "file_for_test_upload_2.txt",
                "file_for_test_upload_3.txt",
            ]
            assert [1, 2] == payload["assetIds"]

    def test_upload_from_memory(
        self, cognite_client: CogniteClient, mock_upload_bytes_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        res = cognite_client.files.upload_bytes(content=b"content", name="bla")
        del mock_upload_bytes_response["uploadUrl"]
        assert FileMetadata.load(mock_upload_bytes_response) == res
        assert "https://upload.here" == httpx2_mock.get_requests()[1].url
        assert {"name": "bla"} == jsgz_load(httpx2_mock.get_requests()[0].content)
        assert b"content" == httpx2_mock.get_requests()[1].content

    def test_upload_with_netloc(
        self, cognite_client: CogniteClient, mock_upload_bytes_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        """When uploading a file, the upload URL should be used as-is if it contains a netloc."""
        cognite_client.files.upload_bytes(content=b"content", name="bla")
        assert httpx2_mock.get_requests()[1].url == "https://upload.here"

    def test_upload_without_netloc(
        self,
        cognite_client: CogniteClient,
        mock_file_upload_response_without_netloc_in_upload_url: dict[str, Any],
        httpx2_mock: HTTPXMock,
    ) -> None:
        """When uploading a file, the upload URL should be appended to the base URL if it does not contain a netloc."""
        cognite_client.files.upload_bytes(content=b"content", name="bla")
        assert httpx2_mock.get_requests()[1].url == "https://api.cognitedata.com/upload/here/to/some/path"

    def test_upload_using_file_handle(
        self, cognite_client: CogniteClient, mock_upload_bytes_response: dict[str, Any], httpx2_mock: HTTPXMock
    ) -> None:
        path = os.path.join(os.path.dirname(__file__), "files_for_test_upload", "file_for_test_upload_1.txt")
        with open(path, "rb") as fh:
            res = cognite_client.files.upload_bytes(fh, name="bla")
        del mock_upload_bytes_response["uploadUrl"]
        assert FileMetadata.load(mock_upload_bytes_response) == res
        assert "https://upload.here" == httpx2_mock.get_requests()[1].url
        assert {"name": "bla"} == jsgz_load(httpx2_mock.get_requests()[0].content)
        assert f"content1{os.linesep}".encode() == httpx2_mock.get_requests()[1].content

    def test_upload_path_does_not_exist(self, cognite_client: CogniteClient) -> None:
        with pytest.raises(FileNotFoundError):
            cognite_client.files.upload(path=Path("/no/such/path"))

    def test_upload_bytes_400_raises_file_upload_error(
        self,
        cognite_client: CogniteClient,
        example_file: dict[str, Any],
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
    ) -> None:
        """Bug in 8.0.0 to 8.6.0: a 400 from the blob storage PUT raised CogniteHTTPStatusError instead of CogniteFileUploadError."""
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.files) + "/files?overwrite=false",
            status_code=200,
            json=example_file,
        )
        httpx2_mock.add_response(method="PUT", url="https://upload.here", status_code=400, text="Bad Request")

        with pytest.raises(CogniteFileUploadError) as exc_info:
            cognite_client.files.upload_bytes(content=b"content", name="bla")

        assert exc_info.value.code == 400

    @pytest.mark.parametrize("method", ["upload_bytes", "upload", "upload_content"])
    def test_upload_content_encoding(
        self,
        method: str,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        example_file: dict[str, Any],
        httpx2_mock: HTTPXMock,
        request: pytest.FixtureRequest,
        tmp_path: Path,
    ) -> None:
        path = tmp_path / "data.gz"
        path.write_bytes(b"compressed")
        match method:
            case "upload_bytes":
                request.getfixturevalue("mock_upload_bytes_response")
                cognite_client.files.upload_bytes(b"compressed", name="bla", content_encoding="gzip")
                assert httpx2_mock.get_requests()[1].headers["Content-Encoding"] == "gzip"
                return
            case "upload":
                request.getfixturevalue("mock_file_upload_response")
                cognite_client.files.upload(path, content_encoding="gzip")
            case "upload_content":
                httpx2_mock.add_response(
                    method="POST",
                    url=re.compile(re.escape(get_url(async_client.files) + "/files/multiuploadlink") + r"\?.*"),
                    json={"items": [{**example_file, "uploadUrls": ["https://upload.here/part0"], "uploadId": "x"}]},
                )
                httpx2_mock.add_response(method="PUT", url="https://upload.here/part0")
                httpx2_mock.add_response(
                    method="POST", url=get_url(async_client.files) + "/files/completemultipartupload", json={}
                )
                cognite_client.files.upload_content(path, external_id="abc", content_encoding="gzip")

        # Multipart: the encoding is set when initiating the upload, not per part:
        init_body = jsgz_load(httpx2_mock.get_requests()[0].content)
        assert init_body.get("contentEncoding", init_body.get("items", [{}])[0].get("contentEncoding")) == "gzip"
        assert "Content-Encoding" not in httpx2_mock.get_requests()[1].headers

    def test_upload_content_part_400_raises_file_upload_error(
        self,
        cognite_client: CogniteClient,
        example_file: dict[str, Any],
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
        tmp_path: Path,
    ) -> None:
        """Bug in 8.0.0 to 8.6.0: a 400 from the blob storage PUT during multipart upload raised CogniteHTTPStatusError
        instead of CogniteFileUploadError.
        """
        multipart_response = {
            "items": [{**example_file, "uploadUrls": ["https://upload.here/part0"], "uploadId": "test-id"}]
        }
        httpx2_mock.add_response(
            method="POST",
            url=re.compile(re.escape(get_url(async_client.files) + "/files/multiuploadlink") + r"\?.*"),
            status_code=200,
            json=multipart_response,
        )
        httpx2_mock.add_response(method="PUT", url="https://upload.here/part0", status_code=400, text="Bad Request")

        test_file = tmp_path / "test.bin"
        test_file.write_bytes(b"x")

        with pytest.raises(CogniteFileUploadError) as exc_info:
            cognite_client.files.upload_content(path=test_file, instance_id=NodeId("test-space", "test-0001"))

        assert exc_info.value.code == 400

    @pytest.mark.parametrize(
        "file_size, expected_parts",
        [
            (0, 1),
            (1000, 1),
            (5 * 1024 * 1024 - 1, 1),  # 5 MiB - 1 byte
            (5 * 1024 * 1024, 1),  # 5 MiB
            (5 * 1024 * 1024 + 1, 1),  # 5 MiB + 1 byte
            (10 * 1024 * 1024, 1),  # 10 MiB
            (100 * 1024 * 1024, 2),  # 100 MiB
            (1 * 1024 * 1024 * 1024, 21),  # 1 GiB
            (10 * 1024 * 1024 * 1024, 205),  # 10 GiB
            (100 * 1024 * 1024 * 1024, 250),  # 100 GiB
            (200 * 1024 * 1024 * 1024, 250),  # 200 GiB
            (250 * 4000 * 1024 * 1024, 250),  # 1 000 000 MiB - max total size for multipart upload
        ],
    )
    def test_calculate_part_size_and_count(
        self, async_client: AsyncCogniteClient, file_size: int, expected_parts: int
    ) -> None:
        part_size, num_parts = async_client.files.calculate_part_size_and_count(file_size)
        assert part_size >= FILE_MIN_MULTIPART_SIZE, f"{file_size=}: part_size {part_size} < 5 MiB"
        assert num_parts == expected_parts, f"{file_size=}: expected {expected_parts} parts but got {num_parts}"

    @pytest.mark.filterwarnings("error::DeprecationWarning")  # uses no deprecated endpoint internally
    def test_download(self, cognite_client: CogniteClient, mock_file_download_response: HTTPXMock) -> None:
        with TemporaryDirectory() as tmpdir:  # TODO: Use tmp_path?
            res = cognite_client.files.download(directory=tmpdir, id=[1], external_id=["2"])
            assert {"ignoreUnknownIds": False, "items": [{"id": 1}, {"externalId": "2"}]} == jsgz_load(
                mock_file_download_response.get_requests()[0].content
            )
            assert res is None
            fp1 = os.path.join(tmpdir, "file1")
            fp2 = os.path.join(tmpdir, "file2")
            assert os.path.isfile(fp1)
            assert os.path.isfile(fp2)
            with open(fp1, "rb") as fh:
                assert b"content1" == fh.read()
            with open(fp2, "rb") as fh:
                assert b"content2" == fh.read()

    @pytest.mark.parametrize(
        "input_list,expected_output_list",
        [
            (["a.txt", "a.txt"], ["a.txt", "a(1).txt"]),
            (["a.txt", "a.txt", "a(1).txt"], ["a.txt", "a(2).txt", "a(1).txt"]),
            (["a.txt", "file", "a(1).txt", "a.txt", "file"], ["a.txt", "file", "a(1).txt", "a(2).txt", "file(1)"]),
            (
                [
                    "posixfolder/a.txt",
                    "posixfolder/a.txt",
                    r"winfolder\a.txt",
                    r"winfolder\a.txt",
                ],
                [
                    "posixfolder/a.txt",
                    "posixfolder/a(1).txt",
                    r"winfolder\a.txt",
                    r"winfolder\a(1).txt",
                ],
            ),
            (
                ["folder/sub.folder/arch.tar.gz", "folder/sub.folder/arch.tar.gz"],
                ["folder/sub.folder/arch.tar.gz", "folder/sub.folder/arch(1).tar.gz"],
            ),
        ],
    )
    def test_create_unique_file_names(
        self, async_client: AsyncCogniteClient, input_list: list[str], expected_output_list: list[str]
    ) -> None:
        input_path_list = list(map(Path, input_list))
        expected_output_path_list = list(map(Path, expected_output_list))
        assert async_client.files._create_unique_file_names(input_path_list) == expected_output_path_list

    def test_download_with_duplicate_names(
        self,
        tmp_path: Path,
        cognite_client: CogniteClient,
        mock_file_download_response_with_folder_structure_same_name: HTTPXMock,
    ) -> None:
        cognite_client.files.download(
            directory=tmp_path,
            id=[1],
            external_id=["2"],
            keep_directory_structure=False,
            resolve_duplicate_file_names=True,
        )
        assert {"ignoreUnknownIds": False, "items": [{"id": 1}, {"externalId": "2"}]} == jsgz_load(
            mock_file_download_response_with_folder_structure_same_name.get_requests()[0].content
        )
        fp1 = tmp_path / "file_a"
        fp2 = tmp_path / "file_a(1)"
        assert fp1.is_file()
        assert fp2.is_file()

    def test_download_with_folder_structure(
        self,
        tmp_path: Path,
        cognite_client: CogniteClient,
        mock_file_download_response_with_folder_structure_same_name: HTTPXMock,
    ) -> None:
        cognite_client.files.download(directory=tmp_path, id=[1], external_id=["2"], keep_directory_structure=True)
        assert {"ignoreUnknownIds": False, "items": [{"id": 1}, {"externalId": "2"}]} == jsgz_load(
            mock_file_download_response_with_folder_structure_same_name.get_requests()[0].content
        )
        fp1 = tmp_path / "rootdir/subdir/file_a"
        fp2 = tmp_path / "file_a"
        assert fp1.is_file()
        assert fp2.is_file()
        assert fp1.read_text() == "contentSubDir"
        assert fp2.read_text() == "contentNoDir"

    @pytest.fixture
    def mock_byids_response__file_with_double_dots(
        self, httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
    ) -> HTTPXMock:
        filename = "../file1"
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.files) + "/files/byids",
            status_code=200,
            json={
                "items": [
                    {
                        "id": 1,
                        "name": filename,
                        "uploaded": False,
                        "createdTime": 123,
                        "lastUpdatedTime": 123,
                    }
                ]
            },
        )
        return httpx2_mock

    def test_download_file_outside_download_directory(
        self, cognite_client: CogniteClient, mock_byids_response__file_with_double_dots: HTTPXMock
    ) -> None:
        with TemporaryDirectory() as directory:
            with pytest.raises(RuntimeError, match="not inside download directory"):
                cognite_client.files.download(directory=directory, id=[1])

    @staticmethod
    def _file_metadata(directory: str, name: str = "report.pdf") -> FileMetadata:
        return FileMetadata(id=1, uploaded=False, created_time=0, last_updated_time=0, name=name, directory=directory)

    @pytest.mark.parametrize(
        "raw_directory,expected_relative_parts",
        [
            ("/a/b", ("a", "b")),
            ("//attacker-chosen/path", ("attacker-chosen", "path")),
            ("///attacker-chosen/path", ("attacker-chosen", "path")),
        ],
    )
    def test_get_ids_filepaths_directories_normalizes_leading_slashes(
        self, tmp_path: Path, raw_directory: str, expected_relative_parts: tuple[str, ...]
    ) -> None:
        metadata = self._file_metadata(raw_directory)
        _, filepaths, directories = FilesAPI._get_ids_filepaths_directories(
            tmp_path, {1: metadata}, keep_directory_structure=True
        )
        expected_directory = tmp_path.joinpath(*expected_relative_parts)
        assert directories == [expected_directory]
        assert filepaths == [expected_directory / "report.pdf"]
        assert directories[0].resolve().is_relative_to(tmp_path.resolve())

    def test_get_ids_filepaths_directories_rejects_parent_traversal(self, tmp_path: Path) -> None:
        metadata = self._file_metadata("/../../etc", name="passwd")
        with pytest.raises(RuntimeError, match=r"has a directory \('/\.\./\.\./etc'\) that resolves outside"):
            FilesAPI._get_ids_filepaths_directories(tmp_path, {1: metadata}, keep_directory_structure=True)

    def test_get_ids_filepaths_directories_ignores_directory_when_not_keeping_structure(self, tmp_path: Path) -> None:
        metadata = self._file_metadata("//attacker-chosen/path")
        _, filepaths, directories = FilesAPI._get_ids_filepaths_directories(
            tmp_path, {1: metadata}, keep_directory_structure=False
        )
        assert directories == [tmp_path]
        assert filepaths == [tmp_path / "report.pdf"]

    @pytest.fixture
    def mock_byids_response__file_with_escaping_directory(
        self, httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
    ) -> HTTPXMock:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.files) + "/files/byids",
            status_code=200,
            json={
                "items": [
                    {
                        "id": 1,
                        "name": "file1",
                        "directory": "/../../escaped",
                        "uploaded": False,
                        "createdTime": 123,
                        "lastUpdatedTime": 123,
                    }
                ]
            },
        )
        return httpx2_mock

    def test_download_with_keep_directory_structure_rejects_traversal_before_mkdir(
        self,
        tmp_path: Path,
        cognite_client: CogniteClient,
        mock_byids_response__file_with_escaping_directory: HTTPXMock,
    ) -> None:
        with pytest.raises(RuntimeError, match=r"has a directory \('/\.\./\.\./escaped'\) that resolves outside"):
            cognite_client.files.download(directory=tmp_path, id=[1], keep_directory_structure=True)
        assert not any(tmp_path.parent.glob("escaped"))
        assert list(tmp_path.iterdir()) == []

    def test_download_one_file_fails(
        self, cognite_client: CogniteClient, mock_file_download_response_one_fails: HTTPXMock
    ) -> None:
        with TemporaryDirectory() as directory:
            with pytest.raises(CogniteAPIError) as e:
                cognite_client.files.download(directory=directory, id=[1], external_id="fail")
            assert [
                DefaultResourceGenerator.file_metadata(id=1, name="file1", external_id="success", uploaded=False)
            ] == e.value.successful
            assert [
                DefaultResourceGenerator.file_metadata(id=2, name="file2", external_id="fail", uploaded=False)
            ] == e.value.failed
            assert os.path.isfile(os.path.join(directory, "file1"))

    def test_download_file_to_path(self, cognite_client: CogniteClient, mock_file_download_response: HTTPXMock) -> None:
        with TemporaryDirectory() as directory:
            file_path = os.path.join(directory, "my_downloaded_file.txt")
            res = cognite_client.files.download_to_path(path=Path(file_path), id=1)
            assert res is None
            assert os.path.isfile(file_path)
            with open(file_path, "rb") as f:
                assert b"content1" == f.read()

    def test_download_to_memory(self, cognite_client: CogniteClient, mock_file_download_response: HTTPXMock) -> None:
        res = cognite_client.files.download_bytes(id=1)
        assert {"items": [{"id": 1}]} == jsgz_load(mock_file_download_response.get_requests()[0].content)
        assert res == b"content1"

    def test_download_ids_over_limit(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_file_download_response: HTTPXMock,
        set_request_limit: Callable,
        tmp_path: Path,
    ) -> None:
        set_request_limit(async_client.files, 1)

        res = cognite_client.files.download(directory=tmp_path, id=[1], external_id=["2"])
        assert res is None

        bodies = [jsgz_load(req.content) for req in mock_file_download_response.get_requests()[:2]]
        assert {"ignoreUnknownIds": False, "items": [{"id": 1}]} in bodies
        assert {"ignoreUnknownIds": False, "items": [{"externalId": "2"}]} in bodies
        assert (tmp_path / "file1").is_file()
        assert (tmp_path / "file2").is_file()

    def test_files_update_object(self, mock_geo_location: GeoLocation) -> None:
        update = (
            FileMetadataUpdate(1)
            .asset_ids.add([])
            .asset_ids.remove([])
            .external_id.set("1")
            .external_id.set(None)
            .directory.set("/some/new/directory")
            .metadata.add({})
            .metadata.remove([])
            .labels.add(["WELL LOG"])
            .labels.remove(["CV"])
            .geo_location.set(mock_geo_location)
            .geo_location.set(None)
            .source.set(1)
            .source.set(None)
        )
        assert isinstance(update, FileMetadataUpdate)

    @pytest.mark.parametrize(
        ["data_set_id", "api_error", "expected_error", "expected_error_message"],
        [
            (
                12345,
                CogniteAPIError(
                    message="Resource not found. This may also be due to insufficient access rights.",
                    code=403,
                    x_request_id="abc123",
                ),
                CogniteAuthorizationError,
                "Could not create a file due to insufficient access rights.",
            ),
            (
                None,
                CogniteAPIError(
                    message="Resource not found. This may also be due to insufficient access rights.",
                    code=403,
                    x_request_id="abc123",
                ),
                CogniteAuthorizationError,
                "Could not create a file due to insufficient access rights. Try to provide a data_set_id.",
            ),
            (
                12345,
                CogniteAPIError(message="Bad request.", code=400, x_request_id="abc123"),
                CogniteAPIError,
                "Bad request.",
            ),
            (
                None,
                CogniteAPIError(message="Bad request.", code=400, x_request_id="abc123"),
                CogniteAPIError,
                "Bad request.",
            ),
        ],
    )
    def test_upload_bytes_post_error(
        self,
        cognite_client: CogniteClient,
        data_set_id: int,
        api_error: CogniteAPIError,
        expected_error: type[CogniteAPIError],
        expected_error_message: str,
        async_client: AsyncCogniteClient,
    ) -> None:
        def raise_api_error(*args: Any, **kwargs: Any) -> NoReturn:
            raise api_error

        async_client.files._post = raise_api_error  # type: ignore[method-assign]

        with pytest.raises(expected_error) as e:
            cognite_client.files.upload_bytes(content=b"content", name="bla", data_set_id=data_set_id)

        assert e.value.message == expected_error_message
        assert e.value.code == api_error.code
        assert e.value.x_request_id == api_error.x_request_id

    def test_upload_file_exceeds_maximum_size(self, async_client: AsyncCogniteClient) -> None:
        too_large = FILE_MAX_MULTIPART_COUNT * FILE_MAX_MULTIPART_SIZE + 1
        with pytest.raises(ValueError, match="exceeds the maximum supported size"):
            async_client.files.calculate_part_size_and_count(too_large)

    def _measure_peak_concurrent_upload_parts(
        self,
        async_client: AsyncCogniteClient,
        upload_fn: Callable[[], Any],
        session_method: str,
        num_parts: int,
    ) -> int:
        """Run upload_fn with upload_part_async mocked and measure the peak number of concurrent calls."""
        active = 0
        peak = 0

        async def fake_upload_part_async(*args: Any, **kwargs: Any) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0)  # yield so the event loop can start other parts
            active -= 1

        mock_session = AsyncMock()
        mock_session.file_metadata = FileMetadata(
            id=1, name="test.bin", uploaded=True, created_time=0, last_updated_time=0
        )
        mock_session.upload_part_async.side_effect = fake_upload_part_async

        with (
            patch.object(async_client.files, "calculate_part_size_and_count", return_value=(1, num_parts)),
            patch.object(async_client.files, session_method, new=AsyncMock(return_value=mock_session)),
        ):
            upload_fn()

        return peak

    def test_upload_content_semaphore_limits_concurrent_parts(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        tmp_path: Path,
    ) -> None:
        """Peak concurrent part uploads must not exceed the open_files semaphore capacity."""
        concurrency_limit = global_config.concurrency_settings.files.open_files
        test_file = tmp_path / "test.bin"
        test_file.write_bytes(b"x")

        peak = self._measure_peak_concurrent_upload_parts(
            async_client,
            lambda: cognite_client.files.upload_content(test_file, external_id="test"),
            "multipart_upload_content_session",
            num_parts=concurrency_limit + 2,
        )

        assert peak == concurrency_limit

    @pytest.mark.parametrize(
        "files_to_create",
        [["test.bin"], ["file_0.bin", "file_1.bin"]],
        ids=["single_file", "directory"],
    )
    def test_upload_semaphore_limits_concurrent_parts(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        tmp_path: Path,
        files_to_create: list[str],
    ) -> None:
        """Peak concurrent part uploads must not exceed the open_files semaphore capacity.
        For a directory upload the semaphore is shared across all files."""
        concurrency_limit = global_config.concurrency_settings.files.open_files
        for filename in files_to_create:
            (tmp_path / filename).write_bytes(b"x")
        path = tmp_path / files_to_create[0] if len(files_to_create) == 1 else tmp_path

        peak = self._measure_peak_concurrent_upload_parts(
            async_client,
            lambda: cognite_client.files.upload(path, external_id="test" if path.is_file() else None),
            "_init_multipart_upload_session",
            num_parts=concurrency_limit + 2,
        )

        assert peak == concurrency_limit


@pytest.fixture
def lying_stat(monkeypatch: pytest.MonkeyPatch) -> None:
    """Monkeypatch Path.stat to report st_size=0, mimicking Pyodide's broken fstat."""
    monkeypatch.setattr(Path, "stat", lambda _path, **_kw: SimpleNamespace(st_size=0))


class TestGetFileSize:
    def test_browser_falls_back_to_seek_when_stat_lies(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lying_stat: None
    ) -> None:
        """Pyodide /drive/... regression: stat reports 0 but the file -has- bytes."""
        p = tmp_path / "lied_about.bin"
        p.write_bytes(b"hey\nyo\n")  # 7 bytes really on disk
        # We have to pretend we are running in the browser with Pyodide:
        monkeypatch.setattr("cognite.client._api.files._RUNNING_IN_PYODIDE", True)

        # Sanity-check that stat is now lying:
        assert p.stat().st_size == 0
        # The helper should still report correct size:
        assert FilesAPI._get_file_size(p) == 7

    def test_empty_file_in_browser_still_reports_zero(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """A genuinely empty file must still report size=0 in browser mode."""
        p = tmp_path / "empty.bin"
        p.touch()
        monkeypatch.setattr("cognite.client._api.files._RUNNING_IN_PYODIDE", True)

        assert FilesAPI._get_file_size(p) == 0

    def test_returns_stat_size_for_non_empty_file(self, tmp_path: Path) -> None:
        p = tmp_path / "x.bin"
        p.write_bytes(b"hello world")
        assert FilesAPI._get_file_size(p) == 11

    def test_returns_zero_for_genuinely_empty_file(self, tmp_path: Path) -> None:
        p = tmp_path / "empty.bin"
        p.touch()
        assert FilesAPI._get_file_size(p) == 0


@pytest.fixture
def mock_files_empty(
    httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
) -> HTTPXMock:
    url_pattern = re.compile(re.escape(get_url(async_client.files)) + "/.+")
    httpx2_mock.add_response(method="POST", url=url_pattern, status_code=200, json={"items": []})
    return httpx2_mock


@pytest.mark.dsl
class TestPandasIntegration:
    def test_file_list_to_pandas(self, cognite_client: CogniteClient, mock_files_response: dict[str, Any]) -> None:
        import pandas as pd

        df = cognite_client.files.list().to_pandas()
        assert isinstance(df, pd.DataFrame)
        assert 1 == df.shape[0]
        assert {"metadata-key": "metadata-value"} == df["metadata"][0]

    def test_file_list_to_pandas_empty(self, cognite_client: CogniteClient, mock_files_empty: HTTPXMock) -> None:
        import pandas as pd

        df = cognite_client.files.list().to_pandas()
        assert isinstance(df, pd.DataFrame)
        assert df.empty

    def test_file_to_pandas(self, cognite_client: CogniteClient, mock_files_response: dict[str, Any]) -> None:
        import pandas as pd

        file = get_or_raise(cognite_client.files.retrieve(id=1))
        df = file.to_pandas(expand_metadata=True, metadata_prefix="", camel_case=True)
        assert isinstance(df, pd.DataFrame)
        assert "metadata" not in df.columns
        assert [1] == df.at["assetIds", "value"]
        assert "metadata-value" == df.at["metadata-key", "value"]
