from __future__ import annotations

import asyncio
import gc
import gzip
import itertools
import math
import re
import unittest
import warnings
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from random import choice, randint, random, shuffle
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
from _pytest.monkeypatch import MonkeyPatch
from httpx2 import Response
from pytest_httpx2 import HTTPXMock

import cognite.client._api.datapoints_io as dps_io  # for mocking
from cognite.client import AsyncCogniteClient
from cognite.client._api.datapoints_io import StateDatapointsPoster, _InsertDatapoint
from cognite.client._proto.data_point_insertion_request_pb2 import DataPointInsertionRequest
from cognite.client._proto.data_point_list_response_pb2 import (
    TIMESERIES_TYPE_STRING,
    DataPointListItem,
    DataPointListResponse,
)
from cognite.client._proto.data_points_pb2 import (
    AggregateDatapoint,
    AggregateDatapoints,
    NumericDatapoint,
    NumericDatapoints,
    StringAggregateDatapoint,
    StringAggregateDatapoints,
)
from cognite.client.config import global_config
from cognite.client.data_classes import (
    Datapoint,
    Datapoints,
    DatapointsArray,
    DatapointsList,
    DatapointsQuery,
    GapFillOptions,
    LatestDatapointQuery,
    StateDatapointsInsert,
    StateDatapointWrite,
)
from cognite.client.data_classes.data_modeling.ids import NodeId
from cognite.client.data_classes.datapoints import LatestDatapoint, LatestDatapointList
from cognite.client.exceptions import CogniteAPIError, CogniteNotFoundError
from cognite.client.utils._experimental import FeaturePreviewWarning
from cognite.client.utils._identifier import Identifier
from cognite.client.utils._time import datetime_to_ms, granularity_to_ms
from tests.utils import (
    PANDAS_STR_DTYPE,
    PANDAS_TS_UNIT,
    get_or_raise,
    get_url,
    jsgz_load,
    override_semaphore,
    random_gamma_dist_integer,
)

if TYPE_CHECKING:
    from cognite.client import CogniteClient


@pytest.fixture
def mock_retrieve_latest(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> Iterator[HTTPXMock]:
    def request_callback(request: Any) -> Response:
        payload = jsgz_load(request.content)

        items = []
        for latest_query in payload["items"]:
            id = latest_query.get("id", -1)
            external_id = latest_query.get("externalId", "-1")
            before = latest_query.get("before", 10001)
            items.append(
                {
                    "id": id,
                    "externalId": external_id,
                    "isString": False,
                    "isStep": False,
                    "type": "numeric",
                    "datapoints": [{"timestamp": before - 1, "value": random()}],
                }
            )
        return Response(200, headers={}, json={"items": items})

    httpx2_mock.add_callback(
        request_callback,
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data/latest"),
        match_headers={"content-type": "application/json"},
    )
    yield httpx2_mock


@pytest.fixture
def mock_retrieve_latest_empty(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data/latest"),
        status_code=200,
        json={
            "items": [
                {"id": 1, "externalId": "1", "isString": False, "isStep": True, "type": "numeric", "datapoints": []},
                {"id": 2, "isString": False, "isStep": False, "externalId": "2", "type": "numeric", "datapoints": []},
            ]
        },
    )
    return httpx2_mock


@pytest.fixture
def mock_retrieve_latest_with_failure(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data/latest"),
        status_code=200,
        json={
            "items": [
                {"id": 1, "externalId": "1", "isString": False, "isStep": False, "type": "numeric", "datapoints": []},
                {"id": 2, "externalId": "2", "isString": False, "isStep": False, "type": "numeric", "datapoints": []},
            ]
        },
    )
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data/latest"),
        status_code=500,
        json={"error": {"code": 500, "message": "Internal Server Error"}},
    )
    return httpx2_mock


class TestGetLatest:
    def test_retrieve_latest(self, cognite_client: CogniteClient, mock_retrieve_latest: Any) -> None:
        res = cognite_client.time_series.data.retrieve_latest(id=1)
        assert isinstance(res, LatestDatapoint)
        assert res.has_datapoint
        assert isinstance(res.timestamp, datetime)
        assert isinstance(res.value, float)

    def test_retrieve_latest_multiple_ts(self, cognite_client: CogniteClient, mock_retrieve_latest: Any) -> None:
        res = cognite_client.time_series.data.retrieve_latest(id=1, external_id="2")
        assert isinstance(res, LatestDatapointList)
        for dp in res:
            assert isinstance(dp.timestamp, datetime)
            assert isinstance(dp.value, float)

    def test_retrieve_latest_with_before(self, cognite_client: CogniteClient, mock_retrieve_latest: Any) -> None:
        res = cognite_client.time_series.data.retrieve_latest(id=1, before=10)
        assert isinstance(res, LatestDatapoint)
        assert 9 == datetime_to_ms(get_or_raise(res.timestamp))
        assert 9 == res.timestamp_ms
        assert isinstance(res.value, float)

    def test_retrieve_latest_multiple_ts_with_before(
        self, cognite_client: CogniteClient, mock_retrieve_latest: Any
    ) -> None:
        res = cognite_client.time_series.data.retrieve_latest(id=[1, 2], external_id=["1", "2"], before=10)
        assert isinstance(res, LatestDatapointList)
        for dp in res:
            assert 9 == datetime_to_ms(get_or_raise(dp.timestamp))
            assert isinstance(dp.value, float)

    def test_retrieve_latest_empty(self, cognite_client: CogniteClient, mock_retrieve_latest_empty: HTTPXMock) -> None:
        res = cognite_client.time_series.data.retrieve_latest(id=1)
        assert isinstance(res, LatestDatapoint)
        assert not res.has_datapoint
        with pytest.raises(ValueError, match="No datapoint exists"):
            res.timestamp_ms

    def test_retrieve_latest_multiple_ts_empty(
        self, cognite_client: CogniteClient, mock_retrieve_latest_empty: HTTPXMock
    ) -> None:
        res_list = cognite_client.time_series.data.retrieve_latest(id=[1, 2])
        assert isinstance(res_list, LatestDatapointList)
        assert 2 == len(res_list)
        for res in res_list:
            assert not res.has_datapoint

    def test_retrieve_latest_concurrent_fails(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_retrieve_latest_with_failure: HTTPXMock,
        monkeypatch: MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_RETRIEVE_LATEST_LIMIT", 2)
        with pytest.raises(CogniteAPIError) as e:
            cognite_client.time_series.data.retrieve_latest(id=[1, 2, 3])
        assert e.value.code == 500

    @pytest.mark.parametrize(
        "id, external_id, instance_id, pass_as, err_msg",
        (
            (None, None, None, "id", "Exactly one of id, external id, or instance_id must be specified, got neither"),
            (
                None,
                None,
                None,
                "external_id",
                "Exactly one of id, external id, or instance_id must be specified, got neither",
            ),
            (None, "foo", None, "id", "Missing 'id' from: 'LatestDatapointQuery"),
            (123, None, None, "external_id", "Missing 'external_id' from: 'LatestDatapointQuery"),
            (123, "foo", None, "id", "Exactly one of id, external id, or instance_id must be specified, got multiple"),
            (
                123,
                "foo",
                None,
                "external_id",
                "Exactly one of id, external id, or instance_id must be specified, got multiple",
            ),
        ),
    )
    def test_using_latest_datapoint_query__fails_wrong_ident(
        self,
        cognite_client: CogniteClient,
        id: int | None,
        external_id: str | None,
        instance_id: NodeId | None,
        pass_as: str,
        err_msg: str,
        async_client: AsyncCogniteClient,
    ) -> None:
        # Pass directly
        with pytest.raises(ValueError, match=err_msg):
            ldq = LatestDatapointQuery(id, external_id, instance_id)
            if pass_as == "external_id":
                cognite_client.time_series.data.retrieve_latest(external_id=ldq)
            elif pass_as == "id":
                cognite_client.time_series.data.retrieve_latest(id=ldq)

        # Pass as a part of a list
        with pytest.raises(ValueError, match=err_msg):
            ldq = LatestDatapointQuery(id, external_id, instance_id)

            if pass_as == "external_id":
                cognite_client.time_series.data.retrieve_latest(external_id=["foo", ldq, ldq, "foo"])
            elif pass_as == "id":
                cognite_client.time_series.data.retrieve_latest(id=[123, ldq, ldq, 123])


def _decode_insert_request(request: Any) -> DataPointInsertionRequest:
    content = request.content
    if request.headers.get("content-encoding") == "gzip":
        content = gzip.decompress(content)
    return DataPointInsertionRequest.FromString(content)


def proto_insert_load(request: Any) -> dict[str, Any]:
    """Decode a protobuf insertion request into the shape of the equivalent JSON payload"""
    items = []
    for item in _decode_insert_request(request).items:
        match item.WhichOneof("timeSeriesReference"):
            case "instanceId":
                dct: dict[str, Any] = {
                    "instanceId": {"space": item.instanceId.space, "externalId": item.instanceId.externalId}
                }
            case name:
                dct = {name: getattr(item, name)}

        dps = getattr(item, item.WhichOneof("datapointType"))
        dct["datapoints"] = [
            {
                "timestamp": dp.timestamp,
                "value": None if dp.nullValue else dp.value,
                **(
                    {"status": {k: v for k, v in (("code", dp.status.code), ("symbol", dp.status.symbol)) if v}}
                    if dp.HasField("status")
                    else {}
                ),
            }
            for dp in dps.datapoints
        ]
        items.append(dct)
    return {"items": items}


@pytest.fixture
def mock_post_datapoints(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data"),
        status_code=200,
        json={},
        is_reusable=True,
    )
    return httpx2_mock


@pytest.fixture
def mock_post_datapoints_400(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data"),
        status_code=400,
        json={"error": {"message": "Ts not found", "missing": [{"externalId": "does_not_exist"}]}},
    )
    return httpx2_mock


@pytest.mark.allow_no_semaphore(
    "The datapoints poster holds the semaphore via outer 'async with' for memory "
    "backpressure, then passes None to _post to avoid double-acquiring."
)
class TestInsertDatapoints:
    def test_insert_tuples(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        dps = [(i * 1e11, i) for i in range(1, 11)]
        res = cognite_client.time_series.data.insert(dps, id=1)
        assert res is None
        assert {
            "items": [{"id": 1, "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 11)]}]
        } == proto_insert_load(mock_post_datapoints.get_requests()[0])

    def test_insert_dicts(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        dps: list[dict] = [{"timestamp": i * 1e11, "value": i} for i in range(1, 11)]
        res = cognite_client.time_series.data.insert(dps, id=1)
        assert res is None
        assert {
            "items": [{"id": 1, "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 11)]}]
        } == proto_insert_load(mock_post_datapoints.get_requests()[0])

    def test_by_external_id(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        dps = [(i * 1e11, i) for i in range(1, 11)]
        cognite_client.time_series.data.insert(dps, external_id="1")
        assert {
            "items": [
                {"externalId": "1", "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 11)]}
            ]
        } == proto_insert_load(mock_post_datapoints.get_requests()[0])

    @pytest.mark.parametrize("ts_key, value_key", [("timestamp", "values"), ("timstamp", "value")])
    def test_invalid_datapoints_keys(self, cognite_client: CogniteClient, ts_key: str, value_key: str) -> None:
        dps: list[dict] = [{ts_key: i * 1e11, value_key: i} for i in range(1, 11)]
        with pytest.raises(KeyError, match="A datapoint is missing one or both keys"):
            cognite_client.time_series.data.insert(dps, id=1)

    def test_insert_datapoints_over_limit(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_post_datapoints: HTTPXMock,
        monkeypatch: MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", 5)
        monkeypatch.setattr(async_client.time_series.data, "_POST_DPS_OBJECTS_LIMIT", 5)
        dps = [(i * 1e11, i) for i in range(1, 11)]
        res = cognite_client.time_series.data.insert(dps, id=1)
        assert res is None
        request_bodies = [proto_insert_load(call) for call in mock_post_datapoints.get_requests()]
        assert {
            "items": [{"id": 1, "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 6)]}]
        } in request_bodies
        assert {
            "items": [{"id": 1, "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(6, 11)]}]
        } in request_bodies

    @pytest.mark.parametrize(
        "datapoints, id", [([], 1), (Datapoints(id=1, is_string=False, is_step=False, type="numeric"), 1)]
    )
    def test_insert_datapoints_no_data(
        self, cognite_client: CogniteClient, datapoints: list | Datapoints, id: int | None
    ) -> None:
        cognite_client.time_series.data.insert(datapoints=datapoints, id=id)

    def test_insert_datapoints_in_multiple_time_series(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        dps = [{"timestamp": i * 1e11, "value": i} for i in range(1, 11)]
        dps_objects: list[dict] = [{"externalId": "1", "datapoints": dps}, {"id": 1, "datapoints": dps}]
        res = cognite_client.time_series.data.insert_multiple(dps_objects)
        assert res is None
        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        assert {
            "items": [
                {"externalId": "1", "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 11)]},
                {"id": 1, "datapoints": [{"timestamp": int(i * 1e11), "value": i} for i in range(1, 11)]},
            ]
        } == request_body

    def test_insert_datapoints_in_multiple_time_series_invalid_key(self, cognite_client: CogniteClient) -> None:
        dps = [{"timestamp": i * 1e11, "value": i} for i in range(1, 11)]
        dps_objects: list[dict] = [{"extId": "1", "datapoints": dps}]
        with pytest.raises(
            ValueError, match="Exactly one of id, external id, or instance_id must be specified, got neither"
        ):
            cognite_client.time_series.data.insert_multiple(dps_objects)

    def test_insert_datapoints_ts_does_not_exist(
        self, cognite_client: CogniteClient, mock_post_datapoints_400: HTTPXMock
    ) -> None:
        with pytest.raises(CogniteNotFoundError):
            cognite_client.time_series.data.insert(datapoints=[(1e14, 1)], external_id="does_not_exist")

    def test_insert_multiple_ts__below_ts_and_dps_limit(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        dps = [{"timestamp": i * 1e11, "value": i} for i in range(1, 2)]
        dps_objects: list[dict] = [{"id": i, "datapoints": dps} for i in range(1, 101)]
        cognite_client.time_series.data.insert_multiple(dps_objects)
        assert 1 == len(mock_post_datapoints.get_requests())
        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        for i, dps in enumerate(request_body["items"], 1):
            assert i == dps["id"]

    def test_insert_multiple_ts_single_call__below_dps_limit_above_ts_limit(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_post_datapoints: HTTPXMock,
        monkeypatch: MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_POST_DPS_OBJECTS_LIMIT", 100)
        dps = [{"timestamp": i * 1e11, "value": i} for i in range(1, 2)]
        dps_objects: list[dict] = [{"id": i, "datapoints": dps} for i in range(1, 102)]
        cognite_client.time_series.data.insert_multiple(dps_objects)
        assert 2 == len(mock_post_datapoints.get_requests())

    def test_insert_multiple_ts_single_call__above_dps_limit_below_ts_limit(
        self,
        cognite_client: CogniteClient,
        mock_post_datapoints: HTTPXMock,
        monkeypatch: MonkeyPatch,
        async_client: AsyncCogniteClient,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", 10_000)
        dps = [{"timestamp": i * 1e11, "value": i} for i in range(1, 1002)]
        dps_objects: list[dict] = [{"id": i, "datapoints": dps} for i in range(1, 11)]
        cognite_client.time_series.data.insert_multiple(dps_objects)
        assert 2 == len(mock_post_datapoints.get_requests())

    def test_insert_multiple_dump_only_called_within_semaphore(
        self,
        cognite_client: CogniteClient,
        mock_post_datapoints: HTTPXMock,
        monkeypatch: MonkeyPatch,
        async_client: AsyncCogniteClient,
    ) -> None:
        # Bug in 8.0.0 to 8.1.0: all asyncio tasks were created at once and dp.dump() (synchronous,
        # no await) ran in every task before any of them reached the semaphore, causing all payloads
        # to be materialised in memory simultaneously (memory regression vs v7).
        sem_held = False
        dump_sem_held: list[bool] = []

        class _MockSemaphore:
            async def __aenter__(self) -> _MockSemaphore:
                nonlocal sem_held
                sem_held = True
                return self

            async def __aexit__(self, *_: Any) -> None:
                nonlocal sem_held
                sem_held = False

        monkeypatch.setattr(async_client.time_series.data, "_get_semaphore", lambda _op: _MockSemaphore())

        original_dump = _InsertDatapoint.to_proto_dict

        def tracking_dump(self: _InsertDatapoint) -> dict:
            dump_sem_held.append(sem_held)
            return original_dump(self)

        monkeypatch.setattr(_InsertDatapoint, "to_proto_dict", tracking_dump)

        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", 5)
        dps = [(i * 1e11, i) for i in range(50)]
        cognite_client.time_series.data.insert(dps, id=1)

        assert len(dump_sem_held) == 50
        assert all(dump_sem_held), "dp.to_proto_dict() was called outside the semaphore context"


@pytest.mark.allow_no_semaphore("Semaphore is held by the poster itself, then passed as None to _post")
class TestInsertDatapointsProtobuf:
    def test_headers(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        cognite_client.time_series.data.insert([(1, 1.0)], id=1)
        headers = mock_post_datapoints.get_requests()[0].headers
        assert headers["content-type"] == "application/protobuf"
        assert headers["content-encoding"] == "gzip"

    def test_cdf_version_header_is_beta_prefixed_for_state_datapoints_only(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        sub = async_client.time_series.data._api_subversion
        cognite_client.time_series.data.insert([(1, 1.0)], id=1)
        cognite_client.time_series.data.insert_states(
            StateDatapointsInsert(NodeId("sp", "xid"), [StateDatapointWrite(1, 0)])
        )
        normal, state = mock_post_datapoints.get_requests()
        assert normal.headers["cdf-version"] == sub
        assert state.headers["cdf-version"] == f"{sub}-beta"

    def test_gzip_can_be_disabled(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock, monkeypatch: MonkeyPatch
    ) -> None:
        monkeypatch.setattr(global_config, "disable_gzip", True)
        cognite_client.time_series.data.insert([(1, 1.0)], id=1)
        request = mock_post_datapoints.get_requests()[0]
        assert "content-encoding" not in request.headers
        assert _decode_insert_request(request).items[0].numericDatapoints.datapoints[0].value == 1.0

    def test_numeric_and_string_series_are_sent_as_the_right_type(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        cognite_client.time_series.data.insert_multiple(
            [
                {"id": 1, "datapoints": [(1, 1.5), (2, 3)]},
                {"id": 2, "datapoints": [(1, "a"), (2, "")]},
                {"id": 3, "datapoints": [(1, None), (2, 7.0)]},
                {"id": 4, "datapoints": [(1, None), (2, "x")]},
            ]
        )
        items = _decode_insert_request(mock_post_datapoints.get_requests()[0]).items
        assert [i.WhichOneof("datapointType") for i in items] == [
            "numericDatapoints",
            "stringDatapoints",
            "numericDatapoints",
            "stringDatapoints",
        ]

    @pytest.mark.parametrize("dps", ([(1, None)], [(1, "NaN"), (2, "Infinity")]))
    @pytest.mark.parametrize("is_string, expected", ((True, "stringDatapoints"), (False, "numericDatapoints")))
    def test_ambiguous_series_type_is_looked_up(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_post_datapoints: HTTPXMock,
        dps: list,
        is_string: bool,
        expected: str,
    ) -> None:
        mock_post_datapoints.add_response(
            method="POST",
            url=get_url(async_client.time_series, "/timeseries/byids"),
            json={"items": [{"id": 1, "isString": is_string, "isStep": False, "createdTime": 0, "lastUpdatedTime": 0}]},
        )
        cognite_client.time_series.data.insert(dps, id=1)
        (item,) = _decode_insert_request(
            mock_post_datapoints.get_requests(url=get_url(async_client.time_series.data, "/timeseries/data"))[0]
        ).items
        assert item.WhichOneof("datapointType") == expected

    def test_ambiguous_series_type_defaults_to_numeric_if_lookup_fails(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        mock_post_datapoints.add_response(
            method="POST",
            url=get_url(async_client.time_series, "/timeseries/byids"),
            status_code=403,
            json={"error": {"code": 403, "message": "Forbidden"}},
        )
        with pytest.warns(UserWarning, match=r"assuming numeric for 1 time series \(id=1\)"):
            cognite_client.time_series.data.insert([(1, None)], id=1)  # type: ignore [arg-type]
        (item,) = _decode_insert_request(
            mock_post_datapoints.get_requests(url=get_url(async_client.time_series.data, "/timeseries/data"))[0]
        ).items
        assert item.WhichOneof("datapointType") == "numericDatapoints"

    def test_failed_type_lookup_warning_lists_at_most_ten_series(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        mock_post_datapoints.add_response(
            method="POST",
            url=get_url(async_client.time_series, "/timeseries/byids"),
            status_code=403,
            json={"error": {"code": 403, "message": "Forbidden"}},
        )
        dps = [{"id": i, "datapoints": [(1, None)]} for i in range(1, 13)]
        with pytest.warns(UserWarning, match=r"for 12 time series \(id=1, id=2, .*, id=10, and 2 more\)") as record:
            cognite_client.time_series.data.insert_multiple(dps)  # type: ignore [arg-type]
        assert "id=11" not in str(record[0].message)

    def test_missing_values_and_status_are_sent(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        dps = [
            {"timestamp": 1, "value": None, "status": {"code": 0x80000000, "symbol": "Bad"}},
            {"timestamp": 2, "value": 0.0},
            {"timestamp": 3, "value": 5, "status": {"symbol": "Uncertain"}},
        ]
        cognite_client.time_series.data.insert(dps, id=1)  # type: ignore [arg-type]
        bad, good, uncertain = (
            _decode_insert_request(mock_post_datapoints.get_requests()[0]).items[0].numericDatapoints.datapoints
        )
        assert bad.nullValue and bad.status.code == 0x80000000 and bad.status.symbol == "Bad"
        assert not good.nullValue and good.value == 0.0 and not good.HasField("status")
        assert uncertain.status.symbol == "Uncertain" and uncertain.status.code == 0

    def test_nonfinite_floats_are_sent_natively(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        cognite_client.time_series.data.insert([(1, math.nan), (2, math.inf), (3, -math.inf)], id=1)
        dps = _decode_insert_request(mock_post_datapoints.get_requests()[0]).items[0].numericDatapoints.datapoints
        assert math.isnan(dps[0].value)
        assert [dps[1].value, dps[2].value] == [math.inf, -math.inf]

    def test_series_type_is_decided_per_series_not_per_chunk(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_post_datapoints: HTTPXMock,
        monkeypatch: MonkeyPatch,
    ) -> None:
        # The last chunk of this string series only contains a missing value:
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", 2)
        cognite_client.time_series.data.insert([(1, "a"), (2, "b"), (3, None)], id=1)  # type: ignore [arg-type]
        kinds = [
            item.WhichOneof("datapointType")
            for req in mock_post_datapoints.get_requests()
            for item in _decode_insert_request(req).items
        ]
        assert kinds == ["stringDatapoints", "stringDatapoints"]

    @pytest.mark.dsl
    @pytest.mark.parametrize("dps_cls", [Datapoints, DatapointsArray])
    def test_string_datapoints_object_with_only_missing_values(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock, dps_cls: type
    ) -> None:
        import numpy as np

        dps: Datapoints | DatapointsArray
        if dps_cls is Datapoints:
            dps = Datapoints(
                id=1,
                is_string=True,
                is_step=False,
                type="string",
                timestamp=[1, 2],
                value=[None, None],  # type: ignore [arg-type]
            )
        else:
            dps = DatapointsArray(
                id=1,
                is_string=True,
                is_step=False,
                type="string",
                timestamp=np.array([1, 2], dtype="datetime64[ms]"),
                value=np.array([None, None], dtype=object),
            )
        cognite_client.time_series.data.insert(dps, id=2)
        (item,) = _decode_insert_request(mock_post_datapoints.get_requests()[0]).items
        assert item.WhichOneof("datapointType") == "stringDatapoints"
        assert [dp.nullValue for dp in item.stringDatapoints.datapoints] == [True, True]

    def test_nonfinite_float_strings_are_accepted_for_numeric_series(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        cognite_client.time_series.data.insert([(1, "NaN"), (2, "Infinity"), (3, "-Infinity"), (4, 1.0)], id=1)  # type: ignore [arg-type]
        (item,) = _decode_insert_request(mock_post_datapoints.get_requests()[0]).items
        nan, pos_inf, neg_inf, one = item.numericDatapoints.datapoints
        assert math.isnan(nan.value)
        assert [pos_inf.value, neg_inf.value, one.value] == [math.inf, -math.inf, 1.0]

    @pytest.mark.parametrize(
        "dps, error",
        (
            ([(1, 1.0), (2, "a")], r"expected a number, got the string 'a'"),  # numeric series, bad string
            ([(1, "a"), (2, 1.0)], r".+"),  # string series, number (error text comes from protobuf)
        ),
    )
    def test_mixed_value_types_raise_with_identifier_and_hint(
        self, cognite_client: CogniteClient, dps: list, error: str
    ) -> None:
        match = rf"^Unable to insert datapoints into time series external_id='mixed': {error}\. Make sure all values .* same type"
        with pytest.raises(TypeError, match=match):
            cognite_client.time_series.data.insert(dps, external_id="mixed")


class TestRetrieveWithGapFilling:
    # With a semaphore of 1, a single time series is fetched eagerly, while two use the chunking fetcher:
    @pytest.mark.parametrize("ids", ([1], [1, 2]))
    def test_fill_is_sent_and_warns(
        self, ids: list[int], cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.time_series.data, "/timeseries/data/list"),
            status_code=200,
            content=DataPointListResponse(items=[DataPointListItem(id=i) for i in ids]).SerializeToString(),
            is_reusable=True,
        )
        with override_semaphore(1, target="datapoints"), pytest.warns(FeaturePreviewWarning, match="gap filling"):
            cognite_client.time_series.data.retrieve(
                id=ids,
                start=0,
                end=24 * 3_600_000,
                aggregates="average",
                granularity="1h",
                fill=GapFillOptions(limit="2h"),
            )

        items = [item for req in httpx2_mock.get_requests() for item in jsgz_load(req.content)["items"]]
        assert items
        assert all(item["fill"] == {"limit": "2h"} for item in items)


STRING_AGGS = ["count", "count_bad", "duration_good", "interpolation", "step_interpolation"]


@pytest.fixture
def mock_string_aggregates(httpx2_mock: HTTPXMock, async_client: AsyncCogniteClient) -> HTTPXMock:
    # The API omits interpolation in intervals before the first datapoint (None), which is distinct from an empty
    # string value (the last datapoint below has interpolation=""):
    # Counts are NaN when missing. The interpolated values are numeric-looking on purpose (must stay strings):
    dps = [
        StringAggregateDatapoint(timestamp=0, count=2, countBad=math.nan, durationGood=10),
        StringAggregateDatapoint(
            timestamp=10, count=math.nan, countBad=1, interpolation="1.5", stepInterpolation="1.5"
        ),
        StringAggregateDatapoint(
            timestamp=20, count=1, countBad=math.nan, interpolation="abc", stepInterpolation="abc"
        ),
        StringAggregateDatapoint(timestamp=30, count=1, interpolation="", stepInterpolation=""),
    ]
    items = [
        DataPointListItem(
            id=i,
            isString=True,
            type=TIMESERIES_TYPE_STRING,
            unitExternalId="length:m",
            stringAggregateDatapoints=StringAggregateDatapoints(datapoints=dps),
        )
        for i in (1, 2)
    ]
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data, "/timeseries/data/list"),
        status_code=200,
        content=DataPointListResponse(items=items).SerializeToString(),
        is_reusable=True,
    )
    return httpx2_mock


@pytest.mark.dsl
class TestRetrieveStringAggregates:
    # With a semaphore of 1, a single time series is fetched eagerly, while two use the chunking fetcher:
    @pytest.mark.parametrize("ids", ([1], [1, 2]))
    @pytest.mark.parametrize("use_numpy", (False, True))
    @pytest.mark.usefixtures("mock_string_aggregates")
    def test_retrieve(self, ids: list[int], use_numpy: bool, cognite_client: CogniteClient) -> None:
        import numpy as np

        retrieve: Any = (
            cognite_client.time_series.data.retrieve_arrays if use_numpy else cognite_client.time_series.data.retrieve
        )
        with override_semaphore(1, target="datapoints"):
            res = retrieve(id=ids, start=0, end=3000, granularity="1s", aggregates=STRING_AGGS)

        for dps in res:
            assert list(dps.interpolation) == list(dps.step_interpolation) == [None, "1.5", "abc", ""]
            assert list(dps.count) == [2, 0, 1, 1]
            assert list(dps.count_bad) == [0, 1, 0, 0]
            assert list(dps.duration_good) == [10, 0, 0, 0]
            if use_numpy:
                assert dps.interpolation.dtype == dps.step_interpolation.dtype == np.object_
                assert dps.count.dtype == np.int64

    @pytest.mark.usefixtures("mock_string_aggregates")
    def test_retrieve_dataframe(self, cognite_client: CogniteClient) -> None:
        df = cognite_client.time_series.data.retrieve_dataframe(
            id=1, start=0, end=3000, granularity="1s", aggregates=STRING_AGGS, include_unit=True
        )
        # String time series have no physical unit for any aggregate:
        assert df.columns.names == ["identifier", "aggregate"]
        df = df.droplevel("identifier", axis=1)
        assert df.columns.tolist() == sorted(STRING_AGGS)
        assert df.dtypes.astype(str).tolist() == ["Int64", "Int64", "Int64", PANDAS_STR_DTYPE, PANDAS_STR_DTYPE]
        # A missing value is None (object dtype, pandas v2) or NaN (str dtype, pandas v3), but never an empty string:
        for agg in ("interpolation", "step_interpolation"):
            assert df[agg].isna().tolist() == [True, False, False, False]
            assert df[agg].tolist()[1:] == ["1.5", "abc", ""]

    @pytest.mark.parametrize("is_string, expected", [(True, ["1.5", "abc"]), (False, [1.5, 2.0])])
    def test_load_datapoints_array(self, is_string: bool, expected: list) -> None:
        values = ["1.5", "abc"] if is_string else [1.5, 2.0]
        dps = DatapointsArray._load(
            {
                "id": 1,
                "isString": is_string,
                "isStep": False,
                "type": "string" if is_string else "numeric",
                "datapoints": [{"timestamp": i, "interpolation": v} for i, v in enumerate(values)],
            }
        )
        assert dps.interpolation is not None
        assert dps.interpolation.tolist() == expected

    @pytest.mark.parametrize("use_numpy", (False, True))
    def test_retrieve_empty(
        self, use_numpy: bool, cognite_client: CogniteClient, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock
    ) -> None:
        import numpy as np

        item = DataPointListItem(id=1, isString=True, type=TIMESERIES_TYPE_STRING)
        httpx2_mock.add_response(
            method="POST",
            url=get_url(async_client.time_series.data, "/timeseries/data/list"),
            status_code=200,
            content=DataPointListResponse(items=[item]).SerializeToString(),
        )
        retrieve: Any = (
            cognite_client.time_series.data.retrieve_arrays if use_numpy else cognite_client.time_series.data.retrieve
        )
        dps = retrieve(id=1, start=0, end=3000, granularity="1s", aggregates=STRING_AGGS)
        assert len(dps) == 0
        if use_numpy:
            assert dps.interpolation.dtype == dps.step_interpolation.dtype == np.object_


class TestFetchAllDoesNotLeakTaskExceptions:
    """Regression tests for the following scenario:

    When more than one concurrent datapoints request failed, `EagerDpsFetcher._fetch_all` or
    `ChunkingDpsFetcher._fetch_until_complete` used to reraise the first exception immediately
    which would lead to user warnings of the type 'Task exception was not retrieved'.
    """

    @staticmethod
    def _make_fails_eventually(counter: Iterator[int]) -> Any:
        async def fails_eventually() -> Any:
            if next(counter) == 0:
                raise ConnectionError("simulated network failure (fast)")
            await asyncio.sleep(5)
            raise ConnectionError("simulated network failure (slow)")

        return fails_eventually

    @staticmethod
    @contextmanager
    def assert_no_unhandled_asyncio_exceptions() -> Iterator[list[dict[str, Any]]]:
        loop = asyncio.get_running_loop()
        captured: list[dict[str, Any]] = []

        def record_exception_context(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
            # 'loop' is required part of call signature but not needed for our purposes
            captured.append(context)

        loop.set_exception_handler(record_exception_context)
        try:
            yield captured
        finally:
            loop.set_exception_handler(None)  # Restore default

    async def test_eager_fetcher(self) -> None:
        # We need to skip __init__ so we use this horrible method:
        fetcher = object.__new__(dps_io.EagerDpsFetcher)
        fetcher.all_queries = []

        fails_eventually = self._make_fails_eventually(itertools.count())
        tasks = [asyncio.create_task(fails_eventually()) for _ in range(3)]
        futures_dct: dict[asyncio.Task, Any] = {task: SimpleNamespace(parent=SimpleNamespace()) for task in tasks}
        fetcher._create_initial_tasks = lambda use_numpy: (futures_dct, {})  # type: ignore[method-assign]

        async def consume() -> None:
            async for _ in fetcher._fetch_all(use_numpy=False):
                pass

        with self.assert_no_unhandled_asyncio_exceptions() as captured, pytest.raises(ConnectionError):
            # If tasks aren't cancelled but awaited instead, this will time out well before the
            # 5s sleep thus failing the test fast rather than just hanging:
            await asyncio.wait_for(consume(), timeout=1)

        gc.collect()  # Force collection of any would-be-orphaned tasks so a leak would show up
        assert not futures_dct, "Not every scheduled task's result/exception was retrieved before raising"
        assert sum(task.cancelled() for task in tasks) == 2, "Sibling tasks should have been cancelled, not awaited"
        assert not captured, f"asyncio reported unhandled exception(s): {captured}"

    async def test_chunking_fetcher(self) -> None:
        fetcher = object.__new__(dps_io.ChunkingDpsFetcher)
        fetcher.semaphore = asyncio.BoundedSemaphore(1)
        fetcher.agg_subtask_pool, fetcher.raw_subtask_pool = [], []
        fetcher.subtask_pools = (fetcher.agg_subtask_pool, fetcher.raw_subtask_pool)

        fails_eventually = self._make_fails_eventually(itertools.count())
        tasks = [asyncio.create_task(fails_eventually()) for _ in range(3)]
        futures_dct: dict[asyncio.Task, Any] = {task: [] for task in tasks}
        unknown_failed: list[BaseException] = []

        async def consume() -> None:
            await fetcher._fetch_until_complete(futures_dct, unknown_failed)
            await fetcher._raise_if_unknown_failed(unknown_failed, futures_dct)

        with self.assert_no_unhandled_asyncio_exceptions() as captured, pytest.raises(ConnectionError):
            await asyncio.wait_for(consume(), timeout=1)

        gc.collect()
        assert not futures_dct, "Not every scheduled task's result/exception was retrieved"
        assert len(unknown_failed) == 1, "Only the first (fast) failure should be recorded"
        assert isinstance(unknown_failed[0], ConnectionError)
        assert sum(task.cancelled() for task in tasks) == 2, "Sibling tasks should have been cancelled, not awaited"
        assert not captured, f"asyncio reported unhandled exception(s): {captured}"


class TestChunkingFetcherWithSharedSemaphore:
    """Regression tests for GitHub issue #2954: The read semaphore is shared by all datapoints reads for the same
    project on the same event loop. When others used all of it, the chunking fetcher scheduled nothing and silently
    returned truncated results."""

    @staticmethod
    def fake_dps_api(request: Any) -> Response:
        items = []
        for item in jsgz_load(request.content)["items"]:
            # One datapoint every second. We store the next start timestamp in the cursor:
            start = int(item.get("cursor") or item["start"])
            timestamps = range(-(-start // 1000) * 1000, item["end"], 1000)
            dps = [NumericDatapoint(timestamp=ts, value=ts) for ts in timestamps[: item["limit"]]]
            cursor = str(timestamps[item["limit"]]) if len(timestamps) > item["limit"] else ""
            items.append(
                DataPointListItem(id=item["id"], numericDatapoints=NumericDatapoints(datapoints=dps), nextCursor=cursor)
            )
        return Response(200, content=DataPointListResponse(items=items).SerializeToString())

    @pytest.fixture
    def chunking_fetcher_only(
        self, async_client: AsyncCogniteClient, httpx2_mock: HTTPXMock, monkeypatch: MonkeyPatch
    ) -> None:
        url = get_url(async_client.time_series.data, "/timeseries/data/list")
        httpx2_mock.add_callback(self.fake_dps_api, method="POST", url=url, is_reusable=True)
        # Lower the request limit, so that each time series needs several requests:
        monkeypatch.setattr(dps_api := async_client.time_series.data, "_DPS_LIMIT_RAW", 4)
        monkeypatch.setattr(dps_api.query_validator, "dps_limit_raw", 4)
        # Ensure chunking mode by patching out eager:
        monkeypatch.setattr("cognite.client._api.datapoints.EagerDpsFetcher", None)

    @pytest.mark.usefixtures("chunking_fetcher_only")
    def test_semaphore_used_by_others(self, cognite_client: CogniteClient, monkeypatch: MonkeyPatch) -> None:
        # Pretend other reads always hold the entire semaphore when we check it:
        monkeypatch.setattr(dps_io.ChunkingDpsFetcher, "semaphore_has_bandwidth", staticmethod(lambda sem: False))

        with override_semaphore(1, target="datapoints"):  # 2 time series > 1 -> chunking fetcher
            res = cognite_client.time_series.data.retrieve(id=[1, 2], start=0, end=10_000, limit=None)

        assert len(res) == 2
        for dps in res:
            assert dps.timestamp == list(range(0, 10_000, 1000))

    @pytest.mark.usefixtures("chunking_fetcher_only")
    @pytest.mark.parametrize(
        "method, noop",
        [
            ("_queue_new_subtasks", AsyncMock),  # subtasks are left in the pools
            ("_add_to_subtask_pools", Mock),  # subtasks are lost before reaching the pools
        ],
    )
    def test_raises_rather_than_returning_partial_results(
        self, method: str, noop: type[Mock], cognite_client: CogniteClient, monkeypatch: MonkeyPatch
    ) -> None:
        # Simulate a bug where the fetcher stops before all subtasks have been fetched:
        monkeypatch.setattr(dps_io.ChunkingDpsFetcher, method, noop())

        with override_semaphore(1, target="datapoints"), pytest.raises(RuntimeError, match="before all subtasks"):
            cognite_client.time_series.data.retrieve(id=[1, 2], start=0, end=10_000, limit=None)


class TestIterateDatapoints:
    @staticmethod
    def fake_dps_api(request: Any) -> Response:
        items = []
        for item in jsgz_load(request.content)["items"]:
            if granularity := item.get("granularity"):
                # Like the API, we round start down to a whole granularity unit:
                step, unit = granularity_to_ms(granularity), granularity_to_ms(f"1{granularity[-1]}")
                timestamps = range(item["start"] // unit * unit, item["end"], step)[: item["limit"]]
                agg_dps = [AggregateDatapoint(timestamp=ts, average=1) for ts in timestamps]
                dps_item = DataPointListItem(id=item["id"], aggregateDatapoints=AggregateDatapoints(datapoints=agg_dps))
            else:
                timestamps = range(item["start"], item["end"])[: item["limit"]]
                raw_dps = [NumericDatapoint(timestamp=ts, value=1) for ts in timestamps]
                dps_item = DataPointListItem(id=item["id"], numericDatapoints=NumericDatapoints(datapoints=raw_dps))
            items.append(dps_item)
        return Response(200, content=DataPointListResponse(items=items).SerializeToString())

    @pytest.mark.parametrize("n_dps", (3, 8, 10))  # less than a chunk, whole chunks, and a partial last chunk
    @pytest.mark.parametrize(
        "granularity, timezone",
        ((None, None), ("1s", None), ("1m", None), ("7m", None), ("1h", None), ("1h", "Europe/Oslo")),
    )
    def test_no_duplicates_between_chunks(
        self,
        granularity: str | None,
        timezone: str | None,
        n_dps: int,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
        monkeypatch: MonkeyPatch,
    ) -> None:
        url = get_url(async_client.time_series.data, "/timeseries/data/list")
        httpx2_mock.add_callback(self.fake_dps_api, method="POST", url=url, is_reusable=True)
        # Lower the request limit, so that iterating needs several requests:
        monkeypatch.setattr(async_client.time_series.data, "_DPS_LIMIT_RAW", 4)

        step = granularity_to_ms(granularity) if granularity else 1
        query = DatapointsQuery(
            id=1,
            start=0,
            end=n_dps * step,
            aggregates="average" if granularity else None,
            granularity=granularity,
            timezone=timezone,
        )
        chunks = list(cognite_client.time_series.data(query, chunk_size_datapoints=4, return_arrays=False))

        assert [ts for dps in chunks for ts in dps.timestamp] == list(range(0, n_dps * step, step))


@pytest.fixture
def mock_delete_datapoints(
    httpx2_mock: HTTPXMock, cognite_client: CogniteClient, async_client: AsyncCogniteClient
) -> HTTPXMock:
    httpx2_mock.add_response(
        method="POST",
        url=get_url(async_client.time_series.data) + "/timeseries/data/delete",
        status_code=200,
        json={},
    )
    return httpx2_mock


class TestDeleteDatapoints:
    def test_delete_range(self, cognite_client: CogniteClient, mock_delete_datapoints: HTTPXMock) -> None:
        res = cognite_client.time_series.data.delete_range(
            start=datetime(2018, 1, 1, tzinfo=UTC),
            end=datetime(2018, 1, 2, tzinfo=UTC),
            id=1,
        )
        assert res is None
        assert {
            "items": [{"id": 1, "inclusiveBegin": 1514764800000, "exclusiveEnd": 1514851200000}],
        } == jsgz_load(mock_delete_datapoints.get_requests()[0].content)

    @pytest.mark.parametrize(
        "id, external_id, exception",
        [(None, None, ValueError), (1, "1", ValueError)],
    )
    def test_delete_range_invalid_id(
        self,
        cognite_client: CogniteClient,
        id: int | None,
        external_id: str | None,
        exception: type[Exception],
    ) -> None:
        with pytest.raises(exception):
            cognite_client.time_series.data.delete_range("1d-ago", "now", id, external_id)

    def test_delete_range_start_after_end(self, cognite_client: CogniteClient) -> None:
        with pytest.raises(ValueError, match="must be"):
            cognite_client.time_series.data.delete_range(1, 0, 1)

    def test_delete_ranges(
        self,
        cognite_client: CogniteClient,
        mock_delete_datapoints: HTTPXMock,
    ) -> None:
        ranges: list[dict] = [{"id": 1, "start": 0, "end": 1}, {"externalId": "1", "start": 0, "end": 1}]
        cognite_client.time_series.data.delete_ranges(ranges)
        assert {
            "items": [
                {"id": 1, "inclusiveBegin": 0, "exclusiveEnd": 1},
                {"externalId": "1", "inclusiveBegin": 0, "exclusiveEnd": 1},
            ]
        } == jsgz_load(mock_delete_datapoints.get_requests()[0].content)

    def test_delete_ranges_is_chunked(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        mock_delete_datapoints: HTTPXMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_DELETE_RANGES_LIMIT", 2)
        # The fixture mocks one response; chunking needs a second one:
        mock_delete_datapoints.add_response(method="POST", url=re.compile(r".*/timeseries/data/delete"), json={})
        ranges = [{"id": i, "start": 0, "end": 1} for i in range(1, 4)]
        cognite_client.time_series.data.delete_ranges(ranges)
        sizes = [len(jsgz_load(r.content)["items"]) for r in mock_delete_datapoints.get_requests()]
        assert sizes == [2, 1]

    def test_delete_ranges_reports_failed_chunk(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        httpx2_mock: HTTPXMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_DELETE_RANGES_LIMIT", 1)
        url = get_url(async_client.time_series.data) + "/timeseries/data/delete"
        httpx2_mock.add_response(method="POST", url=url, json={})
        httpx2_mock.add_response(
            method="POST", url=url, status_code=400, json={"error": {"code": 400, "message": "no"}}
        )
        ranges = [{"id": i, "start": 0, "end": 1} for i in (1, 2)]
        with pytest.raises(CogniteAPIError) as exc:
            cognite_client.time_series.data.delete_ranges(ranges)
        assert [r["id"] for r in exc.value.successful] == [1]
        assert [r["id"] for r in exc.value.failed] == [2]

    @pytest.mark.parametrize(
        "input_dct, err_suffix",
        (
            ({}, "neither"),
            ({"id": 1, "external_id": "a"}, "multiple"),
            ({"id": 1, "externalId": "a"}, "multiple"),
        ),
    )
    def test_delete_ranges_invalid_ids(self, input_dct: dict, err_suffix: str, cognite_client: CogniteClient) -> None:
        ranges = [{"start": 0, "end": 1, **input_dct}]
        with pytest.raises(
            ValueError, match=f"Exactly one of id, external id, or instance_id must be specified, got {err_suffix}"
        ):
            cognite_client.time_series.data.delete_ranges(ranges)


class TestDatapointsObject:
    def test_len(self) -> None:
        assert 3 == len(
            Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0])
        )

    def test_get_non_empty_data_fields(self) -> None:
        assert sorted([("timestamp", [1, 2, 3]), ("value", [1.0, 2.0, 3.0])]) == sorted(
            Datapoints(
                id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
            )._get_non_empty_data_fields()
        )
        assert sorted([("timestamp", [1, 2, 3]), ("max", [1.0, 2.0, 3.0]), ("sum", [1.0, 2.0, 3.0])]) == sorted(
            Datapoints(
                id=1,
                is_string=False,
                is_step=False,
                type="numeric",
                timestamp=[1, 2, 3],
                sum=[1.0, 2.0, 3.0],
                max=[1.0, 2.0, 3.0],
            )._get_non_empty_data_fields()
        )
        assert sorted([("timestamp", [1, 2, 3]), ("max", [1, 2, 3])]) == sorted(
            Datapoints(
                id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], sum=[], max=[1, 2, 3]
            )._get_non_empty_data_fields()
        )
        assert sorted([("timestamp", [1, 2, 3]), ("max", [1, 2, 3]), ("sum", [])]) == sorted(
            Datapoints(
                id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], sum=[], max=[1, 2, 3]
            )._get_non_empty_data_fields(get_empty_lists=True)
        )
        assert [("timestamp", [])] == list(
            Datapoints(id=1, is_string=False, is_step=False, type="numeric")._get_non_empty_data_fields()
        )

    def test_iter(self) -> None:
        for dp in Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        ):
            assert dp.timestamp in [1, 2, 3]
            assert dp.value in [1.0, 2.0, 3.0]

    def test_eq(self) -> None:
        assert Datapoints(id=1, is_string=False, is_step=False, type="numeric") == Datapoints(
            id=1, is_string=False, is_step=False, type="numeric"
        )
        assert Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        ) == Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        )
        assert Datapoints(id=1, is_string=False, is_step=False, type="numeric") != Datapoints(
            id=0, is_string=False, is_step=False, type="numeric"
        )
        assert Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        ) != Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], max=[1.0, 2.0, 3.0])
        assert Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        ) != Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 4.0]
        )

    def test_get_item(self) -> None:
        dps = Datapoints(
            id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1.0, 2.0, 3.0]
        )

        assert Datapoint(timestamp=1, value=1.0) == dps[0]
        assert Datapoint(timestamp=2, value=2.0) == dps[1]
        assert Datapoint(timestamp=3, value=3.0) == dps[2]

        exp = Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2], value=[1.0, 2.0])
        assert exp == dps[:2]

    def test_load(self) -> None:
        res = Datapoints.load(
            {
                "id": 1,
                "externalId": "1",
                "isString": False,
                "isStep": False,
                "type": "numeric",
                "unit": "kPa",
                "datapoints": [{"timestamp": 1, "value": 1}, {"timestamp": 2, "value": 2}],
            }
        )
        assert 1 == res.id
        assert "1" == res.external_id
        assert [1, 2] == res.timestamp
        assert [1, 2] == res.value
        assert "kPa" == res.unit
        assert res.is_step is False
        assert res.is_string is False

    def test_load_string(self) -> None:
        res = Datapoints.load(
            {
                "id": 1,
                "externalId": "1",
                "isStep": False,
                "isString": True,
                "type": "string",
                "datapoints": [{"timestamp": 1, "value": "a"}, {"timestamp": 2, "value": "b"}],
            }
        )
        assert 1 == res.id
        assert "1" == res.external_id
        assert [1, 2] == res.timestamp
        assert ["a", "b"] == res.value
        assert res.is_string is True
        assert res.is_step is False
        assert res.unit is None

    def test_slice(self) -> None:
        res = Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3])._slice(
            slice(None, 1)
        )
        assert [1] == res.timestamp

    def test__extend(self) -> None:  # test _extend, not extend
        d0 = Datapoints(id=0, is_string=False, is_step=False, type="numeric")
        d1 = Datapoints(
            id=1,
            is_string=False,
            is_step=False,
            type="numeric",
            external_id="1",
            timestamp=[1, 2, 3],
            value=[1.0, 2.0, 3.0],
        )

        with pytest.raises(NotImplementedError, match="Extending Datapoints is not supported"):
            d0._extend(d1)


@pytest.mark.dsl
class TestPandasIntegration:
    def test_datapoint(self) -> None:
        import pandas as pd

        d = Datapoint(timestamp=0, value=2, max=3)
        expected_df = pd.DataFrame(
            {"value": [2], "max": [3]}, index=[pd.Timestamp(0, unit="ms").as_unit(PANDAS_TS_UNIT)]
        )
        pd.testing.assert_frame_equal(expected_df, d.to_pandas(), check_like=True)

    def test_datapoints(self) -> None:
        import pandas as pd

        d = Datapoints(
            id=1,
            is_string=False,
            is_step=False,
            type="numeric",
            timestamp=[1, 2, 3],
            average=[2, 3, 4],
            step_interpolation=[3.0, 4.0, 5.0],
        )
        expected_df = pd.DataFrame(
            # Since ID is not unique, we use stand-in column names initially, then replace:
            {"first-col": [2, 3, 4.0], "second-col": [3, 4, 5.0]},
            index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT),
        )
        expected_df.columns = pd.MultiIndex.from_tuples(
            [(1, "average"), (1, "step_interpolation")],
            names=["identifier", "aggregate"],
        )
        pd.testing.assert_frame_equal(expected_df, d.to_pandas())

    def test_datapoints_no_names(self) -> None:
        import pandas as pd

        d = Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], average=[2, 3, 4])
        expected_df = pd.DataFrame(
            {1: [2, 3, 4.0]}, index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT)
        )
        expected_df.columns = pd.Index([1], name="identifier")
        pd.testing.assert_frame_equal(expected_df, d.to_pandas(include_aggregate_name=False))

        expected_df = pd.DataFrame(
            {1: [2, 3, 4.0]}, index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT)
        )
        expected_df.columns = pd.MultiIndex.from_tuples([(1, "average")], names=["identifier", "aggregate"])
        pd.testing.assert_frame_equal(expected_df, d.to_pandas(include_aggregate_name=True))

    def test_id_and_external_id_set_gives_external_id_columns(self) -> None:
        import pandas as pd

        d = Datapoints(
            id=0,
            is_string=False,
            is_step=False,
            type="numeric",
            external_id="abc",
            timestamp=[1, 2, 3],
            average=[2, 3, 4],
            step_interpolation=[3.0, 4.0, 5.0],
        )
        expected_df = pd.DataFrame(
            {"abc": [2, 3, 4.0], "also-abc": [3, 4, 5.0]},
            index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT),
        )
        expected_df.columns = pd.MultiIndex.from_tuples(
            [("abc", "average"), ("abc", "step_interpolation")],
            names=["identifier", "aggregate"],
        )
        pd.testing.assert_frame_equal(expected_df, d.to_pandas())

    def test_raw_datapoints_external_id_gives_plain_index(self) -> None:
        import pandas as pd

        d = Datapoints(
            id=1,
            external_id="my-ts",
            is_string=False,
            is_step=False,
            type="numeric",
            timestamp=[1, 2],
            value=[3.0, 4.0],
        )
        df = d.to_pandas()
        assert isinstance(df.columns, pd.Index) and not isinstance(df.columns, pd.MultiIndex)
        assert list(df.columns) == ["my-ts"]

    def test_raw_datapoints_with_status_codes_gives_multi_index(self) -> None:
        import pandas as pd

        d = Datapoints(
            id=1,
            external_id="my-ts",
            is_string=False,
            is_step=False,
            type="numeric",
            timestamp=[1, 2],
            value=[3.0, 4.0],
            status_code=[0, 0],
            status_symbol=["Good", "Good"],
        )
        df = d.to_pandas()
        assert isinstance(df.columns, pd.MultiIndex)
        assert df.columns.names == ["identifier", "status"]

    def test_datapoints_empty(self) -> None:
        d = Datapoints(id=0, is_string=False, is_step=False, type="numeric", external_id="1", timestamp=[], value=[])
        assert d.to_pandas().empty

    def test_datapoints_list(self) -> None:
        import pandas as pd

        d1 = Datapoints(
            id=1,
            is_string=False,
            is_step=False,
            type="numeric",
            timestamp=[1, 2, 3],
            average=[2, 3, 4],
            step_interpolation=[3.0, 4.0, 5.0],
        )
        d2 = Datapoints(
            id=0,
            is_string=False,
            is_step=False,
            type="numeric",
            external_id="foo",
            timestamp=[1, 2, 3],
            count=[2, 3, 4],
            step_interpolation=[3.0, 4.0, 5.0],
        )
        d3 = Datapoints(id=3, is_string=False, is_step=False, type="numeric", timestamp=[1, 3, 4], value=[1, 3, 4.0])
        dps_list = DatapointsList([d1, d2, d3])
        expected_df = pd.DataFrame(
            {
                "col1": [2, 3, 4, None],
                "col2": [3, 4, 5, None],
                "col3": pd.array([2, 3, 4, None], dtype="Int64"),
                "col4": [3, 4, 5, None],
                "col5": [1, None, 3, 4.0],
            },
            index=pd.to_datetime(range(1, 5), unit="ms").as_unit(PANDAS_TS_UNIT),
        )
        expected_df.columns = pd.MultiIndex.from_tuples(
            [(1, "average"), (1, "step_interpolation"), ("foo", "count"), ("foo", "step_interpolation"), (3, "")],
            names=["identifier", "aggregate"],
        )
        pd.testing.assert_frame_equal(expected_df, dps_list.to_pandas(), check_freq=False)

    def test_datapoints_list_names(self) -> None:
        import pandas as pd

        d1 = Datapoints(id=2, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], max=[2, 3, 4])
        d2 = Datapoints(id=3, is_string=False, is_step=False, type="numeric", timestamp=[1, 3], average=[1, 3])
        dps_list = DatapointsList([d1, d2])
        expected_df = pd.DataFrame(
            {1: [2, 3, 4.0], 2: [1, None, 3]}, index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT)
        )
        expected_df.columns = pd.MultiIndex.from_tuples([(2, "max"), (3, "average")], names=["identifier", "aggregate"])
        pd.testing.assert_frame_equal(expected_df, dps_list.to_pandas(), check_freq=False)
        expected_df.columns = pd.Index([2, 3], name="identifier")
        pd.testing.assert_frame_equal(expected_df, dps_list.to_pandas(include_aggregate_name=False), check_freq=False)

    def test_datapoints_list_names_dup(self) -> None:
        import pandas as pd

        d1 = Datapoints(id=2, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], max=[2, 3, 4])
        d2 = Datapoints(id=2, is_string=False, is_step=False, type="numeric", timestamp=[1, 3], average=[1, 3])
        dps_list = DatapointsList([d1, d2])
        expected_df = pd.DataFrame(
            {1: [2, 3, 4.0], 2: [1, None, 3]},
            index=pd.to_datetime(range(1, 4), unit="ms").as_unit(PANDAS_TS_UNIT),
        )
        expected_df.columns = pd.MultiIndex.from_tuples([(2, "max"), (2, "average")], names=["identifier", "aggregate"])
        pd.testing.assert_frame_equal(expected_df, dps_list.to_pandas(), check_freq=False)
        dps_list.to_pandas(include_aggregate_name=False)
        assert True  # Duplicated columns names were not allowed prior to v5

    def test_datapoints_list_non_aligned(self) -> None:
        import pandas as pd

        d1 = Datapoints(id=1, is_string=False, is_step=False, type="numeric", timestamp=[1, 2, 3], value=[1, 2, 3.0])
        d2 = Datapoints(id=2, is_string=False, is_step=False, type="numeric", timestamp=[3, 4, 5], value=[3, 4, 5.0])

        dps_list = DatapointsList([d1, d2])

        expected_df = pd.DataFrame(
            {1: [1, 2, 3, None, None], 2: [None, None, 3, 4, 5]},
            index=pd.to_datetime(range(1, 6), unit="ms").as_unit(PANDAS_TS_UNIT),
        )
        expected_df.columns = pd.Index([1, 2], name="identifier")
        pd.testing.assert_frame_equal(expected_df, dps_list.to_pandas(), check_freq=False)

    def test_datapoints_list_empty(self) -> None:
        dps_list = DatapointsList([])
        assert dps_list.to_pandas().empty

    def test_latest_datapoint_list_empty(self) -> None:
        latest_list = LatestDatapointList([])
        assert latest_list.to_pandas().empty

    @pytest.mark.allow_no_semaphore
    @pytest.mark.parametrize("tz, expect_warning", [(None, True), ("UTC", False), ("Europe/Oslo", False)])
    def test_insert_dataframe_warns_on_naive_index(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock, tz: str | None, expect_warning: bool
    ) -> None:
        import pandas as pd

        df = pd.DataFrame({123: [1.0, 2.0]}, index=pd.date_range("2020-01-01", periods=2, freq="1D", tz=tz))
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            cognite_client.time_series.data.insert_dataframe(df)
        assert any("timezone-naive index" in str(w.message) for w in caught) is expect_warning

    @pytest.mark.allow_no_semaphore
    def test_insert_dataframe_id_and_xid(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {123: [1, 2, 3, 4], "foo": [5.0, 6.0, 7.0, 8.0]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        res = cognite_client.time_series.data.insert_dataframe(df)
        assert res is None
        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        assert {
            "items": [
                {
                    "id": 123,
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(1, 5))],
                },
                {
                    "externalId": "foo",
                    "datapoints": [{"timestamp": ts, "value": float(val)} for ts, val in zip(timestamps, range(5, 9))],
                },
            ]
        } == request_body

    @pytest.mark.allow_no_semaphore
    @pytest.mark.parametrize(
        "instance_ids", [(NodeId("space", "123"), NodeId("space", "456")), (("space", "123"), ("space", "456"))]
    )
    def test_insert_dataframe_instance_ids(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock, instance_ids: tuple
    ) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {instance_ids[0]: [1, 2, 3, 4], instance_ids[1]: [5.0, 6.0, 7.0, 8.0]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        res = cognite_client.time_series.data.insert_dataframe(df)
        assert res is None
        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        expected_body = {
            "items": [
                {
                    "instanceId": {"externalId": "123", "space": "space"},
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(1, 5))],
                },
                {
                    "instanceId": {"externalId": "456", "space": "space"},
                    "datapoints": [{"timestamp": ts, "value": float(val)} for ts, val in zip(timestamps, range(5, 9))],
                },
            ]
        }
        assert expected_body == request_body

    @pytest.mark.allow_no_semaphore
    def test_insert_dataframe_all_identifier_types(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        index = pd.to_datetime(timestamps, unit="ms", utc=True)
        df = pd.DataFrame(
            {
                123: [1, 2, 3, 4],
                "foo": [5, 6, 7, 8],
                NodeId("space", "bar"): [9, 10, 11, 12],
                ("space", "bass"): [13, 14, 15, 16],
            },
            index=index,
        )
        cognite_client.time_series.data.insert_dataframe(df)

        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        expected_body = {
            "items": [
                {
                    "id": 123,
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(1, 5))],
                },
                {
                    "externalId": "foo",
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(5, 9))],
                },
                {
                    "instanceId": {"externalId": "bar", "space": "space"},
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(9, 13))],
                },
                {
                    "instanceId": {"externalId": "bass", "space": "space"},
                    "datapoints": [{"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(13, 17))],
                },
            ]
        }
        assert expected_body == request_body

    def test_insert_dataframe_with_nans(self, cognite_client: CogniteClient) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {"123": [1, 2, None, 4], "456": [5.0, 6.0, 7.0, 8.0]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        with pytest.raises(ValueError, match="contains one or more NaNs"):
            cognite_client.time_series.data.insert_dataframe(df, dropna=False)

    @pytest.mark.allow_no_semaphore
    def test_insert_dataframe_with_dropna(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {123: [1, 2, None, 4], 456: [5.0, 6.0, 7.0, 8.0]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        res = cognite_client.time_series.data.insert_dataframe(df, dropna=True)
        assert res is None
        request_body = proto_insert_load(mock_post_datapoints.get_requests()[0])
        assert {
            "items": [
                {
                    "id": 123,
                    "datapoints": [
                        {"timestamp": ts, "value": val} for ts, val in zip(timestamps, range(1, 5)) if val != 3
                    ],
                },
                {
                    "id": 456,
                    "datapoints": [{"timestamp": ts, "value": float(val)} for ts, val in zip(timestamps, range(5, 9))],
                },
            ]
        } == request_body

    @pytest.mark.allow_no_semaphore
    def test_insert_dataframe_single_dp(self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock) -> None:
        import pandas as pd

        timestamps = [1500000000000]
        df = pd.DataFrame({"a": [1.0], "b": [2.0]}, index=pd.to_datetime(timestamps, unit="ms", utc=True))
        res = cognite_client.time_series.data.insert_dataframe(df)
        assert res is None

    def test_insert_dataframe_with_infs(self, cognite_client: CogniteClient) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {"123": [1, 2, math.inf, 4], "456": [5.0, 6.0, 7.0, 8.0], "xyz": ["a", "b", "c", "d"]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        with pytest.raises(ValueError, match=re.escape("contains one or more (+/-) Infinity")):
            cognite_client.time_series.data.insert_dataframe(df)

    @pytest.mark.allow_no_semaphore
    def test_insert_dataframe_with_strings(
        self, cognite_client: CogniteClient, mock_post_datapoints: HTTPXMock
    ) -> None:
        import pandas as pd

        timestamps = [1500000000000, 1510000000000, 1520000000000, 1530000000000]
        df = pd.DataFrame(
            {"123": ["a", "b", "c", "d"], "456": [5.0, 6.0, 7.0, 8.0]},
            index=pd.to_datetime(timestamps, unit="ms", utc=True),
        )
        cognite_client.time_series.data.insert_dataframe(df)


# Increase readability in test data:
d, t, v = "datapoints", "timestamp", "value"


class TestDatapointsPoster:
    @pytest.mark.parametrize(
        "limits, insert_dps, exp_calls",
        (
            (
                # Below ts limit, last chunk size == same as others
                (4, 5, 4),
                [
                    {"id": 1, d: [(10, 1), (20, 2)]},
                    {"external_id": "a", d: [(30, 3)]},
                    {"id": 2, d: [(40, 4), (50, 5), (60, 6)]},
                    {"external_id": "b", d: list(zip(range(70, 121, 10), range(7, 13)))},
                ],
                [
                    [
                        {"id": 1, "datapoints": [(10, 1), (20, 2)]},
                        {"externalId": "a", "datapoints": [(30, 3)]},
                        {"id": 2, "datapoints": [(40, 4)]},
                    ],
                    [
                        {"id": 2, "datapoints": [(50, 5), (60, 6)]},
                        {"externalId": "b", "datapoints": [(70, 7), (80, 8)]},
                    ],
                    [{"externalId": "b", "datapoints": [(90, 9), (100, 10), (110, 11), (120, 12)]}],
                ],
            ),
            (
                # Below ts limit, last chunk size < same as others
                (2, 5, 1),
                [
                    {"id": 1, d: [(10, 1)]},
                    {"external_id": "a", d: [(20, 2)]},
                    {"id": 2, d: [(30, 3), (40, 4), (50, 5)]},
                ],
                [
                    [{"id": 1, "datapoints": [(10, 1)]}, {"externalId": "a", "datapoints": [(20, 2)]}],
                    [{"id": 2, "datapoints": [(30, 3), (40, 4)]}],
                    [{"id": 2, "datapoints": [(50, 5)]}],
                ],
            ),
            (
                # Above ts limit and dps limit, last chunk size == same as others
                (5, 3, 5),
                [{"id": i, d: [(j, j) for j in range(10)]} for i in range(1, 5)],
                [
                    *([{"id": i, d: [(j, j) for j in range(5)]}] for i in range(1, 5)),
                    *([{"id": i, d: [(j, j) for j in range(5, 10)]}] for i in range(1, 5)),
                ],
            ),
            (
                # Above ts limit and dps limit, last chunk size < same as others.
                # Identifiers duplicated (test merging works)
                (4, 2, 1),
                [
                    {"id": 1, d: [(10, 1)]},
                    {"external_id": "a", d: [(20, 2)]},
                    {"id": 1, d: [(30, 3)]},
                    {"external_id": "a", d: [(40, 4)]},
                    {"external_id": "x", d: [(-10, -1)]},
                    {"id": 1, d: [(50, 5)]},
                    {"external_id": "a", d: [(50, 5), (60, 6), (70, 7)]},
                ],
                [
                    [
                        {"id": 1, "datapoints": [(10, 1), (30, 3), (50, 5)]},
                        {"externalId": "a", "datapoints": [(20, 2)]},
                    ],
                    [{"externalId": "a", "datapoints": [(40, 4), (50, 5), (60, 6), (70, 7)]}],
                    [{"externalId": "x", "datapoints": [(-10, -1)]}],
                ],
            ),
            (
                # Way above ts limit x concurrency_limit, exactly at dps limit
                (10, 10, 7),
                [{"id": i, d: [(i * 2, i)]} for i in range(1, 98)],
                [[{"id": i, d: [(i * 2, i)]} for i in range(i, min(98, i + 10))] for i in range(1, 98, 10)],
            ),
        ),
    )
    def test_full_insert_flow(
        self,
        cognite_client: CogniteClient,
        async_client: AsyncCogniteClient,
        monkeypatch: MonkeyPatch,
        limits: tuple[int, int, int],
        insert_dps: list[dict],
        exp_calls: list[dict],
    ) -> None:
        # To keep parametrized tests readable, we convert to the expected nametuple _InsertDatapoint here:
        for call_list in exp_calls:
            for call in call_list:
                call["datapoints"] = [_InsertDatapoint(*tpl) for tpl in call["datapoints"]]

        # A bit of mocking since we clear payloads inplace after insertion and thus need to copy
        # the content before it is garbage collected:
        calls = []
        dps_client = cognite_client.time_series.data

        async def override_insert_dps(self: Any, chunk: list[tuple[Identifier, list]]) -> None:
            calls.append([{**ident.as_dict(), "datapoints": list(dps)} for ident, dps in chunk])

        monkeypatch.setattr(dps_io.DatapointsPoster, "_insert_datapoints", override_insert_dps)
        dps_limit, ts_limit, last_chunk_size = limits
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", dps_limit)
        monkeypatch.setattr(async_client.time_series.data, "_POST_DPS_OBJECTS_LIMIT", ts_limit)

        # Actually run the test:
        dps_client.insert_multiple(insert_dps)

        # We don't know ordering of calls (executed asynchronously):
        to_check_n_dps = sorted(
            (sum(len(insert_obj["datapoints"]) for insert_obj in call) for call in calls),
            reverse=True,
        )
        assert len(calls) == len(exp_calls)
        assert all(dps_limit == n_dps for n_dps in to_check_n_dps[:-1])
        assert last_chunk_size == to_check_n_dps[-1]
        unittest.TestCase().assertCountEqual(calls, exp_calls)

    def test_split_logic_adheres_to_limits(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, monkeypatch: MonkeyPatch
    ) -> None:
        calls = []
        dps_client = cognite_client.time_series.data

        async def override_insert_dps(self: Any, chunk: list[tuple[Identifier, list]]) -> None:
            calls.append([{**ident.as_dict(), "datapoints": list(dps)} for ident, dps in chunk])

        monkeypatch.setattr(dps_io.DatapointsPoster, "_insert_datapoints", override_insert_dps)
        dps_limit, ts_limit = randint(200, 2000), randint(2, 20)
        dps_client = cognite_client.time_series.data
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", dps_limit)
        monkeypatch.setattr(async_client.time_series.data, "_POST_DPS_OBJECTS_LIMIT", ts_limit)

        insert_dps: list[dict] = [
            {
                "id": identifier,
                "datapoints": [{"timestamp": i, "value": i} for i in range(random_gamma_dist_integer(4000))],
            }
            for identifier in range(1, randint(2, 5))
        ]
        insert_dps.extend(
            {"id": identifier, "datapoints": [(i * 1000, i) for i in range(random_gamma_dist_integer(200))]}
            for identifier in range(1, randint(10, 50))
        )
        insert_dps.extend(
            {"id": identifier, "datapoints": [(i * 1000, i) for i in range(random_gamma_dist_integer(20))]}
            for identifier in range(1, randint(50, 100))
        )
        shuffle(insert_dps)
        expected_n_dps = sum(len(dct["datapoints"]) for dct in insert_dps)
        dps_client.insert_multiple(insert_dps)

        tot_n_dps = 0
        for call in calls:
            tot_n_dps += (n_dps := sum(len(d["datapoints"]) for d in call))
            assert 0 < n_dps <= dps_limit
            assert 0 < len(call) <= ts_limit
        assert expected_n_dps == tot_n_dps

    @pytest.mark.parametrize(
        "ts_type, exp_msg",
        [
            ("numeric", r"^Only raw datapoints are supported when inserting data from ``Datapoints``$"),
            (
                "state",
                r"^State time series are not supported by this method. Use ``insert_states`` instead when inserting data from ``Datapoints``$",
            ),
        ],
    )
    def test_insert_aggregate_or_state_datapoints_object_raises(self, ts_type: str, exp_msg: str) -> None:
        dps = Datapoints(id=1, is_string=False, is_step=False, type=ts_type, timestamp=[1, 2])  # type: ignore [arg-type]
        with pytest.raises(ValueError, match=exp_msg):
            dps_io.DatapointsPoster._verify_dps_object_for_insertion(dps)

    @pytest.mark.dsl
    @pytest.mark.parametrize("ts_type, expected", [("numeric", False), ("state", True)])
    def test_is_state(self, ts_type: str, expected: bool) -> None:
        dps = Datapoints(id=1, is_string=False, is_step=False, type=ts_type, timestamp=[1, 2])  # type: ignore [arg-type]
        assert dps.is_state is expected
        assert DatapointsArray(id=1, is_string=False, is_step=False, type=ts_type).is_state is expected  # type: ignore [arg-type]


class TestInsertStatesWithRetrievedDatapoints:
    @pytest.fixture
    def sent(self, monkeypatch: MonkeyPatch) -> list[dict[str, Any]]:
        sent: list[dict[str, Any]] = []

        async def fake_insert(self: Any, chunk: list[tuple[Identifier, list]]) -> None:
            sent.extend(StateDatapointsInsert(ident.as_primitive(), dps).dump() for ident, dps in chunk)

        monkeypatch.setattr(dps_io.StateDatapointsPoster, "_insert_datapoints", fake_insert)
        return sent

    @staticmethod
    def make_dps(xid: str = "source") -> Datapoints:
        # Note: The identifiers on the object are not used, the target is given by StateDatapointsInsert:
        return Datapoints(
            id=1,
            instance_id=NodeId("sp", xid),
            is_string=False,
            is_step=True,
            type="state",
            timestamp=[1000, 2000],
            numeric_states=[0, None],  # type: ignore [list-item]
            status_code=[0, 0x80000000],
            status_symbol=["Good", "Bad"],
        )

    def test_datapoints_are_merged_and_dumped_for_the_given_target(
        self, cognite_client: CogniteClient, sent: list[dict[str, Any]]
    ) -> None:
        target = NodeId("sp", "target")
        explicit = StateDatapointsInsert(target, [StateDatapointWrite(3000, 1)])
        cognite_client.time_series.data.insert_states(
            [
                StateDatapointsInsert(target, self.make_dps()),
                StateDatapointsInsert(("sp", "other"), self.make_dps("whatever")),
                explicit,
            ]
        )
        by_target = {d["instanceId"]["externalId"]: d["datapoints"] for d in sent}
        assert by_target["target"] == [
            {"timestamp": 1000, "numericValue": 0},
            {"timestamp": 2000, "status": {"code": 0x80000000}},
            {"timestamp": 3000, "numericValue": 1},
        ]
        assert len(by_target["other"]) == 2
        assert set(by_target) == {"target", "other"}

    def test_chunking_is_applied_to_retrieved_datapoints(
        self, cognite_client: CogniteClient, async_client: AsyncCogniteClient, monkeypatch: MonkeyPatch, sent: list
    ) -> None:
        monkeypatch.setattr(async_client.time_series.data, "_DPS_INSERT_LIMIT", 1)
        cognite_client.time_series.data.insert_states(StateDatapointsInsert(NodeId("sp", "t"), self.make_dps()))
        assert [len(d["datapoints"]) for d in sent] == [1, 1]

    def test_empty_retrieved_datapoints_are_skipped(self, cognite_client: CogniteClient, sent: list) -> None:
        empty = Datapoints(
            id=1, is_string=False, is_step=True, type="state", timestamp=[], numeric_states=[], string_states=[]
        )
        target, other = NodeId("sp", "target"), NodeId("sp", "other")
        cognite_client.time_series.data.insert_states(StateDatapointsInsert(target, empty))
        assert sent == []  # nothing to insert, so no request at all

        # ...and when mixed with non-empty, only those are sent (also for the same target):
        cognite_client.time_series.data.insert_states(
            [
                StateDatapointsInsert(target, empty),
                StateDatapointsInsert(other, empty),
                StateDatapointsInsert(target, self.make_dps()),
            ]
        )
        assert [d["instanceId"]["externalId"] for d in sent] == ["target"]
        assert len(sent[0]["datapoints"]) == 2

    def test_invalid_datapoints_raise_early(self) -> None:
        with pytest.raises(TypeError, match="'Datapoints' or 'DatapointsArray', not <class 'str'>"):
            StateDatapointsInsert(NodeId("sp", "t"), "bad")  # type: ignore [arg-type]
        with pytest.raises(ValueError, match="Only datapoints from state time series"):
            StateDatapointsInsert(
                NodeId("sp", "t"), Datapoints(id=1, is_string=False, is_step=True, type="numeric", value=[1.0])
            )


def create_state_dps_poster(dps_limit: int, ts_limit: int) -> StateDatapointsPoster:
    # In these unit tests, we don't need the actual DatapointsAPI instance, we just need the
    # two limit attributes to be set:
    return StateDatapointsPoster(
        dps_client=SimpleNamespace(_DPS_INSERT_LIMIT=dps_limit, _POST_DPS_OBJECTS_LIMIT=ts_limit),  # type: ignore [arg-type]
    )


def create_state_dps_insert_items(*args: tuple[Any, list[int]]) -> list[StateDatapointsInsert]:
    def maybe_dict_maybe_dataclass(ts: int) -> dict[str, int] | StateDatapointWrite:
        if choice((True, False)):
            return {"timestamp": ts, "numeric_value": randint(-2, 2)}
        return StateDatapointWrite(ts, numeric_value=randint(-2, 2))

    return [
        StateDatapointsInsert(
            instance_id=instance_id,
            datapoints=[maybe_dict_maybe_dataclass(ts) for ts in dps],
        )
        for instance_id, dps in args
    ]


class TestStateDatapointsPoster:
    @staticmethod
    def make_items(*args: tuple[Any, list[int]]) -> list[tuple[Identifier, list]]:
        return StateDatapointsPoster._merge_duplicates(create_state_dps_insert_items(*args))

    def test_chunks_single_ts_within_dps_limit(self) -> None:
        poster = create_state_dps_poster(dps_limit=10, ts_limit=100)
        chunks = tuple(poster._create_payload_chunks(self.make_items((NodeId("sp", "a"), list(range(5))))))
        assert len(chunks) == 1
        assert len(chunks[0][0][1]) == 5

    def test_chunks_single_ts_split_across_dps_limit(self) -> None:
        poster = create_state_dps_poster(dps_limit=3, ts_limit=100)
        chunks = tuple(poster._create_payload_chunks(self.make_items((NodeId("sp", "a"), list(range(7))))))
        assert [len(c[0][1]) for c in chunks] == [3, 3, 1]

    def test_chunks_respects_ts_limit(self) -> None:
        poster = create_state_dps_poster(dps_limit=100, ts_limit=2)
        items = self.make_items((NodeId("sp", "a"), [1]), (NodeId("sp", "b"), [2]), (NodeId("sp", "c"), [3]))
        chunks = tuple(poster._create_payload_chunks(items))
        assert [len(c) for c in chunks] == [2, 1]

    def test_chunks_both_limits_interact(self) -> None:
        poster = create_state_dps_poster(dps_limit=4, ts_limit=2)
        items = self.make_items(
            (NodeId("sp", "A"), [1]),
            (NodeId("sp", "B"), [2, 3]),
            (NodeId("sp", "C"), [4, 5, 6, 7, 8]),
        )
        chunks = tuple(poster._create_payload_chunks(items))
        assert [len(c) for c in chunks] == [2, 1, 1]

        # We expect first chunk to be from A and B (hits ts-limit)
        # Second chunk to be from C (hits dps-limit)
        # Third chunk to be from C (last remaining dps)
        timestamps = [
            [dp.timestamp if isinstance(dp, StateDatapointWrite) else dp["timestamp"] for _, dps in chunk for dp in dps]
            for chunk in chunks
        ]
        assert timestamps == [[1, 2, 3], [4, 5, 6, 7], [8]]
        assert [[ident.as_primitive() for ident, _ in chunk] for chunk in chunks] == [
            [NodeId("sp", "A"), NodeId("sp", "B")],
            [NodeId("sp", "C")],
            [NodeId("sp", "C")],
        ]

    def test_chunks_empty_items_produce_no_chunks(self) -> None:
        poster = create_state_dps_poster(dps_limit=10, ts_limit=10)
        assert tuple(poster._create_payload_chunks([])) == ()

    @pytest.mark.parametrize(
        "id_a, id_b, exp_a, exp_b",
        [
            (NodeId("sp", "a"), NodeId("sp", "b"), 2, 1),
            (("sp", "a"), ("sp", "b"), 2, 1),
            (NodeId("sp", "a"), ("sp", "b"), 2, 1),  # mixed forms, distinct nodes
            (("sp", "x"), NodeId("sp", "x"), 3, 3),  # same node expressed as tuple vs NodeId
        ],
    )
    def test_insert_merges_duplicate_instance_ids(self, id_a: Any, id_b: Any, exp_a: int, exp_b: int) -> None:
        items = [
            StateDatapointsInsert(id_a, [StateDatapointWrite(1000, numeric_value=0)]),
            StateDatapointsInsert(id_b, [StateDatapointWrite(2000, numeric_value=1)]),
            StateDatapointsInsert(id_a, [StateDatapointWrite(3000, numeric_value=2)]),
        ]
        result = StateDatapointsPoster._merge_duplicates(items)
        assert all(ident.is_instance_id for ident, _ in result)

        id_a_node, id_b_node = NodeId.load(id_a), NodeId.load(id_b)
        a_dps = [dp for ident, dps in result if ident.as_primitive() == id_a_node for dp in dps]
        b_dps = [dp for ident, dps in result if ident.as_primitive() == id_b_node for dp in dps]
        assert len(a_dps) == exp_a
        assert len(b_dps) == exp_b

        # datapoints per node should keep insertion order:
        a_ts = [cast(StateDatapointWrite, dp).timestamp for dp in a_dps]
        b_ts = [cast(StateDatapointWrite, dp).timestamp for dp in b_dps]
        assert a_ts == sorted(a_ts)
        assert b_ts == sorted(b_ts)

    def test_insert_all_empty_is_noop(self) -> None:
        items = [StateDatapointsInsert(NodeId("sp", "ts"), [])]
        assert StateDatapointsPoster._merge_duplicates(items) == []
