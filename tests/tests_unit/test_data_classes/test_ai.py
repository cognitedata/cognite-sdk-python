from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

import pytest

from cognite.client.data_classes.ai import (
    ForecastInput,
    ForecastInputDatapoint,
    ForecastInputSeries,
    ForecastInputTimeSeries,
    ForecastMetadata,
    ForecastOutputList,
    ForecastResultList,
    ImputeResultList,
    QuantileDatapoint,
)
from cognite.client.utils._importing import local_import

FORECAST_RESPONSE = {
    "items": [
        {
            "label": "23-PT-1101",
            "cohort": "compression-train-a",
            "forecast": [
                {"timestamp": 60_000, "quantiles": {"0.05": 41.0, "0.50": 42.0, "0.95": 43.0}},
                {"timestamp": 120_000, "quantiles": {"0.05": 41.5, "0.50": 42.5, "0.95": 43.5}},
            ],
        },
        {
            "label": "24-TT-3001",
            "forecast": [{"timestamp": 60_000, "quantiles": {"0.05": 30.0, "0.50": 31.0, "0.95": 32.0}}],
        },
    ],
    "metadata": {"quantileLevels": [0.05, 0.5, 0.95], "cohorts": ["compression-train-a"]},
}


COHORT_FORECAST_RESPONSE: dict[str, Any] = {
    "items": [
        {
            "cohort": "compression-train-a",
            "start": 180_000,
            "end": 300_000,
            "interval": 60_000,
            "series": [
                {
                    "label": "23-PT-1101",
                    "quantiles": {"0.05": [41.0, 41.5], "0.50": [42.0, 42.5], "0.95": [43.0, 43.5]},
                },
                {
                    "label": "23-PT-1201",
                    "quantiles": {"0.05": [38.0, 38.5], "0.50": [39.0, 39.5], "0.95": [40.0, 40.5]},
                },
            ],
        },
        {
            "start": 240_000,
            "end": 360_000,
            "interval": 60_000,
            "series": [
                {"label": "24-TT-3001", "quantiles": {"0.05": [30.0, 30.5], "0.50": [31.0, 31.5], "0.95": [32.0, 32.5]}}
            ],
        },
    ],
    "quantileLevels": [0.05, 0.5, 0.95],
}


class TestForecastInput:
    def test_dump_converts_the_start_and_nan_and_omits_an_unset_cohort(self) -> None:
        cohort = ForecastInput(
            start=datetime(2026, 10, 1, tzinfo=UTC),
            interval=60_000,
            series=[
                ForecastInputSeries("23-PT-1101", [42.1, math.nan, None]),
                ForecastInputSeries("23-FIC-1100", [0.0, 1.0, 1.0, 1.0], role="covariate"),
            ],
        )
        assert cohort.dump() == {
            "start": 1790812800000,
            "interval": 60_000,
            "series": [
                {"label": "23-PT-1101", "role": "target", "values": [42.1, None, None]},
                {"label": "23-FIC-1100", "role": "covariate", "values": [0.0, 1.0, 1.0, 1.0]},
            ],
        }

    def test_dump_includes_a_set_cohort(self) -> None:
        cohort = ForecastInput(0, 60_000, [ForecastInputSeries("a", [1.0, 2.0])], cohort="compression-train-a")
        assert cohort.dump()["cohort"] == "compression-train-a"


class TestForecastOutputList:
    def test_load_raw_api_response_merges_the_responses_of_several_requests(self) -> None:
        first, second = COHORT_FORECAST_RESPONSE["items"]
        res = ForecastOutputList._load_raw_api_response(
            [
                {"items": [first], "quantileLevels": [0.05, 0.5, 0.95]},
                {"items": [second], "quantileLevels": [0.05, 0.5, 0.95]},
            ]
        )

        assert [r.cohort for r in res] == ["compression-train-a", None]
        assert res.quantile_levels == [0.05, 0.5, 0.95]
        assert res[0].timestamps == [180_000, 240_000]
        assert [s.label for s in res[0].series] == ["23-PT-1101", "23-PT-1201"]
        assert res[0].series[0].quantiles == {0.05: [41.0, 41.5], 0.5: [42.0, 42.5], 0.95: [43.0, 43.5]}

    def test_dump_raw_returns_the_items_and_quantile_levels_like_the_api(self) -> None:
        res = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE])

        raw = res.dump_raw()

        assert raw["quantileLevels"] == [0.05, 0.5, 0.95]
        assert ForecastOutputList._load_raw_api_response([raw]).dump_raw() == raw
        assert res.dump_raw(camel_case=False)["quantile_levels"] == [0.05, 0.5, 0.95]

    def test_get_returns_the_forecast_of_a_named_cohort(self) -> None:
        res = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE])

        found = res.get("compression-train-a")

        assert found is not None and found.cohort == "compression-train-a"
        assert res.get("missing") is None

    def test_list_built_from_forecasts_alone_has_no_quantile_levels(self) -> None:
        res = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE])

        assert res[:1].quantile_levels == []
        assert ForecastOutputList.load(res.dump()).quantile_levels == []

    @pytest.mark.dsl
    def test_to_pandas_has_the_median_per_target_aligned_on_timestamps(self) -> None:
        pd = local_import("pandas")
        df = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE]).to_pandas()

        assert isinstance(df.index, pd.DatetimeIndex)
        assert str(df.index.tz) == "UTC"
        assert df.index.as_unit("ms").asi8.tolist() == [180_000, 240_000, 300_000]
        assert list(df.columns) == [
            ("compression-train-a", "23-PT-1101"),
            ("compression-train-a", "23-PT-1201"),
            (1, "24-TT-3001"),  # an unnamed cohort is keyed by its position
        ]
        assert df[("compression-train-a", "23-PT-1101")].tolist()[:2] == [42.0, 42.5]
        assert pd.isna(df[("compression-train-a", "23-PT-1101")].iloc[2])  # the first cohort ends before the second
        assert pd.isna(df[(1, "24-TT-3001")].iloc[0])  # and starts before it

    @pytest.mark.dsl
    def test_to_pandas_keeps_a_label_repeated_in_two_cohorts_apart(self) -> None:
        first, second = COHORT_FORECAST_RESPONSE["items"]
        res = ForecastOutputList._load_raw_api_response(
            [{"items": [first, {**second, "cohort": "b", "series": first["series"][:1]}], "quantileLevels": [0.5]}]
        )

        df = res.to_pandas()

        assert list(df.columns) == [
            ("compression-train-a", "23-PT-1101"),
            ("compression-train-a", "23-PT-1201"),
            ("b", "23-PT-1101"),
        ]
        assert df[("b", "23-PT-1101")].dropna().tolist() == [42.0, 42.5]

    @pytest.mark.dsl
    def test_to_pandas_keeps_every_cohort_when_names_repeat(self) -> None:
        first, second = COHORT_FORECAST_RESPONSE["items"]
        res = ForecastOutputList._load_raw_api_response(
            [{"items": [first, {**second, "cohort": first["cohort"]}], "quantileLevels": [0.5]}]
        )

        df = res.to_pandas()

        assert list(df.columns) == [
            ("compression-train-a", "23-PT-1101"),
            ("compression-train-a", "23-PT-1201"),
            ("compression-train-a", "24-TT-3001"),
        ]

    @pytest.mark.dsl
    def test_to_pandas_with_all_quantiles_has_label_and_level_columns(self) -> None:
        res = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE])

        df = res.to_pandas(include_all_quantiles=True)
        single = res[0].to_pandas(include_all_quantiles=True)

        levels = [0.05, 0.5, 0.95]
        targets = [("compression-train-a", "23-PT-1101"), ("compression-train-a", "23-PT-1201"), (1, "24-TT-3001")]
        assert list(df.columns) == [(cohort, label, q) for cohort, label in targets for q in levels]
        assert list(single.columns) == [(label, q) for label in ["23-PT-1101", "23-PT-1201"] for q in levels]
        assert single[("23-PT-1201", 0.95)].tolist() == [40.0, 40.5]

    @pytest.mark.dsl
    def test_notebook_view_shows_the_median_only(self) -> None:
        res = ForecastOutputList._load_raw_api_response([COHORT_FORECAST_RESPONSE])
        for html in (res._repr_html_(), res[0]._repr_html_()):
            assert "23-PT-1101" in html
            assert "0.05" not in html and "0.95" not in html

    @pytest.mark.dsl
    def test_to_pandas_on_empty_list_returns_empty_frame(self) -> None:
        assert ForecastOutputList([]).to_pandas().empty


class TestForecastInputTimeSeries:
    def test_dump_converts_timestamps_and_omits_unset_fields(self) -> None:
        series = ForecastInputTimeSeries(
            "21-PT-1019",
            [
                ForecastInputDatapoint(datetime(2026, 10, 1, tzinfo=UTC), 42.1),
                ForecastInputDatapoint(1790812860000, None, missing=True),
            ],
        )
        assert series.dump() == {
            "label": "21-PT-1019",
            "datapoints": [
                {"timestamp": 1790812800000, "value": 42.1},
                {"timestamp": 1790812860000, "value": None, "missing": True},
            ],
        }


class TestForecastInputDatapoint:
    @pytest.mark.parametrize(
        "data, expected",
        [
            ((0, 1.0), ForecastInputDatapoint(0, 1.0)),
            ([0, None, True], ForecastInputDatapoint(0, None, missing=True)),
            ({"timestamp": 0, "value": 1.0}, ForecastInputDatapoint(0, 1.0)),
            ({"timestamp": 0, "missing": True}, ForecastInputDatapoint(0, None, missing=True)),
        ],
    )
    def test_load(self, data: tuple[Any, ...] | list[Any] | dict[str, Any], expected: ForecastInputDatapoint) -> None:
        assert ForecastInputDatapoint.load(data) == expected

    def test_load_returns_a_datapoint_as_is(self) -> None:
        dp = ForecastInputDatapoint(0, 1.0)
        assert ForecastInputDatapoint.load(dp) is dp

    @pytest.mark.parametrize(
        "data, type_name", [("0,1.0", "str"), ({"value": 1.0}, "dict"), ((0, 1.0, True, 5), "tuple"), ((0,), "tuple")]
    )
    def test_load_rejects_other_types(self, data: Any, type_name: str) -> None:
        with pytest.raises(TypeError, match=f"from {type_name}"):
            ForecastInputDatapoint.load(data)


class TestForecastResultList:
    def test_load_raw_api_response_merges_the_responses_of_several_requests(self) -> None:
        def response(label: str, cohort: str | None) -> dict[str, Any]:
            item = {"label": label, "forecast": [{"timestamp": 60_000, "quantiles": {"0.5": 1.0}}]}
            return {
                "items": [item | ({"cohort": cohort} if cohort else {})],
                "metadata": {"quantileLevels": [0.5], "cohorts": [cohort] if cohort else []},
            }

        res = ForecastResultList._load_raw_api_response(
            [response("a", "train-b"), response("b", None), response("c", "train-a"), response("d", "train-b")]
        )

        assert [r.label for r in res] == ["a", "b", "c", "d"]
        assert res.metadata.cohorts == ["train-b", "train-a"]
        assert res.metadata.quantile_levels == [0.5]

    def test_dump_raw_returns_the_items_and_metadata_like_the_api(self) -> None:
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])

        raw = res.dump_raw()

        assert raw["metadata"] == FORECAST_RESPONSE["metadata"]
        assert ForecastResultList._load_raw_api_response([raw]).dump_raw() == raw
        assert res.dump_raw(camel_case=False)["metadata"] == {
            "quantile_levels": [0.05, 0.5, 0.95],
            "cohorts": ["compression-train-a"],
        }

    def test_list_built_from_results_alone_has_empty_metadata(self) -> None:
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])
        empty = ForecastMetadata(quantile_levels=[], cohorts=[])

        assert res[:1].metadata == empty
        assert ForecastResultList.load(res.dump()).metadata == empty

    def test_load_response(self) -> None:
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])

        assert res.metadata.quantile_levels == [0.05, 0.5, 0.95]
        assert res.metadata.cohorts == ["compression-train-a"]
        first = res.get(label="23-PT-1101")
        assert first is not None
        assert first.cohort == "compression-train-a"
        assert first.forecast[0] == QuantileDatapoint(60_000, {0.05: 41.0, 0.5: 42.0, 0.95: 43.0})
        assert res.get("23-PT-1101") is first
        assert res.get(label="unknown") is None

    @pytest.mark.dsl
    def test_to_pandas_has_datetime_index_and_label_quantile_columns(self) -> None:
        pd = local_import("pandas")
        df = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE]).to_pandas(include_all_quantiles=True)

        assert isinstance(df.index, pd.DatetimeIndex)
        assert list(df.columns) == [(label, q) for label in ["23-PT-1101", "24-TT-3001"] for q in [0.05, 0.5, 0.95]]
        assert df[("23-PT-1101", 0.5)].tolist() == [42.0, 42.5]
        assert df[("24-TT-3001", 0.5)].iloc[0] == 31.0
        assert pd.isna(df[("24-TT-3001", 0.5)].iloc[1])  # no forecast at the second timestamp

    @pytest.mark.dsl
    def test_to_pandas_has_the_median_by_default(self) -> None:
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])
        single = res.get(label="23-PT-1101")
        assert single is not None

        df = res.to_pandas()
        assert list(df.columns) == ["23-PT-1101", "24-TT-3001"]
        assert df["23-PT-1101"].tolist() == [42.0, 42.5]
        assert list(single.to_pandas().columns) == ["23-PT-1101"]

    @pytest.mark.dsl
    def test_notebook_view_shows_the_median_only(self) -> None:
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])
        single = res.get(label="23-PT-1101")
        assert single is not None
        for html in (res._repr_html_(), single._repr_html_()):
            assert "23-PT-1101" in html
            assert "0.05" not in html and "0.95" not in html

    @pytest.mark.dsl
    def test_single_result_to_pandas(self) -> None:
        result = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE]).get(label="23-PT-1101")
        assert result is not None
        df = result.to_pandas(include_all_quantiles=True)
        assert list(df.columns) == [0.05, 0.5, 0.95]
        assert df.iloc[1][0.5] == 42.5

    @pytest.mark.dsl
    def test_to_pandas_after_slice_or_dump_load_keeps_quantile_columns(self) -> None:
        pd = local_import("pandas")
        levels = [0.05, 0.5, 0.95]
        res = ForecastResultList._load_raw_api_response([FORECAST_RESPONSE])

        sliced = res[:1].to_pandas(include_all_quantiles=True)
        assert list(sliced.columns) == [("23-PT-1101", q) for q in levels]
        assert len(sliced) == 2
        assert sliced[("23-PT-1101", 0.5)].tolist() == [42.0, 42.5]

        reloaded = ForecastResultList.load(res.dump()).to_pandas(include_all_quantiles=True)
        assert isinstance(reloaded.index, pd.DatetimeIndex)
        assert list(reloaded.columns) == [(label, q) for label in ["23-PT-1101", "24-TT-3001"] for q in levels]
        assert len(reloaded) == 2

    @pytest.mark.dsl
    @pytest.mark.parametrize("list_cls", [ForecastResultList, ImputeResultList])
    def test_to_pandas_on_empty_list_returns_empty_frame(self, list_cls: type) -> None:
        df = list_cls([]).to_pandas()
        assert df.empty


class TestImputeResultList:
    @pytest.mark.dsl
    def test_series_with_nothing_imputed_keeps_its_columns(self) -> None:
        response = {
            "items": [
                {"label": "a", "imputed": [{"timestamp": 60_000, "quantiles": {"0.5": 1.0}}]},
                {"label": "b", "imputed": []},
            ],
            "metadata": {"quantileLevels": [0.5], "cohorts": []},
        }
        res = ImputeResultList._load_raw_api_response([response])

        assert list(res.to_pandas().columns) == ["a", "b"]
        assert list(res.to_pandas(include_all_quantiles=True).columns) == [("a", 0.5), ("b", 0.5)]
        nothing_imputed = res.get(label="b")
        assert nothing_imputed is not None
        assert nothing_imputed.to_pandas().empty

    @pytest.mark.dsl
    def test_to_pandas_after_slice_or_dump_load_keeps_quantile_columns(self) -> None:
        levels = [0.05, 0.5, 0.95]
        response = {
            "items": [
                {
                    "label": "a",
                    "imputed": [
                        {"timestamp": 60_000, "quantiles": {"0.05": 1.0, "0.5": 2.0, "0.95": 3.0}},
                        {"timestamp": 120_000, "quantiles": {"0.05": 1.5, "0.5": 2.5, "0.95": 3.5}},
                    ],
                },
                {
                    "label": "b",
                    "imputed": [{"timestamp": 60_000, "quantiles": {"0.05": 4.0, "0.5": 5.0, "0.95": 6.0}}],
                },
            ],
            "metadata": {"quantileLevels": levels, "cohorts": []},
        }
        res = ImputeResultList._load_raw_api_response([response])

        sliced = res[:1].to_pandas(include_all_quantiles=True)
        assert list(sliced.columns) == [("a", q) for q in levels]
        assert len(sliced) == 2

        reloaded = ImputeResultList.load(res.dump()).to_pandas(include_all_quantiles=True)
        assert list(reloaded.columns) == [(label, q) for label in ["a", "b"] for q in levels]
        assert len(reloaded) == 2


class TestQuantileDatapoint:
    @pytest.mark.parametrize("key", ["0.5", "0.50", "5e-1"])
    def test_quantile_levels_are_parsed_as_floats(self, key: str) -> None:
        assert QuantileDatapoint._load({"timestamp": 0, "quantiles": {key: 1.0}}).quantiles == {0.5: 1.0}
