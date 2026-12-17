from __future__ import annotations

import itertools
import random
from collections.abc import Sequence
from unittest import mock

import pytest

from cognite.client import global_config
from cognite.client._api.ai import utils
from cognite.client._api.ai.utils import (
    MAX_REQUEST_BYTES,
    MAX_SERIES_PER_REQUEST,
    group_series_by_cohort,
    pack_cohort_requests,
    pack_series_requests,
    validate_cohorts,
    validate_series_groups,
)
from cognite.client.data_classes.ai import (
    ForecastInput,
    ForecastInputDatapoint,
    ForecastInputSeries,
    ForecastInputTimeSeries,
)


def _series(label: str, cohort: str | None = None) -> ForecastInputTimeSeries:
    return ForecastInputTimeSeries(label, [ForecastInputDatapoint(0, 1.0), ForecastInputDatapoint(60_000, 1.0)], cohort)


def _one_byte_each(series: Sequence[ForecastInputTimeSeries]) -> int:
    return len(series)


def _singletons(series: Sequence[ForecastInputTimeSeries]) -> list[list[int]]:
    return [[position] for position in range(len(series))]


def _labels(requests: list[list[ForecastInputTimeSeries]]) -> list[list[str]]:
    return [[s.label for s in r] for r in requests]


class TestGroupSeriesByCohort:
    def test_series_without_a_cohort_are_groups_of_their_own(self) -> None:
        assert group_series_by_cohort([_series("a"), _series("b")]) == [[0], [1]]

    def test_cohort_is_one_group_in_order_of_first_appearance(self) -> None:
        series = [_series("a", "train-b"), _series("b"), _series("c", "train-a"), _series("d", "train-b")]
        assert group_series_by_cohort(series) == [[0, 3], [1], [2]]

    def test_empty_input_returns_no_groups(self) -> None:
        assert group_series_by_cohort([]) == []


class TestValidateSeriesGroups:
    def test_groups_that_fit_pass(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", _one_byte_each)
        series = [_series(str(i), "train-a") for i in range(MAX_SERIES_PER_REQUEST)] + [_series("x")]
        validate_series_groups(series, [list(range(MAX_SERIES_PER_REQUEST)), [MAX_SERIES_PER_REQUEST]])

    def test_cohort_with_too_many_series_is_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", _one_byte_each)
        series = [_series(str(i), "train-a") for i in range(MAX_SERIES_PER_REQUEST + 1)]
        with pytest.raises(ValueError, match="Cohort 'train-a' has 33 series"):
            validate_series_groups(series, [list(range(len(series)))])

    def test_cohort_over_the_size_limit_is_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", lambda group: len(group) * 3 * 2**20)
        with pytest.raises(ValueError, match=r"Cohort 'train-a' is 6\.0 MiB as sent"):
            validate_series_groups([_series("a", "train-a"), _series("b", "train-a")], [[0, 1]])

    def test_series_over_the_size_limit_is_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", lambda group: 6 * 2**20)
        with pytest.raises(ValueError, match=r"Series 'big' is 6\.0 MiB as sent"):
            validate_series_groups([_series("big")], [[0]])


class TestPackSeriesRequests:
    @pytest.mark.parametrize("seed", range(50))
    def test_respects_limits_and_never_splits_a_group(self, seed: int, monkeypatch: pytest.MonkeyPatch) -> None:
        rng = random.Random(seed)
        series = [_series(str(i)) for i in range(rng.randint(1, 200))]
        positions = list(range(len(series)))
        rng.shuffle(positions)
        groups = []
        while positions:
            n = rng.randint(1, min(len(positions), MAX_SERIES_PER_REQUEST))
            groups.append(sorted(positions[:n]))
            positions = positions[n:]
        # Large groups on some seeds and small on others, so that both limits decide where requests end.
        max_size = MAX_REQUEST_BYTES // rng.choice([1, 100])
        sizes = {}
        for group in groups:
            group_size = rng.randint(len(group), max_size)
            sizes.update({series[position].label: group_size // len(group) for position in group})

        def size_of(group: Sequence[ForecastInputTimeSeries]) -> int:
            return sum(sizes[s.label] for s in group)

        monkeypatch.setattr(utils, "size_as_sent", size_of)

        requests = pack_series_requests(series, groups)

        assert sorted(s.label for r in requests for s in r) == sorted(s.label for s in series)
        assert all(len(r) <= MAX_SERIES_PER_REQUEST for r in requests)
        assert all(size_of(r) <= MAX_REQUEST_BYTES for r in requests)
        request_of = {s.label: i for i, r in enumerate(requests) for s in r}
        for group in groups:
            assert len({request_of[series[position].label] for position in group}) == 1
        for r in requests:
            assert [int(s.label) for s in r] == sorted(int(s.label) for s in r)

    def test_keeps_input_order_within_a_request(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", _one_byte_each)
        series = [_series("a", "train-a"), _series("b"), _series("c", "train-a")]
        assert _labels(pack_series_requests(series, [[0, 2], [1]])) == [["a", "b", "c"]]

    def test_fills_requests_up_to_the_series_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "size_as_sent", _one_byte_each)
        series = [_series(str(i)) for i in range(MAX_SERIES_PER_REQUEST + 1)]
        assert [len(r) for r in pack_series_requests(series, _singletons(series))] == [MAX_SERIES_PER_REQUEST, 1]

    def test_empty_input_returns_no_requests(self) -> None:
        assert pack_series_requests([], []) == []


def _random_walk(label: str, seed: int, cohort: str | None = None) -> ForecastInputTimeSeries:
    rng = random.Random(seed)
    values = itertools.accumulate(rng.uniform(-1, 1) for _ in range(300))
    datapoints = [ForecastInputDatapoint(60_000 * k, v) for k, v in enumerate(values)]
    return ForecastInputTimeSeries(label, datapoints, cohort)


@pytest.mark.parametrize("gzip_disabled", [False, True], ids=["gzip", "no-gzip"])
class TestPackSeriesRequestsAsSent:
    @pytest.fixture(autouse=True)
    def set_gzip(self, gzip_disabled: bool, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(global_config, "disable_gzip", gzip_disabled)

    def test_combined_body_that_fits_is_one_request(self, monkeypatch: pytest.MonkeyPatch) -> None:
        a, b = _random_walk("a", seed=1), _random_walk("b", seed=1)
        limit = utils.size_as_sent([a, b])
        assert utils.size_as_sent([a]) + utils.size_as_sent([b]) > limit
        monkeypatch.setattr(utils, "MAX_REQUEST_BYTES", limit)

        assert _labels(pack_series_requests([a, b], [[0], [1]])) == [["a", "b"]]

    @pytest.mark.parametrize(
        "bytes_over, expected", [(0, [["x", "y"]]), (1, [["x"], ["y"]])], ids=["at-limit", "one-byte-over"]
    )
    def test_body_at_the_limit_fits_and_one_byte_over_splits(
        self, bytes_over: int, expected: list[list[str]], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        x, y = _random_walk("x", seed=2), _random_walk("y", seed=3)
        monkeypatch.setattr(utils, "MAX_REQUEST_BYTES", utils.size_as_sent([x, y]) - bytes_over)

        assert _labels(pack_series_requests([x, y], [[0], [1]])) == expected

    def test_non_contiguous_cohort_is_measured_in_the_order_sent(self, monkeypatch: pytest.MonkeyPatch) -> None:
        series = [
            _random_walk("p", seed=4, cohort="c"),
            _random_walk("q", seed=5),
            _random_walk("r", seed=6, cohort="c"),
        ]
        monkeypatch.setattr(utils, "MAX_REQUEST_BYTES", utils.size_as_sent(series))

        with mock.patch.object(utils, "size_as_sent", wraps=utils.size_as_sent) as size_as_sent:
            assert _labels(pack_series_requests(series, [[0, 2], [1]])) == [["p", "q", "r"]]

        measured = [[s.label for s in call.args[0]] for call in size_as_sent.call_args_list]
        assert ["p", "q", "r"] in measured
        assert ["p", "r", "q"] not in measured


def _cohort(name: str | None, n_series: int, labels: Sequence[str] | None = None) -> ForecastInput:
    labels = labels or [f"{name}-{i}" for i in range(n_series)]
    return ForecastInput(0, 60_000, [ForecastInputSeries(label, [1.0, 2.0]) for label in labels], name)


class TestValidateCohorts:
    def test_valid_cohorts_pass(self) -> None:
        validate_cohorts([_cohort("a", 1), _cohort("b", MAX_SERIES_PER_REQUEST)])

    def test_same_label_in_different_cohorts_is_allowed(self) -> None:
        validate_cohorts([_cohort("a", 1, labels=["x"]), _cohort("b", 1, labels=["x"])])

    @pytest.mark.parametrize("name, message", [("train-a", "Cohort 'train-a'"), (None, "Cohort at position 1")])
    def test_repeated_label_within_a_cohort_is_rejected(self, name: str | None, message: str) -> None:
        with pytest.raises(ValueError, match=rf"{message} has duplicated labels: \['x'\]"):
            validate_cohorts([_cohort("other", 1), _cohort(name, 2, labels=["x", "x"])])

    @pytest.mark.parametrize("name, message", [("train-a", "Cohort 'train-a'"), (None, "Cohort at position 0")])
    def test_cohort_with_too_many_series_is_rejected(self, name: str | None, message: str) -> None:
        with pytest.raises(ValueError, match=f"{message} has 33 series"):
            validate_cohorts([_cohort(name, MAX_SERIES_PER_REQUEST + 1)])

    def test_cohort_over_the_size_limit_is_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(utils, "cohort_size_as_sent", lambda group: 6 * 2**20)
        with pytest.raises(ValueError, match=r"Cohort 'big' is 6\.0 MiB as sent"):
            validate_cohorts([_cohort("big", 1)])


class TestPackCohortRequests:
    @pytest.mark.parametrize("seed", range(50))
    def test_respects_limits_and_keeps_cohorts_whole_and_in_order(
        self, seed: int, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rng = random.Random(seed)
        cohorts = [_cohort(str(i), rng.randint(1, MAX_SERIES_PER_REQUEST)) for i in range(rng.randint(1, 60))]
        # Large cohorts on some seeds and small on others, so that both limits decide where requests end.
        max_size = MAX_REQUEST_BYTES // rng.choice([2, 100])
        sizes = {c.cohort: rng.randint(1, max_size) for c in cohorts}

        def size_of(group: Sequence[ForecastInput]) -> int:
            return sum(sizes[c.cohort] for c in group)

        monkeypatch.setattr(utils, "cohort_size_as_sent", size_of)

        requests = pack_cohort_requests(cohorts)

        assert [c for r in requests for c in r] == cohorts
        assert all(sum(len(c.series) for c in r) <= MAX_SERIES_PER_REQUEST for r in requests)
        assert all(size_of(r) <= MAX_REQUEST_BYTES for r in requests)

    def test_fills_requests_up_to_the_series_limit(self) -> None:
        cohorts = [_cohort(f"c{i}", 10) for i in range(5)]

        requests = pack_cohort_requests(cohorts)

        assert [[c.cohort for c in r] for r in requests] == [["c0", "c1", "c2"], ["c3", "c4"]]

    @pytest.mark.parametrize("gzip_disabled", [False, True], ids=["gzip", "no-gzip"])
    @pytest.mark.parametrize(
        "bytes_over, expected", [(0, [["x", "y"]]), (1, [["x"], ["y"]])], ids=["at-limit", "one-byte-over"]
    )
    def test_body_at_the_limit_fits_and_one_byte_over_splits(
        self, gzip_disabled: bool, bytes_over: int, expected: list[list[str]], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(global_config, "disable_gzip", gzip_disabled)
        x, y = _cohort("x", 3), _cohort("y", 2)
        monkeypatch.setattr(utils, "MAX_REQUEST_BYTES", utils.cohort_size_as_sent([x, y]) - bytes_over)

        assert [[c.cohort for c in r] for r in pack_cohort_requests([x, y])] == expected

    def test_empty_input_returns_no_requests(self) -> None:
        assert pack_cohort_requests([]) == []
