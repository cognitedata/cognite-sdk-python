from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Sequence
from functools import partial
from typing import Any

from cognite.client._basic_api_client import BasicAsyncAPIClient
from cognite.client.data_classes.ai import ForecastInput, ForecastInputTimeSeries
from cognite.client.utils._auxiliary import find_duplicates

MAX_SERIES_PER_REQUEST = 32
# The API limits the request body as sent: compressed, unless gzip is disabled.
MAX_REQUEST_BYTES = 5 * 1024 * 1024


def request_body(series: Sequence[ForecastInputTimeSeries]) -> dict[str, Any]:
    """The body of a forecast or impute request for the series, in the order given.

    Args:
        series (Sequence[ForecastInputTimeSeries]): The series to send.

    Returns:
        dict[str, Any]: The request body.
    """
    return {"items": [s.dump(camel_case=True) for s in series]}


def size_as_sent(series: Sequence[ForecastInputTimeSeries]) -> int:
    """The size in bytes of the request body for the series, serialized and compressed as the SDK sends it.

    Args:
        series (Sequence[ForecastInputTimeSeries]): The series to send.

    Returns:
        int: The size of the body as sent.
    """
    return _body_size(request_body(series))


def group_series_by_cohort(series: Sequence[ForecastInputTimeSeries]) -> list[list[int]]:
    """Group the series that must be sent in the same request: a cohort is one group, and each series without a cohort
    is a group of its own.

    Args:
        series (Sequence[ForecastInputTimeSeries]): All series for one call.

    Returns:
        list[list[int]]: The positions in `series` of each group, in the order the groups first appear.
    """
    groups: dict[str | int, list[int]] = defaultdict(list)
    for position, s in enumerate(series):
        groups[s.cohort if s.cohort is not None else position].append(position)
    return list(groups.values())


def validate_series_groups(series: Sequence[ForecastInputTimeSeries], groups: Sequence[Sequence[int]]) -> None:
    """Check that every group fits in a request on its own.

    Args:
        series (Sequence[ForecastInputTimeSeries]): All series for one call.
        groups (Sequence[Sequence[int]]): The positions in `series` of each group.

    Raises:
        ValueError: If a cohort has more than 32 series, or a cohort or a series is over 5 MiB on its own.
    """
    for group in groups:
        members = [series[position] for position in group]
        name = f"Cohort {members[0].cohort!r}" if members[0].cohort is not None else f"Series {members[0].label!r}"
        _check_fits_in_request(name, len(group), partial(size_as_sent, members))


def pack_series_requests(
    series: Sequence[ForecastInputTimeSeries], groups: Sequence[Sequence[int]]
) -> list[list[ForecastInputTimeSeries]]:
    """Pack the groups into requests of at most 32 series and 5 MiB, never splitting a group across requests.

    Each request takes as many consecutive groups as fit, measured on its body as it will be sent, with the series
    in input order, so that the API's error locations (`items[i]`) match the input.

    Args:
        series (Sequence[ForecastInputTimeSeries]): All series for one call.
        groups (Sequence[Sequence[int]]): The positions in `series` of each group, checked with
            `validate_series_groups`.

    Returns:
        list[list[ForecastInputTimeSeries]]: The series for each request.
    """

    def request_of(first: int, n_groups: int) -> list[ForecastInputTimeSeries]:
        positions = sorted(position for group in groups[first : first + n_groups] for position in group)
        return [series[position] for position in positions]

    return [
        request_of(first, taken)
        for first, taken in _pack_groups(
            [len(group) for group in groups], lambda first, n: size_as_sent(request_of(first, n))
        )
    ]


def cohort_request_body(cohorts: Sequence[ForecastInput]) -> dict[str, Any]:
    """The body of a forecast request for the cohorts, in the order given.

    Args:
        cohorts (Sequence[ForecastInput]): The cohorts to send.

    Returns:
        dict[str, Any]: The request body.
    """
    return {"items": [c.dump(camel_case=True) for c in cohorts]}


def cohort_size_as_sent(cohorts: Sequence[ForecastInput]) -> int:
    """The size in bytes of the request body for the cohorts, serialized and compressed as the SDK sends it.

    Args:
        cohorts (Sequence[ForecastInput]): The cohorts to send.

    Returns:
        int: The size of the body as sent.
    """
    return _body_size(cohort_request_body(cohorts))


def validate_cohorts(cohorts: Sequence[ForecastInput]) -> None:
    """Check that every cohort has unique labels and fits in a request on its own.

    Args:
        cohorts (Sequence[ForecastInput]): All cohorts for one call.

    Raises:
        ValueError: If a label is repeated within a cohort, or a cohort has more than 32 series, or is over 5 MiB on
            its own.
    """
    for position, cohort in enumerate(cohorts):
        name = f"Cohort {cohort.cohort!r}" if cohort.cohort is not None else f"Cohort at position {position}"
        if duplicates := find_duplicates(s.label for s in cohort.series):
            raise ValueError(
                f"Labels must be unique within a cohort. {name} has duplicated labels: {sorted(duplicates)}."
            )
        _check_fits_in_request(name, len(cohort.series), partial(cohort_size_as_sent, [cohort]))


def _check_fits_in_request(name: str, n_series: int, measure: Callable[[], int]) -> None:
    # The size is only measured once the series count fits, as measuring compresses the body.
    if n_series > MAX_SERIES_PER_REQUEST:
        raise ValueError(
            f"{name} has {n_series} series, but a cohort must fit in one request of at most "
            f"{MAX_SERIES_PER_REQUEST} series."
        )
    if (n_bytes := measure()) > MAX_REQUEST_BYTES:
        raise ValueError(
            f"{name} is {n_bytes / 2**20:.1f} MiB as sent, but a request can be at most "
            f"{MAX_REQUEST_BYTES / 2**20:g} MiB. Send fewer or shorter series."
        )


def pack_cohort_requests(cohorts: Sequence[ForecastInput]) -> list[list[ForecastInput]]:
    """Pack the cohorts into requests of at most 32 series and 5 MiB, in input order, never splitting a cohort.

    Args:
        cohorts (Sequence[ForecastInput]): All cohorts for one call, checked with `validate_cohorts`.

    Returns:
        list[list[ForecastInput]]: The cohorts for each request.
    """
    return [
        list(cohorts[first : first + taken])
        for first, taken in _pack_groups(
            [len(c.series) for c in cohorts],
            lambda first, n: cohort_size_as_sent(cohorts[first : first + n]),
        )
    ]


def _body_size(body: dict[str, Any]) -> int:
    content = BasicAsyncAPIClient._handle_json_dump(body, {}) or b""
    return len(content.encode() if isinstance(content, str) else content)


def _pack_groups(group_series: Sequence[int], size_of: Callable[[int, int], int]) -> list[tuple[int, int]]:
    """Pack consecutive groups into requests of at most 32 series and 5 MiB.

    Args:
        group_series (Sequence[int]): The number of series in each group, which fits in a request on its own.
        size_of (Callable[[int, int], int]): The size as sent of a request of the groups `[first, first + n)`.

    Returns:
        list[tuple[int, int]]: The first group of each request, and how many groups it takes.
    """
    requests = []
    first = 0
    while first < len(group_series):
        most, n_series = 1, group_series[first]
        while first + most < len(group_series) and n_series + group_series[first + most] <= MAX_SERIES_PER_REQUEST:
            n_series += group_series[first + most]
            most += 1
        # The most that fit is tried first, which is the only measurement when everything left fits. Otherwise,
        # search for it: a single group fits, as it is validated.
        taken, too_many = 1, most
        if size_of(first, most) <= MAX_REQUEST_BYTES:
            taken = most
        else:
            while taken + 1 < too_many:
                middle = (taken + too_many) // 2
                if size_of(first, middle) <= MAX_REQUEST_BYTES:
                    taken = middle
                else:
                    too_many = middle
        requests.append((first, taken))
        first += taken
    return requests
