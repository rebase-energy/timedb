"""Unit tests for the first/last valid_time lookups, no ClickHouse required.

``last_valid_time`` looks through recent months before anything older and
reads one series at a time. These tests pin which queries reach the client
and how their answers combine; the integration tests check the SQL itself.
"""

from datetime import UTC, datetime, timedelta

from timedb import read as read_mod
from timedb.read import first_valid_time, last_valid_time

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
CUTOFF = NOW - read_mod._RECENT


class _Result:
    def __init__(self, row: tuple):
        self.result_rows = [row]


class _Client:
    """Fake CH client: answers each query with the next queued row and records it."""

    def __init__(self, *rows: tuple):
        self.rows = list(rows)
        self.queries: list[tuple[str, dict, dict | None]] = []

    def query(self, sql, parameters=None, settings=None):
        self.queries.append((sql, parameters or {}, settings))
        return _Result(self.rows.pop(0))


def test_a_recent_point_is_found_by_the_first_search():
    client = _Client((datetime(2026, 11, 25, 11),))  # naive, as the driver returns it
    assert last_valid_time(client, [7], now=NOW) == datetime(2026, 11, 25, 11, tzinfo=UTC)
    [(sql, params, settings)] = client.queries
    assert params == {"start_valid": CUTOFF, "s0": 7}
    assert "valid_time >= " in sql and "valid_time < " not in sql
    assert "ORDER BY series_id DESC, valid_time DESC LIMIT 1" in sql
    assert settings == read_mod._EDGE_READ_SETTINGS


def test_a_series_gone_quiet_is_found_by_the_second_search():
    client = _Client((None,), (datetime(2026, 9, 10, 20, 51),))
    assert last_valid_time(client, [7], now=NOW) == datetime(2026, 9, 10, 20, 51, tzinfo=UTC)
    (_, recent, _), (sql, older, _) = client.queries
    assert recent == {"start_valid": CUTOFF, "s0": 7}
    # The second search covers exactly what the first did not.
    assert older == {"end_valid": CUTOFF, "s0": 7}
    assert "valid_time < " in sql and "valid_time >= " not in sql


def test_a_point_ahead_of_now_counts_as_recent():
    ahead = NOW + timedelta(days=3)
    client = _Client((ahead.replace(tzinfo=None),))
    assert last_valid_time(client, [7], now=NOW) == ahead
    assert len(client.queries) == 1


def test_no_rows_is_none():
    assert last_valid_time(_Client((None,), (None,)), [7], now=NOW) is None
    assert first_valid_time(_Client((None,)), [7]) is None


def test_no_series_asks_nothing():
    client = _Client()
    assert last_valid_time(client, [], now=NOW) is None
    assert first_valid_time(client, []) is None
    assert client.queries == []


def test_each_series_gets_its_own_read_and_the_newest_wins():
    client = _Client((datetime(2026, 11, 20), None, datetime(2026, 11, 24)))
    assert last_valid_time(client, [7, 8, 9], now=NOW) == datetime(2026, 11, 24, tzinfo=UTC)
    [(sql, params, _)] = client.queries
    assert sql.count("LIMIT 1") == 3
    assert params == {"start_valid": CUTOFF, "s0": 7, "s1": 8, "s2": 9}


def test_first_is_the_oldest_across_the_series_with_no_window():
    client = _Client((datetime(2019, 5, 1), datetime(2015, 1, 1)))
    assert first_valid_time(client, [7, 8]) == datetime(2015, 1, 1, tzinfo=UTC)
    [(sql, params, _)] = client.queries
    assert sql.count("ORDER BY series_id ASC, valid_time ASC LIMIT 1") == 2
    assert params == {"s0": 7, "s1": 8}


def test_a_wide_set_takes_one_aggregate():
    ids = list(range(1, read_mod._MAX_EDGE_SERIES + 2))
    client = _Client((datetime(2026, 11, 24),))
    assert last_valid_time(client, ids, now=NOW) == datetime(2026, 11, 24, tzinfo=UTC)
    [(sql, params, settings)] = client.queries
    assert "maxOrNull(valid_time)" in sql and "LIMIT 1" not in sql
    assert params == {"start_valid": CUTOFF, "series_ids": ids}
    assert settings is None

    client = _Client((datetime(2015, 1, 1),))
    assert first_valid_time(client, ids) == datetime(2015, 1, 1, tzinfo=UTC)
    assert "minOrNull(valid_time)" in client.queries[0][0]
