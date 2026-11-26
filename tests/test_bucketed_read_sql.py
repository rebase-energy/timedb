"""Unit tests for the bucketed read's SQL, no ClickHouse required.

The version-resolving form groups by ``(series_id, valid_time)``, a prefix of
the table's sort key, and asks ClickHouse to aggregate in that order. Without
the setting it holds a hash-table entry per valid_time, which on a dense
versioned series is gigabytes. The integration tests check the result.
"""

import pyarrow as pa
from timedb.read import _read_latest_bucketed

HOUR_US = 3_600 * 1_000_000


class _Client:
    """Fake CH client: records the SQL and answers with no rows."""

    def __init__(self):
        self.sql = ""

    def query_arrow(self, sql, parameters=None):
        self.sql = " ".join(sql.split())
        return pa.table({})


def test_resolving_versions_aggregates_in_sort_order():
    client = _Client()
    out = _read_latest_bucketed(client, "WHERE series_id IN {series_ids:Array(UInt64)}", {}, HOUR_US, True)
    assert out.num_rows == 0 and out.schema.names == ["series_id", "valid_time", "value"]
    assert "argMax(value, (knowledge_time, change_time))" in client.sql
    assert ") GROUP BY series_id, valid_time ORDER BY series_id, valid_time" in client.sql
    assert client.sql.endswith("SETTINGS optimize_aggregation_in_order = 1")


def test_version_free_read_is_one_pass():
    client = _Client()
    _read_latest_bucketed(client, "WHERE series_id IN {series_ids:Array(UInt64)}", {}, HOUR_US, False)
    assert "argMax" not in client.sql and "FROM (" not in client.sql
    assert f"toStartOfInterval(valid_time, INTERVAL {HOUR_US} MICROSECOND)" in client.sql
