"""Unit tests for the relative read's SQL, no ClickHouse required."""

from datetime import UTC, datetime, timedelta

import pyarrow as pa
from timedb.read import _read_relative_sql


class _Client:
    """Fake CH client: records the SQL and answers with no rows."""

    def __init__(self):
        self.sql, self.params = "", {}

    def query_arrow(self, sql, parameters=None):
        self.sql, self.params = " ".join(sql.split()), parameters or {}
        return pa.table({})


def _read(**kw):
    client = _Client()
    out = _read_relative_sql(
        client,
        series_ids=[1],
        retention=None,
        window_length=timedelta(days=1),
        issue_offset=timedelta(hours=-12),
        start_window=datetime(2026, 12, 4, tzinfo=UTC),
        start_valid=datetime(2026, 12, 5, tzinfo=UTC),
        end_valid=None,
        **kw,
    )
    assert out.schema.names == ["series_id", "valid_time", "value"]
    return client


def test_cutoff_filters_versions_before_they_are_grouped():
    client = _read()
    assert "AND knowledge_time <= addSeconds(" in client.sql and "HAVING" not in client.sql
    assert client.params["window_secs"] == 86_400 and client.params["offset_secs"] == -43_200


def test_observed_as_is_keeps_values_never_known_ahead():
    client = _read(observed_as_is=True)
    cutoff = (
        "addSeconds(toStartOfInterval(valid_time, toIntervalSecond({window_secs:Int64}), "
        "{start_window:DateTime64(6, 'UTC')}), {offset_secs:Int64})"
    )
    # The cutoff picks the version, it does not filter the rows: an observation has none before it.
    assert f"AND knowledge_time <= {cutoff}" not in client.sql
    assert f"argMaxIf(value, (knowledge_time, change_time), knowledge_time <= {cutoff})" in client.sql
    assert f"HAVING countIf(knowledge_time <= {cutoff}) > 0 OR min(knowledge_time) >= valid_time" in client.sql
    assert client.sql.endswith("SETTINGS optimize_aggregation_in_order = 1")
