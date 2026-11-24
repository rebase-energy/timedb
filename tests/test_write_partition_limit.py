"""Unit tests for long-history writes, no ClickHouse required.

ClickHouse rejects an insert block touching more than 100 partitions, and with
async inserts on it merges concurrent inserts into one block. ``write`` keeps
a long-history write out of that batching and under the limit; these tests pin
which writes take that path and what reaches the client.
"""

import threading
import time
from datetime import UTC, datetime

import polars as pl
import timedb.write as write_mod
from timedb.write import write


class _RecordingClient:
    """Fake CH client recording each ``series_values`` insert: its settings,
    its rows, the partitions it touches, and whether another one was in flight."""

    def __init__(self):
        self._lock = threading.Lock()
        self._in_flight = 0
        self.overlapped = False
        self.values: list[tuple[dict | None, int, set[tuple[str, int, int]]]] = []
        self.run_series_rows = 0

    def insert_arrow(self, table, arrow_table, settings=None):
        if table == "run_series":
            self.run_series_rows += arrow_table.num_rows
            return
        with self._lock:
            self._in_flight += 1
            self.overlapped = self.overlapped or self._in_flight > 1
        time.sleep(0.02)  # long enough that concurrent pieces would overlap
        frame = pl.DataFrame(pl.from_arrow(arrow_table))
        utc = frame.get_column("valid_time").dt.convert_time_zone("UTC")
        partitions = set(zip(frame.get_column("retention"), utc.dt.year(), utc.dt.month(), strict=True))
        with self._lock:
            self.values.append((settings, arrow_table.num_rows, partitions))
            self._in_flight -= 1


def _monthly(months: int, *, series_id: int = 1, first_year: int = 2000) -> pl.DataFrame:
    vts = [datetime(first_year + i // 12, 1 + i % 12, 1, tzinfo=UTC) for i in range(months)]
    return pl.DataFrame(
        {"series_id": [series_id] * months, "valid_time": vts, "value": [float(i) for i in range(months)]}
    )


def test_write_within_a_year_is_one_batched_insert():
    ch = _RecordingClient()
    write(ch, _monthly(write_mod._BATCHED_PARTITION_LIMIT))
    assert [(settings, rows) for settings, rows, _ in ch.values] == [(None, write_mod._BATCHED_PARTITION_LIMIT)]


def test_long_history_write_goes_in_pieces_under_the_limit():
    ch = _RecordingClient()
    result = write(ch, _monthly(150))
    assert result.written == 150
    assert len(ch.values) == 3  # 150 months at 50 partitions per insert
    assert all(settings == {"async_insert": 0} for settings, _, _ in ch.values)
    assert all(len(partitions) <= write_mod._MAX_PARTITIONS_PER_INSERT for _, _, partitions in ch.values)
    assert sum(rows for _, rows, _ in ch.values) == 150
    # No partition is shared between pieces, and together they cover all 150.
    assert len(set().union(*(partitions for _, _, partitions in ch.values))) == 150
    # One after another: concurrent pieces could be merged back into one block.
    assert not ch.overlapped
    assert ch.run_series_rows == 1


def test_moderately_long_write_skips_batching_in_one_piece():
    ch = _RecordingClient()
    write(ch, _monthly(write_mod._BATCHED_PARTITION_LIMIT + 1))
    assert [(settings, rows) for settings, rows, _ in ch.values] == [
        ({"async_insert": 0}, write_mod._BATCHED_PARTITION_LIMIT + 1)
    ]


def test_partitions_count_per_retention_tier():
    # Eight months in each of two tiers is sixteen partitions, over the batched limit.
    frame = pl.concat(
        [
            _monthly(8).with_columns(pl.lit("short").alias("retention")),
            _monthly(8, series_id=2).with_columns(pl.lit("forever").alias("retention")),
        ]
    )
    ch = _RecordingClient()
    write(ch, frame)
    assert [(settings, len(partitions)) for settings, _, partitions in ch.values] == [({"async_insert": 0}, 16)]


def test_months_are_counted_in_utc(monkeypatch):
    # ClickHouse partitions by UTC month. 00:30 on 1 January in Stockholm is
    # still December in UTC, so these points sit in twelve local months but
    # thirteen UTC ones: one over the batched limit.
    monkeypatch.setattr(write_mod, "_BATCHED_PARTITION_LIMIT", 12)
    instants = [datetime(2022, 12, 31, 23, 30, tzinfo=UTC)] + [
        datetime(2023, m, 15, 11, tzinfo=UTC) for m in range(1, 13)
    ]
    local = pl.Series(instants, dtype=pl.Datetime("us", "UTC")).dt.convert_time_zone("Europe/Stockholm")
    assert local.dt.strftime("%Y-%m").n_unique() == 12
    ch = _RecordingClient()
    write(ch, pl.DataFrame({"series_id": [1] * 13, "valid_time": local, "value": [0.0] * 13}))
    assert [(settings, len(partitions)) for settings, _, partitions in ch.values] == [({"async_insert": 0}, 13)]
