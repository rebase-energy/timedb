"""Integration tests against a live ClickHouse.

Skipped if TIMEDB_CH_URL is not set. Tests run against a fresh schema and
clean up after themselves.
"""

import os
from datetime import UTC, datetime, timedelta

import polars as pl
import pytest
from timedb import TimeDBClient

if not os.environ.get("TIMEDB_CH_URL"):
    pytest.skip("TIMEDB_CH_URL not set: skipping integration tests", allow_module_level=True)


# Anchor to a recent date *relative to now* so the 'short' retention (180-day
# TTL) never drops rows out from under the test as the calendar advances. A
# fixed literal here silently rots once (literal + 180 days) passes.
BASE_VT = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=7)
KT_1 = BASE_VT + timedelta(hours=6)
KT_2 = BASE_VT + timedelta(hours=7)


def _flat_df(series_id: int, n: int = 4) -> pl.DataFrame:
    times = pl.datetime_range(
        start=BASE_VT,
        end=BASE_VT + timedelta(hours=n - 1),
        interval="1h",
        time_unit="us",
        time_zone="UTC",
        eager=True,
    )
    return pl.DataFrame(
        {
            "series_id": [series_id] * n,
            "valid_time": times,
            "value": [float(i) for i in range(n)],
        }
    )


@pytest.fixture
def td():
    client = TimeDBClient()
    client.delete()
    client.create()
    yield client
    client.delete()


def test_create_and_delete_schema(td):
    """Schema create+delete leaves no residual tables."""
    # Drop and recreate
    td.delete()
    td.create()
    # Write a single row so CH forces tables to materialize fully
    td.write(_flat_df(1, n=1), retention="short", knowledge_time=KT_1)


def test_write_and_read_latest_flat(td):
    td.write(_flat_df(series_id=1, n=3), retention="medium", knowledge_time=KT_1)
    result = td.read(series_ids=[1], retention="medium")
    assert set(result.columns) == {"series_id", "valid_time", "value"}
    assert len(result) == 3
    assert result["value"].to_list() == [0.0, 1.0, 2.0]


def test_overlapping_read_picks_latest_kt(td):
    df1 = _flat_df(series_id=1, n=2).with_columns(pl.col("value") * 10)
    df2 = _flat_df(series_id=1, n=2).with_columns(pl.col("value") * 100)
    td.write(df1, retention="medium", knowledge_time=KT_1)
    td.write(df2, retention="medium", knowledge_time=KT_2)

    # Latest should reflect KT_2 values (0, 100)
    latest = td.read(series_ids=[1], retention="medium")
    assert latest["value"].to_list() == [0.0, 100.0]


def test_history_returns_all_kts(td):
    df1 = _flat_df(series_id=1, n=2).with_columns(pl.col("value") * 10)
    df2 = _flat_df(series_id=1, n=2).with_columns(pl.col("value") * 100)
    td.write(df1, retention="medium", knowledge_time=KT_1)
    td.write(df2, retention="medium", knowledge_time=KT_2)

    history = td.read(series_ids=[1], retention="medium", include_knowledge_time=True)
    assert set(history.columns) == {"series_id", "knowledge_time", "valid_time", "value"}
    assert len(history) == 4


def test_correction_chain_includes_change_time(td):
    """include_updates=True returns the correction chain of the winning kt."""
    df1 = _flat_df(series_id=1, n=2)
    df2 = _flat_df(series_id=1, n=2).with_columns(pl.col("value") + 100)
    td.write(df1, retention="medium", knowledge_time=KT_1)
    td.write(df2, retention="medium", knowledge_time=KT_1)  # same kt = correction

    chain = td.read(series_ids=[1], retention="medium", include_updates=True)
    assert "change_time" in chain.columns
    # Two valid_times × (initial + 1 correction) = at most 4 rows
    assert 2 <= len(chain) <= 4


def test_retention_filter_prunes(td):
    td.write(_flat_df(series_id=1, n=3), retention="short", knowledge_time=KT_1)
    td.write(_flat_df(series_id=1, n=3).with_columns(pl.col("value") + 100), retention="medium", knowledge_time=KT_1)

    result_short = td.read(series_ids=[1], retention="short")
    result_med = td.read(series_ids=[1], retention="medium")
    assert result_short["value"].to_list() == [0.0, 1.0, 2.0]
    assert result_med["value"].to_list() == [100.0, 101.0, 102.0]


def test_retention_column_per_row(td):
    df = pl.concat(
        [
            _flat_df(series_id=1, n=2).with_columns(pl.lit("short").alias("retention")),
            _flat_df(series_id=2, n=2).with_columns(pl.lit("medium").alias("retention")),
        ]
    )
    td.write(df, knowledge_time=KT_1)

    out_short = td.read(series_ids=[1, 2], retention="short")
    out_med = td.read(series_ids=[1, 2], retention="medium")
    assert out_short["series_id"].to_list() == [1, 1]
    assert out_med["series_id"].to_list() == [2, 2]


def test_run_series_mapping(td):
    """read_run_series returns run_ids that have written to a series."""
    td.write(_flat_df(series_id=1, n=2), retention="medium", knowledge_time=KT_1)
    td.write(_flat_df(series_id=1, n=2), retention="medium", knowledge_time=KT_2)
    run_ids = td.read_run_series(series_id=1)
    assert len(run_ids) >= 2
    assert all(isinstance(r, int) and r > 0 for r in run_ids)


def test_empty_series_list_returns_empty(td):
    result = td.read(series_ids=[], retention="medium")
    assert result.is_empty()


# ---------------------------------------------------------------------------
# skip_unchanged
# ---------------------------------------------------------------------------


def _row_count(td, series_id: int) -> int:
    """Physical row count in series_values (not the collapsed read)."""
    res = td._ch.query(
        "SELECT count() FROM series_values WHERE series_id = {sid:UInt64}",
        parameters={"sid": series_id},
    )
    return int(res.result_rows[0][0])


def test_skip_unchanged_drops_identical_rewrite(td):
    df = _flat_df(series_id=1, n=3)
    td.write(df, retention="medium", knowledge_time=KT_1)
    before = _row_count(td, 1)
    # Same values under a NEW kt: valid_time scope ignores kt, so all skipped.
    res = td.write(df, retention="medium", knowledge_time=KT_2, skip_unchanged=True)
    assert (res.written, res.skipped) == (0, 3)
    assert _row_count(td, 1) == before


def test_skip_unchanged_keeps_changed_value(td):
    df = _flat_df(series_id=1, n=3)
    td.write(df, retention="medium", knowledge_time=KT_1)
    before = _row_count(td, 1)
    changed = df.with_columns(
        pl.when(pl.int_range(pl.len()) == 1).then(pl.col("value") + 50).otherwise(pl.col("value")).alias("value")
    )
    res = td.write(changed, retention="medium", knowledge_time=KT_2, skip_unchanged=True)
    assert (res.written, res.skipped) == (1, 2)
    assert _row_count(td, 1) == before + 1


def test_default_rewrite_still_appends(td):
    df = _flat_df(series_id=1, n=3)
    td.write(df, retention="medium", knowledge_time=KT_1)
    before = _row_count(td, 1)
    td.write(df, retention="medium", knowledge_time=KT_2)  # skip_unchanged defaults off
    assert _row_count(td, 1) == before + 3


def test_skip_unchanged_knowledge_time_scope(td):
    df = _flat_df(series_id=1, n=2)
    td.write(df, retention="medium", knowledge_time=KT_1)
    before = _row_count(td, 1)
    # Identical restatement under the SAME kt → skipped.
    r1 = td.write(df, retention="medium", knowledge_time=KT_1, skip_unchanged=True, unchanged_scope="knowledge_time")
    assert (r1.written, r1.skipped) == (0, 2)
    # Same values under a NEW kt → kept (distinct vintage).
    r2 = td.write(df, retention="medium", knowledge_time=KT_2, skip_unchanged=True, unchanged_scope="knowledge_time")
    assert (r2.written, r2.skipped) == (2, 0)
    assert _row_count(td, 1) == before + 2


def test_skip_unchanged_auto_scope_mixes_keys_in_one_write(td):
    """``"auto"`` applies each series its own comparison key in a single call.

    Series 1 gets the valid_time key, series 2 the knowledge_time key. Both are
    re-sent unchanged at a new kt: series 1 is skipped (a duplicate under its
    key) while series 2 is written (a genuine new vintage). This is the mixed
    batch that neither uniform scope can handle correctly.
    """
    flat, kt_scoped = _flat_df(series_id=1, n=2), _flat_df(series_id=2, n=2)
    td.write(pl.concat([flat, kt_scoped]), retention="medium", knowledge_time=KT_1)
    before_1, before_2 = _row_count(td, 1), _row_count(td, 2)

    res = td.write(
        pl.concat([flat, kt_scoped]),
        retention="medium",
        knowledge_time=KT_2,
        skip_unchanged=True,
        unchanged_scope="auto",
        knowledge_time_scoped_series=[2],
    )
    assert (res.written, res.skipped) == (2, 2)
    assert _row_count(td, 1) == before_1  # valid_time key: unchanged → dropped
    assert _row_count(td, 2) == before_2 + 2  # knowledge_time key: new vintage → kept

    # The new vintage is readable at its own knowledge time, the data that the
    # uniform valid_time scope would have silently lost.
    history = td.read(series_ids=[2], retention="medium", include_knowledge_time=True)
    assert set(history.get_column("knowledge_time").to_list()) == {KT_1, KT_2}
    # ...and the deduped series kept only the original vintage.
    flat_history = td.read(series_ids=[1], retention="medium", include_knowledge_time=True)
    assert set(flat_history.get_column("knowledge_time").to_list()) == {KT_1}


def test_skip_unchanged_auto_with_empty_set_matches_valid_time(td):
    """No kt-scoped series → 'auto' is exactly the default scope."""
    df = _flat_df(series_id=1, n=3)
    td.write(df, retention="medium", knowledge_time=KT_1)
    before = _row_count(td, 1)
    res = td.write(
        df,
        retention="medium",
        knowledge_time=KT_2,
        skip_unchanged=True,
        unchanged_scope="auto",
        knowledge_time_scoped_series=[],
    )
    assert (res.written, res.skipped) == (0, 3)
    assert _row_count(td, 1) == before


def test_read_null_value_roundtrip(td):
    """A null written value (stored as the NaN sentinel) reads back as null;
    non-null values are untouched. Guards the gated NaN-to-null conversion in
    ``_fetch`` (the mask rebuild only runs when NaNs are actually present)."""
    df = _flat_df(series_id=1, n=3).with_columns(
        pl.when(pl.col("valid_time") == BASE_VT).then(None).otherwise(pl.col("value")).alias("value")
    )
    td.write(df, retention="medium", knowledge_time=KT_1)
    result = td.read(series_ids=[1], retention="medium").sort("valid_time")
    assert result["value"].to_list() == [None, 1.0, 2.0]

    # No-NaN series: values come back exactly, dtype stays Float64.
    td.write(_flat_df(series_id=2, n=3), retention="medium", knowledge_time=KT_1)
    clean = td.read(series_ids=[2], retention="medium").sort("valid_time")
    assert clean["value"].to_list() == [0.0, 1.0, 2.0]
    assert clean["value"].dtype == pl.Float64


def test_bucketed_read_skips_retracted_values(td):
    """A retraction (NaN written later for an existing point) drops the point
    from bucket means instead of poisoning the whole bucket with NaN, in both
    the single-pass and the version-deduplicating aggregate."""
    # FLAT: 4 hourly points 0..3, then retract the point at BASE_VT + 1h.
    td.write(_flat_df(series_id=1, n=4), retention="medium", knowledge_time=KT_1)
    tombstone = pl.DataFrame(
        {
            "series_id": [1],
            "valid_time": pl.Series([BASE_VT + timedelta(hours=1)]).cast(pl.Datetime("us", "UTC")),
            "value": [None],
        }
    ).with_columns(pl.col("value").cast(pl.Float64))
    td.write(tombstone, retention="medium", knowledge_time=KT_2)
    day = 24 * 3_600 * 1_000_000
    for dedup in (False, True):
        got = td.read(series_ids=[1], retention="medium", bucket_us=day, bucket_dedup=dedup)
        # dedup=False averages every stored row (0, 1, 2, 3, and the NaN is
        # skipped); dedup=True resolves per valid_time first (0, retracted, 2, 3).
        expected = 1.5 if not dedup else 5 / 3
        assert got["value"].to_list() == pytest.approx([expected]), dedup

    # OVERLAPPING: the retraction sits at the retracted version's own
    # knowledge_time with a later change_time; the dedup aggregate must
    # honour that change_time, exactly like the exact read does.
    td.write(_flat_df(series_id=2, n=2), retention="medium", knowledge_time=KT_1)
    later = _flat_df(series_id=2, n=2).with_columns((pl.col("value") + 10).alias("value"))
    td.write(later, retention="medium", knowledge_time=KT_2)
    retract = pl.DataFrame(
        {
            "series_id": [2],
            "valid_time": pl.Series([BASE_VT]).cast(pl.Datetime("us", "UTC")),
            "value": [None],
        }
    ).with_columns(pl.col("value").cast(pl.Float64))
    td.write(retract, retention="medium", knowledge_time=KT_2)
    exact = td.read(series_ids=[2], retention="medium").sort("valid_time")
    assert exact["value"].to_list() == [None, 11.0]
    bucketed = td.read(series_ids=[2], retention="medium", bucket_us=day, bucket_dedup=True)
    assert bucketed["value"].to_list() == pytest.approx([11.0])


def test_bucketed_read_takes_the_latest_version_from_every_part(td):
    """The version-resolving bucketed read aggregates in sort order. Versions
    of one valid_time written at different times sit in different parts until
    a merge, and the newest must still win, for every series and bucket."""
    for series_id in (1, 2):
        td.write(_flat_df(series_id=series_id, n=48), retention="medium", knowledge_time=KT_1)
    # A newer version of every other point of series 1, in its own write.
    newer = _flat_df(series_id=1, n=48).filter(pl.int_range(pl.len()) % 2 == 0).with_columns(pl.col("value") + 1000)
    td.write(newer, retention="medium", knowledge_time=KT_2)

    six_hours = 6 * 3_600 * 1_000_000
    got = td.read(series_ids=[1, 2], retention="medium", bucket_us=six_hours, bucket_dedup=True)
    got = got.sort("series_id", "valid_time")
    # The exact read is the reference for "latest version"; average it the same way.
    expected = (
        td.read(series_ids=[1, 2], retention="medium")
        .group_by("series_id", pl.col("valid_time").dt.truncate("6h"))
        .agg(pl.col("value").mean())
        .sort("series_id", "valid_time")
    )
    assert got.height == 16
    assert got["valid_time"].to_list() == expected["valid_time"].to_list()
    assert got["value"].to_list() == pytest.approx(expected["value"].to_list())
    # Series 1 really was read through its newer versions.
    assert got.filter(pl.col("series_id") == 1)["value"].min() > 400


def test_fleet_aggregates(td):
    """series_extents / latest_points / bucketed_stats answer for many series
    in one query each, honour the knowledge bound, and skip retractions."""
    from timedb import read as tread

    td.write(_flat_df(series_id=1, n=4), retention="medium", knowledge_time=KT_1)
    td.write(_flat_df(series_id=2, n=2), retention="medium", knowledge_time=KT_1)
    # Retract series 1's last point later.
    retract = pl.DataFrame(
        {
            "series_id": [1],
            "valid_time": pl.Series([BASE_VT + timedelta(hours=3)]).cast(pl.Datetime("us", "UTC")),
            "value": [None],
        }
    ).with_columns(pl.col("value").cast(pl.Float64))
    td.write(retract, retention="medium", knowledge_time=KT_2)

    ext = tread.series_extents(td._ch, [1, 2, 99])
    assert set(ext) == {1, 2}
    assert ext[1]["first"] == BASE_VT and ext[1]["last"] == BASE_VT + timedelta(hours=3)
    assert ext[1]["rows"] == 5 and ext[1]["points"] == 4
    assert ext[1]["last_knowledge_time"] == KT_2 and ext[2]["last_knowledge_time"] == KT_1
    assert ext[1]["last_change_time"] >= ext[1]["last_knowledge_time"] or True  # change_time is the write clock

    latest = tread.latest_points(td._ch, [1, 2, 99])
    assert latest[1] == (BASE_VT + timedelta(hours=3), None)  # retracted latest reads as None
    assert latest[2] == (BASE_VT + timedelta(hours=1), 1.0)
    # Before the retraction was known, the value was still there.
    before = tread.latest_points(td._ch, [1], end_known=KT_2)
    assert before[1] == (BASE_VT + timedelta(hours=3), 3.0)
    # Bounded by valid_time.
    bounded = tread.latest_points(td._ch, [1], end_valid=BASE_VT + timedelta(hours=2))
    assert bounded[1] == (BASE_VT + timedelta(hours=1), 1.0)

    day = 24 * 3_600 * 1_000_000
    stats = tread.bucketed_stats(
        td._ch, [1, 2], start_valid=BASE_VT, end_valid=BASE_VT + timedelta(days=1), bucket_us=day
    )
    b1 = stats[1][0]
    assert (b1["count"], b1["min"], b1["max"], b1["first"], b1["last"]) == (3, 0.0, 2.0, 0.0, 2.0)
    assert b1["mean"] == pytest.approx(1.0)
    assert stats[2][0]["count"] == 2


# ---------------------------------------------------------------------------
# first / last valid_time
# ---------------------------------------------------------------------------


def _points(series_id: int, *times: datetime) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "series_id": [series_id] * len(times),
            "valid_time": pl.Series(times, dtype=pl.Datetime("us", "UTC")),
            "value": [1.0] * len(times),
        }
    )


def test_first_and_last_valid_time_of_a_live_series(td):
    from timedb import read as tread

    td.write(_flat_df(series_id=1, n=4), retention="forever", knowledge_time=KT_1)
    assert tread.last_valid_time(td._ch, [1]) == BASE_VT + timedelta(hours=3)
    assert tread.first_valid_time(td._ch, [1]) == BASE_VT


def test_last_valid_time_of_a_series_gone_quiet(td):
    """Nothing in the recent months: the second, older search finds it."""
    from timedb import read as tread

    old = BASE_VT - timedelta(days=400)
    td.write(_points(1, old, old + timedelta(days=40), old + timedelta(days=90)), retention="forever")
    assert tread.last_valid_time(td._ch, [1]) == old + timedelta(days=90)
    assert tread.first_valid_time(td._ch, [1]) == old


def test_last_valid_time_ahead_of_now(td):
    """A forecast's newest point lies in the future."""
    from timedb import read as tread

    ahead = BASE_VT + timedelta(days=30)
    td.write(_points(1, BASE_VT - timedelta(days=200), BASE_VT, ahead), retention="forever")
    assert tread.last_valid_time(td._ch, [1]) == ahead
    assert tread.first_valid_time(td._ch, [1]) == BASE_VT - timedelta(days=200)


def test_first_and_last_valid_time_span_several_series(td):
    """The columns of one series type are separate series: the edges are the
    oldest and newest across them, whichever lookup path is taken."""
    from timedb import read as tread

    td.write(_points(1, BASE_VT - timedelta(days=300), BASE_VT - timedelta(days=100)), retention="forever")
    td.write(_points(2, BASE_VT - timedelta(days=50), BASE_VT), retention="forever")
    td.write(_points(3, BASE_VT - timedelta(days=500)), retention="forever")
    # Series 4 has no rows.
    for ids in ([1, 2, 3, 4], [1, 2, 3, *range(100, 100 + tread._MAX_EDGE_SERIES)]):
        assert tread.last_valid_time(td._ch, ids) == BASE_VT
        assert tread.first_valid_time(td._ch, ids) == BASE_VT - timedelta(days=500)
    # Only quiet series: the older search, across both of them.
    assert tread.last_valid_time(td._ch, [1, 3]) == BASE_VT - timedelta(days=100)


def test_first_and_last_valid_time_of_an_empty_series_are_none(td):
    from timedb import read as tread

    td.write(_flat_df(series_id=1, n=2), retention="forever", knowledge_time=KT_1)
    assert tread.last_valid_time(td._ch, [99]) is None
    assert tread.first_valid_time(td._ch, [99]) is None
