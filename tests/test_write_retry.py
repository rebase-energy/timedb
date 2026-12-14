"""An insert that went out on a connection ClickHouse had already closed is sent once more, no ClickHouse required.

clickhouse-connect resends such a request itself only for ``bytes`` and ``str``
bodies; an Arrow insert's body is a pyarrow ``Buffer``, so the error reaches
``write`` on the first attempt. These tests pin what ``write`` does with it:
one more attempt for that insert, nothing extra for the other lane, and no
second attempt for any other failure.
"""

import threading
from datetime import UTC, datetime
from http.client import RemoteDisconnected

import polars as pl
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from timedb.write import write
from urllib3.exceptions import ProtocolError


def _dropped() -> OperationalError:
    """The error of an insert on a closed keep-alive connection, chained the
    way it arrives: clickhouse-connect's error, raised from urllib3's, which
    was raised while handling the socket's."""
    try:
        try:
            raise RemoteDisconnected("Remote end closed connection without response")
        except RemoteDisconnected as low:
            raise ProtocolError("Connection aborted.", low)  # noqa: B904  (urllib3 chains by context, as here)
    except ProtocolError as mid:
        top = OperationalError("Error executing HTTP request attempt 1")
        top.__cause__ = mid
        return top


class _FailingClient:
    """Fake CH client: per table, the errors its next inserts raise, in order."""

    def __init__(self, failures: dict[str, list[Exception]]):
        self._lock = threading.Lock()
        self._failures = failures
        self.attempts: list[str] = []

    def insert_arrow(self, table, arrow_table, settings=None):  # noqa: ARG002
        with self._lock:
            self.attempts.append(table)
            queued = self._failures.get(table) or []
            error = queued.pop(0) if queued else None
        if error is not None:
            raise error


def _df(rows: int = 4) -> pl.DataFrame:
    vts = [datetime(2024, 1, 1, h, tzinfo=UTC) for h in range(rows)]
    return pl.DataFrame({"series_id": [1] * rows, "valid_time": vts, "value": [float(h) for h in range(rows)]})


@pytest.mark.parametrize("table", ["series_values", "run_series"])
def test_an_insert_on_a_closed_connection_is_sent_again(table):
    ch = _FailingClient({table: [_dropped()]})
    write(ch, _df())
    other = "run_series" if table == "series_values" else "series_values"
    assert ch.attempts.count(table) == 2
    assert ch.attempts.count(other) == 1


def test_a_second_closed_connection_is_raised():
    ch = _FailingClient({"run_series": [_dropped(), _dropped()]})
    with pytest.raises(OperationalError, match="attempt 1"):
        write(ch, _df())
    assert ch.attempts.count("run_series") == 2


def test_other_failures_are_not_sent_again():
    # A refusal by the server, and a transport error that is not a closed connection.
    for error in (DatabaseError("Code: 252. Too many partitions"), OperationalError("Error executing HTTP request")):
        ch = _FailingClient({"series_values": [error]})
        with pytest.raises(type(error)):
            write(ch, _df())
        assert ch.attempts.count("series_values") == 1
