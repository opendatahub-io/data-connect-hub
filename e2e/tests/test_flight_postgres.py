"""Full data path: query seeded PG data via Flight SQL.

Requires run-e2e.sh to have seeded dch_e2e.cities and set DCH_PG_SECRET.
"""

from __future__ import annotations

import time
from contextlib import closing

import pyarrow as pa
import pytest

from data_connect_hub import DataConnectClient, DCHQueryError


def _assert_returned_to_pool(client: DataConnectClient, connection: str, pid: int) -> None:
    # A retired connection disappears from pg_stat_activity within milliseconds, and
    # one still held by the read stays idle in transaction. The probe may run on the
    # same pooled backend, which then reports itself as active.
    probe = f"SELECT state FROM pg_stat_activity WHERE pid = {pid}"
    deadline = time.monotonic() + 2
    while True:
        rows = client.read(probe, connection).to_pylist()
        assert len(rows) == 1, f"backend {pid} was closed"
        if time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    assert rows[0]["state"] in ("idle", "active"), rows


class TestFlightPostgres:
    def test_select_all(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = dch_client.read("SELECT * FROM dch_e2e.cities ORDER BY id", pg_flight_connection)
        assert isinstance(table, pa.Table)
        assert table.num_rows == 3
        assert set(table.column_names) >= {"id", "name", "country", "population"}

    def test_read_pandas(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        df = dch_client.read_pandas("SELECT name FROM dch_e2e.cities ORDER BY id", pg_flight_connection)
        assert df["name"].tolist() == ["Tokyo", "London", "Paris"]

    def test_write_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        with pytest.raises(DCHQueryError, match=r"(?i)read-only"):
            dch_client.read("DELETE FROM dch_e2e.cities", pg_flight_connection)

    def test_completed_read_returns_connection_to_pool(
        self, dch_client: DataConnectClient, pg_flight_connection: str
    ) -> None:
        # Several 512-row batches, so the read goes through the streaming path.
        query = "SELECT pg_backend_pid() AS pid, n FROM generate_series(1, 2000) AS n"
        table = dch_client.read(query, pg_flight_connection)
        assert table.num_rows == 2000
        _assert_returned_to_pool(dch_client, pg_flight_connection, int(table.column("pid")[0].as_py()))

    def test_mid_stream_sql_error_keeps_connection(
        self, dch_client: DataConnectClient, pg_flight_connection: str
    ) -> None:
        # The first 512-row batch reaches the client before the error at n = 1000.
        query = "SELECT pg_backend_pid() AS pid, 1 / (n - 1000) AS x FROM generate_series(1, 2000) AS n"
        with closing(dch_client.read_batches(query, pg_flight_connection)) as batches:
            pid = int(next(batches).column("pid")[0].as_py())
            with pytest.raises(DCHQueryError):
                for _ in batches:
                    pass

        _assert_returned_to_pool(dch_client, pg_flight_connection, pid)
