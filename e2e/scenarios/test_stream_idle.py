"""Regression checks for stalled Flight streams through the isolated CI gateway."""

from __future__ import annotations

import json
import os
import subprocess
import time
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime

import pyarrow.flight as flight
import pytest
from google.protobuf.any_pb2 import Any as PbAny

from data_connect_hub import DataConnectClient, DCHTimeoutError
from data_connect_hub._flight_sql_proto import build_command_statement_query

_IDLE = int(os.getenv("DCH_STREAM_TEST_IDLE_SECS", "0"))
_UNCAPPED = os.getenv("DCH_STREAM_TEST_REQUEST_TIMEOUT") == "0s"


# run-stream-idle-test.sh runs this file once per statement cap setting and
# selects tests with -m, so a test never reports as skipped.
@pytest.fixture(autouse=True)
def _require_stream_setup(request: pytest.FixtureRequest) -> None:
    if not _IDLE:
        pytest.fail("Run through hack/ci/run-stream-idle-test.sh")
    if not _UNCAPPED and request.node.get_closest_marker("stream_uncapped"):
        pytest.fail("Needs requestTimeout=0s; run-stream-idle-test.sh selects it with -m 'not stream_default'")


_LARGE_QUERY = "SELECT pg_backend_pid() AS pid, repeat('x', 1024) AS data FROM generate_series(1, 100000)"
# PostgreSQL must still be sending after the slow reader's paced reads.
_SLOW_READER_ROWS = 300000
_SLOW_READER_QUERY = (
    f"SELECT pg_backend_pid() AS pid, repeat('x', 1024) AS data FROM generate_series(1, {_SLOW_READER_ROWS})"
)
# Seeded by seed-elasticsearch-data.sh with DCH_ES_SEED_STREAM=true: 8000 documents of about 16 KiB.
_ES_STREAM_QUERY = json.dumps({"index": "dch_e2e_stream", "query": {"match_all": {}}, "_source": ["n", "data"]})
_NEO4J_PROBE = "dch_e2e_stream_probe"
_NEO4J_STREAM_QUERY = f"UNWIND range(1, 100000) AS n RETURN n, '{'x' * 1024}' AS data, '{_NEO4J_PROBE}' AS probe"
# The probe is split so that this query's own text does not match it. A
# transaction counts as open with no query executing, which reports NULL.
_NEO4J_OPEN_TRANSACTIONS = (
    "SHOW TRANSACTIONS YIELD currentQuery "
    f"WHERE currentQuery IS NULL OR currentQuery CONTAINS '{_NEO4J_PROBE[:8]}' + '{_NEO4J_PROBE[8:]}' "
    "RETURN count(*) AS transactions"
)


@pytest.fixture(scope="module")
def observer(
    gateway_endpoint: str, tenant_id: str, auth_token: str, ca_cert: str | None, insecure: bool
) -> DataConnectClient:
    # dch_client has no Flight deadline because the tests pause its streams on purpose.
    client = DataConnectClient(
        gateway_endpoint,
        token=auth_token,
        tenant_id=tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
        rest_timeout=15.0,
        flight_timeout=5.0,
    )
    yield client  # type: ignore[misc]
    client.close()


def _timeouts(scrape: Callable[[str], str] | None, operation: str) -> float:
    assert scrape is not None, "The Kind scenario requires in-cluster metrics"
    sample = f'dch_flight_stream_idle_timeouts_total{{operation="{operation}"}} '
    for line in scrape("flight-service").splitlines():
        if line.startswith(sample):
            return float(line.removeprefix(sample))
    return 0


def _wait_until(condition: Callable[[], bool], timeout: float, message: str) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            pytest.fail(message)
        time.sleep(0.5)


def _es_open_contexts() -> int:
    # Each open PIT holds a search context until it is closed or its keep_alive expires.
    uri = os.environ["DCH_TENANT_ES_URI"]
    scheme, _, authority = uri.partition("://")
    service = authority.split(".", 1)[0]
    result = subprocess.run(
        [
            "kubectl",
            "exec",
            "-n",
            os.environ["DCH_TENANT_ES_NAMESPACE"],
            f"svc/{service}",
            "--",
            "curl",
            "-ksf",
            "--max-time",
            "5",
            "-u",
            f"{os.environ['DCH_TENANT_ES_USERNAME']}:{os.environ['DCH_TENANT_ES_PASSWORD']}",
            f"{scheme}://localhost:9200/_nodes/stats/indices/search?filter_path=nodes.*.indices.search.open_contexts",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    nodes = json.loads(result.stdout)["nodes"]
    return sum(node["indices"]["search"]["open_contexts"] for node in nodes.values())


def _neo4j_open_transactions(observer: DataConnectClient, connection: str) -> int:
    return int(observer.read(_NEO4J_OPEN_TRANSACTIONS, connection).column("transactions")[0].as_py())


def _wait_for_backend(client: DataConnectClient, connection: str, pid: int, *, closed: bool, timeout: float) -> None:
    # A drained query would leave its idle session in the pool. Check that the PID disappears.
    query = f"SELECT state, wait_event FROM pg_stat_activity WHERE pid = {pid}"
    deadline = time.monotonic() + timeout
    while True:
        rows = client.read(query, connection).to_pylist()
        if closed and not rows:
            return
        if not closed and rows == [{"state": "active", "wait_event": "ClientWrite"}]:
            return
        if time.monotonic() >= deadline:
            pytest.fail(f"Expected {'closed backend' if closed else 'backpressure'}, observed {rows}")
        time.sleep(0.2)


def test_idle_stream_releases_postgres(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    pg_flight_connection: str,
    audit_enabled: bool,
    metrics_from_pod: Callable[[str], str] | None,
    pod_logs_since: Callable[[str, datetime], list[dict]],
) -> None:
    expected = "0" if _UNCAPPED else "30s"
    connection = pg_flight_connection
    # readTimeout must not set the PostgreSQL idle timer, which would abort slow readers.
    settings = observer.read(
        "SELECT current_setting('statement_timeout') AS cap, "
        "current_setting('idle_in_transaction_session_timeout') AS idle",
        connection,
    )
    assert settings.to_pylist() == [{"cap": expected, "idle": "0"}]

    before = _timeouts(metrics_from_pod, "statement")
    started = datetime.now(UTC)
    with closing(dch_client.read_batches(_LARGE_QUERY, connection)) as batches:
        first = next(batches)
        pid = int(first.column("pid")[0].as_py())
        _wait_for_backend(observer, connection, pid, closed=False, timeout=_IDLE)
        _wait_for_backend(observer, connection, pid, closed=True, timeout=_IDLE + 7)
        query_start = time.monotonic()
        assert observer.read("SELECT 1 AS ok", connection).to_pylist() == [{"ok": 1}]
        assert time.monotonic() - query_start < 7
        received = first.num_rows
        with pytest.raises(DCHTimeoutError):
            for batch in batches:
                received += batch.num_rows
        assert received < 100000

    assert _timeouts(metrics_from_pod, "statement") == before + 1
    if audit_enabled:
        deadline = time.monotonic() + 15
        while True:
            events = [
                record
                for record in pod_logs_since("flight-service", started)
                if record.get("logger") == "audit"
                and record.get("resource_id") == connection
                and record.get("grpc_status") == "DeadlineExceeded"
            ]
            if events or time.monotonic() >= deadline:
                assert len(events) == 1
                assert events[0]["trace_id"]
                assert events[0]["span_id"]
                break
            time.sleep(1)


@pytest.mark.stream_default
def test_already_buffered_result_survives_pause(dch_client: DataConnectClient, pg_flight_connection: str) -> None:
    with closing(dch_client.read_batches("SELECT generate_series(1, 1024) AS n", pg_flight_connection)) as batches:
        first = next(batches)
        time.sleep(_IDLE + 1)
        assert first.num_rows + sum(batch.num_rows for batch in batches) == 1024


# Fill, paced reads and drain can approach the default 30s statement cap.
@pytest.mark.stream_uncapped
def test_slow_reader_with_progress_completes(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    pg_flight_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # The buffers between Flight and the client hold tens of MiB and the gRPC
    # client releases flow control in chunks of several MiB, so pausing for a
    # fraction of the timeout after each 512 KiB batch starves Flight although
    # the reader makes progress. Reading about 10 MiB/s frees them well within
    # the timeout. PostgreSQL backpressure before and after the paced reads
    # shows that Flight waited for demand the whole time.
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_SLOW_READER_QUERY, pg_flight_connection)) as batches:
        first = next(batches)
        received = first.num_rows
        pid = int(first.column("pid")[0].as_py())
        _wait_for_backend(observer, pg_flight_connection, pid, closed=False, timeout=_IDLE)
        paced_until = time.monotonic() + 2 * _IDLE
        while time.monotonic() < paced_until:
            time.sleep(0.05)
            received += next(batches).num_rows
        _wait_for_backend(observer, pg_flight_connection, pid, closed=False, timeout=_IDLE * 0.3)
        received += sum(batch.num_rows for batch in batches)
    assert received == _SLOW_READER_ROWS
    assert _timeouts(metrics_from_pod, "statement") == before


@pytest.mark.stream_uncapped
def test_cancel_releases_postgres_before_timeout(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    pg_flight_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_LARGE_QUERY, pg_flight_connection)) as batches:
        pid = int(next(batches).column("pid")[0].as_py())
        _wait_for_backend(observer, pg_flight_connection, pid, closed=False, timeout=_IDLE / 2)
    _wait_for_backend(observer, pg_flight_connection, pid, closed=True, timeout=_IDLE - 1)
    assert _timeouts(metrics_from_pod, "statement") == before


@pytest.mark.stream_default
def test_idle_binary_download(
    s3_flight_connection: str,
    flight_client_factory: Callable[[str], tuple[flight.FlightClient, flight.FlightCallOptions]],
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    command = PbAny(type_url="dataconnethub.opendatahub.io/download", value=b"datasets/dch-e2e-stream.bin")
    descriptor = flight.FlightDescriptor.for_command(command.SerializeToString())
    before = _timeouts(metrics_from_pod, "binary")
    client, options = flight_client_factory(s3_flight_connection)
    with closing(client):
        info = client.get_flight_info(descriptor, options)
        reader = client.do_get(info.endpoints[0].ticket, options)
        first = reader.read_chunk()
        assert first.data.num_rows > 0
        deadline = time.monotonic() + _IDLE + 10
        while _timeouts(metrics_from_pod, "binary") == before:
            if time.monotonic() >= deadline:
                pytest.fail("Flight did not release the stalled binary stream")
            time.sleep(0.5)
        with pytest.raises(flight.FlightTimedOutError):
            for _ in reader:
                pass


@pytest.mark.stream_default
def test_idle_elasticsearch_stream_closes_pit(
    dch_client: DataConnectClient,
    es_flight_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    baseline = _es_open_contexts()
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_ES_STREAM_QUERY, es_flight_connection)) as batches:
        next(batches)
        assert _es_open_contexts() > baseline
        _wait_until(
            lambda: _timeouts(metrics_from_pod, "statement") > before,
            _IDLE + 10,
            "Flight did not release the stalled Elasticsearch stream",
        )
        # Without explicit cleanup the PIT would stay open for its 5-minute keep_alive.
        _wait_until(lambda: _es_open_contexts() == baseline, 5, "PIT stayed open after the idle timeout")
        with pytest.raises(DCHTimeoutError):
            for _ in batches:
                pass


@pytest.mark.stream_default
def test_cancel_elasticsearch_stream_closes_pit(
    dch_client: DataConnectClient,
    es_flight_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    baseline = _es_open_contexts()
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_ES_STREAM_QUERY, es_flight_connection)) as batches:
        next(batches)
        assert _es_open_contexts() > baseline
    _wait_until(lambda: _es_open_contexts() == baseline, _IDLE - 1, "PIT stayed open after cancellation")
    assert _timeouts(metrics_from_pod, "statement") == before


# The observer uses its own connection: a query through the stalled stream's
# pool could check out the abandoned connection, whose RESET ends the transaction.
@pytest.mark.stream_default
def test_idle_neo4j_stream_ends_transaction(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    neo4j_flight_connection: str,
    neo4j_observer_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    assert _neo4j_open_transactions(observer, neo4j_observer_connection) == 0
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_NEO4J_STREAM_QUERY, neo4j_flight_connection)) as batches:
        next(batches)
        assert _neo4j_open_transactions(observer, neo4j_observer_connection) == 1
        _wait_until(
            lambda: _timeouts(metrics_from_pod, "statement") > before,
            _IDLE + 10,
            "Flight did not release the stalled Neo4j stream",
        )
        _wait_until(
            lambda: _neo4j_open_transactions(observer, neo4j_observer_connection) == 0,
            5,
            "Neo4j transaction stayed open after the idle timeout",
        )
        with pytest.raises(DCHTimeoutError):
            for _ in batches:
                pass


@pytest.mark.stream_default
def test_cancel_neo4j_stream_ends_transaction(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    neo4j_flight_connection: str,
    neo4j_observer_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    before = _timeouts(metrics_from_pod, "statement")
    with closing(dch_client.read_batches(_NEO4J_STREAM_QUERY, neo4j_flight_connection)) as batches:
        next(batches)
        assert _neo4j_open_transactions(observer, neo4j_observer_connection) == 1
    _wait_until(
        lambda: _neo4j_open_transactions(observer, neo4j_observer_connection) == 0,
        _IDLE - 1,
        "Neo4j transaction stayed open after cancellation",
    )
    assert _timeouts(metrics_from_pod, "statement") == before


# Counting 36 million rows delays the first record by seconds, so a short client
# deadline cancels the call while the connector waits for Bolt replies, and the
# observer can still see the query running afterwards.
_NEO4J_SLOW_FIRST_ROW = (
    f"UNWIND range(1, 6000) AS a UNWIND range(1, 6000) AS b RETURN count(*) AS c, '{_NEO4J_PROBE}' AS probe"
)


# Both phases cancel inside reader.schema(): GetFlightInfo calls it directly and
# DoGet calls it before read_tabular, but the two handlers are dropped differently.
@pytest.mark.stream_default
@pytest.mark.parametrize("phase", ["get_flight_info", "do_get_schema"])
def test_neo4j_cancel_mid_fetch_keeps_pool_usable(
    dch_client: DataConnectClient,
    observer: DataConnectClient,
    neo4j_flight_connection: str,
    neo4j_observer_connection: str,
    flight_client_factory: Callable[..., tuple[flight.FlightClient, flight.FlightCallOptions]],
    phase: str,
) -> None:
    descriptor = flight.FlightDescriptor.for_command(build_command_statement_query(_NEO4J_SLOW_FIRST_ROW))
    client, opts = flight_client_factory(neo4j_flight_connection)
    short_client, short = flight_client_factory(neo4j_flight_connection, timeout=0.5)
    with closing(client), closing(short_client):
        ticket = None if phase == "get_flight_info" else client.get_flight_info(descriptor, opts).endpoints[0].ticket
        # GetFlightInfo's one-row schema read rolls back in the background.
        _wait_until(
            lambda: _neo4j_open_transactions(observer, neo4j_observer_connection) == 0,
            10,
            "Neo4j transaction from an earlier query stayed open",
        )
        # The gateway derives its upstream timeout from the grpc-timeout header,
        # so it can expire before the client deadline and answer UNAVAILABLE.
        with pytest.raises((flight.FlightTimedOutError, flight.FlightUnavailableError)) as exc:
            if ticket is None:
                short_client.get_flight_info(descriptor, short)
            else:
                short_client.do_get(ticket, short).read_all()
        if exc.errisinstance(flight.FlightUnavailableError):
            assert "upstream request timeout" in str(exc.value)
    # The connector finishes the pending PULL before rolling back, so the
    # cancelled query must still be running on Neo4j right after the deadline.
    assert _neo4j_open_transactions(observer, neo4j_observer_connection) == 1, "query never reached Neo4j"
    _wait_until(
        lambda: _neo4j_open_transactions(observer, neo4j_observer_connection) == 0,
        60,
        "Neo4j transaction stayed open after the cancelled query finished",
    )
    # A connection left with the cancelled request's replies unread would
    # answer a later query with them. Enough sequential queries to cycle
    # through the pool must each see their own result.
    for i in range(20):
        assert dch_client.read(f"RETURN {i} AS n", neo4j_flight_connection).to_pylist() == [{"n": i}]


def test_neo4j_read_after_abandoned_streams(dch_client: DataConnectClient, neo4j_flight_connection: str) -> None:
    query = "UNWIND range(1, 1000) AS n RETURN n"
    assert dch_client.read(query, neo4j_flight_connection).num_rows == 1000
