"""Flight SQL type mapping: verify Arrow schema and values for PG types.

Built-in types use literal SQL expressions (no table dependency). Enum and
domain types need run-e2e.sh to have seeded dch_e2e.type_samples, the
temporal range cases dch_e2e.temporal_samples, and the JSON and NUMERIC text
fidelity cases dch_e2e.precision_samples. The citext cases need
dch_e2e.citext_samples, seeded only when the citext extension is available,
and are skipped otherwise.
"""

from __future__ import annotations

import datetime
import decimal
import json
import math

import pyarrow as pa
import pytest

from data_connect_hub import DataConnectClient, DCHQueryError

UNSUPPORTED_HINT = "cast it to text in the query"


def _dch_e2e_table_schema(dch_client: DataConnectClient, connection: str, table_name: str) -> pa.Schema:
    """The filter is a LIKE pattern across all schemas, so `_` and same-named tables elsewhere also match."""
    tables = dch_client.get_tables(connection, table_name_filter=table_name, include_schema=True).to_pylist()
    matches = [t for t in tables if t["db_schema_name"] == "dch_e2e" and t["table_name"] == table_name]
    assert len(matches) == 1, [(t["db_schema_name"], t["table_name"]) for t in tables]
    return pa.ipc.read_schema(pa.BufferReader(matches[0]["table_schema"]))


class TestFlightPostgresTypeMapping:
    QUERY = """
        SELECT
            TIMESTAMP '2026-08-17 12:34:56.123456' AS ts,
            NULL::TIMESTAMP AS ts_null,
            TIMESTAMPTZ '2026-08-17 12:34:56.123456+00' AS tstz,
            NULL::TIMESTAMPTZ AS tstz_null,
            TIMESTAMPTZ '2026-08-17 20:34:56.123456+08' AS tstz_asia,
            DATE '2026-08-17' AS d,
            NULL::DATE AS d_null,
            TIME '12:34:56.123456' AS t,
            NULL::TIME AS t_null,
            TIMESTAMP '1970-01-01 00:00:00' AS ts_epoch,
            TIME '00:00:00' AS t_midnight,
            TIME '23:59:59.999999' AS t_end_of_day,
            '550e8400-e29b-41d4-a716-446655440000'::UUID AS u,
            '{"k":"v"}'::JSONB AS j,
            '12345.6789'::NUMERIC AS n,
            '{"k": "v"}'::JSON AS j_json,
            'hello'::TEXT AS txt,
            'abc'::VARCHAR AS vc,
            'pg_catalog'::NAME AS nm,
            'ab'::CHAR(3) AS bpc,
            'a'::"char" AS ch,
            (-128)::"char" AS ch_high,
            (0)::"char" AS ch_zero,
            NULL::"char" AS ch_null,
            INTERVAL '1 year 2 months 3 days 04:05:06.789' AS iv,
            INTERVAL '-1 day -00:00:01' AS iv_negative,
            NULL::INTERVAL AS iv_null,
            TIMETZ '12:34:56.123456+08' AS ttz,
            TIMETZ '23:59:59-05:30' AS ttz_half_hour,
            TIMETZ '24:00:00+00' AS ttz_24,
            TIMETZ '12:00:00+05:30:15' AS ttz_seconds,
            (TIMETZ '12:00:00+05:30:15')::text AS ttz_seconds_text,
            NULL::TIMETZ AS ttz_null,
            true AS b,
            NULL::BOOL AS b_null,
            (-32768)::INT2 AS i2,
            NULL::INT2 AS i2_null,
            (-9223372036854775808)::INT8 AS i8_min,
            9223372036854775807::INT8 AS i8_max,
            NULL::INT8 AS i8_null,
            1.5::FLOAT4 AS f4,
            NULL::FLOAT4 AS f4_null,
            0.1::FLOAT8 AS f8,
            'NaN'::FLOAT8 AS f8_nan,
            '-Infinity'::FLOAT8 AS f8_ninf,
            NULL::FLOAT8 AS f8_null,
            decode('00ff', 'hex') AS by,
            ''::BYTEA AS by_empty,
            NULL::BYTEA AS by_null,
            ARRAY[1, NULL, -32768]::INT2[] AS a_int2,
            ARRAY[1, NULL, 3]::INT4[] AS a_int4,
            ARRAY[10000000000]::INT8[] AS a_int8,
            ARRAY[1.5, NULL]::FLOAT4[] AS a_float4,
            ARRAY[1.5, 2.5]::FLOAT8[] AS a_float8,
            ARRAY[true, false]::BOOL[] AS a_bool,
            ARRAY['a', NULL, 'c']::TEXT[] AS a_text,
            ARRAY['x']::VARCHAR[] AS a_varchar,
            ARRAY['ab', NULL]::CHAR(3)[] AS a_bpchar,
            ARRAY['pg_catalog']::NAME[] AS a_name,
            ARRAY[decode('0102', 'hex')] AS a_bytea,
            ARRAY[TIMESTAMP '2026-08-17 12:34:56.123456', NULL] AS a_ts,
            ARRAY[TIMESTAMPTZ '2026-08-17 20:34:56+08'] AS a_tstz,
            ARRAY[DATE '2026-08-17'] AS a_date,
            ARRAY['550e8400-e29b-41d4-a716-446655440000'::UUID] AS a_uuid,
            ARRAY[1.5, 2.25]::NUMERIC[] AS a_numeric,
            ARRAY['{"a": 1}'::JSONB] AS a_jsonb,
            ARRAY[INTERVAL '1 day'] AS a_interval,
            ARRAY[TIME '12:34:56.5', NULL] AS a_time,
            ARRAY[TIMETZ '09:30:00+02', TIMETZ '24:00:00-05:30', TIMETZ '12:00:00+05:30:15'] AS a_timetz,
            (ARRAY[TIMETZ '09:30:00+02', TIMETZ '24:00:00-05:30', TIMETZ '12:00:00+05:30:15'])::text[] AS a_timetz_text,
            ARRAY['a', NULL, 'b']::"char"[] AS a_char,
            '{}'::INT8[] AS a_empty,
            NULL::TEXT[] AS a_null
    """

    def _read(self, dch_client: DataConnectClient, pg_flight_connection: str) -> pa.Table:
        return dch_client.read(self.QUERY, pg_flight_connection)

    def test_timestamp_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)

        ts_type = table.schema.field("ts").type
        assert pa.types.is_timestamp(ts_type) and ts_type.unit == "us"
        assert ts_type.tz is None

        ts_null_type = table.schema.field("ts_null").type
        assert pa.types.is_timestamp(ts_null_type) and ts_null_type.unit == "us"
        assert ts_null_type.tz is None

        ts_epoch_type = table.schema.field("ts_epoch").type
        assert pa.types.is_timestamp(ts_epoch_type) and ts_epoch_type.unit == "us"

    def test_timestamptz_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)

        for col in ("tstz", "tstz_null", "tstz_asia"):
            col_type = table.schema.field(col).type
            assert pa.types.is_timestamp(col_type), f"{col}: expected timestamp, got {col_type}"
            assert col_type.unit == "us", f"{col}: expected us, got {col_type.unit}"
            assert col_type.tz == "UTC", f"{col}: expected UTC, got {col_type.tz}"

    def test_date_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        for col in ("d", "d_null"):
            assert pa.types.is_date32(table.schema.field(col).type)

    def test_time_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        for col in ("t", "t_null", "t_midnight", "t_end_of_day"):
            col_type = table.schema.field(col).type
            assert pa.types.is_time64(col_type), f"{col}: expected time64, got {col_type}"
            assert col_type.unit == "us", f"{col}: expected us, got {col_type.unit}"

    def test_string_types_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        for col in (
            "u",
            "j",
            "n",
            "j_json",
            "txt",
            "vc",
            "nm",
            "bpc",
            "ch",
            "ch_high",
            "ch_zero",
            "ch_null",
            "ttz",
            "ttz_half_hour",
            "ttz_24",
            "ttz_seconds",
            "ttz_null",
        ):
            assert pa.types.is_string(table.schema.field(col).type), f"{col}: expected Utf8"

    def test_bool_integer_float_binary_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        expected = {
            "b": pa.bool_(),
            "b_null": pa.bool_(),
            "i2": pa.int16(),
            "i2_null": pa.int16(),
            "i8_min": pa.int64(),
            "i8_max": pa.int64(),
            "i8_null": pa.int64(),
            "f4": pa.float32(),
            "f4_null": pa.float32(),
            "f8": pa.float64(),
            "f8_nan": pa.float64(),
            "f8_ninf": pa.float64(),
            "f8_null": pa.float64(),
            "by": pa.binary(),
            "by_empty": pa.binary(),
            "by_null": pa.binary(),
        }
        for col, col_type in expected.items():
            assert table.schema.field(col).type == col_type, f"{col}: expected {col_type}"

    def test_bool_integer_float_binary_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["b"] is True
        assert row["i2"] == -32768
        assert (row["i8_min"], row["i8_max"]) == (-(2**63), 2**63 - 1)
        assert row["f4"] == 1.5
        assert row["f8"] == 0.1
        assert math.isnan(row["f8_nan"])
        assert row["f8_ninf"] == -math.inf
        assert row["by"] == b"\x00\xff"
        assert row["by_empty"] == b""
        for col in ("b_null", "i2_null", "i8_null", "f4_null", "f8_null", "by_null"):
            assert row[col] is None, col

    def test_interval_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        for col in ("iv", "iv_negative", "iv_null"):
            col_type = table.schema.field(col).type
            assert col_type == pa.month_day_nano_interval(), f"{col}: expected month_day_nano_interval, got {col_type}"

    def test_array_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = self._read(dch_client, pg_flight_connection)
        expected = {
            "a_int2": pa.int16(),
            "a_int4": pa.int32(),
            "a_int8": pa.int64(),
            "a_float4": pa.float32(),
            "a_float8": pa.float64(),
            "a_bool": pa.bool_(),
            "a_text": pa.string(),
            "a_varchar": pa.string(),
            "a_bpchar": pa.string(),
            "a_name": pa.string(),
            "a_bytea": pa.binary(),
            "a_ts": pa.timestamp("us"),
            "a_tstz": pa.timestamp("us", tz="UTC"),
            "a_date": pa.date32(),
            "a_uuid": pa.string(),
            "a_numeric": pa.string(),
            "a_jsonb": pa.string(),
            "a_interval": pa.month_day_nano_interval(),
            "a_time": pa.time64("us"),
            "a_timetz": pa.string(),
            "a_char": pa.string(),
            "a_empty": pa.int64(),
            "a_null": pa.string(),
        }
        for col, value_type in expected.items():
            col_type = table.schema.field(col).type
            assert pa.types.is_list(col_type), f"{col}: expected list, got {col_type}"
            assert col_type.value_type == value_type, f"{col}: expected list<{value_type}>, got {col_type}"

    def test_timestamp_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["ts"] == datetime.datetime(2026, 8, 17, 12, 34, 56, 123456)
        assert row["ts_null"] is None
        assert row["ts_epoch"] == datetime.datetime(1970, 1, 1, 0, 0, 0)

    def test_timestamptz_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]
        expected_utc = datetime.datetime(2026, 8, 17, 12, 34, 56, 123456, tzinfo=datetime.UTC)

        assert row["tstz"] == expected_utc
        assert row["tstz_null"] is None
        assert row["tstz_asia"] == expected_utc
        assert row["tstz_asia"] == row["tstz"]

    def test_date_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["d"] == datetime.date(2026, 8, 17)
        assert row["d_null"] is None

    def test_time_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["t"] == datetime.time(12, 34, 56, 123456)
        assert row["t_null"] is None
        assert row["t_midnight"] == datetime.time(0, 0, 0)
        assert row["t_end_of_day"] == datetime.time(23, 59, 59, 999999)

    def test_string_type_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["u"] == "550e8400-e29b-41d4-a716-446655440000"
        assert json.loads(row["j"]) == {"k": "v"}
        assert row["n"] == "12345.6789"
        assert json.loads(row["j_json"]) == {"k": "v"}
        assert row["txt"] == "hello"
        assert row["vc"] == "abc"
        assert row["nm"] == "pg_catalog"
        assert row["bpc"] == "ab "
        assert row["ch"] == "a"
        assert row["ch_high"] == "\\200"
        assert row["ch_zero"] == ""
        assert row["ch_null"] is None

    def test_interval_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        hms_nanos = ((4 * 60 + 5) * 60 + 6) * 1_000_000_000 + 789_000_000
        assert tuple(row["iv"]) == (14, 3, hms_nanos)
        assert tuple(row["iv_negative"]) == (0, -1, -1_000_000_000)
        assert row["iv_null"] is None

    def test_interval_at_arrow_range_limit(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """2562047 hours is the largest whole-hour time part whose nanoseconds still fit Arrow's i64."""
        table = dch_client.read(
            "SELECT INTERVAL '2562047 hours' AS iv, ARRAY[INTERVAL '-2562047 hours'] AS a_iv", pg_flight_connection
        )
        nanos = 2562047 * 3600 * 1_000_000_000
        row = table.to_pylist()[0]
        assert tuple(row["iv"]) == (0, 0, nanos)
        assert [tuple(v) for v in row["a_iv"]] == [(0, 0, -nanos)]

    @pytest.mark.parametrize(
        "expr",
        ["INTERVAL '3000000 hours'", "INTERVAL '-3000000 hours'", "ARRAY[INTERVAL '1 day', INTERVAL '3000000 hours']"],
    )
    def test_interval_past_arrow_range_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str, expr: str
    ) -> None:
        """PostgreSQL keeps the time part in i64 microseconds; as i64 nanoseconds it overflows above ~2562047 hours."""
        with pytest.raises(
            DCHQueryError, match=r"INTERVAL value with a time part of -?\d+ microseconds is outside the Arrow Interval"
        ) as excinfo:
            dch_client.read(f"SELECT {expr} AS iv", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

        table = dch_client.read(f"SELECT ({expr})::text AS iv", pg_flight_connection)
        assert table.column("iv").type == pa.string()
        assert "3000000" in table.column("iv").to_pylist()[0]

    def test_timetz_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["ttz"] == "12:34:56.123456+08"
        assert row["ttz_half_hour"] == "23:59:59-05:30"
        assert row["ttz_24"] == "24:00:00+00"
        assert row["ttz_seconds"] == row["ttz_seconds_text"] == "12:00:00+05:30:15"
        assert row["ttz_null"] is None

    def test_time_24_00_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """Arrow Time64 cannot hold PostgreSQL's 24:00:00, so it fails instead of wrapping to midnight."""
        for query in ("SELECT TIME '24:00:00' AS t", "SELECT ARRAY[TIME '24:00:00'] AS t"):
            with pytest.raises(DCHQueryError, match=r"TIME value 24:00:00 is outside the Arrow Time64") as excinfo:
                dch_client.read(query, pg_flight_connection)
            assert UNSUPPORTED_HINT in str(excinfo.value), query

        table = dch_client.read("SELECT (TIME '24:00:00')::text AS t", pg_flight_connection)
        assert table.column("t").to_pylist() == ["24:00:00"]

    def test_array_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        row = self._read(dch_client, pg_flight_connection).to_pylist()[0]

        assert row["a_int2"] == [1, None, -32768]
        assert row["a_int4"] == [1, None, 3]
        assert row["a_int8"] == [10_000_000_000]
        assert row["a_float4"] == [1.5, None]
        assert row["a_float8"] == [1.5, 2.5]
        assert row["a_bool"] == [True, False]
        assert row["a_text"] == ["a", None, "c"]
        assert row["a_varchar"] == ["x"]
        assert row["a_bpchar"] == ["ab ", None]
        assert row["a_name"] == ["pg_catalog"]
        assert row["a_bytea"] == [b"\x01\x02"]
        assert row["a_ts"] == [datetime.datetime(2026, 8, 17, 12, 34, 56, 123456), None]
        assert row["a_tstz"] == [datetime.datetime(2026, 8, 17, 12, 34, 56, tzinfo=datetime.UTC)]
        assert row["a_date"] == [datetime.date(2026, 8, 17)]
        assert row["a_uuid"] == ["550e8400-e29b-41d4-a716-446655440000"]
        assert row["a_numeric"] == ["1.5", "2.25"]
        assert [json.loads(v) for v in row["a_jsonb"]] == [{"a": 1}]
        assert [tuple(v) for v in row["a_interval"]] == [(0, 1, 0)]
        assert row["a_time"] == [datetime.time(12, 34, 56, 500000), None]
        assert row["a_timetz"] == row["a_timetz_text"] == ["09:30:00+02", "24:00:00-05:30", "12:00:00+05:30:15"]
        assert row["a_char"] == ["a", None, "b"]
        assert row["a_empty"] == []
        assert row["a_null"] is None


class TestFlightPostgresUserDefinedTypes:
    """Enum and domain columns, and their arrays, from dch_e2e.type_samples."""

    QUERY = (
        "SELECT id, mood, moods, quantity, label, tags, duration, opens_at, docs, scores "
        "FROM dch_e2e.type_samples ORDER BY id"
    )

    def test_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        schema = dch_client.read(self.QUERY, pg_flight_connection).schema

        assert schema.field("mood").type == pa.string()
        assert schema.field("moods").type == pa.list_(pa.string())
        assert schema.field("quantity").type == pa.int32()
        assert schema.field("label").type == pa.string()
        assert schema.field("tags").type == pa.list_(pa.string())
        assert schema.field("duration").type == pa.month_day_nano_interval()
        assert schema.field("opens_at").type == pa.string()
        assert schema.field("docs").type == pa.list_(pa.string())
        assert schema.field("scores").type == pa.list_(pa.int32())

    def test_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        rows = dch_client.read(self.QUERY, pg_flight_connection).to_pylist()

        assert [r["mood"] for r in rows] == ["happy", None]
        assert [r["moods"] for r in rows] == [["happy", "sad"], []]
        assert [r["quantity"] for r in rows] == [3, None]
        assert [r["label"] for r in rows] == ["alpha", None]
        assert [r["tags"] for r in rows] == [["a", "b"], None]
        assert tuple(rows[0]["duration"]) == (0, 1, 2 * 3600 * 1_000_000_000)
        assert rows[1]["duration"] is None
        assert [r["opens_at"] for r in rows] == ["09:30:00+02", None]
        docs = rows[0]["docs"]
        assert [json.loads(v) if v is not None else None for v in docs] == [{"a": 1}, [1, 2], None]
        assert rows[1]["docs"] == []
        assert [r["scores"] for r in rows] == [[1, None, 3], None]

    def test_domain_over_array(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """A domain whose base type is an array reads as a list of the element type."""
        table = dch_client.read(
            """
            SELECT
                ARRAY[1, NULL]::dch_e2e.int_list AS scores,
                '{}'::dch_e2e.int_list AS scores_empty,
                NULL::dch_e2e.int_list AS scores_null
            """,
            pg_flight_connection,
        )

        for col in ("scores", "scores_empty", "scores_null"):
            assert table.schema.field(col).type == pa.list_(pa.int32()), col
        assert table.to_pylist() == [{"scores": [1, None], "scores_empty": [], "scores_null": None}]

    def test_names_of_builtin_types_do_not_select_builtin_decoders(
        self, dch_client: DataConnectClient, pg_flight_connection: str
    ) -> None:
        """Enums named "INT4" and "FLOAT8" read as text, not as integers or floats."""
        table = dch_client.read(
            """
            SELECT
                'ab'::dch_e2e."INT4" AS int4_enum,
                'ab'::dch_e2e."FLOAT8" AS float8_enum,
                ARRAY['ab']::dch_e2e."INT4"[] AS int4_enums
            """,
            pg_flight_connection,
        )

        assert table.schema.field("int4_enum").type == pa.string()
        assert table.schema.field("float8_enum").type == pa.string()
        assert table.schema.field("int4_enums").type == pa.list_(pa.string())
        assert table.to_pylist() == [{"int4_enum": "ab", "float8_enum": "ab", "int4_enums": ["ab"]}]

    @pytest.mark.parametrize("base", ["jsonb", "json"])
    def test_nested_json_domain(self, dch_client: DataConnectClient, pg_flight_connection: str, base: str) -> None:
        """JSON and JSONB behind one or two domain levels read as JSON text, in scalars and arrays.

        sqlx recognizes JSONB through only one domain level, so the nested JSONB array is the regression case.
        """
        table = dch_client.read(
            f"""
            SELECT
                '{{"a": 1}}'::dch_e2e.base_{base} AS base_doc,
                '{{"a": 1}}'::dch_e2e.nested_{base} AS nested_doc,
                ARRAY['{{"a": 1}}'::dch_e2e.base_{base}] AS base_docs,
                ARRAY['{{"a": 1}}', '[1, 2]', '"s"', 'null', NULL]::dch_e2e.nested_{base}[] AS nested_docs,
                '{{}}'::dch_e2e.nested_{base}[] AS nested_empty
            """,
            pg_flight_connection,
        )

        for col in ("base_doc", "nested_doc"):
            assert table.schema.field(col).type == pa.string(), col
        for col in ("base_docs", "nested_docs", "nested_empty"):
            assert table.schema.field(col).type == pa.list_(pa.string()), col
        row = table.to_pylist()[0]
        assert json.loads(row["base_doc"]) == {"a": 1}
        assert json.loads(row["nested_doc"]) == {"a": 1}
        assert [json.loads(v) for v in row["base_docs"]] == [{"a": 1}]
        nested = [json.loads(v) if v is not None else "SQL NULL" for v in row["nested_docs"]]
        assert nested == [{"a": 1}, [1, 2], "s", None, "SQL NULL"]
        assert row["nested_empty"] == []

    def test_get_tables_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """Listing maps the same types, and reports an unsupported column as Utf8 instead of failing."""
        schema = _dch_e2e_table_schema(dch_client, pg_flight_connection, "type_samples")

        assert schema.field("mood").type == pa.string()
        assert schema.field("moods").type == pa.list_(pa.string())
        assert schema.field("quantity").type == pa.int32()
        assert schema.field("label").type == pa.string()
        assert schema.field("tags").type == pa.list_(pa.string())
        assert schema.field("duration").type == pa.month_day_nano_interval()
        assert schema.field("opens_at").type == pa.string()
        assert schema.field("docs").type == pa.list_(pa.string())
        assert schema.field("scores").type == pa.list_(pa.int32())
        assert schema.field("address").type == pa.string()
        assert schema.field("ip").type == pa.string()


class TestFlightPostgresCitext:
    """citext columns read as text, in scalars and arrays, from dch_e2e.citext_samples.

    citext is an extension type matched by unqualified name. The seed script
    installs it (a trusted extension, PostgreSQL 13+) when the tenant
    PostgreSQL allows; the cases are skipped when the table was not seeded.
    """

    @pytest.fixture(scope="class")
    def citext_connection(self, dch_client: DataConnectClient, pg_flight_connection: str) -> str:
        """Skip the class when the tenant PostgreSQL was seeded without citext."""
        seeded = dch_client.read(
            "SELECT 1 FROM pg_tables WHERE schemaname = 'dch_e2e' AND tablename = 'citext_samples'",
            pg_flight_connection,
        )
        if seeded.num_rows == 0:
            pytest.skip("dch_e2e.citext_samples not seeded (tenant PostgreSQL lacks the citext extension)")
        return pg_flight_connection

    def test_schema(self, dch_client: DataConnectClient, citext_connection: str) -> None:
        table = dch_client.read("SELECT id, email, emails FROM dch_e2e.citext_samples ORDER BY id", citext_connection)

        assert table.schema.field("email").type == pa.string()
        assert table.schema.field("emails").type == pa.list_(pa.string())

    def test_values(self, dch_client: DataConnectClient, citext_connection: str) -> None:
        rows = dch_client.read(
            "SELECT id, email, emails FROM dch_e2e.citext_samples ORDER BY id", citext_connection
        ).to_pylist()

        assert [r["email"] for r in rows] == ["User@Example.COM", "a@b.c", None]
        assert [r["emails"] for r in rows] == [["User@Example.COM", None, "other@Example.com"], [], None]

    def test_get_tables_schema(self, dch_client: DataConnectClient, citext_connection: str) -> None:
        schema = _dch_e2e_table_schema(dch_client, citext_connection, "citext_samples")

        assert schema.field("email").type == pa.string()
        assert schema.field("emails").type == pa.list_(pa.string())


BIG = "123456789012345678901234567890"
# PostgreSQL's text for 1.50, NaN, Infinity, -Infinity, NULL, 1e30 and 1e-24 as NUMERIC.
NUMERIC_SAMPLES = ["1.50", "NaN", "Infinity", "-Infinity", None, "1" + "0" * 30, "0." + "0" * 23 + "1"]


class TestFlightPostgresTextFidelity:
    """JSON, JSONB and NUMERIC read exactly as PostgreSQL prints them, in scalars, arrays and domains.

    They once went through serde_json::Value and BigDecimal, which rounded large JSON numbers to f64, dropped
    duplicate JSON keys, padded the NUMERIC scale, and failed on NaN and Infinity.
    """

    @staticmethod
    def _read_with_text(
        dch_client: DataConnectClient, pg_flight_connection: str, source: str, columns: dict[str, bool]
    ) -> list[dict[str, object]]:
        """Read each column alongside PostgreSQL's own ::text form of it (::text[] for array columns)."""
        exprs = [f"{col}, {col}::{'text[]' if is_array else 'text'} AS {col}_text" for col, is_array in columns.items()]
        table = dch_client.read(f"SELECT {', '.join(exprs)} {source}", pg_flight_connection)
        for col, is_array in columns.items():
            expected = pa.list_(pa.string()) if is_array else pa.string()
            assert table.schema.field(col).type == expected, col
        rows = table.to_pylist()
        for row in rows:
            for col in columns:
                assert row[col] == row[f"{col}_text"], col
        return rows

    def test_literals(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        source = f"""
            FROM (SELECT
                '{{"x": 1, "x": 2, "id": {BIG}}}'::JSON AS j,
                '{{"id": {BIG}, "f": 1.0000000000000000000001, "b": 1, "aa": 2}}'::JSONB AS jb,
                '{{"id": {BIG}}}'::dch_e2e.nested_jsonb AS jd,
                ARRAY['{{"x":1,"x":2}}', '{BIG}', NULL]::JSON[] AS ja,
                ARRAY['{{"id": {BIG}}}', NULL]::JSONB[] AS jba,
                ARRAY['{{"id": {BIG}}}', NULL]::dch_e2e.nested_jsonb[] AS jda,
                ARRAY['{{"id": {BIG}}}']::dch_e2e.nested_json[] AS jna,
                '1.50'::NUMERIC AS n,
                '0.00'::NUMERIC AS n_zero,
                '-12345.6789'::NUMERIC AS n_negative,
                'NaN'::NUMERIC AS n_nan,
                'Infinity'::NUMERIC AS n_inf,
                ARRAY['1.50', 'NaN', 'Infinity', '-Infinity', NULL, '1e30', '1e-24', '-0.001']::NUMERIC[] AS na
            ) AS v
        """
        columns = {"j": False, "jb": False, "jd": False, "ja": True, "jba": True, "jda": True, "jna": True}
        columns |= {"n": False, "n_zero": False, "n_negative": False, "n_nan": False, "n_inf": False, "na": True}
        row = self._read_with_text(dch_client, pg_flight_connection, source, columns)[0]

        assert row["j"] == f'{{"x": 1, "x": 2, "id": {BIG}}}'
        assert row["ja"] == ['{"x":1,"x":2}', BIG, None]
        assert row["jna"] == [f'{{"id": {BIG}}}']
        for doc in (row["jb"], row["jd"], row["jba"][0], row["jda"][0]):
            assert json.loads(doc, parse_float=decimal.Decimal)["id"] == int(BIG)
        assert json.loads(row["jb"], parse_float=decimal.Decimal)["f"] == decimal.Decimal("1.0000000000000000000001")
        assert row["jba"][1] is None and row["jda"][1] is None
        assert (row["n"], row["n_zero"], row["n_negative"]) == ("1.50", "0.00", "-12345.6789")
        assert (row["n_nan"], row["n_inf"]) == ("NaN", "Infinity")
        assert row["na"] == [*NUMERIC_SAMPLES, "-0.001"]

    def test_stored_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        columns = {"amount": False, "amounts": True, "doc": False, "docs": True, "bdoc": False, "bdocs": True}
        rows = self._read_with_text(
            dch_client, pg_flight_connection, "FROM dch_e2e.precision_samples ORDER BY id", columns
        )

        assert rows[0]["amount"] == "1.50"
        assert rows[0]["amounts"] == NUMERIC_SAMPLES
        assert rows[0]["doc"] == f'{{"x": 1, "x": 2, "id": {BIG}}}'
        assert rows[0]["docs"] == ['{"x":1,"x":2}', BIG, None]
        assert json.loads(rows[0]["bdoc"], parse_float=decimal.Decimal) == {
            "id": int(BIG),
            "f": decimal.Decimal("1.0000000000000000000001"),
        }
        assert [json.loads(v) if v is not None else None for v in rows[0]["bdocs"]] == [{"id": int(BIG)}, None]
        assert {k: rows[1][k] for k in columns} == {
            "amount": "NaN",
            "amounts": [],
            "doc": None,
            "docs": [],
            "bdoc": None,
            "bdocs": [],
        }
        assert {k: rows[2][k] for k in columns} == {"amount": "-Infinity", **dict.fromkeys(set(columns) - {"amount"})}

    def test_get_tables_schema(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        schema = _dch_e2e_table_schema(dch_client, pg_flight_connection, "precision_samples")

        for col in ("amount", "doc", "bdoc"):
            assert schema.field(col).type == pa.string(), col
        for col in ("amounts", "docs", "bdocs"):
            assert schema.field(col).type == pa.list_(pa.string()), col


class TestFlightPostgresTemporalRange:
    """DATE, TIMESTAMP and TIMESTAMPTZ at the edges of their range, from literals and dch_e2e.temporal_samples.

    PostgreSQL allows dates and timestamps beyond chrono's year 262142, and its infinity has no Arrow value. Both
    once panicked inside the decoder, which reset the stream instead of returning an error.
    """

    TEMPORAL_COLUMNS = ("d", "ts", "tstz", "dates", "event", "events")
    INFINITY_ERROR = r"(DATE|TIMESTAMP|TIMESTAMPTZ) value -?infinity is outside the Arrow (Date32|Timestamp) range"

    def test_stored_values_beyond_chrono_range(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """Far-future and BC values keep their exact epoch offset; PostgreSQL computes the expected offsets."""
        table = dch_client.read(
            """
            SELECT
                d, ts, tstz, dates, event, events,
                d - DATE '1970-01-01' AS d_days,
                (EXTRACT(EPOCH FROM ts) * 1000000)::INT8 AS ts_micros,
                (EXTRACT(EPOCH FROM tstz) * 1000000)::INT8 AS tstz_micros,
                DATE '4713-01-01 BC' - DATE '1970-01-01' AS bc_days
            FROM dch_e2e.temporal_samples WHERE id = 2
            """,
            pg_flight_connection,
        )

        assert table.schema.field("d").type == pa.date32()
        assert table.schema.field("ts").type == pa.timestamp("us")
        assert table.schema.field("tstz").type == pa.timestamp("us", tz="UTC")
        assert table.schema.field("dates").type == pa.list_(pa.date32())
        assert table.schema.field("event").type == pa.date32()
        assert table.schema.field("events").type == pa.list_(pa.date32())

        # Python's datetime stops at year 9999, so compare the raw Arrow values.
        def raw(col: str, ty: pa.DataType) -> object:
            return table.column(col).cast(ty).to_pylist()[0]

        expected_days = raw("d_days", pa.int32())
        assert raw("d", pa.int32()) == expected_days
        assert raw("event", pa.int32()) == expected_days
        assert raw("ts", pa.int64()) == raw("ts_micros", pa.int64())
        assert raw("tstz", pa.int64()) == raw("tstz_micros", pa.int64())
        assert raw("dates", pa.list_(pa.int32())) == [expected_days, raw("bc_days", pa.int32())]
        assert raw("events", pa.list_(pa.int32())) == [expected_days]

    def test_stored_finite_and_null_values(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        rows = dch_client.read(
            "SELECT id, d, ts, tstz, dates, event, events FROM dch_e2e.temporal_samples WHERE id IN (1, 5) ORDER BY id",
            pg_flight_connection,
        ).to_pylist()

        assert rows[0] == {
            "id": 1,
            "d": datetime.date(2026, 8, 17),
            "ts": datetime.datetime(2026, 8, 17, 12, 34, 56, 123456),
            "tstz": datetime.datetime(2026, 8, 17, 12, 34, 56, 123456, tzinfo=datetime.UTC),
            "dates": [datetime.date(2026, 8, 17), None],
            "event": datetime.date(2026, 8, 17),
            "events": [datetime.date(2026, 8, 17)],
        }
        assert rows[1] == {"id": 5, **dict.fromkeys(self.TEMPORAL_COLUMNS)}

    @pytest.mark.parametrize("row_id", [3, 4])
    @pytest.mark.parametrize("col", TEMPORAL_COLUMNS)
    def test_stored_infinity_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str, row_id: int, col: str
    ) -> None:
        with pytest.raises(DCHQueryError, match=self.INFINITY_ERROR) as excinfo:
            dch_client.read(f"SELECT {col} FROM dch_e2e.temporal_samples WHERE id = {row_id}", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    @pytest.mark.parametrize(
        "expr",
        [
            "DATE 'infinity'",
            "DATE '-infinity'",
            "ARRAY[DATE '2026-08-17', DATE 'infinity']",
            "TIMESTAMP 'infinity'",
            "ARRAY[TIMESTAMP '-infinity']",
            "TIMESTAMPTZ 'infinity'",
            "ARRAY[NULL, TIMESTAMPTZ '-infinity']",
        ],
    )
    def test_infinity_literal_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str, expr: str
    ) -> None:
        with pytest.raises(DCHQueryError, match=self.INFINITY_ERROR) as excinfo:
            dch_client.read(f"SELECT {expr} AS v", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    @pytest.mark.parametrize("expr", ["TIMESTAMP '294270-01-01'", "ARRAY[TIMESTAMPTZ '294270-01-01+00']"])
    def test_timestamp_past_arrow_range_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str, expr: str
    ) -> None:
        """PostgreSQL allows timestamps up to 294276 AD, but Arrow's i64 Unix microseconds end in 294247."""
        with pytest.raises(
            DCHQueryError, match=r"TIMESTAMP(TZ)? value \d+ microseconds after 2000-01-01 is outside"
        ) as excinfo:
            dch_client.read(f"SELECT {expr} AS v", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    def test_infinity_cast_to_text_works(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = dch_client.read(
            "SELECT d::text AS d, ts::text AS ts, dates::text AS dates "
            "FROM dch_e2e.temporal_samples WHERE id IN (3, 4) ORDER BY id",
            pg_flight_connection,
        )
        assert table.to_pylist() == [
            {"d": "infinity", "ts": "infinity", "dates": "{2026-08-17,infinity}"},
            {"d": "-infinity", "ts": "-infinity", "dates": "{-infinity}"},
        ]


class TestFlightPostgresUnsupportedTypes:
    """Types without an Arrow mapping fail with an actionable error instead of a generic one."""

    def test_unsupported_scalar_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        with pytest.raises(DCHQueryError, match=r"unsupported PostgreSQL type INET\b") as excinfo:
            dch_client.read("SELECT '192.168.0.1'::INET AS addr", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    def test_unsupported_table_column_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str
    ) -> None:
        with pytest.raises(DCHQueryError, match=r'column "address" has unsupported PostgreSQL type INET\b'):
            dch_client.read("SELECT address FROM dch_e2e.type_samples", pg_flight_connection)

    def test_unsupported_array_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        with pytest.raises(DCHQueryError, match=r"unsupported PostgreSQL type INET\[\]"):
            dch_client.read("SELECT ARRAY['192.168.0.1'::INET] AS addrs", pg_flight_connection)

    @pytest.mark.parametrize(
        ("expr", "type_name"),
        [
            ("ROW(1, 'a')", r"RECORD"),
            ("int4range(1, 5)", r"INT4RANGE"),
            # PostgreSQL reports a domain column as its base type, but an array of a domain has its own type.
            ("'10.0.0.1'::dch_e2e.ip_address", r"INET"),
            ("ARRAY['10.0.0.1'::dch_e2e.ip_address]", r"(dch_e2e\.)?ip_address\[\]"),
        ],
    )
    def test_unsupported_kinds_are_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str, expr: str, type_name: str
    ) -> None:
        """Records, ranges, and domains over an unsupported type, and arrays of them, fail with the cast hint."""
        with pytest.raises(DCHQueryError, match=rf'column "v" has unsupported PostgreSQL type {type_name};') as excinfo:
            dch_client.read(f"SELECT {expr} AS v", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    def test_unsupported_domain_table_column_is_rejected(
        self, dch_client: DataConnectClient, pg_flight_connection: str
    ) -> None:
        with pytest.raises(DCHQueryError, match=r'column "ip" has unsupported PostgreSQL type INET;'):
            dch_client.read("SELECT ip FROM dch_e2e.type_samples", pg_flight_connection)

    @pytest.mark.parametrize(
        ("expr", "type_name"),
        [("NULL::INET", r"INET"), ("NULL::INET[]", r"INET\[\]"), ("ip", r"INET")],
    )
    def test_unsupported_type_is_rejected_with_no_rows(
        self, dch_client: DataConnectClient, pg_flight_connection: str, expr: str, type_name: str
    ) -> None:
        """The schema check rejects the column before any row is decoded, so an empty result fails too."""
        with pytest.raises(DCHQueryError, match=rf'column "v" has unsupported PostgreSQL type {type_name};') as excinfo:
            dch_client.read(f"SELECT {expr} AS v FROM dch_e2e.type_samples WHERE false", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    def test_cast_to_text_works(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        table = dch_client.read(
            "SELECT address::text AS address, ip::text AS ip FROM dch_e2e.type_samples ORDER BY id",
            pg_flight_connection,
        )
        assert table.column("address").to_pylist() == ["192.168.0.1/32", None]
        assert table.column("ip").to_pylist() == ["10.0.0.1/32", None]

        table = dch_client.read("SELECT ROW(1, 'a')::text AS rec, int4range(1, 5)::text AS rng", pg_flight_connection)
        assert table.to_pylist() == [{"rec": "(1,a)", "rng": "[1,5)"}]

    def test_multidimensional_array_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        with pytest.raises(DCHQueryError, match=r'cannot read array column "matrix"') as excinfo:
            dch_client.read("SELECT ARRAY[[1, 2], [3, 4]] AS matrix", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

    def test_lower_bound_array_is_rejected(self, dch_client: DataConnectClient, pg_flight_connection: str) -> None:
        """sqlx decodes arrays element by element, so an index-0 start fails at read time, not schema time."""
        with pytest.raises(DCHQueryError, match=r'cannot read array column "offsets"') as excinfo:
            dch_client.read("SELECT '[0:1]={1,2}'::INT8[] AS offsets", pg_flight_connection)
        assert UNSUPPORTED_HINT in str(excinfo.value)

        table = dch_client.read("SELECT ('[0:1]={1,2}'::INT8[])::text AS offsets", pg_flight_connection)
        assert table.column("offsets").to_pylist() == ["[0:1]={1,2}"]
