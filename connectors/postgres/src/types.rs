//! Mapping from PostgreSQL column types to Arrow types and arrays.
//!
//! [`resolve`] classifies a column once, and the result drives both the Arrow
//! schema and the array built from the rows, so the two cannot disagree.

use std::fmt::Write;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    IntervalMonthDayNanoArray, ListArray, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, IntervalMonthDayNano, IntervalUnit, TimeUnit};
use chrono::{FixedOffset, NaiveTime, Timelike};
use commons::api::errors::ConnectorError;
use sqlx::error::BoxDynError;
use sqlx::postgres::types::{Oid, PgInterval, PgTimeTz};
use sqlx::postgres::{PgRow, PgTypeInfo, PgTypeKind, PgValueFormat, PgValueRef};
use sqlx::{Column, Decode, Postgres, Row, Type, TypeInfo};
use sqlx_fips as sqlx;

use crate::connector::map_sqlx_error;
use crate::pgvector;

/// A PostgreSQL type that maps to a single Arrow value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PgScalar {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Bytea,
    Text,
    Char,
    Timestamp,
    Timestamptz,
    Date,
    Time,
    Timetz,
    Interval,
    Uuid,
    Json,
    Jsonb,
    Numeric,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PgColumnType {
    Scalar(PgScalar),
    /// One-dimensional array of a scalar type.
    List(PgScalar),
    Vector,
    Halfvec,
    Sparsevec,
    Unsupported,
}

/// Dispatch a generic function on the Rust type that sqlx decodes a scalar into.
macro_rules! with_rust_type {
    ($scalar:expr, $f:ident ( $($arg:expr),* )) => {
        match $scalar {
            PgScalar::Bool => $f::<bool>($($arg),*),
            PgScalar::Int16 => $f::<i16>($($arg),*),
            PgScalar::Int32 => $f::<i32>($($arg),*),
            PgScalar::Int64 => $f::<i64>($($arg),*),
            PgScalar::Float32 => $f::<f32>($($arg),*),
            PgScalar::Float64 => $f::<f64>($($arg),*),
            PgScalar::Bytea => $f::<Vec<u8>>($($arg),*),
            PgScalar::Text => $f::<String>($($arg),*),
            PgScalar::Char => $f::<i8>($($arg),*),
            PgScalar::Timestamp => $f::<PgTimestampMicros>($($arg),*),
            PgScalar::Timestamptz => $f::<PgTimestamptzMicros>($($arg),*),
            PgScalar::Date => $f::<PgDateDays>($($arg),*),
            PgScalar::Time => $f::<PgTimeMicros>($($arg),*),
            PgScalar::Timetz => $f::<PgTimeTzMicros>($($arg),*),
            PgScalar::Interval => $f::<PgInterval>($($arg),*),
            PgScalar::Uuid => $f::<uuid::Uuid>($($arg),*),
            PgScalar::Json => $f::<String>($($arg),*),
            PgScalar::Jsonb => $f::<PgJsonb>($($arg),*),
            PgScalar::Numeric => $f::<PgNumeric>($($arg),*),
        }
    };
}

impl PgScalar {
    /// Map a built-in type name, as sqlx reports it, to a scalar.
    fn from_builtin_name(name: &str) -> Option<Self> {
        Some(match name {
            "BOOL" => Self::Bool,
            "INT2" | "SMALLINT" | "SMALLSERIAL" => Self::Int16,
            "INT4" | "INT" | "INTEGER" | "SERIAL" => Self::Int32,
            "INT8" | "BIGINT" | "BIGSERIAL" => Self::Int64,
            "FLOAT4" | "REAL" => Self::Float32,
            "FLOAT8" | "DOUBLE PRECISION" => Self::Float64,
            "BYTEA" => Self::Bytea,
            // sqlx reports bpchar as "CHAR" and the single-byte "char" type as "\"CHAR\"".
            "TEXT" | "VARCHAR" | "CHAR" | "NAME" | "UNKNOWN" => Self::Text,
            "\"CHAR\"" => Self::Char,
            "TIMESTAMP" => Self::Timestamp,
            "TIMESTAMPTZ" => Self::Timestamptz,
            "DATE" => Self::Date,
            "TIME" => Self::Time,
            "TIMETZ" => Self::Timetz,
            "INTERVAL" => Self::Interval,
            "UUID" => Self::Uuid,
            "JSON" => Self::Json,
            "JSONB" => Self::Jsonb,
            "NUMERIC" => Self::Numeric,
            _ => return None,
        })
    }

    fn arrow_type(self) -> DataType {
        with_rust_type!(self, data_type_of())
    }
}

/// PostgreSQL assigns OIDs below this (`FirstNormalObjectId`) only to objects
/// created by initdb, so a user-defined type can never fall below it.
const FIRST_NORMAL_OBJECT_ID: u32 = 16384;

/// Classify a column type. Domains resolve to their base type and enums to text.
pub(crate) fn resolve(ty: &PgTypeInfo) -> PgColumnType {
    // `kind()` panics on a type sqlx has not resolved against the server. sqlx
    // resolves every column of a prepared statement, so this is only a guard.
    let Some(oid) = ty.oid() else {
        return PgColumnType::Unsupported;
    };
    if ty.name() == "?" {
        return PgColumnType::Unsupported;
    }
    classify(oid.0, ty.name(), ty.kind())
}

/// Rows are decoded without sqlx's type check, so a user-defined type named
/// like a built-in one (e.g. an enum `"INT4"`) must not reach the built-in
/// decoder: the built-in name table applies only to built-in OIDs, and
/// user-defined types are classified by kind. The one exception is the
/// extension base types `citext`, `vector`, `halfvec` and `sparsevec`, which
/// carry no kind information and are still matched by unqualified name.
fn classify(oid: u32, name: &str, kind: &PgTypeKind) -> PgColumnType {
    let builtin = oid < FIRST_NORMAL_OBJECT_ID;
    if builtin && let Some(scalar) = PgScalar::from_builtin_name(name) {
        return PgColumnType::Scalar(scalar);
    }
    match kind {
        PgTypeKind::Domain(base) => resolve(base),
        PgTypeKind::Enum(_) => PgColumnType::Scalar(PgScalar::Text),
        PgTypeKind::Array(elem) => match resolve(elem) {
            PgColumnType::Scalar(scalar) => PgColumnType::List(scalar),
            _ => PgColumnType::Unsupported,
        },
        PgTypeKind::Simple if !builtin => {
            extension_type(unqualified_type_name(name)).unwrap_or(PgColumnType::Unsupported)
        },
        _ => PgColumnType::Unsupported,
    }
}

/// Map an extension base type, by its unqualified name, to a column type.
fn extension_type(name: &str) -> Option<PgColumnType> {
    Some(match name {
        "citext" => PgColumnType::Scalar(PgScalar::Text),
        pgvector::VECTOR => PgColumnType::Vector,
        pgvector::HALFVEC => PgColumnType::Halfvec,
        pgvector::SPARSEVEC => PgColumnType::Sparsevec,
        _ => return None,
    })
}

impl PgColumnType {
    /// The Arrow type for the column, or `None` when the type is unsupported.
    pub(crate) fn arrow_type(&self) -> Option<DataType> {
        Some(match self {
            Self::Scalar(scalar) => scalar.arrow_type(),
            Self::List(scalar) => list_of(scalar.arrow_type()),
            Self::Vector | Self::Halfvec => pgvector::list_type(),
            Self::Sparsevec => DataType::Utf8,
            Self::Unsupported => return None,
        })
    }

    pub(crate) fn build_array(&self, rows: &[PgRow], col_idx: usize) -> Result<ArrayRef, ConnectorError> {
        match self {
            Self::Scalar(scalar) => with_rust_type!(scalar, build_scalar_array(rows, col_idx)),
            Self::List(scalar) => with_rust_type!(scalar, build_list_array(rows, col_idx)),
            Self::Vector => pgvector::build_vector_array(rows, col_idx),
            Self::Halfvec => pgvector::build_halfvec_array(rows, col_idx),
            Self::Sparsevec => pgvector::build_sparsevec_array(rows, col_idx),
            Self::Unsupported => {
                let column = &rows[0].columns()[col_idx];
                Err(unsupported_type_error(column.name(), column.type_info().name()))
            },
        }
    }
}

pub(crate) fn unsupported_type_error(column: &str, type_name: &str) -> ConnectorError {
    ConnectorError::InvalidRequest(format!(
        "column \"{column}\" has unsupported PostgreSQL type {type_name}; \
         cast it to text in the query, e.g. <expression>::text"
    ))
}

/// Strip the schema qualifier and identifier quotes from a type name.
///
/// sqlx names extension types via `oid::regtype::text`, which is
/// schema-qualified (e.g. `ext.vector`, `"my schema".vector`) when the
/// type's schema is not on the session `search_path`. Built-in names never
/// contain a dot, so they pass through unchanged. Only a schema qualifier is
/// stripped; a quoted identifier that itself contains a dot (e.g. `"a.b"`)
/// is not supported.
fn unqualified_type_name(pg_type: &str) -> &str {
    pg_type
        .rsplit_once('.')
        .map_or(pg_type, |(_, name)| name)
        .trim_matches('"')
}

fn list_field(item: DataType) -> FieldRef {
    Arc::new(Field::new_list_field(item, true))
}

fn list_of(item: DataType) -> DataType {
    DataType::List(list_field(item))
}

/// A Rust type decoded by sqlx that converts into an Arrow array.
trait ToArrow: Sized + for<'r> Decode<'r, Postgres> + Type<Postgres> {
    fn data_type() -> DataType;
    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError>;
}

fn data_type_of<T: ToArrow>() -> DataType {
    T::data_type()
}

/// Rows are decoded unchecked because sqlx's type compatibility check rejects
/// some columns whose binary format matches the decoder, such as an enum or
/// `json` column decoded as `String`; [`resolve`] has already picked the decoder.
fn build_scalar_array<T: ToArrow>(rows: &[PgRow], col_idx: usize) -> Result<ArrayRef, ConnectorError> {
    let values: Vec<Option<T>> = rows
        .iter()
        .map(|r| r.try_get_unchecked(col_idx))
        .collect::<Result<_, _>>()
        .map_err(map_sqlx_error)?;
    T::to_array(values)
}

fn build_list_array<T: ToArrow>(rows: &[PgRow], col_idx: usize) -> Result<ArrayRef, ConnectorError> {
    let mut lengths = Vec::with_capacity(rows.len());
    let mut validity = Vec::with_capacity(rows.len());
    let mut items = Vec::new();
    for row in rows {
        // Multi-dimensional arrays and arrays not starting at index 1 fail to
        // decode; report them as a request error so the user can cast instead.
        let value: Option<Vec<Option<T>>> = row.try_get_unchecked(col_idx).map_err(|e| {
            ConnectorError::InvalidRequest(format!(
                "cannot read array column \"{}\": {e}; cast it to text in the query, e.g. <expression>::text",
                row.columns()[col_idx].name()
            ))
        })?;
        validity.push(value.is_some());
        let value = value.unwrap_or_default();
        lengths.push(value.len());
        items.extend(value);
    }
    let offsets = list_offsets(lengths, rows[0].columns()[col_idx].name())?;
    let list = ListArray::try_new(
        list_field(T::data_type()),
        offsets,
        T::to_array(items)?,
        Some(NullBuffer::from(validity)),
    )
    .map_err(|e| ConnectorError::SQLError(e.to_string()))?;
    Ok(Arc::new(list))
}

/// Arrow's `List` uses `i32` offsets, so a batch holds at most `i32::MAX`
/// elements across all of a column's arrays; `from_lengths` would panic.
fn list_offsets(lengths: Vec<usize>, column: &str) -> Result<OffsetBuffer<i32>, ConnectorError> {
    OffsetBuffer::try_from_lengths(lengths).map_err(|_| {
        ConnectorError::InvalidRequest(format!(
            "array column \"{column}\" has more than {} elements in one batch, the Arrow list limit",
            i32::MAX
        ))
    })
}

macro_rules! impl_to_arrow_direct {
    ($($rust:ty => $array:ty, $data_type:expr;)*) => {
        $(
            impl ToArrow for $rust {
                fn data_type() -> DataType {
                    $data_type
                }

                fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
                    Ok(Arc::new(<$array>::from(values)))
                }
            }
        )*
    };
}

impl_to_arrow_direct! {
    bool => BooleanArray, DataType::Boolean;
    i16 => Int16Array, DataType::Int16;
    i32 => Int32Array, DataType::Int32;
    i64 => Int64Array, DataType::Int64;
    f32 => Float32Array, DataType::Float32;
    f64 => Float64Array, DataType::Float64;
    String => StringArray, DataType::Utf8;
}

/// Types exposed as their PostgreSQL text form.
macro_rules! impl_to_arrow_string {
    ($($rust:ty => $format:expr;)*) => {
        $(
            impl ToArrow for $rust {
                fn data_type() -> DataType {
                    DataType::Utf8
                }

                fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
                    let format: fn(&Self) -> String = $format;
                    let strings: Vec<Option<String>> = values.iter().map(|v| v.as_ref().map(format)).collect();
                    Ok(Arc::new(StringArray::from(strings)))
                }
            }
        )*
    };
}

impl_to_arrow_string! {
    uuid::Uuid => |u| u.to_string();
    i8 => format_char;
    PgTimeTzMicros => format_timetz;
}

/// Newtypes that already hold their PostgreSQL text form.
macro_rules! impl_to_arrow_text {
    ($($rust:ty),*) => {
        $(
            impl ToArrow for $rust {
                fn data_type() -> DataType {
                    DataType::Utf8
                }

                fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
                    let strings: StringArray = values.iter().map(|v| v.as_ref().map(|v| v.0.as_str())).collect();
                    Ok(Arc::new(strings))
                }
            }
        )*
    };
}

impl_to_arrow_text!(PgJsonb, PgNumeric);

impl ToArrow for Vec<u8> {
    fn data_type() -> DataType {
        DataType::Binary
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let values: Vec<Option<&[u8]>> = values.iter().map(|v| v.as_deref()).collect();
        Ok(Arc::new(BinaryArray::from(values)))
    }
}

/// JSONB text decoded without relying on the value's type info: sqlx strips
/// the JSONB version byte only when that type is `jsonb` or a domain directly
/// over it, which misses array elements of a nested domain over `jsonb`. The
/// text is kept as PostgreSQL sent it, because a round trip through
/// `serde_json::Value` turns large numbers into `f64`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PgJsonb(String);

const JSONB_OID: Oid = Oid(3802);
const NUMERIC_OID: Oid = Oid(1700);

impl Type<Postgres> for PgJsonb {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(JSONB_OID)
    }
}

impl<'r> Decode<'r, Postgres> for PgJsonb {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let bytes = value.as_bytes()?;
        let json = match value.format() {
            PgValueFormat::Binary => jsonb_binary_payload(bytes)?,
            PgValueFormat::Text => bytes,
        };
        Ok(Self(std::str::from_utf8(json)?.to_owned()))
    }
}

fn jsonb_binary_payload(bytes: &[u8]) -> Result<&[u8], BoxDynError> {
    match bytes.split_first() {
        Some((1, json)) => Ok(json),
        Some((version, _)) => Err(format!("unsupported JSONB format version {version} (expected 1)").into()),
        None => Err("empty JSONB value".into()),
    }
}

/// NUMERIC in its PostgreSQL text form. sqlx's `BigDecimal` decoder rejects
/// `NaN` and `±Infinity` and ignores the display scale, so `1.50` would read
/// as `1.5000` and `1e30` as `100e+28`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PgNumeric(String);

impl Type<Postgres> for PgNumeric {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(NUMERIC_OID)
    }
}

impl<'r> Decode<'r, Postgres> for PgNumeric {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(Self(match value.format() {
            PgValueFormat::Binary => format_numeric(value.as_bytes()?)?,
            PgValueFormat::Text => value.as_str()?.to_owned(),
        }))
    }
}

const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;

/// Format the binary NUMERIC wire format like PostgreSQL's `numeric_out`.
/// The value is base-10000 digits, the first of which is multiplied by
/// 10000^weight, printed with exactly `dscale` fractional decimal digits.
fn format_numeric(bytes: &[u8]) -> Result<String, BoxDynError> {
    let Some((header, body)) = bytes.split_first_chunk::<8>() else {
        return Err(format!("NUMERIC value has {} bytes, expected at least 8", bytes.len()).into());
    };
    let [n0, n1, w0, w1, s0, s1, d0, d1] = *header;
    let ndigits = usize::from(u16::from_be_bytes([n0, n1]));
    let weight = i32::from(i16::from_be_bytes([w0, w1]));
    let sign = u16::from_be_bytes([s0, s1]);
    let dscale = usize::from(u16::from_be_bytes([d0, d1]));
    if body.len() != ndigits * 2 {
        return Err(format!("NUMERIC value has {} digit bytes, expected {}", body.len(), ndigits * 2).into());
    }
    let negative = match sign {
        NUMERIC_POS => false,
        NUMERIC_NEG => true,
        NUMERIC_NAN => return Ok("NaN".to_owned()),
        NUMERIC_PINF => return Ok("Infinity".to_owned()),
        NUMERIC_NINF => return Ok("-Infinity".to_owned()),
        _ => return Err(format!("invalid NUMERIC sign {sign:#06X}").into()),
    };
    let digits = body
        .chunks_exact(2)
        .map(|pair| match u16::from_be_bytes([pair[0], pair[1]]) {
            digit @ 0..10_000 => Ok(digit),
            digit => Err(format!("invalid NUMERIC digit {digit}")),
        })
        .collect::<Result<Vec<u16>, _>>()?;
    let digit = |i: i32| {
        usize::try_from(i)
            .ok()
            .and_then(|i| digits.get(i))
            .copied()
            .unwrap_or(0)
    };

    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if weight < 0 {
        out.push('0');
    } else {
        write!(out, "{}", digit(0))?;
        for i in 1..=weight {
            write!(out, "{:04}", digit(i))?;
        }
    }
    if dscale > 0 {
        out.push('.');
        let fraction_start = out.len();
        let mut i = weight + 1;
        while out.len() - fraction_start < dscale {
            write!(out, "{:04}", digit(i))?;
            i += 1;
        }
        out.truncate(fraction_start + dscale);
    }
    Ok(out)
}

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Days from 1970-01-01 (Arrow's epoch) to 2000-01-01 (PostgreSQL's).
const PG_EPOCH_DAYS: i32 = 10_957;
const PG_EPOCH_MICROS: i64 = PG_EPOCH_DAYS as i64 * MICROS_PER_DAY;

/// DATE as days since 2000-01-01. sqlx's `NaiveDate` decoder panics on a
/// value outside chrono's range, which covers `infinity` and finite dates
/// PostgreSQL allows, so the raw value is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgDateDays(i32);

/// TIMESTAMP as microseconds since 2000-01-01, kept raw for the same reason
/// as [`PgDateDays`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgTimestampMicros(i64);

/// TIMESTAMPTZ as microseconds since 2000-01-01 UTC, kept raw for the same
/// reason as [`PgDateDays`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgTimestamptzMicros(i64);

impl Type<Postgres> for PgDateDays {
    fn type_info() -> PgTypeInfo {
        <chrono::NaiveDate as Type<Postgres>>::type_info()
    }
}

impl Type<Postgres> for PgTimestampMicros {
    fn type_info() -> PgTypeInfo {
        <chrono::NaiveDateTime as Type<Postgres>>::type_info()
    }
}

impl Type<Postgres> for PgTimestamptzMicros {
    fn type_info() -> PgTypeInfo {
        <chrono::DateTime<chrono::Utc> as Type<Postgres>>::type_info()
    }
}

// The text format goes through chrono, whose parser rejects out-of-range
// values with an error instead of panicking.
impl<'r> Decode<'r, Postgres> for PgDateDays {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(match value.format() {
            PgValueFormat::Binary => Self(<i32 as Decode<Postgres>>::decode(value)?),
            PgValueFormat::Text => {
                let date = <chrono::NaiveDate as Decode<Postgres>>::decode(value)?;
                let unix_days = date
                    .signed_duration_since(chrono::DateTime::UNIX_EPOCH.date_naive())
                    .num_days();
                Self(i32::try_from(unix_days)? - PG_EPOCH_DAYS)
            },
        })
    }
}

impl<'r> Decode<'r, Postgres> for PgTimestampMicros {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(match value.format() {
            PgValueFormat::Binary => Self(<i64 as Decode<Postgres>>::decode(value)?),
            PgValueFormat::Text => {
                let timestamp = <chrono::NaiveDateTime as Decode<Postgres>>::decode(value)?;
                Self(timestamp.and_utc().timestamp_micros() - PG_EPOCH_MICROS)
            },
        })
    }
}

impl<'r> Decode<'r, Postgres> for PgTimestamptzMicros {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(match value.format() {
            PgValueFormat::Binary => Self(<i64 as Decode<Postgres>>::decode(value)?),
            PgValueFormat::Text => {
                let timestamp = <chrono::DateTime<chrono::Utc> as Decode<Postgres>>::decode(value)?;
                Self(timestamp.timestamp_micros() - PG_EPOCH_MICROS)
            },
        })
    }
}

impl ToArrow for PgDateDays {
    fn data_type() -> DataType {
        DataType::Date32
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let days: Vec<Option<i32>> = values
            .into_iter()
            .map(|v| v.map(date32_days).transpose())
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(Date32Array::from(days)))
    }
}

impl ToArrow for PgTimestampMicros {
    fn data_type() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, None)
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let micros: Vec<Option<i64>> = values
            .into_iter()
            .map(|v| v.map(|v| unix_micros("TIMESTAMP", v.0)).transpose())
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(TimestampMicrosecondArray::from(micros)))
    }
}

impl ToArrow for PgTimestamptzMicros {
    fn data_type() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let micros: Vec<Option<i64>> = values
            .into_iter()
            .map(|v| v.map(|v| unix_micros("TIMESTAMPTZ", v.0)).transpose())
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC")))
    }
}

/// PostgreSQL stores `infinity` and `-infinity` as the extreme values of the
/// raw integer; Arrow has no equivalent.
fn date32_days(date: PgDateDays) -> Result<i32, ConnectorError> {
    match date.0 {
        i32::MAX => Err(outside_arrow_range("DATE", "infinity", "Date32")),
        i32::MIN => Err(outside_arrow_range("DATE", "-infinity", "Date32")),
        days => days
            .checked_add(PG_EPOCH_DAYS)
            .ok_or_else(|| outside_arrow_range("DATE", &format!("{days} days after 2000-01-01"), "Date32")),
    }
}

/// Finite timestamps within about 30 years of PostgreSQL's upper bound
/// (294276 AD) overflow `i64` microseconds once shifted to the Unix epoch.
fn unix_micros(pg_type: &str, micros: i64) -> Result<i64, ConnectorError> {
    match micros {
        i64::MAX => Err(outside_arrow_range(pg_type, "infinity", "Timestamp")),
        i64::MIN => Err(outside_arrow_range(pg_type, "-infinity", "Timestamp")),
        micros => micros.checked_add(PG_EPOCH_MICROS).ok_or_else(|| {
            outside_arrow_range(pg_type, &format!("{micros} microseconds after 2000-01-01"), "Timestamp")
        }),
    }
}

fn outside_arrow_range(pg_type: &str, value: &str, arrow_type: &str) -> ConnectorError {
    ConnectorError::InvalidRequest(format!(
        "{pg_type} value {value} is outside the Arrow {arrow_type} range; \
         cast it to text in the query, e.g. <expression>::text"
    ))
}

/// TIME as microseconds since midnight. sqlx's `NaiveTime` decoder wraps
/// PostgreSQL's `24:00:00` to `00:00:00`, so the raw value is kept instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgTimeMicros(i64);

/// TIMETZ as microseconds since midnight plus the UTC offset (east positive),
/// kept raw for the same reason as [`PgTimeMicros`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PgTimeTzMicros {
    micros: i64,
    utc_offset_secs: i32,
}

impl Type<Postgres> for PgTimeMicros {
    fn type_info() -> PgTypeInfo {
        <NaiveTime as Type<Postgres>>::type_info()
    }
}

impl Type<Postgres> for PgTimeTzMicros {
    fn type_info() -> PgTypeInfo {
        <PgTimeTz<NaiveTime, FixedOffset> as Type<Postgres>>::type_info()
    }
}

// In the text format chrono rejects 24:00:00 instead of wrapping it, so
// delegating to sqlx there cannot silently change the value.
impl<'r> Decode<'r, Postgres> for PgTimeMicros {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(match value.format() {
            PgValueFormat::Binary => Self(<i64 as Decode<Postgres>>::decode(value)?),
            PgValueFormat::Text => Self(time_to_micros(<NaiveTime as Decode<Postgres>>::decode(value)?)),
        })
    }
}

impl<'r> Decode<'r, Postgres> for PgTimeTzMicros {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(match value.format() {
            PgValueFormat::Binary => {
                let bytes = value.as_bytes()?;
                let (Some(micros), Some(zone)) = (bytes.get(..8), bytes.get(8..12)) else {
                    return Err(format!("TIMETZ value has {} bytes, expected 12", bytes.len()).into());
                };
                // PostgreSQL sends the zone as seconds west of UTC.
                let zone = i32::from_be_bytes(zone.try_into()?);
                Self {
                    micros: i64::from_be_bytes(micros.try_into()?),
                    utc_offset_secs: zone.checked_neg().ok_or("TIMETZ zone out of range")?,
                }
            },
            PgValueFormat::Text => {
                let value = <PgTimeTz<NaiveTime, FixedOffset> as Decode<Postgres>>::decode(value)?;
                Self {
                    micros: time_to_micros(value.time),
                    utc_offset_secs: value.offset.local_minus_utc(),
                }
            },
        })
    }
}

impl ToArrow for PgTimeMicros {
    fn data_type() -> DataType {
        DataType::Time64(TimeUnit::Microsecond)
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let micros: Vec<Option<i64>> = values
            .into_iter()
            .map(|v| v.map(time64_micros).transpose())
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(Time64MicrosecondArray::from(micros)))
    }
}

/// Arrow's Time64 excludes 24:00:00, which PostgreSQL's TIME allows.
fn time64_micros(time: PgTimeMicros) -> Result<i64, ConnectorError> {
    if (0..MICROS_PER_DAY).contains(&time.0) {
        Ok(time.0)
    } else {
        Err(outside_arrow_range("TIME", &format_time_of_day(time.0), "Time64"))
    }
}

impl ToArrow for PgInterval {
    fn data_type() -> DataType {
        DataType::Interval(IntervalUnit::MonthDayNano)
    }

    fn to_array(values: Vec<Option<Self>>) -> Result<ArrayRef, ConnectorError> {
        let intervals: Vec<Option<IntervalMonthDayNano>> = values
            .into_iter()
            .map(|v| v.map(interval_to_month_day_nano).transpose())
            .collect::<Result<_, _>>()?;
        Ok(Arc::new(IntervalMonthDayNanoArray::from(intervals)))
    }
}

fn time_to_micros(t: NaiveTime) -> i64 {
    t.num_seconds_from_midnight() as i64 * 1_000_000 + t.nanosecond() as i64 / 1_000
}

fn interval_to_month_day_nano(interval: PgInterval) -> Result<IntervalMonthDayNano, ConnectorError> {
    let nanos = interval.microseconds.checked_mul(1_000).ok_or_else(|| {
        outside_arrow_range(
            "INTERVAL",
            &format!("with a time part of {} microseconds", interval.microseconds),
            "Interval",
        )
    })?;
    Ok(IntervalMonthDayNano::new(interval.months, interval.days, nanos))
}

/// Format a "char" byte like PostgreSQL's `charout`: empty for 0, octal escape for high-bit bytes.
fn format_char(value: &i8) -> String {
    let byte = *value as u8;
    match byte {
        0 => String::new(),
        0x01..=0x7f => char::from(byte).to_string(),
        _ => format!("\\{byte:03o}"),
    }
}

/// Format microseconds since midnight like PostgreSQL, e.g. `12:34:56.5` or `24:00:00`.
fn format_time_of_day(micros: i64) -> String {
    let (seconds, fraction) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
    let mut out = format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if fraction != 0 {
        let fraction = format!("{fraction:06}");
        out.push('.');
        out.push_str(fraction.trim_end_matches('0'));
    }
    out
}

/// Format a TIMETZ like PostgreSQL's text output, e.g. `12:34:56.5+05:30`.
fn format_timetz(value: &PgTimeTzMicros) -> String {
    let mut out = format_time_of_day(value.micros);
    let offset = value.utc_offset_secs;
    let sign = if offset < 0 { '-' } else { '+' };
    let offset = offset.unsigned_abs();
    let (hours, minutes, seconds) = (offset / 3600, offset / 60 % 60, offset % 60);
    out.push_str(&format!("{sign}{hours:02}"));
    if minutes != 0 || seconds != 0 {
        out.push_str(&format!(":{minutes:02}"));
    }
    if seconds != 0 {
        out.push_str(&format!(":{seconds:02}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn builtin_arrow_type(name: &str) -> Option<DataType> {
        PgScalar::from_builtin_name(name).map(PgScalar::arrow_type)
    }

    fn extension_arrow_type(name: &str) -> Option<DataType> {
        extension_type(name).and_then(|ty| ty.arrow_type())
    }

    #[test]
    fn test_scalar_arrow_types() {
        let cases = [
            ("BOOL", DataType::Boolean),
            ("INT2", DataType::Int16),
            ("SMALLINT", DataType::Int16),
            ("SMALLSERIAL", DataType::Int16),
            ("INT4", DataType::Int32),
            ("INT", DataType::Int32),
            ("INTEGER", DataType::Int32),
            ("SERIAL", DataType::Int32),
            ("INT8", DataType::Int64),
            ("BIGINT", DataType::Int64),
            ("BIGSERIAL", DataType::Int64),
            ("FLOAT4", DataType::Float32),
            ("REAL", DataType::Float32),
            ("FLOAT8", DataType::Float64),
            ("DOUBLE PRECISION", DataType::Float64),
            ("BYTEA", DataType::Binary),
            ("TEXT", DataType::Utf8),
            ("CHAR", DataType::Utf8),
            ("\"CHAR\"", DataType::Utf8),
            ("TIMESTAMP", DataType::Timestamp(TimeUnit::Microsecond, None)),
            (
                "TIMESTAMPTZ",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            ("DATE", DataType::Date32),
            ("TIME", DataType::Time64(TimeUnit::Microsecond)),
            ("TIMETZ", DataType::Utf8),
            ("INTERVAL", DataType::Interval(IntervalUnit::MonthDayNano)),
            ("UUID", DataType::Utf8),
            ("JSON", DataType::Utf8),
            ("JSONB", DataType::Utf8),
            ("NUMERIC", DataType::Utf8),
        ];
        for (name, expected) in cases {
            assert_eq!(builtin_arrow_type(name), Some(expected), "{name}");
        }
    }

    #[test]
    fn test_text_types() {
        for name in ["TEXT", "VARCHAR", "CHAR", "NAME", "UNKNOWN"] {
            assert_eq!(PgScalar::from_builtin_name(name), Some(PgScalar::Text), "{name}");
        }
        assert_eq!(extension_type("citext"), Some(PgColumnType::Scalar(PgScalar::Text)));
    }

    #[test]
    fn test_single_byte_char_is_not_bpchar() {
        assert_eq!(PgScalar::from_builtin_name("\"CHAR\""), Some(PgScalar::Char));
        assert_eq!(PgScalar::from_builtin_name("CHAR"), Some(PgScalar::Text));
    }

    #[test]
    fn test_extension_names_are_not_builtin() {
        for name in ["citext", "vector", "halfvec", "sparsevec"] {
            assert_eq!(PgScalar::from_builtin_name(name), None, "{name}");
        }
    }

    #[test]
    fn test_json_and_jsonb_are_distinct() {
        assert_eq!(PgScalar::from_builtin_name("JSON"), Some(PgScalar::Json));
        assert_eq!(PgScalar::from_builtin_name("JSONB"), Some(PgScalar::Jsonb));
    }

    #[test]
    fn test_jsonb_binary_payload() {
        assert_eq!(jsonb_binary_payload(b"\x01{\"a\":1}").unwrap(), b"{\"a\":1}");
        assert!(jsonb_binary_payload(b"\x02{}").is_err());
        assert!(jsonb_binary_payload(b"").is_err());
    }

    fn numeric_bytes(weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend((digits.len() as u16).to_be_bytes());
        bytes.extend(weight.to_be_bytes());
        bytes.extend(sign.to_be_bytes());
        bytes.extend(dscale.to_be_bytes());
        for digit in digits {
            bytes.extend(digit.to_be_bytes());
        }
        bytes
    }

    #[test]
    fn test_format_numeric() {
        let check = |weight, sign, dscale, digits: &[u16], expected: &str| {
            let bytes = numeric_bytes(weight, sign, dscale, digits);
            assert_eq!(format_numeric(&bytes).unwrap(), expected);
        };
        check(0, NUMERIC_POS, 0, &[], "0");
        check(0, NUMERIC_POS, 2, &[], "0.00");
        check(0, NUMERIC_POS, 2, &[1, 5000], "1.50");
        check(-1, NUMERIC_POS, 1, &[5000], "0.5");
        check(1, NUMERIC_NEG, 4, &[1, 2345, 6789], "-12345.6789");
        check(2, NUMERIC_POS, 0, &[1234, 5000], "123450000000");
        check(7, NUMERIC_POS, 0, &[100], "1000000000000000000000000000000");
        check(-6, NUMERIC_POS, 24, &[1], "0.000000000000000000000001");
        check(0, NUMERIC_NAN, 0, &[], "NaN");
        check(0, NUMERIC_PINF, 0, &[], "Infinity");
        check(0, NUMERIC_NINF, 0, &[], "-Infinity");
    }

    #[test]
    fn test_format_numeric_rejects_malformed_values() {
        assert!(format_numeric(&[0; 7]).is_err());
        assert!(format_numeric(&numeric_bytes(0, 0x8000, 0, &[1])).is_err());
        assert!(format_numeric(&numeric_bytes(0, NUMERIC_POS, 0, &[10_000])).is_err());
        let mut truncated = numeric_bytes(0, NUMERIC_POS, 0, &[1, 2]);
        truncated.pop();
        assert!(format_numeric(&truncated).is_err());
    }

    #[test]
    fn test_format_char() {
        assert_eq!(format_char(&0), "");
        assert_eq!(format_char(&(b'a' as i8)), "a");
        assert_eq!(format_char(&(0x80_u8 as i8)), "\\200");
        assert_eq!(format_char(&-1), "\\377");
    }

    #[test]
    fn test_pgvector_types() {
        assert_eq!(extension_arrow_type("vector"), Some(pgvector::list_type()));
        assert_eq!(extension_arrow_type("halfvec"), Some(pgvector::list_type()));
        assert_eq!(extension_arrow_type("sparsevec"), Some(DataType::Utf8));
    }

    #[test]
    fn test_pgvector_types_schema_qualified() {
        for name in [
            "public.vector",
            "ext.halfvec",
            "\"my schema\".vector",
            "\"My.Schema\".halfvec",
        ] {
            assert_eq!(
                extension_arrow_type(unqualified_type_name(name)),
                Some(pgvector::list_type()),
                "{name}"
            );
        }
    }

    const USER_OID: u32 = FIRST_NORMAL_OBJECT_ID;

    fn enum_kind() -> PgTypeKind {
        PgTypeKind::Enum(Arc::from(vec!["ab".to_string()]))
    }

    #[test]
    fn test_classify_builtin_by_name() {
        assert_eq!(
            classify(23, "INT4", &PgTypeKind::Simple),
            PgColumnType::Scalar(PgScalar::Int32)
        );
        assert_eq!(
            classify(18, "\"CHAR\"", &PgTypeKind::Simple),
            PgColumnType::Scalar(PgScalar::Char)
        );
        assert_eq!(
            classify(FIRST_NORMAL_OBJECT_ID - 1, "FLOAT8", &PgTypeKind::Simple),
            PgColumnType::Scalar(PgScalar::Float64)
        );
    }

    #[test]
    fn test_classify_user_type_named_like_builtin() {
        for name in ["dch_e2e.\"INT4\"", "\"INT4\"", "INT4", "FLOAT8", "BOOL"] {
            assert_eq!(
                classify(USER_OID, name, &enum_kind()),
                PgColumnType::Scalar(PgScalar::Text),
                "{name}"
            );
            assert_eq!(
                classify(USER_OID, name, &PgTypeKind::Simple),
                PgColumnType::Unsupported,
                "{name}"
            );
        }
    }

    #[test]
    fn test_classify_extension_types() {
        let cases = [
            ("citext", PgColumnType::Scalar(PgScalar::Text)),
            ("public.citext", PgColumnType::Scalar(PgScalar::Text)),
            ("vector", PgColumnType::Vector),
            ("ext.halfvec", PgColumnType::Halfvec),
            ("\"my schema\".sparsevec", PgColumnType::Sparsevec),
        ];
        for (name, expected) in cases {
            assert_eq!(classify(USER_OID, name, &PgTypeKind::Simple), expected, "{name}");
        }
    }

    #[test]
    fn test_classify_extension_names_need_user_oid_and_simple_kind() {
        assert_eq!(classify(23, "vector", &PgTypeKind::Simple), PgColumnType::Unsupported);
        assert_eq!(
            classify(USER_OID, "citext", &PgTypeKind::Pseudo),
            PgColumnType::Unsupported
        );
        assert_eq!(
            classify(USER_OID, "vector", &enum_kind()),
            PgColumnType::Scalar(PgScalar::Text)
        );
    }

    #[test]
    fn test_classify_unknown_types_are_unsupported() {
        assert_eq!(classify(869, "INET", &PgTypeKind::Simple), PgColumnType::Unsupported);
        assert_eq!(classify(2249, "RECORD", &PgTypeKind::Pseudo), PgColumnType::Unsupported);
        assert_eq!(
            classify(USER_OID, "xml_like", &PgTypeKind::Simple),
            PgColumnType::Unsupported
        );
    }

    #[test]
    fn test_unresolved_types_are_unsupported() {
        assert_eq!(resolve(&PgTypeInfo::with_name("INT4")), PgColumnType::Unsupported);
        assert_eq!(
            resolve(&PgTypeInfo::with_oid(sqlx::postgres::types::Oid(869))),
            PgColumnType::Unsupported
        );
    }

    #[test]
    fn test_list_arrow_type() {
        assert_eq!(
            PgColumnType::List(PgScalar::Timestamptz).arrow_type(),
            Some(DataType::List(Arc::new(Field::new_list_field(
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true
            ))))
        );
    }

    #[test]
    fn test_unqualified_type_name() {
        assert_eq!(unqualified_type_name("INT4"), "INT4");
        assert_eq!(unqualified_type_name("DOUBLE PRECISION"), "DOUBLE PRECISION");
        assert_eq!(unqualified_type_name("vector"), "vector");
        assert_eq!(unqualified_type_name("public.vector"), "vector");
        assert_eq!(unqualified_type_name("\"my schema\".vector"), "vector");
    }

    #[test]
    fn test_list_offsets() {
        let offsets = list_offsets(vec![2, 0, 3], "xs").unwrap();
        assert_eq!(offsets.as_ref(), &[0, 2, 2, 5]);
        assert_eq!(list_offsets(vec![], "xs").unwrap().as_ref(), &[0]);
        assert_eq!(
            list_offsets(vec![i32::MAX as usize], "xs").unwrap().as_ref(),
            &[0, i32::MAX]
        );
    }

    #[test]
    fn test_list_offsets_overflow_is_an_error() {
        let err = list_offsets(vec![i32::MAX as usize, 1], "xs").unwrap_err();
        assert!(
            matches!(&err, ConnectorError::InvalidRequest(msg) if msg.starts_with("array column \"xs\" has more than 2147483647 elements")),
            "{err:?}"
        );
    }

    #[test]
    fn test_to_array_matches_data_type() {
        fn check<T: ToArrow>() {
            assert_eq!(T::to_array(vec![None]).unwrap().data_type(), &T::data_type());
        }
        for scalar in [
            PgScalar::Bool,
            PgScalar::Int16,
            PgScalar::Int32,
            PgScalar::Int64,
            PgScalar::Float32,
            PgScalar::Float64,
            PgScalar::Bytea,
            PgScalar::Text,
            PgScalar::Char,
            PgScalar::Timestamp,
            PgScalar::Timestamptz,
            PgScalar::Date,
            PgScalar::Time,
            PgScalar::Timetz,
            PgScalar::Interval,
            PgScalar::Uuid,
            PgScalar::Json,
            PgScalar::Jsonb,
            PgScalar::Numeric,
        ] {
            with_rust_type!(scalar, check());
        }
    }

    #[test]
    fn test_interval_to_month_day_nano() {
        let interval = PgInterval {
            months: 14,
            days: 3,
            microseconds: 14_706_789_000,
        };
        assert_eq!(
            interval_to_month_day_nano(interval).unwrap(),
            IntervalMonthDayNano::new(14, 3, 14_706_789_000_000)
        );

        let negative = PgInterval {
            months: 0,
            days: -1,
            microseconds: -1_000_000,
        };
        assert_eq!(
            interval_to_month_day_nano(negative).unwrap(),
            IntervalMonthDayNano::new(0, -1, -1_000_000_000)
        );
    }

    #[test]
    fn test_interval_overflow_is_an_error() {
        for microseconds in [i64::MAX, i64::MIN] {
            let interval = PgInterval {
                months: 0,
                days: 0,
                microseconds,
            };
            assert_outside_range(
                interval_to_month_day_nano(interval),
                &format!(
                    "INTERVAL value with a time part of {microseconds} microseconds is outside the Arrow Interval range"
                ),
            );
        }
    }

    #[test]
    fn test_format_timetz() {
        let timetz = |h: i64, m: i64, s: i64, micro: i64, utc_offset_secs| PgTimeTzMicros {
            micros: ((h * 60 + m) * 60 + s) * 1_000_000 + micro,
            utc_offset_secs,
        };
        assert_eq!(
            format_timetz(&timetz(12, 34, 56, 123_456, 8 * 3600)),
            "12:34:56.123456+08"
        );
        assert_eq!(
            format_timetz(&timetz(23, 59, 59, 0, -(5 * 3600 + 1800))),
            "23:59:59-05:30"
        );
        assert_eq!(format_timetz(&timetz(0, 0, 0, 500_000, 0)), "00:00:00.5+00");
        assert_eq!(format_timetz(&timetz(1, 2, 3, 0, 3600 + 60 + 1)), "01:02:03+01:01:01");
        assert_eq!(format_timetz(&timetz(24, 0, 0, 0, 0)), "24:00:00+00");
    }

    #[test]
    fn test_time_values_below_24_hours() {
        let array = PgTimeMicros::to_array(vec![
            Some(PgTimeMicros(0)),
            Some(PgTimeMicros(MICROS_PER_DAY - 1)),
            None,
        ])
        .unwrap();
        let array = array.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
        assert_eq!(
            array.iter().collect::<Vec<_>>(),
            [Some(0), Some(MICROS_PER_DAY - 1), None]
        );
    }

    #[test]
    fn test_time_24_00_is_rejected() {
        let error = PgTimeMicros::to_array(vec![Some(PgTimeMicros(MICROS_PER_DAY))]).unwrap_err();
        assert!(
            matches!(&error, ConnectorError::InvalidRequest(msg) if msg.starts_with("TIME value 24:00:00 ")),
            "{error}"
        );
    }

    fn date32_values(days: &[Option<i32>]) -> Result<Vec<Option<i32>>, ConnectorError> {
        let array = PgDateDays::to_array(days.iter().map(|d| d.map(PgDateDays)).collect())?;
        Ok(array.as_any().downcast_ref::<Date32Array>().unwrap().iter().collect())
    }

    fn timestamp_values(micros: &[Option<i64>]) -> Result<Vec<Option<i64>>, ConnectorError> {
        let array = PgTimestampMicros::to_array(micros.iter().map(|m| m.map(PgTimestampMicros)).collect())?;
        let array = array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        Ok(array.iter().collect())
    }

    fn assert_outside_range(result: Result<impl std::fmt::Debug, ConnectorError>, prefix: &str) {
        match result {
            Err(ConnectorError::InvalidRequest(msg)) => {
                assert!(msg.starts_with(prefix), "{msg}");
                assert!(msg.contains("cast it to text"), "{msg}");
            },
            other => panic!("expected InvalidRequest starting with {prefix:?}, got {other:?}"),
        }
    }

    #[test]
    fn test_pg_epoch_offsets() {
        let pg_epoch = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
        let days = pg_epoch
            .signed_duration_since(chrono::DateTime::UNIX_EPOCH.date_naive())
            .num_days();
        assert_eq!(days, i64::from(PG_EPOCH_DAYS));
        assert_eq!(
            pg_epoch.and_time(NaiveTime::MIN).and_utc().timestamp_micros(),
            PG_EPOCH_MICROS
        );
    }

    #[test]
    fn test_date32_days() {
        assert_eq!(
            date32_values(&[Some(0), Some(-PG_EPOCH_DAYS), Some(-PG_EPOCH_DAYS - 1), None]).unwrap(),
            [Some(PG_EPOCH_DAYS), Some(0), Some(-1), None]
        );
        // PostgreSQL's last date, 5874897-12-31, is far beyond chrono's range:
        // its end Julian day minus one, less the Julian day of 2000-01-01.
        let pg_max_date = 2_147_483_494 - 1 - 2_451_545;
        assert_eq!(
            date32_values(&[Some(pg_max_date)]).unwrap(),
            [Some(pg_max_date + PG_EPOCH_DAYS)]
        );
    }

    #[test]
    fn test_date_infinity_is_rejected() {
        assert_outside_range(date32_values(&[Some(i32::MAX)]), "DATE value infinity ");
        assert_outside_range(date32_values(&[Some(0), Some(i32::MIN)]), "DATE value -infinity ");
        assert_outside_range(date32_values(&[Some(i32::MAX - 1)]), "DATE value 2147483646 days ");
    }

    #[test]
    fn test_timestamp_micros() {
        assert_eq!(
            timestamp_values(&[
                Some(0),
                Some(-PG_EPOCH_MICROS),
                Some(-PG_EPOCH_MICROS - 1_000_000),
                None
            ])
            .unwrap(),
            [Some(PG_EPOCH_MICROS), Some(0), Some(-1_000_000), None]
        );
        let unix_max = i64::MAX - PG_EPOCH_MICROS;
        assert_eq!(timestamp_values(&[Some(unix_max)]).unwrap(), [Some(i64::MAX)]);
    }

    #[test]
    fn test_timestamp_out_of_range_is_rejected() {
        assert_outside_range(timestamp_values(&[Some(i64::MAX)]), "TIMESTAMP value infinity ");
        assert_outside_range(timestamp_values(&[Some(i64::MIN)]), "TIMESTAMP value -infinity ");
        // 294276-12-31, inside PostgreSQL's range but past i64 Unix microseconds.
        let pg_near_max = 9_223_371_331_200_000_000 - MICROS_PER_DAY;
        assert_outside_range(timestamp_values(&[Some(pg_near_max)]), "TIMESTAMP value ");

        let error = PgTimestamptzMicros::to_array(vec![Some(PgTimestamptzMicros(i64::MIN))]);
        assert_outside_range(error, "TIMESTAMPTZ value -infinity ");
    }

    #[test]
    fn test_time_to_micros() {
        let t = NaiveTime::from_hms_opt(0, 0, 0).unwrap();
        assert_eq!(time_to_micros(t), 0);

        let t = NaiveTime::from_hms_micro_opt(13, 45, 30, 123_456).unwrap();
        assert_eq!(time_to_micros(t), 49_530_123_456);

        let t = NaiveTime::from_hms_micro_opt(23, 59, 59, 999_999).unwrap();
        assert_eq!(time_to_micros(t), 86_399_999_999);
    }
}
