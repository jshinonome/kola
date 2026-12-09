use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use indexmap::IndexMap;
use polars::{
    datatypes::DataType as PolarsDataType,
    prelude::{AnyValue, DataFrame, LargeListArray, TimeUnit},
    series::Series,
};
use rayon::iter::ParallelIterator;
use uuid::Uuid;

use crate::errors::KolaError;

pub const K_TYPE_SIZE: [usize; 20] = [0, 1, 16, 0, 1, 2, 4, 8, 4, 8, 1, 0, 8, 4, 4, 8, 8, 4, 4, 4];

// K101 unary primitives, following jkdb/src/ipc.js. Code 0 is K::Null.
const K101_NAMES: [&str; 44] = [
    "+:", "-:", "*:", "%:", "&:", "|:", "^:", "=:", "<:", ">:", "$:", ",:", "#:", "_:", "~:", "!:",
    "?:", "@:", ".:", "0::", "1::", "2::", "avg", "last", "sum", "prd", "min", "max", "exit",
    "getenv", "abs", "sqrt", "log", "exp", "sin", "asin", "cos", "acos", "tan", "atan", "enlist",
    "var", "dev", "hopen",
];

// K102 operators, following jkdb/src/ipc.js.
const K102_NAMES: [&str; 37] = [
    ":", "+", "-", "*", "%", "&", "|", "^", "=", "<", ">", "$", ",", "#", "_", "~", "!", "?", "@",
    ".", "0:", "1:", "2:", "in", "within", "like", "bin", "ss", "insert", "wsum", "wavg", "div",
    "xexp", "setenv", "binr", "cov", "cor",
];

/// A q unary primitive (101) or binary operator (102), including projection null.
/// Generic null (0) is represented by [`K::Null`].
///
/// ```
/// use kola::types::{K, Operator};
/// let sum = K::Operator(Operator::try_from("sum").unwrap());
/// assert_eq!(sum.j6_len().unwrap(), 2);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Operator(u8, u8);

impl Operator {
    pub fn code(self) -> u8 {
        self.1
    }

    pub fn k_type(self) -> u8 {
        self.0
    }

    pub fn as_str(self) -> &'static str {
        if self.0 == 102 {
            K102_NAMES[self.1 as usize]
        } else if self.1 == 255 {
            "::"
        } else {
            K101_NAMES[self.1 as usize - 1]
        }
    }
}

impl TryFrom<u8> for Operator {
    type Error = KolaError;

    fn try_from(code: u8) -> Result<Self, Self::Error> {
        Self::try_from((101, code))
    }
}

impl TryFrom<(u8, u8)> for Operator {
    type Error = KolaError;

    fn try_from((k_type, code): (u8, u8)) -> Result<Self, Self::Error> {
        match (k_type, code) {
            (101, 1..=44 | 255) | (102, 0..=36) => Ok(Self(k_type, code)),
            (101 | 102, _) => Err(KolaError::NotSupportedKOperatorErr(code)),
            _ => Err(KolaError::NotSupportedKTypeErr(k_type)),
        }
    }
}

impl TryFrom<&str> for Operator {
    type Error = KolaError;

    fn try_from(name: &str) -> Result<Self, Self::Error> {
        if name == "::" {
            return Ok(Self(101, 255));
        }
        let name = match name {
            "and" => "&",
            "or" => "|",
            "lsq" => "!",
            "mmu" => "$",
            name => name,
        };
        let unary_code = match name {
            "flip" => Some(1),
            "neg" => Some(2),
            "first" => Some(3),
            "reciprocal" => Some(4),
            "ltime" => Some(4),
            "where" => Some(5),
            "reverse" => Some(6),
            "null" => Some(7),
            "group" => Some(8),
            "hclose" => Some(10),
            "string" => Some(11),
            "count" => Some(13),
            "floor" => Some(14),
            "not" => Some(15),
            "hdel" => Some(15),
            "key" => Some(16),
            "inv" => Some(16),
            "distinct" => Some(17),
            "type" => Some(18),
            "value" => Some(19),
            "get" => Some(19),
            "read0" => Some(20),
            "read1" => Some(21),
            _ => None,
        };
        if let Some(code) = unary_code {
            return Ok(Self(101, code));
        }
        K101_NAMES
            .iter()
            .position(|&candidate| candidate == name)
            .map(|index| Self(101, index as u8 + 1))
            .or_else(|| {
                K102_NAMES
                    .iter()
                    .position(|&candidate| candidate == name)
                    .map(|index| Self(102, index as u8))
            })
            .ok_or_else(|| KolaError::NotAbleToSerializeErr(format!("K101/K102 operator {name}")))
    }
}

#[repr(u8)]
pub enum MsgType {
    Async = 0,
    Sync = 1,
    Response = 2,
}

/// Maximum depth of an IPC value, including its outermost value.
pub const MAX_IPC_NESTING: usize = 64;

#[derive(Debug, PartialEq)]
pub enum K {
    Boolean(bool),
    Guid(Uuid),
    U8(u8),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Char(u8),
    Symbol(String),
    String(String),
    /// Raw bytes carried in a q character vector.
    Bytes(Vec<u8>),
    DateTime(DateTime<Utc>),   // datetime, timestamp
    Date(NaiveDate),           // date
    Time(NaiveTime),           // time, minute, second
    Duration(Duration),        // timespan
    MixedList(Vec<K>),         // mixed list
    Series(Series),            // list, dictionaries
    DataFrame(DataFrame),      // table and keyed table
    Dict(IndexMap<String, K>), // dict, symbols -> atom or list
    Operator(Operator),        // K101/K102 primitive
    Null,
}

impl K {
    pub fn j6_len(&self) -> Result<usize, KolaError> {
        // k type + value
        match self {
            K::Boolean(_) => Ok(2),
            K::Guid(_) => Ok(17),
            K::U8(_) => Ok(2),
            K::I16(_) => Ok(3),
            K::I32(_) => Ok(5),
            K::I64(_) => Ok(9),
            K::F32(_) => Ok(5),
            K::F64(_) => Ok(9),
            K::Char(_) => Ok(2),
            K::Symbol(k) => Ok(k.len() + 2),
            K::String(k) => Ok(k.len() + 6),
            K::Bytes(k) => Ok(k.len() + 6),
            K::DateTime(_) => Ok(9),
            K::Date(_) => Ok(5),
            K::Time(_) => Ok(5),
            K::Duration(_) => Ok(9),
            K::MixedList(l) => l.iter().try_fold(6, |len, k| Ok(len + k.j6_len()?)),
            K::Series(series) => get_series_len(series),
            K::DataFrame(df) => {
                // 98 0 99 + symbol list(6) + values(6)
                let mut length: usize = 15;
                for column in df.columns().iter() {
                    length += column.name().len() + 1;
                    length += get_series_len(column.as_materialized_series())?
                }
                Ok(length)
            }
            K::Null | K::Operator(_) => Ok(2),
            K::Dict(dict) => {
                let mut length = 13;
                for (k, v) in dict.iter() {
                    length += k.len() + 1;
                    length += v.j6_len()?;
                }
                Ok(length)
            }
        }
    }

    pub fn from_any_value(a: AnyValue) -> K {
        match a {
            AnyValue::Boolean(b) => K::Boolean(b),
            AnyValue::String(s) => K::String(s.to_owned()),
            AnyValue::UInt8(v) => K::U8(v),
            AnyValue::Int16(v) => K::I16(v),
            AnyValue::Int32(v) => K::I32(v),
            AnyValue::Int64(v) => K::I64(v),
            AnyValue::Float32(v) => K::F32(v),
            AnyValue::Float64(v) => K::F64(v),
            AnyValue::Date(v) => K::Date(NaiveDate::from_num_days_from_ce_opt(v + 719163).unwrap()),
            AnyValue::Datetime(v, TimeUnit::Milliseconds, _) => {
                K::DateTime(DateTime::from_timestamp_nanos(v * 1000000))
            }
            AnyValue::Datetime(v, TimeUnit::Nanoseconds, _) => {
                K::DateTime(DateTime::from_timestamp_nanos(v))
            }
            AnyValue::Duration(v, TimeUnit::Nanoseconds) => K::Duration(Duration::nanoseconds(v)),
            AnyValue::Time(v) => K::Time(
                NaiveTime::from_num_seconds_from_midnight_opt(
                    (v / 1000000000) as u32,
                    (v % 1000000000) as u32,
                )
                .unwrap(),
            ),
            AnyValue::Categorical(i, g) => {
                let sym = g.cat_to_str(i).unwrap_or("");
                K::Symbol(sym.to_owned())
            }
            AnyValue::List(s) => K::Series(s),
            AnyValue::StringOwned(s) => K::String(s.to_string()),
            _ => K::Null,
        }
    }

    pub fn get_j_type_code(&self) -> i16 {
        match self {
            K::Series(s) => match s.dtype() {
                PolarsDataType::Boolean => 1,
                PolarsDataType::UInt8 => 2,
                PolarsDataType::Int16 => 3,
                PolarsDataType::Int32 => 4,
                PolarsDataType::Int64 => 5,
                PolarsDataType::Date => 6,
                PolarsDataType::Time => 7,
                PolarsDataType::Datetime(TimeUnit::Milliseconds, _) => 8,
                PolarsDataType::Datetime(TimeUnit::Nanoseconds, _) => 9,
                PolarsDataType::Duration(_) => 10,
                PolarsDataType::Float32 => 11,
                PolarsDataType::Float64 => 12,
                PolarsDataType::String => 13,
                PolarsDataType::Categorical(_, _) => 14,
                _ => 15,
            },
            K::Boolean(_) => -1,
            K::U8(_) => -2,
            K::I16(_) => -3,
            K::I32(_) => -4,
            K::I64(_) => -5,
            K::Date(_) => -6,
            K::Time(_) => -7,
            K::DateTime(_) => -9,
            K::Duration(_) => -10,
            K::F32(_) => -11,
            K::F64(_) => -12,
            K::String(_) | K::Bytes(_) => -13,
            K::Symbol(_) => -14,
            K::MixedList(_) => 90,
            K::Dict(_) => 91,
            K::DataFrame(_) => 92,
            K::Null => 0,
            _ => 100,
        }
    }
}

impl TryFrom<K> for Series {
    type Error = KolaError;

    fn try_from(other: K) -> Result<Self, Self::Error> {
        match other {
            K::Series(series) => Ok(series),
            k => Err(KolaError::Err(format!("Not Series - {k:?}"))),
        }
    }
}

impl TryFrom<K> for DataFrame {
    type Error = KolaError;

    fn try_from(other: K) -> Result<Self, Self::Error> {
        match other {
            K::DataFrame(df) => Ok(df),
            k => Err(KolaError::Err(format!("Not DataFrame - {k:?}"))),
        }
    }
}

pub(crate) fn get_series_len(series: &Series) -> Result<usize, KolaError> {
    let length = series.len();
    let data_type = series.dtype();
    match data_type {
        PolarsDataType::Null => Ok(length * 2 + 6),
        PolarsDataType::Boolean => Ok(length + 6),
        PolarsDataType::Int16 => Ok(length * 2 + 6),
        PolarsDataType::Int32 => Ok(length * 4 + 6),
        PolarsDataType::Int64 => Ok(length * 8 + 6),
        PolarsDataType::UInt8 => Ok(length + 6),
        PolarsDataType::UInt16 => Ok(length * 4 + 6),
        PolarsDataType::UInt32 => Ok(length * 8 + 6),
        PolarsDataType::Float32 => Ok(length * 4 + 6),
        PolarsDataType::Float64 => Ok(length * 8 + 6),
        // to k datetime
        PolarsDataType::Datetime(_, _) => Ok(length * 8 + 6),
        PolarsDataType::Date => Ok(length * 4 + 6),
        // to time
        PolarsDataType::Time => Ok(length * 4 + 6),
        // to timespan
        PolarsDataType::Duration(_) => Ok(length * 8 + 6),
        // to string
        PolarsDataType::String => {
            let ptr = series.to_physical_repr();
            let array = ptr.str().unwrap();
            let str_size: usize = if length >= 4096 {
                array.par_iter().map(|s| s.unwrap_or("").len()).sum()
            } else {
                array.iter().map(|s| s.unwrap_or("").len()).sum()
            };
            Ok(str_size + 6 * length + 6)
        }
        PolarsDataType::List(data_type) => {
            let values_length: usize = series
                .chunks()
                .iter()
                .map(|array| {
                    let offsets = array
                        .as_any()
                        .downcast_ref::<LargeListArray>()
                        .unwrap()
                        .offsets();
                    (offsets.last() - offsets.first()) as usize
                })
                .sum();
            match data_type.as_ref() {
                PolarsDataType::Boolean => Ok(values_length + 6 * length + 6),
                PolarsDataType::UInt8 => Ok(values_length + 6 * length + 6),
                PolarsDataType::Int16 => Ok(2 * values_length + 6 * length + 6),
                PolarsDataType::Int32 => Ok(4 * values_length + 6 * length + 6),
                PolarsDataType::Int64 => Ok(8 * values_length + 6 * length + 6),
                PolarsDataType::Float32 => Ok(4 * values_length + 6 * length + 6),
                PolarsDataType::Float64 => Ok(8 * values_length + 6 * length + 6),
                _ => Err(KolaError::NotSupportedSeriesTypeErr(
                    data_type.as_ref().clone(),
                )),
            }
        }
        PolarsDataType::Array(data_type, size) => match data_type.as_ref() {
            PolarsDataType::Boolean => Ok((size + 6) * length + 6),
            PolarsDataType::UInt8 => Ok((size + 6) * length + 6),
            PolarsDataType::Int16 => Ok((2 * size + 6) * length + 6),
            PolarsDataType::Int32 => Ok((4 * size + 6) * length + 6),
            PolarsDataType::Int64 => Ok((8 * size + 6) * length + 6),
            PolarsDataType::Float32 => Ok((4 * size + 6) * length + 6),
            PolarsDataType::Float64 => Ok((8 * size + 6) * length + 6),
            _ => Err(KolaError::NotSupportedSeriesTypeErr(
                data_type.as_ref().clone(),
            )),
        },
        PolarsDataType::Binary => {
            let array = series.binary().unwrap();
            let is_16_fixed_binary = array.iter().all(|v| v.is_none_or(|v| 16 == v.len()));
            if is_16_fixed_binary {
                Ok(16 * length + 6)
            } else {
                Err(KolaError::Err(
                    "Only support 16 fixed size binary as guid".to_string(),
                ))
            }
        }
        // to symbol
        PolarsDataType::Categorical(_, _) => {
            let cat = series.cat32().unwrap();
            let mut length: usize = 6;
            for s in cat.iter_str() {
                length += s.unwrap_or("").len() + 1;
            }
            Ok(length)
        }
        _ => Err(KolaError::NotSupportedSeriesTypeErr(data_type.clone())),
    }
}
