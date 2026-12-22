use crate::error::PyKolaError::{self, PythonErr};
use chrono::{NaiveDate, Timelike};
use indexmap::IndexMap;
use kola::connector::{Connector, DEFAULT_MAX_MESSAGE_BYTES};
use kola::types::{MsgType, Operator, K, MAX_IPC_NESTING};
use pyo3::exceptions::PyValueError;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateTime, PyDelta, PyDict, PyFloat, PyInt, PyList, PyString, PyTime,
    PyTuple,
};
use pyo3::{intern, prelude::*, IntoPyObjectExt};
use pyo3_polars::{PyDataFrame, PySeries};

#[pyclass]
pub struct KolaConnector {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub enable_tls: bool,
    q: Connector,
}

impl KolaConnector {
    pub(crate) fn new(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        enable_tls: bool,
        timeout: u64,
        version: u8,
    ) -> Self {
        KolaConnector {
            host: host.to_string(),
            port,
            user: user.to_string(),
            password: password.to_string(),
            enable_tls,
            q: Connector::new(host, port, user, password, enable_tls, timeout, version),
        }
    }

    fn execute(
        &mut self,
        py: Python,
        expr: &str,
        args: Bound<PyTuple>,
        as_symbol: bool,
    ) -> PyResult<Py<PyAny>> {
        let args = cast_to_k_vec(args)?;
        let k = py.detach(move || {
            if as_symbol {
                self.q.execute_symbol(expr, &args)
            } else {
                self.q.execute(expr, &args)
            }
        });
        let k = match k {
            Ok(k) => k,
            Err(e) => return Err(PyKolaError::from(e).into()),
        };
        cast_k_to_py(py, k)
    }

    fn execute_async(
        &mut self,
        py: Python,
        expr: &str,
        args: Bound<PyTuple>,
        as_symbol: bool,
    ) -> PyResult<()> {
        let args = cast_to_k_vec(args)?;
        py.detach(move || {
            if as_symbol {
                self.q.execute_async_symbol(expr, &args)
            } else {
                self.q.execute_async(expr, &args)
            }
        })
        .map_err(|err| PyKolaError::from(err).into())
    }
}

fn cast_k_to_py(py: Python, k: K) -> PyResult<Py<PyAny>> {
    match k {
        K::Boolean(k) => k.into_py_any(py),
        K::Guid(k) => k.to_string().into_py_any(py),
        K::U8(k) => k.into_py_any(py),
        K::I16(k) => k.into_py_any(py),
        K::I32(k) => k.into_py_any(py),
        K::I64(k) => k.into_py_any(py),
        K::F32(k) => k.into_py_any(py),
        K::F64(k) => k.into_py_any(py),
        K::Char(k) => (k as char).into_py_any(py),
        K::Symbol(k) => k.into_py_any(py),
        K::String(k) => k.into_py_any(py),
        K::Bytes(bytes) => Ok(PyBytes::new(py, &bytes).into_any().unbind()),
        K::DateTime(k) => k.into_py_any(py),
        K::Date(k) => {
            const MIN_DATE: NaiveDate = NaiveDate::from_ymd_opt(1, 1, 1).unwrap();
            const MAX_DATE: NaiveDate = NaiveDate::from_ymd_opt(9999, 12, 31).unwrap();
            k.clamp(MIN_DATE, MAX_DATE).into_py_any(py)
        }
        K::Time(k) => {
            let time = PyTime::new(
                py,
                k.hour() as u8,
                k.minute() as u8,
                k.second() as u8,
                k.nanosecond() / 1000,
                None,
            )?;
            time.into_py_any(py)
        }
        K::Duration(k) => k.into_py_any(py),
        K::MixedList(l) => {
            let py_objects = l
                .into_iter()
                .map(|k| cast_k_to_py(py, k))
                .collect::<PyResult<Vec<Py<PyAny>>>>()?;
            PyTuple::new(py, py_objects)?.into_py_any(py)
        }
        K::Series(k) => PySeries(k).into_py_any(py),
        K::DataFrame(k) => PyDataFrame(k).into_py_any(py),
        K::Null => ().into_py_any(py),
        K::Operator(operator) => Ok(py
            .import("kola.operator")?
            .getattr("Operator")?
            .call1((operator.as_str(),))?
            .unbind()),
        K::Dict(dict) => {
            let py_dict = PyDict::new(py);
            for (k, v) in dict.into_iter() {
                py_dict.set_item(k, cast_k_to_py(py, v)?)?;
            }
            Ok(py_dict.into())
        }
    }
}

#[pymethods]
impl KolaConnector {
    #[new]
    #[pyo3(signature = (host, port, user, password, enable_tls, timeout, version, max_message_bytes = DEFAULT_MAX_MESSAGE_BYTES))]
    pub fn __init__(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        enable_tls: bool,
        timeout: u64,
        version: u8,
        max_message_bytes: usize,
    ) -> PyResult<Self> {
        if max_message_bytes < 9 {
            return Err(PyValueError::new_err(
                "max_message_bytes must be at least 9",
            ));
        }
        let mut connector =
            KolaConnector::new(host, port, user, password, enable_tls, timeout, version);
        connector.q.max_message_bytes = max_message_bytes;
        Ok(connector)
    }

    pub fn connect(&mut self, py: Python) -> Result<(), PyKolaError> {
        py.detach(|| match self.q.connect() {
            Ok(_) => Ok(()),
            Err(e) => Err(PyKolaError::from(e)),
        })
    }

    pub fn shutdown(&mut self, py: Python) -> Result<(), PyKolaError> {
        py.detach(|| match self.q.shutdown() {
            Ok(_) => Ok(()),
            Err(e) => Err(PyKolaError::from(e)),
        })
    }

    #[pyo3(signature = (expr, *args, as_symbol = false))]
    pub fn sync(
        &mut self,
        py: Python,
        expr: &str,
        args: Bound<PyTuple>,
        as_symbol: bool,
    ) -> PyResult<Py<PyAny>> {
        self.execute(py, expr, args, as_symbol)
    }

    #[pyo3(signature = (expr, *args, as_symbol = false))]
    pub fn asyn(
        &mut self,
        py: Python,
        expr: &str,
        args: Bound<PyTuple>,
        as_symbol: bool,
    ) -> PyResult<()> {
        self.execute_async(py, expr, args, as_symbol)
    }

    pub fn receive(&mut self, py: Python) -> PyResult<Py<PyAny>> {
        let k = py.detach(move || self.q.receive().map_err(PyKolaError::from));
        cast_k_to_py(py, k?)
    }
}

fn cast_to_k_vec(tuple: Bound<PyTuple>) -> PyResult<Vec<K>> {
    tuple.into_iter().map(cast_to_k).collect()
}

fn cast_to_k(any: Bound<PyAny>) -> PyResult<K> {
    cast_value(any, &mut Vec::new())
}

fn cast_container(
    any: &Bound<PyAny>,
    ancestors: &mut Vec<*mut pyo3::ffi::PyObject>,
    convert: impl FnOnce(&mut Vec<*mut pyo3::ffi::PyObject>) -> PyResult<K>,
) -> PyResult<K> {
    let ptr = any.as_ptr();
    if ancestors.contains(&ptr) {
        return Err(PyValueError::new_err(
            "Cyclic Python containers cannot be serialized",
        ));
    }
    ancestors.push(ptr);
    let result = convert(ancestors);
    ancestors.pop();
    result
}

fn cast_value(any: Bound<PyAny>, ancestors: &mut Vec<*mut pyo3::ffi::PyObject>) -> PyResult<K> {
    if ancestors.len() >= MAX_IPC_NESTING {
        return Err(PyValueError::new_err(
            "Python value is nested too deeply for IPC",
        ));
    }
    if any.is_instance_of::<PyBool>() {
        Ok(K::Boolean(any.extract::<bool>()?))
        // TODO: this heap allocs on failure
    } else if any.is_instance_of::<PyInt>() {
        match any.extract::<i64>() {
            Ok(v) => Ok(K::I64(v)),
            Err(e) => Err(e),
        }
    } else if any.is_instance_of::<PyFloat>() {
        Ok(K::F64(any.extract::<f64>()?))
    } else if any.is_instance_of::<PyString>() {
        let value = any.extract::<&str>()?;
        Ok(K::Symbol(value.to_string()))
    } else if any.is_instance_of::<PyBytes>() {
        let value = any.cast::<PyBytes>()?;
        Ok(K::Bytes(value.as_bytes().to_vec()))
    } else if any.hasattr(intern!(any.py(), "_s"))? {
        let series = any.extract::<PySeries>()?.into();
        Ok(K::Series(series))
    } else if any.hasattr(intern!(any.py(), "_df"))? {
        let df = any.extract::<PyDataFrame>()?.into();
        Ok(K::DataFrame(df))
    } else if any.is_none() {
        Ok(K::Null)
    } else if any.is_instance_of::<PyDateTime>() {
        let py_datetime = any.cast::<PyDateTime>()?;
        Ok(K::DateTime(py_datetime.extract()?))
    } else if any.is_instance_of::<PyDate>() {
        let py_date = any.cast::<PyDate>()?;
        Ok(K::Date(py_date.extract()?))
    } else if any.is_instance_of::<PyTime>() {
        let py_time = any.cast::<PyTime>()?;
        Ok(K::Time(py_time.extract()?))
    } else if any.is_instance_of::<PyDelta>() {
        let py_delta = any.cast::<PyDelta>()?;
        Ok(K::Duration(py_delta.extract()?))
    } else if any.is_instance_of::<PyDict>() {
        cast_container(&any, ancestors, |ancestors| {
            let py_dict = any.cast::<PyDict>()?;
            let mut dict = IndexMap::with_capacity(py_dict.len());
            for (key, value) in py_dict.into_iter() {
                let key = key.extract::<&str>()?.to_owned();
                dict.insert(key, cast_value(value, ancestors)?);
            }
            Ok(K::Dict(dict))
        })
    } else if any.is_instance_of::<PyList>() {
        cast_container(&any, ancestors, |ancestors| {
            let values = any
                .cast::<PyList>()?
                .into_iter()
                .map(|item| cast_value(item, ancestors))
                .collect::<PyResult<_>>()?;
            Ok(K::MixedList(values))
        })
    } else if any.is_instance(&any.py().import("kola.operator")?.getattr("Operator")?)? {
        let value = any.getattr("value")?;
        let name = value.extract::<&str>()?;
        let operator = Operator::try_from(name)
            .map_err(|_| PyValueError::new_err(format!("Unknown K101/K102 operator: {name}")))?;
        Ok(K::Operator(operator))
    } else {
        Err(PythonErr(format!("Not supported python type {:?}", any.get_type(),)).into())
    }
}

#[pyfunction]
pub fn read_j6_binary_table(filepath: &str) -> PyResult<PyDataFrame> {
    kola::io::read_j6_binary_table(filepath)
        .map_err(|e| PyKolaError::from(e).into())
        .map(PyDataFrame)
}

#[pyfunction]
pub fn generate_j6_ipc_msg<'a>(
    py: Python<'a>,
    msg_type: u8,
    enable_compression: bool,
    any: Bound<PyAny>,
) -> PyResult<Bound<'a, PyBytes>> {
    let msg_type = if msg_type == 0 {
        MsgType::Async
    } else if msg_type == 1 {
        MsgType::Sync
    } else {
        MsgType::Response
    };
    match kola::io::generate_j6_ipc_msg(msg_type, enable_compression, cast_to_k(any)?) {
        Ok(bytes) => Ok(PyBytes::new(py, &bytes)),
        Err(e) => Err(PyKolaError::from(e).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Duration, Utc};

    #[test]
    fn temporal_atoms_keep_calendar_fields_and_microseconds() {
        Python::initialize();
        Python::attach(|py| {
            let day = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let value = cast_k_to_py(py, K::Date(day)).unwrap();
            assert_eq!(value.extract::<NaiveDate>(py).unwrap(), day);

            let timestamp = NaiveDate::from_ymd_opt(2250, 1, 1)
                .unwrap()
                .and_hms_micro_opt(0, 0, 0, 1)
                .unwrap()
                .and_utc();
            let value = cast_k_to_py(py, K::DateTime(timestamp)).unwrap();
            assert_eq!(value.extract::<DateTime<Utc>>(py).unwrap(), timestamp);

            for duration in [
                Duration::days(30_000) + Duration::microseconds(3),
                Duration::days(-30_000) - Duration::microseconds(3),
            ] {
                let value = cast_k_to_py(py, K::Duration(duration)).unwrap();
                assert_eq!(value.extract::<Duration>(py).unwrap(), duration);
            }
        });
    }
}
