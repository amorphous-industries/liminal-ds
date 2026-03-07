use std::sync::Arc;

use bytes::Bytes;
use chrono::{Datelike, Timelike};
use pyo3::exceptions::{PyKeyError, PyNotImplementedError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDateTime, PyDict, PyList, PyTuple, PyTzInfo};

use criticalds_core::{CdsTimestamp, ContentType, CriticalDS, CriticalDsError, SystemMetadata};

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

fn map_err(e: CriticalDsError) -> PyErr {
    match e {
        CriticalDsError::ItemNotFound { name } => {
            PyKeyError::new_err(format!("Item not found: '{name}'"))
        }
        CriticalDsError::InvalidCdsTimestamp { value, reason } => {
            PyValueError::new_err(format!("Invalid CDS timestamp '{value}': {reason}"))
        }
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Fetch `datetime.timezone.utc` as a typed `PyTzInfo`.
fn get_utc_tzinfo<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyTzInfo>> {
    let datetime_mod = py.import("datetime")?;
    let timezone = datetime_mod.getattr("timezone")?;
    let utc = timezone.getattr("utc")?;
    utc.cast_into::<PyTzInfo>()
        .map_err(|_| PyRuntimeError::new_err("could not obtain datetime.timezone.utc"))
}

/// Serialize `serde_json::Value` to a Python object via `json.loads`.
fn json_to_py<'py>(py: Python<'py>, value: &serde_json::Value) -> PyResult<Bound<'py, PyAny>> {
    let json_str = serde_json::to_string(value)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let json_mod = py.import("json")?;
    json_mod.call_method1("loads", (json_str,))
}

/// Convert `ContentType` to a Python `dict`.
fn content_type_to_py<'py>(
    py: Python<'py>,
    ct: &ContentType,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    match ct {
        ContentType::Binary { mime_type } => {
            dict.set_item("type", "binary")?;
            dict.set_item("mime_type", mime_type)?;
        }
        ContentType::Json => {
            dict.set_item("type", "json")?;
        }
        ContentType::Arrow {
            schema_ref,
            arrow_version,
        } => {
            dict.set_item("type", "arrow")?;
            dict.set_item("schema_ref", schema_ref)?;
            dict.set_item("arrow_version", arrow_version)?;
        }
        ContentType::Deleted => {
            dict.set_item("type", "deleted")?;
        }
    }
    Ok(dict)
}

/// Convert `SystemMetadata` to a Python dict, returned as a GIL-independent `Py<PyAny>`.
fn metadata_to_dict(py: Python<'_>, meta: SystemMetadata) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);

    dict.set_item("metadata_version", meta.metadata_version)?;
    dict.set_item("id", meta.id.to_string())?;
    dict.set_item("name", &meta.name)?;
    dict.set_item("version", meta.version.to_string())?;
    dict.set_item("size", meta.size)?;

    let ct_dict = content_type_to_py(py, &meta.content_type)?;
    dict.set_item("content_type", ct_dict)?;

    // Convert written_at to a timezone-aware Python datetime.
    let utc = get_utc_tzinfo(py)?;
    let dt = meta.written_at;
    let py_dt = PyDateTime::new(
        py,
        dt.year(),
        dt.month() as u8,
        dt.day() as u8,
        dt.hour() as u8,
        dt.minute() as u8,
        dt.second() as u8,
        dt.timestamp_subsec_micros(),
        Some(&utc),
    )?;
    dict.set_item("written_at", py_dt)?;

    let user_meta = json_to_py(py, &meta.user_metadata)?;
    dict.set_item("user_metadata", user_meta)?;

    Ok(dict.into_any().unbind())
}

/// Accept either a CDS string or a timezone-aware `datetime` and return a `CdsTimestamp`.
fn py_any_to_cds_timestamp(py: Python<'_>, v: &Bound<'_, PyAny>) -> PyResult<CdsTimestamp> {
    // Try string first.
    if let Ok(s) = v.extract::<String>() {
        return s
            .parse::<CdsTimestamp>()
            .map_err(|e| PyValueError::new_err(e.to_string()));
    }

    // Assume it's a datetime object.
    let tzinfo = v.getattr("tzinfo")?;
    if tzinfo.is_none() {
        return Err(PyValueError::new_err(
            "datetime must be timezone-aware (tzinfo must not be None)",
        ));
    }

    let datetime_mod = py.import("datetime")?;
    let utc = datetime_mod.getattr("timezone")?.getattr("utc")?;
    let dt_utc = v.call_method1("astimezone", (&utc,))?;

    let year: i32 = dt_utc.getattr("year")?.extract()?;
    let month: u32 = dt_utc.getattr("month")?.extract()?;
    let day: u32 = dt_utc.getattr("day")?.extract()?;
    let hour: u32 = dt_utc.getattr("hour")?.extract()?;
    let minute: u32 = dt_utc.getattr("minute")?.extract()?;
    let second: u32 = dt_utc.getattr("second")?.extract()?;
    let microsecond: u32 = dt_utc.getattr("microsecond")?.extract()?;

    let naive = chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|d| d.and_hms_micro_opt(hour, minute, second, microsecond))
        .ok_or_else(|| PyValueError::new_err("Invalid datetime components"))?;

    Ok(CdsTimestamp::from_datetime(naive.and_utc()))
}

// ---------------------------------------------------------------------------
// Python class
// ---------------------------------------------------------------------------

/// Python wrapper around `criticalds::CriticalDS`.
#[pyclass(name = "CriticalDS")]
pub struct PyCriticalDS {
    inner: Arc<CriticalDS>,
}

#[pymethods]
impl PyCriticalDS {
    /// Async factory: `await CriticalDS.create(layers)`.
    #[staticmethod]
    fn create(py: Python<'_>, layers: Vec<String>) -> PyResult<Bound<'_, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let ds = CriticalDS::new(layers).await.map_err(map_err)?;
            Ok(PyCriticalDS {
                inner: Arc::new(ds),
            })
        })
    }

    /// Store `data` under `name`. Returns a metadata dict.
    #[pyo3(signature = (name, data, content_type, user_metadata=None))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        name: String,
        data: Vec<u8>,
        content_type: String,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        let ct = match content_type.as_str() {
            "binary" => ContentType::Binary {
                mime_type: "application/octet-stream".to_string(),
            },
            "json" => ContentType::Json,
            "arrow" => {
                return Err(PyNotImplementedError::new_err(
                    "Arrow content type requires a schema — not yet supported",
                ))
            }
            other => {
                return Err(PyValueError::new_err(format!(
                    "Unknown content type: '{other}'"
                )))
            }
        };

        // Convert user_metadata to serde_json::Value before entering the async block.
        let user_meta: serde_json::Value = match user_metadata {
            None => serde_json::Value::Null,
            Some(obj) => {
                let json_mod = py.import("json")?;
                let json_str: String = json_mod.call_method1("dumps", (obj,))?.extract()?;
                serde_json::from_str(&json_str)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?
            }
        };

        let data = Bytes::from(data);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner.put(&name, data, ct, user_meta).await.map_err(map_err)?;
            Python::attach(|py| metadata_to_dict(py, meta))
        })
    }

    /// Retrieve `name`, optionally at a specific `version` (CDS string or datetime).
    /// Returns `(bytes, metadata_dict)`.
    #[pyo3(signature = (name, version=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        name: String,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        // Resolve the optional version before entering the async block.
        let version_ts: Option<CdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_cds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_bytes: Bound<'_, PyAny> = PyBytes::new(py, &data).into_any();
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta)?.into_bound(py);
                Ok(PyTuple::new(py, [py_bytes, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List items, optionally filtered by `prefix`. Returns a list of metadata dicts.
    #[pyo3(signature = (prefix=None))]
    fn list<'py>(
        &self,
        py: Python<'py>,
        prefix: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list(prefix.as_deref()).await.map_err(map_err)?;

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for meta in results {
                    list.append(metadata_to_dict(py, meta)?)?;
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// List all versions of `name`. Returns a list of metadata dicts.
    fn list_versions<'py>(
        &self,
        py: Python<'py>,
        name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list_versions(&name).await.map_err(map_err)?;

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for meta in results {
                    list.append(metadata_to_dict(py, meta)?)?;
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// Write a deletion marker for `name`.
    fn delete<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete(&name).await.map_err(map_err)?;
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// Module-level functions
// ---------------------------------------------------------------------------

/// Convert a CDS timestamp string to a timezone-aware UTC `datetime.datetime`.
#[pyfunction]
fn cds_to_datetime(py: Python<'_>, cds: &str) -> PyResult<Py<PyAny>> {
    let ts = cds
        .parse::<CdsTimestamp>()
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    let dt = ts.as_datetime();
    let utc = get_utc_tzinfo(py)?;

    let py_dt = PyDateTime::new(
        py,
        dt.year(),
        dt.month() as u8,
        dt.day() as u8,
        dt.hour() as u8,
        dt.minute() as u8,
        dt.second() as u8,
        dt.timestamp_subsec_micros(),
        Some(&utc),
    )?;

    Ok(py_dt.into_any().unbind())
}

/// Convert a timezone-aware `datetime.datetime` to a CDS timestamp string.
#[pyfunction]
fn datetime_to_cds(py: Python<'_>, dt: &Bound<'_, PyAny>) -> PyResult<String> {
    let tzinfo = dt.getattr("tzinfo")?;
    if tzinfo.is_none() {
        return Err(PyValueError::new_err(
            "datetime must be timezone-aware (tzinfo must not be None)",
        ));
    }

    let datetime_mod = py.import("datetime")?;
    let utc = datetime_mod.getattr("timezone")?.getattr("utc")?;
    let dt_utc = dt.call_method1("astimezone", (&utc,))?;

    let year: i32 = dt_utc.getattr("year")?.extract()?;
    let month: u32 = dt_utc.getattr("month")?.extract()?;
    let day: u32 = dt_utc.getattr("day")?.extract()?;
    let hour: u32 = dt_utc.getattr("hour")?.extract()?;
    let minute: u32 = dt_utc.getattr("minute")?.extract()?;
    let second: u32 = dt_utc.getattr("second")?.extract()?;
    let microsecond: u32 = dt_utc.getattr("microsecond")?.extract()?;

    let naive = chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|d| d.and_hms_micro_opt(hour, minute, second, microsecond))
        .ok_or_else(|| PyValueError::new_err("Invalid datetime components"))?;

    let cds_ts = CdsTimestamp::from_datetime(naive.and_utc());
    Ok(cds_ts.to_string())
}

// ---------------------------------------------------------------------------
// Module init
// ---------------------------------------------------------------------------

/// The `criticalds` Python extension module.
#[pymodule]
fn criticalds(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyCriticalDS>()?;
    m.add_function(wrap_pyfunction!(cds_to_datetime, m)?)?;
    m.add_function(wrap_pyfunction!(datetime_to_cds, m)?)?;
    Ok(())
}
