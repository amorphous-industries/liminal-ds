use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::record_batch::RecordBatchIterator;
use bytes::Bytes;
use chrono::{Datelike, Timelike};
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDateTime, PyDict, PyFloat, PyList, PyNone, PyString, PyTuple, PyTzInfo};

use liminalds_core::{
    ArrowCompression, ContentType, Layer, LdsTimestamp, LdsUri, LiminalDS, LiminalDsError,
    SystemMetadata,
};

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

fn map_err(e: LiminalDsError) -> PyErr {
    match e {
        LiminalDsError::ItemNotFound { name } => {
            PyKeyError::new_err(format!("Item not found: '{name}'"))
        }
        LiminalDsError::InvalidLdsTimestamp { value, reason } => {
            PyValueError::new_err(format!("Invalid LDS timestamp '{value}': {reason}"))
        }
        LiminalDsError::UnsupportedContentType { content_type } => {
            PyValueError::new_err(format!("Unsupported content type: '{content_type}'"))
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
    let json_str =
        serde_json::to_string(value).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let json_mod = py.import("json")?;
    json_mod.call_method1("loads", (json_str,))
}

/// Convert `serde_json::Value` directly into Python objects without
/// round-tripping through JSON text.  This is used by `batch_get_json`
/// where the parse happens outside the GIL for parallelism.
fn serde_value_to_py<'py>(
    py: Python<'py>,
    value: serde_json::Value,
) -> PyResult<Bound<'py, PyAny>> {
    match value {
        serde_json::Value::Null => Ok(PyNone::get(py).to_owned().into_any()),
        serde_json::Value::Bool(b) => Ok(PyBool::new(py, b).to_owned().into_any()),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any().into_any())
            } else if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any().into_any())
            } else if let Some(f) = n.as_f64() {
                Ok(PyFloat::new(py, f).into_any())
            } else {
                Err(PyValueError::new_err("unsupported JSON number"))
            }
        }
        serde_json::Value::String(s) => Ok(PyString::new(py, &s).into_any()),
        serde_json::Value::Array(arr) => {
            let list = PyList::empty(py);
            for v in arr {
                list.append(serde_value_to_py(py, v)?)?;
            }
            Ok(list.into_any())
        }
        serde_json::Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, serde_value_to_py(py, v)?)?;
            }
            Ok(dict.into_any())
        }
    }
}

/// Convert `ContentType` to a Python `dict`.
fn content_type_to_py<'py>(py: Python<'py>, ct: &ContentType) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    match ct {
        ContentType::Binary { mime_type } => {
            dict.set_item("type", "binary")?;
            dict.set_item("mime_type", mime_type)?;
        }
        ContentType::Json => {
            dict.set_item("type", "json")?;
        }
        ContentType::Arrow { compression } => {
            dict.set_item("type", "arrow")?;
            dict.set_item("compression", compression.to_string())?;
        }
        ContentType::Deleted => {
            dict.set_item("type", "deleted")?;
        }
    }
    Ok(dict)
}

/// Convert `SystemMetadata` to a Python dict, returned as a GIL-independent `Py<PyAny>`.
///
/// The `layer` parameter is used to construct an absolute `lds://` URI for the item.
fn metadata_to_dict(py: Python<'_>, meta: SystemMetadata, layer: &Layer) -> PyResult<Py<PyAny>> {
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

    // Absolute versioned URI for this item.
    let uri = LdsUri::absolute(layer, &meta.name, &meta.version);
    dict.set_item("uri", uri.to_string())?;

    Ok(dict.into_any().unbind())
}

/// Return the write layer (last layer), or error if no layers configured.
fn get_write_layer(inner: &LiminalDS) -> PyResult<&Layer> {
    inner
        .write_layer()
        .ok_or_else(|| PyValueError::new_err("no layers configured"))
}

/// Return the layer at the given index, or error if the index is invalid.
fn get_layer(inner: &LiminalDS, layer_idx: usize) -> PyResult<&Layer> {
    inner
        .layer(layer_idx)
        .ok_or_else(|| PyRuntimeError::new_err(format!("invalid layer index: {layer_idx}")))
}

/// Accept either a LDS string or a timezone-aware `datetime` and return a `LdsTimestamp`.
fn py_any_to_lds_timestamp(py: Python<'_>, v: &Bound<'_, PyAny>) -> PyResult<LdsTimestamp> {
    // Try string first.
    if let Ok(s) = v.extract::<String>() {
        return s
            .parse::<LdsTimestamp>()
            .map_err(|e| PyValueError::new_err(e.to_string()));
    }

    // Assume it's a datetime object.
    py_datetime_to_lds_timestamp(py, v)
}

/// Convert a timezone-aware Python `datetime` object to a `LdsTimestamp`.
fn py_datetime_to_lds_timestamp(py: Python<'_>, v: &Bound<'_, PyAny>) -> PyResult<LdsTimestamp> {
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

    Ok(LdsTimestamp::from_datetime(naive.and_utc()))
}

/// Try to import a Python module, raising a clear error if missing.
///
/// Only rewrites `ModuleNotFoundError`; other import failures are propagated as-is.
fn lazy_import<'py>(
    py: Python<'py>,
    module: &str,
    feature: &str,
) -> PyResult<Bound<'py, PyModule>> {
    py.import(module).map_err(|e| {
        if e.is_instance_of::<pyo3::exceptions::PyModuleNotFoundError>(py) {
            PyRuntimeError::new_err(format!(
                "{module} is required for {feature}. Install it with: pip install {module}"
            ))
        } else {
            e
        }
    })
}

/// Resolve a URI string to `(item_name, version)` against a set of layer roots.
///
/// - **Relative URI**: returns the name and version directly.
/// - **Absolute URI**: tries layers sorted by descending prefix length so that
///   more-specific roots (e.g. `s3://bucket/prefix`) are preferred over
///   less-specific ones (e.g. `s3://bucket`) when both would match.
///   Returns `PyKeyError` if no layer matches.
fn resolve_uri_inner(
    uri_str: &str,
    layer_roots: &[String],
) -> PyResult<(String, Option<LdsTimestamp>)> {
    let uri = LdsUri::parse(uri_str)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    if !uri.is_absolute() {
        return Ok((uri.name, uri.version));
    }

    // Sort by descending prefix length so the most-specific root wins.
    let mut roots: Vec<&String> = layer_roots.iter().collect();
    roots.sort_by_key(|r| {
        let layer = Layer::new((*r).clone());
        std::cmp::Reverse(layer.bucket_and_prefix().map_or(0, |(_, p)| p.len()))
    });

    for root in roots {
        let layer = Layer::new(root.clone());
        let resolved = uri.clone().resolve(&layer);
        if resolved != uri {
            return Ok((resolved.name, resolved.version));
        }
    }

    Err(PyKeyError::new_err(format!(
        "URI '{uri_str}' does not match any configured layer"
    )))
}

/// Resolve a URI string to ``(item_name, version_str_or_None)`` against a list
/// of S3 layer root URLs.  Exposed for unit-testing URI resolution logic.
///
/// Raises ``KeyError`` if an absolute URI does not match any layer root.
#[pyfunction]
fn _resolve_uri(uri_str: &str, layer_roots: Vec<String>) -> PyResult<(String, Option<String>)> {
    let (name, version) = resolve_uri_inner(uri_str, &layer_roots)?;
    Ok((name, version.map(|v| v.to_string())))
}

/// Parse a Python string into an `ArrowCompression` value.
fn parse_compression(s: &str) -> PyResult<ArrowCompression> {
    s.parse::<ArrowCompression>()
        .map_err(|e| PyValueError::new_err(e))
}

/// Convert user_metadata Python object to serde_json::Value.
fn py_user_metadata_to_json(
    py: Python<'_>,
    user_metadata: Option<&Bound<'_, PyAny>>,
) -> PyResult<serde_json::Value> {
    match user_metadata {
        None => Ok(serde_json::Value::Null),
        Some(obj) => {
            let json_mod = py.import("json")?;
            let json_str: String = json_mod.call_method1("dumps", (obj,))?.extract()?;
            serde_json::from_str(&json_str).map_err(|e| PyValueError::new_err(e.to_string()))
        }
    }
}

/// Serialize a pyarrow RecordBatch/Table to Feather v2 bytes via pyarrow.ipc.
fn py_arrow_to_feather_bytes(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    compression: ArrowCompression,
) -> PyResult<Vec<u8>> {
    let pa = lazy_import(py, "pyarrow", "Arrow support")?;
    let ipc = pa.getattr("ipc")?;
    let io = py.import("io")?;

    let buf = io.call_method0("BytesIO")?;

    // Map compression to pyarrow's expected string (None for uncompressed)
    let py_compression: Py<PyAny> = match compression {
        ArrowCompression::Lz4 => "lz4".into_pyobject(py)?.into_any().unbind(),
        ArrowCompression::Zstd => "zstd".into_pyobject(py)?.into_any().unbind(),
        ArrowCompression::None => py.None(),
    };

    // If it's a Table, combine chunks into a single RecordBatch
    let batch = if data.is_instance(&pa.getattr("Table")?)? {
        data.call_method0("combine_chunks")?
            .call_method0("to_batches")?
            .call_method1("__getitem__", (0i64,))?
    } else {
        data.clone()
    };

    // Use RecordBatchFileWriter (Feather v2 / Arrow IPC file format)
    let writer_kwargs = PyDict::new(py);
    writer_kwargs.set_item("sink", &buf)?;
    writer_kwargs.set_item("schema", batch.getattr("schema")?)?;
    let options = ipc.call_method(
        "IpcWriteOptions",
        (),
        Some(&{
            let d = PyDict::new(py);
            d.set_item("compression", &py_compression)?;
            d
        }),
    )?;
    writer_kwargs.set_item("options", &options)?;

    let writer = ipc.call_method("RecordBatchFileWriter", (), Some(&writer_kwargs))?;
    writer.call_method1("write_batch", (&batch,))?;
    writer.call_method0("close")?;

    let bytes_val: Vec<u8> = buf.call_method0("getvalue")?.extract()?;
    Ok(bytes_val)
}

/// Export a Rust RecordBatch to a pyarrow RecordBatch via the Arrow C Data Interface.
///
/// Creates an FFI_ArrowArrayStream on the heap, passes its pointer to
/// `pyarrow.RecordBatchReader._import_from_c()` which takes ownership.
fn recordbatch_to_py<'py>(
    py: Python<'py>,
    batch: RecordBatch,
) -> PyResult<Bound<'py, PyAny>> {
    let schema = batch.schema();
    let reader: Box<dyn arrow::record_batch::RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));

    // Heap-allocate the stream so pyarrow can take ownership via pointer.
    let ffi_stream = Box::new(FFI_ArrowArrayStream::new(reader));
    let stream_ptr = Box::into_raw(ffi_stream) as usize;

    let pa = py.import("pyarrow")?;
    let rb_reader = pa
        .getattr("RecordBatchReader")?
        .call_method1("_import_from_c", (stream_ptr,))?;
    rb_reader
        .call_method0("read_all")?
        .call_method0("combine_chunks")?
        .call_method0("to_batches")?
        .call_method1("__getitem__", (0i64,))
}

// ---------------------------------------------------------------------------
// Batch URI resolution helpers
// ---------------------------------------------------------------------------

/// A resolved URI slot for the batch API.
///
/// - `Fetch` — the URI was resolved to a `(name, version)` pair; ready to fetch.
/// - `LayerMismatch` — the URI was absolute but matched no configured layer;
///   stored as a preformatted message to surface as a per-item `KeyError`.
enum BatchSlot {
    Fetch(String, Option<LdsTimestamp>),
    LayerMismatch(String),
}

/// Resolve each URI string into a `BatchSlot`.
///
/// Aborts the entire batch (returns `Err`) for malformed URIs.  Layer-mismatch
/// errors are recorded per-slot so callers can surface them as per-item errors.
fn resolve_batch_uris(
    py: Python<'_>,
    uris: &[String],
    layer_roots: &[String],
) -> PyResult<Vec<BatchSlot>> {
    let mut slots = Vec::with_capacity(uris.len());
    for uri_str in uris {
        match resolve_uri_inner(uri_str, layer_roots) {
            Ok((name, version)) => slots.push(BatchSlot::Fetch(name, version)),
            Err(e) if e.is_instance_of::<PyKeyError>(py) => {
                // Extract the bare message string — `e.to_string()` would
                // include the "KeyError: " type prefix, doubling it when the
                // slot is later re-wrapped in PyKeyError::new_err.
                let msg = e
                    .value(py)
                    .str()
                    .ok()
                    .and_then(|s| s.to_str().ok().map(str::to_string))
                    .unwrap_or_else(|| "URI does not match any configured layer".to_string());
                slots.push(BatchSlot::LayerMismatch(msg));
            }
            Err(e) => return Err(e), // malformed URI → abort entire batch
        }
    }
    Ok(slots)
}

/// Collect the `(name, version)` pairs from Fetch slots, in order.
///
/// The returned `Vec` has exactly as many elements as there are `Fetch` slots
/// in `slots`.  The `refs` slice built from it can be passed directly to the
/// Rust core batch methods.
fn fetch_items_from_slots(slots: &[BatchSlot]) -> Vec<(String, Option<LdsTimestamp>)> {
    slots
        .iter()
        .filter_map(|s| {
            if let BatchSlot::Fetch(name, ver) = s {
                Some((name.clone(), *ver))
            } else {
                None
            }
        })
        .collect()
}

/// Intermediate type for `batch_get_auto` — holds a deserialized item
/// parsed outside the GIL, ready for conversion to a Python object.
enum ParsedItem {
    Json(serde_json::Value),
    Arrow(RecordBatch),
    Binary(Bytes),
}

/// Stitch per-slot results into a Python list.
///
/// `results` must contain exactly as many elements as there are `Fetch` slots
/// in `slots` (in the same order).  For each slot:
/// - `Fetch` → pop the next result from `results`; on `Ok`, call `to_py` to
///   produce the Python object; on `Err`, convert via `map_err` and append the
///   exception object.
/// - `LayerMismatch` → append a `KeyError` with the stored message.
fn assemble_batch_list<T, F>(
    py: Python<'_>,
    slots: &[BatchSlot],
    results: Vec<Result<T, LiminalDsError>>,
    to_py: F,
) -> PyResult<Py<PyAny>>
where
    F: Fn(Python<'_>, T) -> PyResult<Bound<'_, PyAny>>,
{
    let list = PyList::empty(py);
    let mut fetch_iter = results.into_iter();

    for slot in slots {
        match slot {
            BatchSlot::Fetch(_, _) => {
                match fetch_iter.next().expect("fetch count matches Fetch slots") {
                    Ok(item) => match to_py(py, item) {
                        Ok(val) => list.append(val)?,
                        Err(e) => list.append(e.into_value(py).into_any())?,
                    },
                    Err(e) => list.append(map_err(e).into_value(py).into_any())?,
                }
            }
            BatchSlot::LayerMismatch(msg) => {
                list.append(PyKeyError::new_err(msg.clone()).into_value(py).into_any())?;
            }
        }
    }
    Ok(list.into_any().unbind())
}

// ---------------------------------------------------------------------------
// Typed accessor classes
// ---------------------------------------------------------------------------

/// Name-bound accessor for JSON data. Auto-serializes/deserializes Python
/// dicts to JSON bytes.
///
/// ```python
/// js = store.json("config/settings")
/// meta = await js.put({"key": "value"})
/// data, meta = await js.get()
/// ```
#[pyclass(name = "JsonAccessor", module = "liminalds")]
pub struct PyJsonAccessor {
    inner: Arc<LiminalDS>,
    name: String,
}

#[pymethods]
impl PyJsonAccessor {
    /// The item name this accessor is bound to.
    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    /// Store a JSON-serializable Python object. Returns a metadata dict.
    #[pyo3(signature = (data, user_metadata=None))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'py, PyAny>,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        // Serialize the Python object to JSON bytes.
        let json_mod = py.import("json")?;
        let json_str: String = json_mod.call_method1("dumps", (data,))?.extract()?;
        let data = Bytes::from(json_str.into_bytes());

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ContentType::Json, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve and deserialize the item as a Python object.
    /// Returns `(data, metadata_dict)`.
    #[pyo3(signature = (version=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            match &meta.content_type {
                ContentType::Json => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected json content type, got {:?}",
                        other
                    )));
                }
            }

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let json_mod = py.import("json")?;
                let json_str =
                    std::str::from_utf8(&data).map_err(|e| PyValueError::new_err(e.to_string()))?;
                let py_data = json_mod.call_method1("loads", (json_str,))?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_data, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List all versions of this item.
    fn list_versions<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list_versions(&name).await.map_err(map_err)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for (meta, layer_idx) in results {
                    let layer = get_layer(&inner, layer_idx)?;
                    list.append(metadata_to_dict(py, meta, layer)?)?;
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// Write a deletion marker.
    fn delete<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete(&name).await.map_err(map_err)?;
            Ok(())
        })
    }
}

/// Name-bound accessor for Arrow (Feather v2) data.
///
/// ```python
/// ar = store.arrow("models/embeddings")
/// meta = await ar.put(record_batch)
/// batch, meta = await ar.get()
/// df, meta = await ar.get_pandas()
/// ```
#[pyclass(name = "ArrowAccessor", module = "liminalds")]
pub struct PyArrowAccessor {
    inner: Arc<LiminalDS>,
    name: String,
    compression: ArrowCompression,
}

#[pymethods]
impl PyArrowAccessor {
    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    #[getter]
    fn compression(&self) -> String {
        self.compression.to_string()
    }

    /// Store a pyarrow RecordBatch or Table. Returns a metadata dict.
    #[pyo3(signature = (data, user_metadata=None))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'py, PyAny>,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();
        let comp = self.compression;
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        let feather_bytes = py_arrow_to_feather_bytes(py, data, comp)?;
        let data = Bytes::from(feather_bytes);
        let ct = ContentType::Arrow { compression: comp };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ct, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve as a pyarrow RecordBatch. Returns `(RecordBatch, metadata_dict)`.
    #[pyo3(signature = (version=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            match &meta.content_type {
                ContentType::Arrow { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected arrow content type, got {:?}",
                        other
                    )));
                }
            }

            let batch = liminalds_core::arrow::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_batch = recordbatch_to_py(py, batch)?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_batch, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Store a pandas DataFrame. Returns a metadata dict.
    #[pyo3(signature = (df, preserve_index=false, user_metadata=None))]
    fn put_pandas<'py>(
        &self,
        py: Python<'py>,
        df: &Bound<'py, PyAny>,
        preserve_index: bool,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();
        let comp = self.compression;
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        lazy_import(py, "pandas", "put_pandas")?;
        let pa = lazy_import(py, "pyarrow", "put_pandas")?;

        let kwargs = PyDict::new(py);
        kwargs.set_item("preserve_index", preserve_index)?;
        let table = pa
            .getattr("Table")?
            .call_method("from_pandas", (df,), Some(&kwargs))?;

        let feather_bytes = py_arrow_to_feather_bytes(py, &table, comp)?;
        let data = Bytes::from(feather_bytes);
        let ct = ContentType::Arrow { compression: comp };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ct, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve as a pandas DataFrame. Returns `(DataFrame, metadata_dict)`.
    #[pyo3(signature = (version=None))]
    fn get_pandas<'py>(
        &self,
        py: Python<'py>,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            match &meta.content_type {
                ContentType::Arrow { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected arrow content type, got {:?}",
                        other
                    )));
                }
            }

            let batch = liminalds_core::arrow::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                lazy_import(py, "pandas", "get_pandas")?;
                lazy_import(py, "pyarrow", "get_pandas")?;
                let py_batch = recordbatch_to_py(py, batch)?;
                let df = py_batch.call_method0("to_pandas")?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [df, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List all versions of this item.
    fn list_versions<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list_versions(&name).await.map_err(map_err)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for (meta, layer_idx) in results {
                    let layer = get_layer(&inner, layer_idx)?;
                    list.append(metadata_to_dict(py, meta, layer)?)?;
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// Write a deletion marker.
    fn delete<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete(&name).await.map_err(map_err)?;
            Ok(())
        })
    }
}

/// Name-bound accessor for binary data.
///
/// ```python
/// bin = store.binary("attachments/report", mime_type="application/pdf")
/// meta = await bin.put(pdf_bytes)
/// data, meta = await bin.get()
/// ```
#[pyclass(name = "BinaryAccessor", module = "liminalds")]
pub struct PyBinaryAccessor {
    inner: Arc<LiminalDS>,
    name: String,
    mime_type: String,
}

#[pymethods]
impl PyBinaryAccessor {
    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    #[getter]
    fn mime_type(&self) -> &str {
        &self.mime_type
    }

    /// Store binary data. Returns a metadata dict.
    #[pyo3(signature = (data, user_metadata=None))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        data: Vec<u8>,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();
        let ct = ContentType::Binary {
            mime_type: self.mime_type.clone(),
        };
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;
        let data = Bytes::from(data);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ct, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve the binary payload. Returns `(bytes, metadata_dict)`.
    #[pyo3(signature = (version=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();
        let expected_mime = self.mime_type.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            match &meta.content_type {
                ContentType::Binary { mime_type } if mime_type == &expected_mime => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected binary with mime_type {:?}, got {:?}",
                        expected_mime, other
                    )));
                }
            }

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_bytes: Bound<'_, PyAny> = PyBytes::new(py, &data).into_any();
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_bytes, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List all versions of this item.
    fn list_versions<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list_versions(&name).await.map_err(map_err)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for (meta, layer_idx) in results {
                    let layer = get_layer(&inner, layer_idx)?;
                    list.append(metadata_to_dict(py, meta, layer)?)?;
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// Write a deletion marker.
    fn delete<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let name = self.name.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete(&name).await.map_err(map_err)?;
            Ok(())
        })
    }
}

// ---------------------------------------------------------------------------
// Python class
// ---------------------------------------------------------------------------

/// Python wrapper around `liminalds::LiminalDS`.
#[pyclass(name = "LiminalDS", module = "liminalds")]
pub struct PyLiminalDS {
    inner: Arc<LiminalDS>,
}

#[pymethods]
impl PyLiminalDS {
    /// Construct a store synchronously from one or more S3 root URLs.
    ///
    /// Spawns a dedicated thread with its own tokio runtime to perform
    /// the async AWS credential loading, blocking until complete.
    /// The GIL is released during the wait.
    ///
    /// For use inside async code, prefer :meth:`create` instead.
    #[new]
    fn new(py: Python<'_>, layers: Vec<String>) -> PyResult<Self> {
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new()
                .map_err(|e| format!("failed to create tokio runtime: {e}"))?;
            rt.block_on(LiminalDS::new(layers))
                .map_err(|e| e.to_string())
        });
        // Release the GIL while waiting for the spawned thread.
        let result = py.detach(|| handle.join());
        let ds = result
            .map_err(|e| PyRuntimeError::new_err(format!("LiminalDS init panicked: {e:?}")))?
            .map_err(|e| PyRuntimeError::new_err(e))?;
        Ok(Self {
            inner: Arc::new(ds),
        })
    }

    /// Async factory: `await LiminalDS.create(layers)`.
    ///
    /// Non-blocking alternative to direct instantiation — preferred
    /// when called from within an async context.
    #[staticmethod]
    fn create(py: Python<'_>, layers: Vec<String>) -> PyResult<Bound<'_, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let ds = LiminalDS::new(layers).await.map_err(map_err)?;
            Ok(PyLiminalDS {
                inner: Arc::new(ds),
            })
        })
    }

    /// Store `data` under `name`. Returns a metadata dict.
    #[pyo3(signature = (name, data, content_type, user_metadata=None, mime_type=None))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        name: String,
        data: Vec<u8>,
        content_type: String,
        user_metadata: Option<&Bound<'py, PyAny>>,
        mime_type: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        let ct = match content_type.as_str() {
            "binary" => ContentType::Binary {
                mime_type: mime_type.unwrap_or_else(|| "application/octet-stream".to_string()),
            },
            "json" => ContentType::Json,
            "arrow" => ContentType::Arrow {
                compression: ArrowCompression::default(),
            },
            other => {
                return Err(PyValueError::new_err(format!(
                    "Unknown content type: '{other}'"
                )))
            }
        };

        let user_meta = py_user_metadata_to_json(py, user_metadata)?;
        let data = Bytes::from(data);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner.put(&name, data, ct, user_meta).await.map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Store a pyarrow RecordBatch or Table under `name`. Returns a metadata dict.
    ///
    /// ```python
    /// meta = await store.put_arrow("my/table", record_batch, compression="lz4")
    /// ```
    #[pyo3(signature = (name, data, compression="lz4", user_metadata=None))]
    fn put_arrow<'py>(
        &self,
        py: Python<'py>,
        name: String,
        data: &Bound<'py, PyAny>,
        compression: &str,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let comp = parse_compression(compression)?;
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        // Serialize the pyarrow object to Feather bytes on the Python side
        // (avoids FFI complexity; pyarrow handles the serialization natively).
        let feather_bytes = py_arrow_to_feather_bytes(py, data, comp)?;
        let data = Bytes::from(feather_bytes);

        let ct = ContentType::Arrow { compression: comp };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ct, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve `name`, optionally at a specific `version` (LDS string or datetime).
    /// Returns `(bytes, metadata_dict)`.
    #[pyo3(signature = (name, version=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        name: String,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_bytes: Bound<'_, PyAny> = PyBytes::new(py, &data).into_any();
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_bytes, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Fetch metadata for `uri` without downloading the data blob.
    ///
    /// `uri` may be a relative URI (``"name"`` or ``"name?version=..."``) or an
    /// absolute ``lds://`` URI.  Absolute URIs are resolved against the store's
    /// configured layers to strip the layer prefix.
    ///
    /// Returns a metadata dict identical in shape to the one returned by
    /// :meth:`get`.  Raises ``KeyError`` if the item is not found.
    fn get_metadata<'py>(&self, py: Python<'py>, uri: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let (name, version_ts) = resolve_uri_inner(&uri, &layer_roots)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (meta, layer_idx) = inner
                .get_metadata(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;
            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| metadata_to_dict(py, meta, layer))
        })
    }

    /// Fetch metadata for multiple items concurrently without downloading data blobs.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// metadata dict (on success) or an exception object (on per-item failure).
    /// A failed item does **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get_metadata(uris, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         print(r["name"], r["version"])
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_metadata<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let slots = resolve_batch_uris(py, &uris, &layer_roots)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let fetch_items = fetch_items_from_slots(&slots);
            let refs: Vec<(&str, Option<LdsTimestamp>)> =
                fetch_items.iter().map(|(n, v)| (n.as_str(), *v)).collect();

            let fetch_results = inner.batch_get_metadata(&refs, concurrency).await;

            Python::attach(|py| {
                assemble_batch_list(py, &slots, fetch_results, |py, (meta, layer_idx)| {
                    let layer = get_layer(&inner, layer_idx)?;
                    metadata_to_dict(py, meta, layer).map(|d| d.into_bound(py))
                })
            })
        })
    }

    /// Fetch raw bytes for multiple items concurrently.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// ``(bytes, metadata_dict)`` tuple (on success) or an exception object
    /// (on per-item failure).  A failed item does **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get_raw(uris, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         data, meta = r
    ///         print(meta["name"], len(data), "bytes")
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_raw<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let slots = resolve_batch_uris(py, &uris, &layer_roots)?;
        let fetch_items = fetch_items_from_slots(&slots);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let refs: Vec<(&str, Option<LdsTimestamp>)> =
                fetch_items.iter().map(|(n, v)| (n.as_str(), *v)).collect();
            let fetch_results = inner.batch_get_raw(&refs, concurrency).await;

            Python::attach(|py| {
                assemble_batch_list(py, &slots, fetch_results, |py, (data, meta, layer_idx)| {
                    let layer = get_layer(&inner, layer_idx)?;
                    let py_bytes: Bound<'_, PyAny> = PyBytes::new(py, &data).into_any();
                    let py_meta: Bound<'_, PyAny> =
                        metadata_to_dict(py, meta, layer)?.into_bound(py);
                    PyTuple::new(py, [py_bytes, py_meta]).map(|t| t.into_any())
                })
            })
        })
    }

    /// Fetch Arrow RecordBatches for multiple items concurrently.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// ``(pyarrow.RecordBatch, metadata_dict)`` tuple (on success) or an
    /// exception object (on per-item failure).  Items whose stored content type
    /// is not Arrow produce a per-item ``ValueError``.  A failed item does
    /// **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get_arrow(uris, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         batch, meta = r
    ///         print(meta["name"], batch.num_rows, "rows")
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_arrow<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let slots = resolve_batch_uris(py, &uris, &layer_roots)?;
        let fetch_items = fetch_items_from_slots(&slots);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let refs: Vec<(&str, Option<LdsTimestamp>)> =
                fetch_items.iter().map(|(n, v)| (n.as_str(), *v)).collect();
            let fetch_results = inner.batch_get_arrow(&refs, concurrency).await;

            Python::attach(|py| {
                assemble_batch_list(py, &slots, fetch_results, |py, (batch, meta, layer_idx)| {
                    let layer = get_layer(&inner, layer_idx)?;
                    let py_batch = recordbatch_to_py(py, batch)?;
                    let py_meta: Bound<'_, PyAny> =
                        metadata_to_dict(py, meta, layer)?.into_bound(py);
                    PyTuple::new(py, [py_batch, py_meta]).map(|t| t.into_any())
                })
            })
        })
    }

    /// Fetch and deserialize JSON items concurrently.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// ``(object, metadata_dict)`` tuple (on success) or an exception object
    /// (on per-item failure).  Items whose stored content type is not JSON
    /// produce a per-item ``ValueError``.  A failed item does **not** abort
    /// the batch.
    ///
    /// ```python
    /// results = await store.batch_get_json(uris, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         obj, meta = r
    ///         print(meta["name"], obj)
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_json<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let slots = resolve_batch_uris(py, &uris, &layer_roots)?;
        let fetch_items = fetch_items_from_slots(&slots);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let refs: Vec<(&str, Option<LdsTimestamp>)> =
                fetch_items.iter().map(|(n, v)| (n.as_str(), *v)).collect();
            let fetch_results = inner.batch_get_raw(&refs, concurrency).await;

            // Parse JSON outside the GIL so deserialization is parallel.
            let parsed_results: Vec<Result<(serde_json::Value, SystemMetadata, usize), _>> =
                fetch_results
                    .into_iter()
                    .map(|r| {
                        r.and_then(|(data, meta, layer_idx)| {
                            match &meta.content_type {
                                ContentType::Json => {}
                                other => {
                                    return Err(LiminalDsError::UnsupportedContentType {
                                        content_type: format!("{:?}", other),
                                    });
                                }
                            }
                            let value: serde_json::Value =
                                serde_json::from_slice(&data)?;
                            Ok((value, meta, layer_idx))
                        })
                    })
                    .collect();

            Python::attach(|py| {
                assemble_batch_list(
                    py,
                    &slots,
                    parsed_results,
                    |py, (value, meta, layer_idx)| {
                        let py_obj = serde_value_to_py(py, value)?;
                        let layer = get_layer(&inner, layer_idx)?;
                        let py_meta: Bound<'_, PyAny> =
                            metadata_to_dict(py, meta, layer)?.into_bound(py);
                        PyTuple::new(py, [py_obj, py_meta]).map(|t| t.into_any())
                    },
                )
            })
        })
    }

    /// Fetch multiple items concurrently with automatic type-based deserialization.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// ``(object, metadata_dict)`` tuple (on success) or an exception object
    /// (on per-item failure).  The ``object`` type depends on the item's
    /// stored ``content_type``:
    ///
    /// - ``json`` → deserialized Python object (``dict``, ``list``, etc.)
    /// - ``arrow`` → ``pyarrow.RecordBatch``
    /// - ``binary`` → ``bytes``
    ///
    /// A failed item does **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get_auto(uris)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         data, meta = r
    ///         print(meta["name"], type(data).__name__)
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_auto<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        let inner = self.inner.clone();
        let layer_roots: Vec<String> =
            inner.layer_roots().iter().map(|s| s.to_string()).collect();

        let slots = resolve_batch_uris(py, &uris, &layer_roots)?;
        let fetch_items = fetch_items_from_slots(&slots);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let refs: Vec<(&str, Option<LdsTimestamp>)> =
                fetch_items.iter().map(|(n, v)| (n.as_str(), *v)).collect();
            let fetch_results = inner.batch_get_raw(&refs, concurrency).await;

            // Deserialize outside the GIL based on content_type.
            let parsed_results: Vec<Result<(ParsedItem, SystemMetadata, usize), _>> =
                fetch_results
                    .into_iter()
                    .map(|r| {
                        r.and_then(|(data, meta, layer_idx)| {
                            let parsed = match &meta.content_type {
                                ContentType::Json => {
                                    let value: serde_json::Value =
                                        serde_json::from_slice(&data)?;
                                    ParsedItem::Json(value)
                                }
                                ContentType::Arrow { .. } => {
                                    let batch = liminalds_core::arrow::decode(&data)?;
                                    ParsedItem::Arrow(batch)
                                }
                                ContentType::Binary { .. } => ParsedItem::Binary(data),
                                ContentType::Deleted => {
                                    return Err(LiminalDsError::UnsupportedContentType {
                                        content_type: "deleted".to_string(),
                                    });
                                }
                            };
                            Ok((parsed, meta, layer_idx))
                        })
                    })
                    .collect();

            Python::attach(|py| {
                assemble_batch_list(
                    py,
                    &slots,
                    parsed_results,
                    |py, (parsed, meta, layer_idx)| {
                        let py_obj = match parsed {
                            ParsedItem::Json(value) => serde_value_to_py(py, value)?,
                            ParsedItem::Arrow(batch) => recordbatch_to_py(py, batch)?,
                            ParsedItem::Binary(data) => {
                                PyBytes::new(py, &data).into_any()
                            }
                        };
                        let layer = get_layer(&inner, layer_idx)?;
                        let py_meta: Bound<'_, PyAny> =
                            metadata_to_dict(py, meta, layer)?.into_bound(py);
                        PyTuple::new(py, [py_obj, py_meta]).map(|t| t.into_any())
                    },
                )
            })
        })
    }

    /// Retrieve `name` as a pyarrow RecordBatch.
    /// Returns `(RecordBatch, metadata_dict)`.
    ///
    /// ```python
    /// batch, meta = await store.get_arrow("my/table")
    /// ```
    #[pyo3(signature = (name, version=None))]
    fn get_arrow<'py>(
        &self,
        py: Python<'py>,
        name: String,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            // Verify content type is Arrow
            match &meta.content_type {
                ContentType::Arrow { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected arrow content type, got {:?}",
                        other
                    )));
                }
            }

            // Decode Feather → Arrow RecordBatch in Rust (no GIL needed)
            let batch = liminalds_core::arrow::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                // Export to pyarrow via Arrow C Data Interface (cheap pointer handoff)
                let py_batch = recordbatch_to_py(py, batch)?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_batch, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Store a pandas DataFrame under `name`. Returns a metadata dict.
    ///
    /// ```python
    /// meta = await store.put_pandas("my/data", df, compression="lz4")
    /// ```
    #[pyo3(signature = (name, df, compression="lz4", preserve_index=false, user_metadata=None))]
    fn put_pandas<'py>(
        &self,
        py: Python<'py>,
        name: String,
        df: &Bound<'py, PyAny>,
        compression: &str,
        preserve_index: bool,
        user_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let comp = parse_compression(compression)?;
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        lazy_import(py, "pandas", "put_pandas")?;
        let pa = lazy_import(py, "pyarrow", "put_pandas")?;

        // Convert DataFrame → pyarrow.Table
        let kwargs = PyDict::new(py);
        kwargs.set_item("preserve_index", preserve_index)?;
        let table = pa
            .getattr("Table")?
            .call_method("from_pandas", (df,), Some(&kwargs))?;

        // Serialize Table → Feather bytes (reuses existing helper)
        let feather_bytes = py_arrow_to_feather_bytes(py, &table, comp)?;
        let data = Bytes::from(feather_bytes);
        let ct = ContentType::Arrow { compression: comp };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put(&name, data, ct, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve `name` as a pandas DataFrame.
    /// Returns `(DataFrame, metadata_dict)`.
    ///
    /// ```python
    /// df, meta = await store.get_pandas("my/data")
    /// ```
    #[pyo3(signature = (name, version=None))]
    fn get_pandas<'py>(
        &self,
        py: Python<'py>,
        name: String,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        let version_ts: Option<LdsTimestamp> = match version {
            None => None,
            Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
        };

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            // Verify content type is Arrow
            match &meta.content_type {
                ContentType::Arrow { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected arrow content type, got {:?}",
                        other
                    )));
                }
            }

            // Decode Feather → Arrow RecordBatch in Rust (no GIL needed)
            let batch = liminalds_core::arrow::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                lazy_import(py, "pandas", "get_pandas")?;
                lazy_import(py, "pyarrow", "get_pandas")?;

                // Export Arrow → pyarrow via FFI (cheap pointer handoff)
                let py_batch = recordbatch_to_py(py, batch)?;

                // Convert to DataFrame (zero-copy for numerics)
                let df = py_batch.call_method0("to_pandas")?;

                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [df, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List items, optionally filtered by `prefix`. Returns a list of metadata dicts.
    #[pyo3(signature = (prefix=None))]
    fn list<'py>(&self, py: Python<'py>, prefix: Option<String>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.list(prefix.as_deref()).await.map_err(map_err)?;

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for (meta, layer_idx) in results {
                    let layer = get_layer(&inner, layer_idx)?;
                    list.append(metadata_to_dict(py, meta, layer)?)?;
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
                for (meta, layer_idx) in results {
                    let layer = get_layer(&inner, layer_idx)?;
                    list.append(metadata_to_dict(py, meta, layer)?)?;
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

    // -- Typed accessor factories ---------------------------------------------

    /// Return a name-bound JSON accessor.
    ///
    /// ```python
    /// js = store.json("config/settings")
    /// meta = await js.put({"key": "value"})
    /// data, meta = await js.get()
    /// ```
    fn json(&self, name: String) -> PyJsonAccessor {
        PyJsonAccessor {
            inner: self.inner.clone(),
            name,
        }
    }

    /// Return a name-bound Arrow accessor.
    ///
    /// ```python
    /// ar = store.arrow("models/embeddings")
    /// meta = await ar.put(record_batch)
    /// batch, meta = await ar.get()
    /// ```
    #[pyo3(signature = (name, compression="lz4"))]
    fn arrow(&self, name: String, compression: &str) -> PyResult<PyArrowAccessor> {
        let comp = parse_compression(compression)?;
        Ok(PyArrowAccessor {
            inner: self.inner.clone(),
            name,
            compression: comp,
        })
    }

    /// Return a name-bound binary accessor.
    ///
    /// ```python
    /// bin = store.binary("attachments/report", mime_type="application/pdf")
    /// meta = await bin.put(pdf_bytes)
    /// data, meta = await bin.get()
    /// ```
    #[pyo3(signature = (name, mime_type="application/octet-stream"))]
    fn binary(&self, name: String, mime_type: &str) -> PyBinaryAccessor {
        PyBinaryAccessor {
            inner: self.inner.clone(),
            name,
            mime_type: mime_type.to_string(),
        }
    }

    /// Returns the S3 root URLs for all layers.
    #[getter]
    fn layers(&self) -> Vec<String> {
        self.inner.layer_roots().iter().map(|s| s.to_string()).collect()
    }
}

// ---------------------------------------------------------------------------
// Module-level functions
// ---------------------------------------------------------------------------

/// Convert a LDS timestamp string to a timezone-aware UTC `datetime.datetime`.
#[pyfunction]
fn lds_to_datetime(py: Python<'_>, cds: &str) -> PyResult<Py<PyAny>> {
    let ts = cds
        .parse::<LdsTimestamp>()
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

/// Convert a timezone-aware `datetime.datetime` to a LDS timestamp string.
#[pyfunction]
fn datetime_to_lds(py: Python<'_>, dt: &Bound<'_, PyAny>) -> PyResult<String> {
    Ok(py_datetime_to_lds_timestamp(py, dt)?.to_string())
}

// ---------------------------------------------------------------------------
// LdsUri Python class
// ---------------------------------------------------------------------------

/// A parsed liminal_ds URI identifying an item (optionally at a specific version).
///
/// Supports both absolute (`lds://{bucket}/{prefix}/{name}?version=...`) and
/// relative (`{name}?version=...`) forms.
///
/// ```python
/// from liminalds import LdsUri
///
/// # Parse
/// uri = LdsUri.parse("features/extraction?version=LDS20260308.143022.518734Z")
/// uri.name       # "features/extraction"
/// uri.version    # "LDS20260308.143022.518734Z"
/// uri.is_absolute  # False
///
/// # Construct relative
/// uri = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
/// str(uri)  # "features/extraction?version=LDS20260308.143022.518734Z"
///
/// # Construct absolute
/// uri = LdsUri.absolute("s3://my-bucket/relatrix", "features/extraction", "LDS20260308.143022.518734Z")
/// str(uri)  # "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
/// ```
#[pyclass(name = "LdsUri", module = "liminalds")]
pub struct PyLdsUri {
    inner: LdsUri,
}

#[pymethods]
impl PyLdsUri {
    /// Parse a URI string (absolute or relative).
    #[staticmethod]
    fn parse(s: &str) -> PyResult<Self> {
        LdsUri::parse(s)
            .map(|inner| PyLdsUri { inner })
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Create a relative URI pinned to a specific version.
    #[staticmethod]
    fn relative(name: &str, version: &str) -> PyResult<Self> {
        let ts = version
            .parse::<LdsTimestamp>()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(PyLdsUri {
            inner: LdsUri::relative(name, &ts),
        })
    }

    /// Create a relative URI referring to the latest version (no version pinned).
    #[staticmethod]
    fn relative_unversioned(name: &str) -> Self {
        PyLdsUri {
            inner: LdsUri::relative_unversioned(name),
        }
    }

    /// Create an absolute URI from an S3 root URL, item name, and version.
    ///
    /// ```python
    /// uri = LdsUri.absolute("s3://my-bucket/relatrix", "features/extraction", "LDS20260308.143022.518734Z")
    /// str(uri)  # "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
    /// ```
    #[staticmethod]
    fn absolute(s3_root: &str, name: &str, version: &str) -> PyResult<Self> {
        let layer = liminalds_core::Layer::new(s3_root);
        match layer.bucket_and_prefix() {
            Some((bucket, _)) if !bucket.is_empty() => {}
            _ => {
                return Err(PyValueError::new_err(format!(
                    "Invalid S3 root URL: '{s3_root}' (must be 's3://{{bucket}}[/{{prefix}}]' with a non-empty bucket)"
                )));
            }
        }
        let ts = version
            .parse::<LdsTimestamp>()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(PyLdsUri {
            inner: LdsUri::absolute(&layer, name, &ts),
        })
    }

    /// Create an absolute URI referring to the latest version (no version pinned).
    #[staticmethod]
    fn absolute_unversioned(s3_root: &str, name: &str) -> PyResult<Self> {
        let layer = liminalds_core::Layer::new(s3_root);
        match layer.bucket_and_prefix() {
            Some((bucket, _)) if !bucket.is_empty() => {}
            _ => {
                return Err(PyValueError::new_err(format!(
                    "Invalid S3 root URL: '{s3_root}' (must be 's3://{{bucket}}[/{{prefix}}]' with a non-empty bucket)"
                )));
            }
        }
        Ok(PyLdsUri {
            inner: LdsUri::absolute_unversioned(&layer, name),
        })
    }

    /// Item name.
    #[getter]
    fn name(&self) -> &str {
        &self.inner.name
    }

    /// Version string, or None if unversioned.
    #[getter]
    fn version(&self) -> Option<String> {
        self.inner.version.map(|v| v.to_string())
    }

    /// S3 bucket, or None for relative URIs.
    #[getter]
    fn bucket(&self) -> Option<&str> {
        self.inner.bucket.as_deref()
    }

    /// S3 key prefix, or None for relative/unresolved URIs.
    #[getter]
    fn prefix(&self) -> Option<&str> {
        self.inner.prefix.as_deref()
    }

    /// True if this URI specifies a version.
    #[getter]
    fn is_versioned(&self) -> bool {
        self.inner.is_versioned()
    }

    /// True if this is an absolute URI (has a bucket).
    #[getter]
    fn is_absolute(&self) -> bool {
        self.inner.is_absolute()
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        let s = self.inner.to_string();
        let escaped: String = s.chars().flat_map(|c| c.escape_default()).collect();
        format!("LdsUri('{escaped}')")
    }

    fn __eq__(&self, other: &PyLdsUri) -> bool {
        self.inner == other.inner
    }

    fn __hash__(&self) -> isize {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.inner.hash(&mut hasher);
        let h = hasher.finish() as isize;
        // Python reserves -1 as an error sentinel for __hash__
        if h == -1 { -2 } else { h }
    }
}

// ---------------------------------------------------------------------------
// Module init
// ---------------------------------------------------------------------------

/// The `liminalds._liminalds` native extension module.
#[pymodule(name = "_liminalds")]
fn liminalds(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyLiminalDS>()?;
    m.add_class::<PyLdsUri>()?;
    m.add_class::<PyJsonAccessor>()?;
    m.add_class::<PyArrowAccessor>()?;
    m.add_class::<PyBinaryAccessor>()?;
    m.add_function(wrap_pyfunction!(lds_to_datetime, m)?)?;
    m.add_function(wrap_pyfunction!(datetime_to_lds, m)?)?;
    m.add_function(wrap_pyfunction!(_resolve_uri, m)?)?;
    Ok(())
}
