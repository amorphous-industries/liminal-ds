use std::sync::{Arc, OnceLock};

use futures_util::StreamExt;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use arrow::record_batch::RecordBatchIterator;
use bytes::Bytes;
use chrono::{Datelike, Timelike};
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDateTime, PyDict, PyFloat, PyList, PyNone, PyString, PyTuple, PyTzInfo};
use uuid::Uuid;

use liminal_ds::{
    FeatherCompression, JsonCompression, ContentType, Layer, LdsTimestamp, LdsUri, ListEntry,
    LiminalDS, LiminalDsError, SystemMetadata, json_codec,
};

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

fn map_err(e: LiminalDsError) -> PyErr {
    match e {
        LiminalDsError::ItemNotFound { ref name } => {
            tracing::debug!(error = %e, name = %name, "item not found");
            PyKeyError::new_err(format!("Item not found: '{name}'"))
        }
        LiminalDsError::InvalidLdsTimestamp { ref value, ref reason } => {
            tracing::debug!(error = %e, "invalid timestamp");
            PyValueError::new_err(format!("Invalid LDS timestamp '{value}': {reason}"))
        }
        LiminalDsError::UnsupportedContentType { ref content_type } => {
            tracing::debug!(error = %e, "unsupported content type");
            PyValueError::new_err(format!("Unsupported content type: '{content_type}'"))
        }
        LiminalDsError::InvalidItemName { .. }
        | LiminalDsError::VersionedWriteUri { .. }
        | LiminalDsError::WriteLayerMismatch { .. }
        | LiminalDsError::InvalidUriScheme { .. }
        | LiminalDsError::ConflictingVersion { .. }
        | LiminalDsError::ReadLayerMismatch { .. }
        | LiminalDsError::VersionedUriNotAccepted { .. }
        | LiminalDsError::InvalidParentUri { .. }
        | LiminalDsError::InvalidLdsUri { .. } => {
            tracing::debug!(error = %e, "validation error");
            PyValueError::new_err(e.to_string())
        }
        other => {
            tracing::warn!(error = %other, "unexpected error");
            PyRuntimeError::new_err(other.to_string())
        }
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
        ContentType::Json { compression } => {
            dict.set_item("type", "json")?;
            dict.set_item("compression", compression.to_string())?;
        }
        ContentType::Feather { compression } => {
            dict.set_item("type", "feather")?;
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

    let is_deleted = matches!(meta.content_type, ContentType::Deleted);
    dict.set_item("is_deleted", is_deleted)?;

    // Absolute versioned URI for this item.
    let uri = LdsUri::absolute(layer, &meta.name, &meta.version, Some(meta.id));
    dict.set_item("uri", uri.to_string())?;

    Ok(dict.into_any().unbind())
}

/// Convert a lightweight `ListEntry` to a Python dict with keys:
/// `name`, `version`, `is_deleted`, `uri`.
fn list_entry_to_dict(py: Python<'_>, entry: ListEntry, layer: &Layer) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &entry.name)?;
    dict.set_item("version", entry.version.to_string())?;
    dict.set_item("is_deleted", entry.is_deleted)?;
    dict.set_item("id", entry.id.to_string())?;
    let uri = LdsUri::absolute(layer, &entry.name, &entry.version, Some(entry.id));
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

/// Parse a Python string into a `FeatherCompression` value.
fn parse_compression(s: &str) -> PyResult<FeatherCompression> {
    s.parse::<FeatherCompression>()
        .map_err(|e| PyValueError::new_err(e))
}

/// Parse a Python string into a `JsonCompression` value.
fn parse_json_compression(s: &str) -> PyResult<JsonCompression> {
    s.parse::<JsonCompression>()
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

/// Check if a Python object is a bytes-like type (bytes, bytearray, memoryview).
///
/// We cannot use `data.extract::<Vec<u8>>()` because PyO3 will happily extract
/// a `list[int]` as `Vec<u8>`, which is not what we want for auto-serialization
/// dispatch.
fn is_bytes_like(data: &Bound<'_, PyAny>) -> bool {
    data.is_instance_of::<PyBytes>()
        || data
            .get_type()
            .name()
            .is_ok_and(|n| n == "bytearray" || n == "memoryview")
}

/// Parse a UUID string, returning `PyValueError` on invalid input.
fn parse_uuid(s: &str) -> PyResult<Uuid> {
    s.parse::<Uuid>()
        .map_err(|e| PyValueError::new_err(format!("invalid UUID '{s}': {e}")))
}

/// Parse an optional UUID string, returning `PyValueError` on invalid input.
fn parse_optional_uuid(s: Option<&str>) -> PyResult<Option<Uuid>> {
    s.map(parse_uuid).transpose()
}

/// Serialize a pyarrow RecordBatch/Table to Feather v2 bytes.
///
/// Phase 1 briefly holds the GIL to transfer data from pyarrow to Rust
/// RecordBatches via the Arrow C Stream Interface. For Tables the chunks are
/// streamed directly — no `combine_chunks()` copy needed. Phase 2 releases
/// the GIL and encodes the batches to Feather bytes entirely in Rust.
fn py_arrow_to_feather_bytes(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    compression: FeatherCompression,
) -> PyResult<Vec<u8>> {
    // Phase 1: brief GIL hold — FFI pointer handoff
    let (schema, batches) = py_to_batches(py, data)?;

    // Phase 2: GIL-free Rust encoding
    let bytes = py.detach(move || {
        liminal_ds::feather::encode_batches(&schema, &batches, compression)
    }).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    Ok(bytes.to_vec())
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

/// Import a pyarrow RecordBatch/Table into Rust RecordBatches via the Arrow C Stream Interface.
///
/// Returns `(schema, batches)` where schema carries top-level metadata (e.g.
/// pandas index info). For Tables the chunks stream through directly — no
/// `combine_chunks()` copy is performed.
fn py_to_batches(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
) -> PyResult<(arrow::datatypes::SchemaRef, Vec<RecordBatch>)> {
    let pa = lazy_import(py, "pyarrow", "Arrow support")?;

    // Normalize to a RecordBatchReader regardless of input type.
    // Tables stream their existing chunks; no combine_chunks() needed.
    let reader = if data.is_instance(&pa.getattr("Table")?)? {
        data.call_method0("to_reader")?
    } else {
        // RecordBatch → single-batch reader
        pa.getattr("RecordBatchReader")?
            .call_method1("from_batches", (
                data.getattr("schema")?,
                PyList::new(py, &[data])?,
            ))?
    };

    // Allocate FFI stream on the heap; use a guard so the Box is reclaimed
    // even if _export_to_c fails (avoids a leak flagged in review).
    let mut ffi_stream = Box::new(FFI_ArrowArrayStream::empty());
    let stream_ptr = &mut *ffi_stream as *mut FFI_ArrowArrayStream;
    reader.call_method1("_export_to_c", (stream_ptr as usize,))?;

    // Consume the stream into Rust RecordBatches.
    // ArrowArrayStreamReader takes ownership of the stream contents (not the Box).
    let arrow_reader = ArrowArrayStreamReader::try_new(*ffi_stream)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    // Cache the stream-level schema — it carries custom metadata (e.g. pandas
    // index info) that individual batches produced by the iterator do not.
    let schema = arrow_reader.schema();

    let batches: Vec<RecordBatch> = arrow_reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    // Guarantee at least one batch so encode_batches always produces a valid
    // IPC file (mirrors the old py_to_recordbatch empty-stream guard).
    if batches.is_empty() {
        return Ok((schema.clone(), vec![RecordBatch::new_empty(schema)]));
    }

    Ok((schema, batches))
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

/// Intermediate type for `batch_get` — holds a deserialized item
/// parsed outside the GIL, ready for conversion to a Python object.
enum ParsedItem {
    Json(serde_json::Value),
    Feather(RecordBatch),
    Binary(Bytes),
}

/// Parse raw item bytes into a `ParsedItem` based on content type.
///
/// Shared by `get`, `get_by_id`, and `batch_get_by_id` so that content-type
/// handling stays in one place for those code paths.
fn parse_item_bytes(data: Bytes, content_type: &ContentType) -> PyResult<ParsedItem> {
    match content_type {
        ContentType::Json { compression } => {
            let decompressed = json_codec::decompress(data, *compression)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let value: serde_json::Value = serde_json::from_slice(&decompressed)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(ParsedItem::Json(value))
        }
        ContentType::Feather { .. } => {
            let batch = liminal_ds::feather::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(ParsedItem::Feather(batch))
        }
        ContentType::Binary { .. } => Ok(ParsedItem::Binary(data)),
        ContentType::Deleted => Err(PyKeyError::new_err("Item has been deleted")),
    }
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
// Python class
// ---------------------------------------------------------------------------

/// Python wrapper around `liminal_ds::LiminalDS`.
#[pyclass(name = "LiminalDS", module = "liminal_ds")]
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
                .map_err(|e| LiminalDsError::S3(format!("failed to create tokio runtime: {e}")))?;
            rt.block_on(LiminalDS::new(layers))
        });
        // Release the GIL while waiting for the spawned thread.
        let result = py.detach(|| handle.join());
        let ds = result
            .map_err(|e| PyRuntimeError::new_err(format!("LiminalDS init panicked: {e:?}")))?
            .map_err(map_err)?;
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
    ///
    /// `data` can be a bytes-like object (`bytes`, `bytearray`, `memoryview`)
    /// for any content type, or a native Python object that will be
    /// auto-serialized based on `content_type`:
    ///
    /// - `"binary"` — `data` must be bytes-like
    /// - `"json"` — bytes-like or Python object; optionally compressed
    ///   before storage (same path as `put_json`)
    /// - `"feather"` — bytes-like stored directly; a pyarrow RecordBatch/Table
    ///   is serialized via Feather; a pandas DataFrame is first converted to
    ///   a pyarrow Table (same path as `put_dataframe`)
    ///
    /// `compression` defaults to `"default"`, which resolves per content type:
    /// `"lz4"` for feather, `"none"` for json. Explicit values: `"none"`,
    /// `"lz4"`, `"zstd"`.
    ///
    /// `name` may be a bare item name or an unversioned `lds://` URI
    /// matching the store's write layer.
    #[pyo3(signature = (name, data, content_type, user_metadata=None, mime_type=None, compression="default"))]
    fn put<'py>(
        &self,
        py: Python<'py>,
        name: String,
        data: &Bound<'py, PyAny>,
        content_type: String,
        user_metadata: Option<&Bound<'py, PyAny>>,
        mime_type: Option<String>,
        compression: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        match content_type.as_str() {
            "binary" => {
                let raw: Vec<u8> = data.extract().map_err(|_| {
                    PyValueError::new_err("put() with content_type='binary' requires bytes-like data (bytes, bytearray, or memoryview)")
                })?;
                let ct = ContentType::Binary {
                    mime_type: mime_type.unwrap_or_else(|| "application/octet-stream".to_string()),
                };
                let data = Bytes::from(raw);
                pyo3_async_runtimes::tokio::future_into_py(py, async move {
                    let meta = inner.put(&name, data, ct, user_meta).await.map_err(map_err)?;
                    let wl = get_write_layer(&inner)?;
                    Python::attach(|py| metadata_to_dict(py, meta, wl))
                })
            }
            "json" => {
                let json_comp = if compression == "default" {
                    JsonCompression::None
                } else {
                    parse_json_compression(compression)?
                };
                if is_bytes_like(data) {
                    // Raw bytes-like path (bytes, bytearray, memoryview) — compress & store
                    let raw: Vec<u8> = data.extract()?;
                    let compressed = json_codec::compress(raw, json_comp)
                        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                    let ct = ContentType::Json { compression: json_comp };
                    pyo3_async_runtimes::tokio::future_into_py(py, async move {
                        let meta = inner.put(&name, compressed, ct, user_meta).await.map_err(map_err)?;
                        let wl = get_write_layer(&inner)?;
                        Python::attach(|py| metadata_to_dict(py, meta, wl))
                    })
                } else {
                    // Python object → json.dumps → serde_json::Value (same as put_json)
                    let json_mod = py.import("json")?;
                    let json_str: String = json_mod.call_method1("dumps", (data,))?.extract()?;
                    let value: serde_json::Value = serde_json::from_str(&json_str)
                        .map_err(|e| PyValueError::new_err(e.to_string()))?;
                    pyo3_async_runtimes::tokio::future_into_py(py, async move {
                        let meta = inner.put_json(&name, &value, json_comp, user_meta).await.map_err(map_err)?;
                        let wl = get_write_layer(&inner)?;
                        Python::attach(|py| metadata_to_dict(py, meta, wl))
                    })
                }
            }
            "feather" => {
                let comp = if compression == "default" {
                    FeatherCompression::Lz4
                } else {
                    parse_compression(compression)?
                };
                if is_bytes_like(data) {
                    // Raw bytes-like path (bytes, bytearray, memoryview) — store directly
                    let raw: Vec<u8> = data.extract()?;
                    let ct = ContentType::Feather { compression: comp };
                    let data = Bytes::from(raw);
                    pyo3_async_runtimes::tokio::future_into_py(py, async move {
                        let meta = inner.put(&name, data, ct, user_meta).await.map_err(map_err)?;
                        let wl = get_write_layer(&inner)?;
                        Python::attach(|py| metadata_to_dict(py, meta, wl))
                    })
                } else {
                    // Check if it's a pandas DataFrame — convert to pyarrow Table first
                    let arrow_data = if py.import("pandas").is_ok()
                        && data.is_instance(
                            &py.import("pandas")?.getattr("DataFrame")?,
                        )?
                    {
                        let pa = lazy_import(py, "pyarrow", "put")?;
                        let kwargs = PyDict::new(py);
                        kwargs.set_item("preserve_index", false)?;
                        pa.getattr("Table")?
                            .call_method("from_pandas", (data,), Some(&kwargs))?
                    } else {
                        data.clone()
                    };
                    let feather_bytes = py_arrow_to_feather_bytes(py, &arrow_data, comp)?;
                    let ct = ContentType::Feather { compression: comp };
                    let data = Bytes::from(feather_bytes);
                    pyo3_async_runtimes::tokio::future_into_py(py, async move {
                        let meta = inner.put(&name, data, ct, user_meta).await.map_err(map_err)?;
                        let wl = get_write_layer(&inner)?;
                        Python::attach(|py| metadata_to_dict(py, meta, wl))
                    })
                }
            }
            other => Err(PyValueError::new_err(format!(
                "Unknown content type: '{other}'"
            ))),
        }
    }

    /// Store a pyarrow RecordBatch or Table under `name`. Returns a metadata dict.
    ///
    /// `name` may be a bare item name or an unversioned `lds://` URI
    /// matching the store's write layer.
    ///
    /// ```python
    /// meta = await store.put_feather("my/table", record_batch, compression="lz4")
    /// ```
    #[pyo3(signature = (name, data, compression="lz4", user_metadata=None))]
    fn put_feather<'py>(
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

        // Serialize via FFI handoff + GIL-free Rust encoding (see py_arrow_to_feather_bytes).
        let feather_bytes = py_arrow_to_feather_bytes(py, data, comp)?;
        let data = Bytes::from(feather_bytes);

        let ct = ContentType::Feather { compression: comp };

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
    /// Returns `(data, metadata_dict)`.
    ///
    /// The returned `data` is automatically deserialized based on the stored
    /// `content_type`:
    ///
    /// - `json` → Python object (dict, list, etc.)
    /// - `feather` → `pyarrow.RecordBatch`
    /// - `binary` → `bytes`
    ///
    /// `name` may be a bare item name or an `lds://` URI.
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

            let parsed = parse_item_bytes(data, &meta.content_type)?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_data = match parsed {
                    ParsedItem::Json(value) => serde_value_to_py(py, value)?,
                    ParsedItem::Feather(batch) => recordbatch_to_py(py, batch)?,
                    ParsedItem::Binary(data) => PyBytes::new(py, &data).into_any(),
                };
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_data, py_meta])?.into_any().unbind())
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

    /// Fetch metadata for multiple items by UUID concurrently.
    ///
    /// Each element of `ids` is a UUID string. Returns a list of the same
    /// length as `ids`. Each element is either a metadata dict (on success)
    /// or an exception object (on per-item failure).
    ///
    /// ```python
    /// results = await store.batch_get_metadata_by_id(ids, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         print(r["name"], r["version"])
    /// ```
    #[pyo3(signature = (ids, *, concurrency=None))]
    fn batch_get_metadata_by_id<'py>(
        &self,
        py: Python<'py>,
        ids: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        // Parse UUIDs eagerly; record per-slot errors for invalid ones.
        let parsed_ids: Vec<Result<Uuid, PyErr>> =
            ids.into_iter().map(|s| parse_uuid(&s)).collect();

        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut results: Vec<Option<Result<(SystemMetadata, usize), PyErr>>> =
                (0..parsed_ids.len()).map(|_| None).collect();
            let mut valid_indices: Vec<usize> = Vec::new();
            let mut valid_uuids: Vec<Uuid> = Vec::new();

            for (idx, parsed) in parsed_ids.into_iter().enumerate() {
                match parsed {
                    Ok(uuid) => {
                        valid_indices.push(idx);
                        valid_uuids.push(uuid);
                    }
                    Err(e) => {
                        results[idx] = Some(Err(e));
                    }
                }
            }

            let fetch_results = inner
                .batch_get_metadata_by_id(&valid_uuids, concurrency)
                .await;

            for (fetch_idx, fetch_result) in fetch_results.into_iter().enumerate() {
                let orig_idx = valid_indices[fetch_idx];
                results[orig_idx] = Some(match fetch_result {
                    Ok(pair) => Ok(pair),
                    Err(e) => Err(map_err(e)),
                });
            }

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for slot in results {
                    let result = slot.ok_or_else(|| {
                        PyRuntimeError::new_err(
                            "internal error: missing batch_get_metadata_by_id result",
                        )
                    })?;
                    match result {
                        Ok((meta, layer_idx)) => {
                            let layer = get_layer(&inner, layer_idx)?;
                            let py_meta = metadata_to_dict(py, meta, layer)?;
                            list.append(py_meta.into_bound(py))?;
                        }
                        Err(e) => {
                            list.append(e.value(py))?;
                        }
                    }
                }
                Ok(list.into_any().unbind())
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

    /// Fetch Feather RecordBatches for multiple items concurrently.
    ///
    /// Each element of `uris` is an absolute ``lds://`` URI or a relative URI
    /// (``"name"`` or ``"name?version=..."``).  Absolute URIs are resolved
    /// against the store's layers.
    ///
    /// Returns a list of the same length as `uris`.  Each element is either a
    /// ``(pyarrow.RecordBatch, metadata_dict)`` tuple (on success) or an
    /// exception object (on per-item failure).  Items whose stored content type
    /// is not Feather produce a per-item ``ValueError``.  A failed item does
    /// **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get_feather(uris, concurrency=20)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         batch, meta = r
    ///         print(meta["name"], batch.num_rows, "rows")
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get_feather<'py>(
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
            let fetch_results = inner.batch_get_feather(&refs, concurrency).await;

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
                            let compression = match &meta.content_type {
                                ContentType::Json { compression } => *compression,
                                other => {
                                    return Err(LiminalDsError::UnsupportedContentType {
                                        content_type: format!("{:?}", other),
                                    });
                                }
                            };
                            let decompressed = json_codec::decompress(data, compression)?;
                            let value: serde_json::Value =
                                serde_json::from_slice(&decompressed)?;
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
    /// - ``feather`` → ``pyarrow.RecordBatch``
    /// - ``binary`` → ``bytes``
    ///
    /// A failed item does **not** abort the batch.
    ///
    /// ```python
    /// results = await store.batch_get(uris)
    /// for r in results:
    ///     if isinstance(r, Exception):
    ///         print("error:", r)
    ///     else:
    ///         data, meta = r
    ///         print(meta["name"], type(data).__name__)
    /// ```
    #[pyo3(signature = (uris, *, concurrency=None))]
    fn batch_get<'py>(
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
                                ContentType::Json { compression } => {
                                    let decompressed = json_codec::decompress(data, *compression)?;
                                    let value: serde_json::Value =
                                        serde_json::from_slice(&decompressed)?;
                                    ParsedItem::Json(value)
                                }
                                ContentType::Feather { .. } => {
                                    let batch = liminal_ds::feather::decode(&data)?;
                                    ParsedItem::Feather(batch)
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
                            ParsedItem::Feather(batch) => recordbatch_to_py(py, batch)?,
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
    /// `name` may be a bare item name or an `lds://` URI.
    ///
    /// ```python
    /// batch, meta = await store.get_feather("my/table")
    /// ```
    #[pyo3(signature = (name, version=None))]
    fn get_feather<'py>(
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

            // Verify content type is Feather
            match &meta.content_type {
                ContentType::Feather { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected feather content type, got {:?}",
                        other
                    )));
                }
            }

            // Decode Feather → Arrow RecordBatch in Rust (no GIL needed)
            let batch = liminal_ds::feather::decode(&data)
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
    /// `name` may be a bare item name or an unversioned `lds://` URI
    /// matching the store's write layer.
    ///
    /// ```python
    /// meta = await store.put_dataframe("my/data", df, compression="lz4")
    /// ```
    #[pyo3(signature = (name, df, compression="lz4", preserve_index=false, user_metadata=None))]
    fn put_dataframe<'py>(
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

        lazy_import(py, "pandas", "put_dataframe")?;
        let pa = lazy_import(py, "pyarrow", "put_dataframe")?;

        // Convert DataFrame → pyarrow.Table
        let kwargs = PyDict::new(py);
        kwargs.set_item("preserve_index", preserve_index)?;
        let table = pa
            .getattr("Table")?
            .call_method("from_pandas", (df,), Some(&kwargs))?;

        // Serialize Table → Feather bytes (reuses existing helper)
        let feather_bytes = py_arrow_to_feather_bytes(py, &table, comp)?;
        let data = Bytes::from(feather_bytes);
        let ct = ContentType::Feather { compression: comp };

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
    /// `name` may be a bare item name or an `lds://` URI.
    ///
    /// ```python
    /// df, meta = await store.get_dataframe("my/data")
    /// ```
    #[pyo3(signature = (name, version=None))]
    fn get_dataframe<'py>(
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

            // Verify content type is Feather
            match &meta.content_type {
                ContentType::Feather { .. } => {}
                other => {
                    return Err(PyValueError::new_err(format!(
                        "expected feather content type, got {:?}",
                        other
                    )));
                }
            }

            // Decode Feather → Arrow RecordBatch in Rust (no GIL needed)
            let batch = liminal_ds::feather::decode(&data)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                lazy_import(py, "pandas", "get_dataframe")?;
                lazy_import(py, "pyarrow", "get_dataframe")?;

                // Export Arrow → pyarrow via FFI (cheap pointer handoff)
                let py_batch = recordbatch_to_py(py, batch)?;

                // Convert to DataFrame (zero-copy for numerics)
                let df = py_batch.call_method0("to_pandas")?;

                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [df, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Store a JSON-serializable Python object under `name`. Returns a metadata dict.
    ///
    /// `name` may be a bare item name or an unversioned `lds://` URI
    /// matching the store's write layer.
    ///
    /// Serialization (Python → serde_json::Value) happens while holding the
    /// GIL; the S3 write runs GIL-free in Rust/tokio.
    ///
    /// ```python
    /// meta = await store.put_json("config/settings", {"key": "value"})
    /// ```
    #[pyo3(signature = (name, data, user_metadata=None, *, compression="none"))]
    fn put_json<'py>(
        &self,
        py: Python<'py>,
        name: String,
        data: &Bound<'py, PyAny>,
        user_metadata: Option<&Bound<'py, PyAny>>,
        compression: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let comp = parse_json_compression(compression)?;
        let user_meta = py_user_metadata_to_json(py, user_metadata)?;

        // Convert Python object → serde_json::Value while we hold the GIL.
        let json_mod = py.import("json")?;
        let json_str: String = json_mod.call_method1("dumps", (data,))?.extract()?;
        let value: serde_json::Value = serde_json::from_str(&json_str)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        // Delegate to Rust put_json — serializes to bytes and compresses GIL-free.
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let meta = inner
                .put_json(&name, &value, comp, user_meta)
                .await
                .map_err(map_err)?;
            let wl = get_write_layer(&inner)?;
            Python::attach(|py| metadata_to_dict(py, meta, wl))
        })
    }

    /// Retrieve `name` as a deserialized Python object (dict/list/etc).
    /// Returns `(data, metadata_dict)`.
    ///
    /// `name` may be a bare item name or an `lds://` URI.
    ///
    /// JSON deserialization (bytes → serde_json::Value) runs GIL-free in
    /// Rust; the final conversion to Python objects happens under the GIL.
    ///
    /// ```python
    /// data, meta = await store.get_json("config/settings")
    /// ```
    #[pyo3(signature = (name, version=None))]
    fn get_json<'py>(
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
            // Delegate to Rust get_json — fetches, checks content type, and
            // deserializes JSON to serde_json::Value all GIL-free.
            let (value, meta, layer_idx) = inner
                .get_json(&name, version_ts.as_ref())
                .await
                .map_err(map_err)?;

            let layer = get_layer(&inner, layer_idx)?;
            // Convert serde_json::Value → Python objects under the GIL.
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_data = serde_value_to_py(py, value)?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_data, py_meta])?.into_any().unbind())
            })
        })
    }

    /// List items, optionally filtered by `prefix`.
    ///
    /// When `fetch_metadata` is ``False`` (default), returns lightweight dicts
    /// with keys ``name``, ``version``, ``is_deleted``, ``uri`` — no extra S3
    /// round-trips.  When ``True``, returns full metadata dicts (adds ``id``,
    /// ``size``, ``content_type``, ``written_at``, ``user_metadata``).
    #[pyo3(signature = (prefix=None, include_deleted=false, fetch_metadata=false))]
    fn list<'py>(
        &self,
        py: Python<'py>,
        prefix: Option<String>,
        include_deleted: bool,
        fetch_metadata: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if fetch_metadata {
                let results = inner
                    .list_with_metadata(prefix.as_deref(), include_deleted)
                    .await
                    .map_err(map_err)?;
                Python::attach(|py| -> PyResult<Py<PyAny>> {
                    let list = PyList::empty(py);
                    for (meta, layer_idx) in results {
                        let layer = get_layer(&inner, layer_idx)?;
                        list.append(metadata_to_dict(py, meta, layer)?)?;
                    }
                    Ok(list.into_any().unbind())
                })
            } else {
                let results = inner
                    .list(prefix.as_deref(), include_deleted)
                    .await
                    .map_err(map_err)?;
                Python::attach(|py| -> PyResult<Py<PyAny>> {
                    let list = PyList::empty(py);
                    for (entry, layer_idx) in results {
                        let layer = get_layer(&inner, layer_idx)?;
                        list.append(list_entry_to_dict(py, entry, layer)?)?;
                    }
                    Ok(list.into_any().unbind())
                })
            }
        })
    }

    /// List all versions of `name`.
    ///
    /// `name` may be a bare item name or an `lds://` URI.
    ///
    /// When `fetch_metadata` is ``False`` (default), returns lightweight dicts.
    /// When ``True``, returns full metadata dicts.
    #[pyo3(signature = (name, fetch_metadata=false))]
    fn list_versions<'py>(
        &self,
        py: Python<'py>,
        name: String,
        fetch_metadata: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if fetch_metadata {
                let results = inner
                    .list_versions_with_metadata(&name)
                    .await
                    .map_err(map_err)?;
                Python::attach(|py| -> PyResult<Py<PyAny>> {
                    let list = PyList::empty(py);
                    for (meta, layer_idx) in results {
                        let layer = get_layer(&inner, layer_idx)?;
                        list.append(metadata_to_dict(py, meta, layer)?)?;
                    }
                    Ok(list.into_any().unbind())
                })
            } else {
                let results = inner.list_versions(&name).await.map_err(map_err)?;
                Python::attach(|py| -> PyResult<Py<PyAny>> {
                    let list = PyList::empty(py);
                    for (entry, layer_idx) in results {
                        let layer = get_layer(&inner, layer_idx)?;
                        list.append(list_entry_to_dict(py, entry, layer)?)?;
                    }
                    Ok(list.into_any().unbind())
                })
            }
        })
    }

    /// Return an async iterator over list results.
    ///
    /// When ``fetch_metadata`` is ``False`` (default), yields lightweight dicts
    /// with keys ``id``, ``name``, ``version``, ``is_deleted``, ``uri``.
    /// When ``True``, yields full metadata dicts.
    ///
    /// This streams results incrementally — memory usage is bounded
    /// regardless of the number of items.
    #[pyo3(signature = (prefix=None, include_deleted=false, fetch_metadata=false))]
    fn list_iter(
        &self,
        prefix: Option<String>,
        include_deleted: bool,
        fetch_metadata: bool,
    ) -> PyResult<PyListIter> {
        let inner = self.inner.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(64);

        let handle = pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
            let inner2 = inner.clone();
            if fetch_metadata {
                let stream = inner.list_with_metadata_stream(prefix.as_deref(), include_deleted);
                futures_util::pin_mut!(stream);
                loop {
                    tokio::select! {
                        item = stream.next() => {
                            match item {
                                None => break,
                                Some(result) => {
                                    let py_result = match result {
                                        Err(e) => Err(map_err(e)),
                                        Ok((meta, layer_idx)) => {
                                            Python::attach(|py| -> PyResult<Py<PyAny>> {
                                                let layer = get_layer(&inner2, layer_idx)?;
                                                metadata_to_dict(py, meta, layer)
                                            })
                                        }
                                    };
                                    if tx.send(py_result).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        _ = tx.closed() => break,
                    }
                }
            } else {
                let stream = inner.list_stream(prefix.as_deref(), include_deleted);
                futures_util::pin_mut!(stream);
                loop {
                    tokio::select! {
                        item = stream.next() => {
                            match item {
                                None => break,
                                Some(result) => {
                                    let py_result = match result {
                                        Err(e) => Err(map_err(e)),
                                        Ok((entry, layer_idx)) => {
                                            Python::attach(|py| -> PyResult<Py<PyAny>> {
                                                let layer = get_layer(&inner2, layer_idx)?;
                                                list_entry_to_dict(py, entry, layer)
                                            })
                                        }
                                    };
                                    if tx.send(py_result).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        _ = tx.closed() => break,
                    }
                }
            }
        });

        Ok(PyListIter {
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
            _handle: handle,
        })
    }

    /// Return an async iterator over all versions of ``name``.
    ///
    /// When ``fetch_metadata`` is ``False`` (default), yields lightweight dicts.
    /// When ``True``, yields full metadata dicts.
    #[pyo3(signature = (name, fetch_metadata=false))]
    fn list_versions_iter(
        &self,
        name: String,
        fetch_metadata: bool,
    ) -> PyResult<PyListIter> {
        let inner = self.inner.clone();

        // Validate the name eagerly so errors like VersionedUriNotAccepted
        // surface immediately instead of being deferred to __anext__.
        if fetch_metadata {
            drop(
                inner
                    .list_versions_with_metadata_stream(&name)
                    .map_err(map_err)?,
            );
        } else {
            drop(inner.list_versions_stream(&name).map_err(map_err)?);
        }

        let (tx, rx) = tokio::sync::mpsc::channel(64);

        let handle = pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
            let inner2 = inner.clone();
            if fetch_metadata {
                // Safe to unwrap: we validated above.
                let stream = inner.list_versions_with_metadata_stream(&name).unwrap();
                futures_util::pin_mut!(stream);
                loop {
                    tokio::select! {
                        item = stream.next() => {
                            match item {
                                None => break,
                                Some(result) => {
                                    let py_result = match result {
                                        Err(e) => Err(map_err(e)),
                                        Ok((meta, layer_idx)) => {
                                            Python::attach(|py| -> PyResult<Py<PyAny>> {
                                                let layer = get_layer(&inner2, layer_idx)?;
                                                metadata_to_dict(py, meta, layer)
                                            })
                                        }
                                    };
                                    if tx.send(py_result).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        _ = tx.closed() => break,
                    }
                }
            } else {
                // Safe to unwrap: we validated above.
                let stream = inner.list_versions_stream(&name).unwrap();
                futures_util::pin_mut!(stream);
                loop {
                    tokio::select! {
                        item = stream.next() => {
                            match item {
                                None => break,
                                Some(result) => {
                                    let py_result = match result {
                                        Err(e) => Err(map_err(e)),
                                        Ok((entry, layer_idx)) => {
                                            Python::attach(|py| -> PyResult<Py<PyAny>> {
                                                let layer = get_layer(&inner2, layer_idx)?;
                                                list_entry_to_dict(py, entry, layer)
                                            })
                                        }
                                    };
                                    if tx.send(py_result).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        _ = tx.closed() => break,
                    }
                }
            }
        });

        Ok(PyListIter {
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
            _handle: handle,
        })
    }

    /// Write a deletion marker for `name`.
    ///
    /// `name` may be a bare item name or an unversioned `lds://` URI
    /// matching the store's write layer.
    fn delete<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete(&name).await.map_err(map_err)?;
            Ok(())
        })
    }

    /// Logically delete multiple items by name and/or prefix.
    ///
    /// For each name, a deletion marker is written directly. For each prefix,
    /// live items matching the prefix are discovered and then deleted.
    ///
    /// Returns a dict with ``deleted`` (list of names) and ``errors``
    /// (list of ``(name, message)`` pairs).
    #[pyo3(signature = (names=vec![], prefixes=vec![], concurrency=None))]
    fn batch_delete<'py>(
        &self,
        py: Python<'py>,
        names: Vec<String>,
        prefixes: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }
        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let name_refs: Vec<&str> = names.iter().map(|s| s.as_str()).collect();
            let prefix_refs: Vec<&str> = prefixes.iter().map(|s| s.as_str()).collect();

            let result = inner
                .batch_delete(&name_refs, &prefix_refs, concurrency)
                .await;

            Python::attach(|py| {
                let dict = PyDict::new(py);

                let deleted = PyList::new(py, &result.deleted)?;
                dict.set_item("deleted", deleted)?;

                let errors: Vec<_> = result
                    .errors
                    .iter()
                    .map(|(name, err)| {
                        let pair = PyTuple::new(py, &[name.as_str(), &err.to_string()])?;
                        Ok(pair)
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                let errors_list = PyList::new(py, &errors)?;
                dict.set_item("errors", errors_list)?;

                Ok(dict.into_any().unbind())
            })
        })
    }

    // ------------------------------------------------------------------
    // *_by_id methods
    // ------------------------------------------------------------------

    /// Fetch metadata for an item by UUID.
    ///
    /// Returns a metadata dict identical in shape to :meth:`get_metadata`.
    /// Raises ``KeyError`` if no live item with this UUID exists.
    fn get_metadata_by_id<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let uuid = parse_uuid(&id)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (meta, layer_idx) = inner
                .get_metadata_by_id(&uuid)
                .await
                .map_err(map_err)?;
            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| metadata_to_dict(py, meta, layer))
        })
    }

    /// Retrieve an item by UUID. Returns ``(data, metadata_dict)``.
    ///
    /// Auto-deserializes based on stored content type (same as :meth:`get`).
    /// Raises ``KeyError`` if no live item with this UUID exists.
    fn get_by_id<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let uuid = parse_uuid(&id)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (data, meta, layer_idx) = inner
                .get_by_id(&uuid)
                .await
                .map_err(map_err)?;

            let parsed = parse_item_bytes(data, &meta.content_type)?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_data = match parsed {
                    ParsedItem::Json(value) => serde_value_to_py(py, value)?,
                    ParsedItem::Feather(batch) => recordbatch_to_py(py, batch)?,
                    ParsedItem::Binary(data) => PyBytes::new(py, &data).into_any(),
                };
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_data, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Retrieve an item by UUID as a pyarrow RecordBatch.
    /// Returns ``(RecordBatch, metadata_dict)``.
    ///
    /// Raises ``ValueError`` if the stored content type is not Feather.
    /// Raises ``KeyError`` if no live item with this UUID exists.
    fn get_feather_by_id<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let uuid = parse_uuid(&id)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (batch, meta, layer_idx) = inner
                .get_feather_by_id(&uuid)
                .await
                .map_err(map_err)?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_batch = recordbatch_to_py(py, batch)?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_batch, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Retrieve an item by UUID as a deserialized JSON value.
    /// Returns ``(data, metadata_dict)``.
    ///
    /// Raises ``ValueError`` if the stored content type is not JSON.
    /// Raises ``KeyError`` if no live item with this UUID exists.
    fn get_json_by_id<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let uuid = parse_uuid(&id)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (value, meta, layer_idx) = inner
                .get_json_by_id(&uuid)
                .await
                .map_err(map_err)?;

            let layer = get_layer(&inner, layer_idx)?;
            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let py_data = serde_value_to_py(py, value)?;
                let py_meta: Bound<'_, PyAny> = metadata_to_dict(py, meta, layer)?.into_bound(py);
                Ok(PyTuple::new(py, [py_data, py_meta])?.into_any().unbind())
            })
        })
    }

    /// Delete an item by UUID. Writes a deletion marker.
    ///
    /// Raises ``KeyError`` if no live item with this UUID exists.
    fn delete_by_id<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let uuid = parse_uuid(&id)?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.delete_by_id(&uuid).await.map_err(map_err)?;
            Ok(())
        })
    }

    /// Retrieve multiple items by UUID concurrently.
    ///
    /// Returns a list of the same length as `ids`. Each element is either a
    /// ``(data, metadata_dict)`` tuple (on success) or an exception object
    /// (on per-item failure). A failed item does **not** abort the batch.
    #[pyo3(signature = (ids, *, concurrency=None))]
    fn batch_get_by_id<'py>(
        &self,
        py: Python<'py>,
        ids: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        // Parse UUIDs eagerly; record per-slot errors for invalid ones.
        let parsed_ids: Vec<Result<Uuid, PyErr>> =
            ids.into_iter().map(|s| parse_uuid(&s)).collect();

        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            // Separate valid UUIDs (with their original index) from parse errors.
            let mut results: Vec<Option<Result<(ParsedItem, SystemMetadata, usize), PyErr>>> =
                (0..parsed_ids.len()).map(|_| None).collect();
            let mut valid_indices: Vec<usize> = Vec::new();
            let mut valid_uuids: Vec<Uuid> = Vec::new();

            for (idx, parsed) in parsed_ids.into_iter().enumerate() {
                match parsed {
                    Ok(uuid) => {
                        valid_indices.push(idx);
                        valid_uuids.push(uuid);
                    }
                    Err(e) => {
                        results[idx] = Some(Err(e));
                    }
                }
            }

            // Delegate to the Rust-side batch method for consistent concurrency.
            let fetch_results = inner.batch_get_by_id(&valid_uuids, concurrency).await;

            // Deserialize outside the GIL, then place into results.
            for (fetch_idx, fetch_result) in fetch_results.into_iter().enumerate() {
                let orig_idx = valid_indices[fetch_idx];
                results[orig_idx] = Some(match fetch_result {
                    Ok((data, meta, layer_idx)) => {
                        match parse_item_bytes(data, &meta.content_type) {
                            Ok(parsed) => Ok((parsed, meta, layer_idx)),
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(map_err(e)),
                });
            }

            Python::attach(|py| -> PyResult<Py<PyAny>> {
                let list = PyList::empty(py);
                for slot in results {
                    let result = slot.ok_or_else(|| {
                        PyRuntimeError::new_err("internal error: missing batch_get_by_id result")
                    })?;
                    match result {
                        Ok((parsed, meta, layer_idx)) => {
                            let py_obj = match parsed {
                                ParsedItem::Json(value) => serde_value_to_py(py, value)?,
                                ParsedItem::Feather(batch) => recordbatch_to_py(py, batch)?,
                                ParsedItem::Binary(data) => PyBytes::new(py, &data).into_any(),
                            };
                            let layer = get_layer(&inner, layer_idx)?;
                            let py_meta: Bound<'_, PyAny> =
                                metadata_to_dict(py, meta, layer)?.into_bound(py);
                            let tuple = PyTuple::new(py, [py_obj, py_meta])?;
                            list.append(tuple)?;
                        }
                        Err(e) => {
                            list.append(e.value(py))?;
                        }
                    }
                }
                Ok(list.into_any().unbind())
            })
        })
    }

    /// Delete multiple items by UUID concurrently.
    ///
    /// Returns a dict with ``deleted`` (list of UUID strings) and ``errors``
    /// (list of ``(id, message)`` pairs).
    #[pyo3(signature = (ids, *, concurrency=None))]
    fn batch_delete_by_id<'py>(
        &self,
        py: Python<'py>,
        ids: Vec<String>,
        concurrency: Option<usize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(c) = concurrency {
            if c == 0 {
                return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
            }
        }

        // Separate valid UUIDs from parse failures; parse failures go
        // straight into the errors list instead of aborting the batch.
        let mut valid_ids: Vec<Uuid> = Vec::new();
        let mut parse_errors: Vec<(String, String)> = Vec::new();
        for s in &ids {
            match parse_uuid(s) {
                Ok(uuid) => valid_ids.push(uuid),
                Err(e) => parse_errors.push((s.clone(), e.to_string())),
            }
        }

        let inner = self.inner.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let result = inner.batch_delete_by_id(&valid_ids, concurrency).await;

            Python::attach(|py| {
                let dict = PyDict::new(py);

                let deleted = PyList::new(py, &result.deleted)?;
                dict.set_item("deleted", deleted)?;

                let mut all_errors: Vec<_> = parse_errors
                    .iter()
                    .map(|(id, msg)| {
                        PyTuple::new(py, &[id.as_str(), msg.as_str()])
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                let fetch_errors: Vec<_> = result
                    .errors
                    .iter()
                    .map(|(id, err)| {
                        PyTuple::new(py, &[id.as_str(), &err.to_string()])
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                all_errors.extend(fetch_errors);
                let errors_list = PyList::new(py, &all_errors)?;
                dict.set_item("errors", errors_list)?;

                Ok(dict.into_any().unbind())
            })
        })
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
/// from liminal_ds import LdsUri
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
#[pyclass(name = "LdsUri", module = "liminal_ds")]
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
    #[pyo3(signature = (name, version, id=None))]
    fn relative(name: &str, version: &str, id: Option<&str>) -> PyResult<Self> {
        let ts = version
            .parse::<LdsTimestamp>()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let uuid = parse_optional_uuid(id)?;
        Ok(PyLdsUri {
            inner: LdsUri::relative(name, &ts, uuid),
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
    #[pyo3(signature = (s3_root, name, version, id=None))]
    fn absolute(s3_root: &str, name: &str, version: &str, id: Option<&str>) -> PyResult<Self> {
        let layer = liminal_ds::Layer::new(s3_root);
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
        let uuid = parse_optional_uuid(id)?;
        Ok(PyLdsUri {
            inner: LdsUri::absolute(&layer, name, &ts, uuid),
        })
    }

    /// Create an absolute URI referring to the latest version (no version pinned).
    #[staticmethod]
    fn absolute_unversioned(s3_root: &str, name: &str) -> PyResult<Self> {
        let layer = liminal_ds::Layer::new(s3_root);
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

    /// UUID of the item version, or None if not present.
    #[getter]
    fn id(&self) -> Option<String> {
        self.inner.id.map(|id| id.to_string())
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
// get_lineage — free function
// ---------------------------------------------------------------------------

/// Walk the parent chain from ``name`` and return a lineage graph.
///
/// Performs BFS traversal starting from ``name``, fetching only metadata
/// (no data blobs) at each level. All S3 operations run concurrently
/// with the GIL released.
///
/// Parameters
/// ----------
/// stores : list[LiminalDS]
///     Stores to resolve URIs against (matched by longest prefix).
/// name : str
///     Item name (e.g. ``"features/extraction"``) or absolute ``lds://``
///     URI. Bare names are resolved by trying each store in order.
/// version : str | datetime | None
///     Optional version to pin the seed lookup. Accepts an LDS timestamp
///     string or a timezone-aware ``datetime``.
/// depth : int | None
///     Max hops to follow. ``None`` = full ancestry. ``0`` = seed only.
/// check_fresh : bool
///     When ``True``, calls ``list_versions`` per unique item to populate
///     ``latest_version``. **Warning:** incurs one extra S3 call per
///     unique item in the graph.
/// concurrency : int | None
///     Cap on in-flight S3 operations per store. Defaults to 64.
///
/// Returns
/// -------
/// dict[str, dict]
///     Keyed by URI string. Each value has ``"metadata"``, ``"parents"``,
///     ``"children"``, and ``"latest_version"`` fields.
#[pyfunction]
#[pyo3(signature = (stores, name, *, version=None, depth=None, check_fresh=false, concurrency=None))]
fn get_lineage<'py>(
    py: Python<'py>,
    stores: Vec<Bound<'py, PyLiminalDS>>,
    name: String,
    version: Option<&Bound<'py, PyAny>>,
    depth: Option<usize>,
    check_fresh: bool,
    concurrency: Option<usize>,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(c) = concurrency {
        if c == 0 {
            return Err(PyValueError::new_err("`concurrency` must be >= 1; got 0"));
        }
    }

    // GIL held: extract Arc<LiminalDS> from each PyLiminalDS.
    let arcs: Vec<Arc<LiminalDS>> = stores.iter().map(|s| s.borrow().inner.clone()).collect();

    let version_ts: Option<LdsTimestamp> = match version {
        None => None,
        Some(v) => Some(py_any_to_lds_timestamp(py, v)?),
    };

    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        // Build references slice for the core function.
        let refs: Vec<&LiminalDS> = arcs.iter().map(|a| a.as_ref()).collect();

        let graph = liminal_ds::get_lineage(&refs, &name, version_ts.as_ref(), depth, check_fresh, concurrency)
            .await
            .map_err(map_err)?;

        // Re-acquire GIL and convert to Python dict.
        Python::attach(|py| {
            let outer = PyDict::new(py);

            for (uri_key, node) in &graph {
                let entry = PyDict::new(py);

                // metadata dict
                let store = arcs.get(node.store_idx).ok_or_else(|| {
                    PyRuntimeError::new_err(format!(
                        "invalid store_idx {} for URI '{}'",
                        node.store_idx, uri_key
                    ))
                })?;
                let layer = get_layer(store, node.layer_idx)?;
                let meta_dict = metadata_to_dict(py, node.metadata.clone(), layer)?;
                entry.set_item("metadata", meta_dict.into_bound(py))?;

                // parents list
                let parents = PyList::new(py, &node.parents)?;
                entry.set_item("parents", parents)?;

                // children list
                let children = PyList::new(py, &node.children)?;
                entry.set_item("children", children)?;

                // latest_version
                match &node.latest_version {
                    Some(v) => entry.set_item("latest_version", v.to_string())?,
                    None => entry.set_item("latest_version", py.None())?,
                }

                outer.set_item(uri_key, entry)?;
            }

            Ok(outer.into_any().unbind())
        })
    })
}

// ---------------------------------------------------------------------------
// Async iterators for list_iter / list_versions_iter
// ---------------------------------------------------------------------------

/// Async iterator that yields list entries from a background Rust stream.
///
/// Implements `__aiter__` (returns self) and `__anext__` (returns next item
/// or raises `StopAsyncIteration`).
///
/// When the iterator is dropped (e.g. Python breaks out of `async for`), the
/// background task is aborted so that no further I/O is performed.
#[pyclass(name = "ListIter", module = "liminal_ds")]
struct PyListIter {
    rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Result<Py<PyAny>, PyErr>>>>,
    _handle: tokio::task::JoinHandle<()>,
}

impl Drop for PyListIter {
    fn drop(&mut self) {
        self._handle.abort();
    }
}

#[pymethods]
impl PyListIter {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let rx = self.rx.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut rx = rx.lock().await;
            match rx.recv().await {
                Some(Ok(item)) => Ok(item),
                Some(Err(e)) => Err(e),
                None => Err(pyo3::exceptions::PyStopAsyncIteration::new_err(())),
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Module init
// ---------------------------------------------------------------------------

static LOG_RESET_HANDLE: OnceLock<pyo3_log::ResetHandle> = OnceLock::new();

/// The `liminal_ds._liminal_ds` native extension module.
#[pymodule(name = "_liminal_ds")]
fn liminal_ds_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // install() only fails with SetLoggerError when a logger is already
    // registered — safe to ignore since another logger is handling output.
    if let Ok(handle) = pyo3_log::Logger::default().install() {
        LOG_RESET_HANDLE.set(handle).ok();
    }
    m.add_class::<PyLiminalDS>()?;
    m.add_class::<PyLdsUri>()?;
    m.add_class::<PyListIter>()?;
    m.add_function(wrap_pyfunction!(lds_to_datetime, m)?)?;
    m.add_function(wrap_pyfunction!(datetime_to_lds, m)?)?;
    m.add_function(wrap_pyfunction!(_resolve_uri, m)?)?;
    m.add_function(wrap_pyfunction!(get_lineage, m)?)?;
    m.add_function(wrap_pyfunction!(_reset_log_filter_cache, m)?)?;
    Ok(())
}

/// Reset the pyo3-log level cache.
///
/// Call this after changing Python logging configuration so that Rust log
/// events respect the new levels.
#[pyfunction]
fn _reset_log_filter_cache() {
    if let Some(handle) = LOG_RESET_HANDLE.get() {
        handle.reset();
    }
}
