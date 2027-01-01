//! CLI records and all human- and machine-readable rendering.
use std::io::{self, IsTerminal, Write};

use arrow::array::{Array, AsArray};
use arrow::datatypes::*;
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use chrono::{DateTime, Utc};
use futures_util::{Stream, StreamExt};
use icu_properties::{props::GeneralCategory, CodePointMapData};
use liminal_ds::{
    ContentType, DeleteOutcome, ListEntry, SystemMetadata, UncommittedStream,
};
use liminal_ds_deleter::{
    HardDeleteError, HardDeleteOutcome, HardDeleteStatus, LabelOutcome, LabelStatus,
    StagingOutcome, StagingStatus, VersionOutcome,
};
use serde_json::{json, Map, Value};

fn content_type(content: &ContentType) -> Value {
    match content {
        ContentType::Json { compression } => {
            json!({"type": "json", "compression": compression.to_string()})
        }
        ContentType::Feather { compression } => {
            json!({"type": "feather", "compression": compression.to_string()})
        }
        ContentType::Binary { mime_type } => json!({"type": "binary", "mime_type": mime_type}),
        ContentType::Deleted => json!({"type": "deleted"}),
    }
}

fn timestamp(value: &DateTime<Utc>) -> String {
    let mut result = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros != 0 {
        result.push_str(&format!(".{micros:06}"));
    }
    result.push_str("+00:00");
    result
}

pub fn metadata(meta: &SystemMetadata, uri: Option<String>) -> Value {
    let mut result = json!({
        "metadata_version": meta.metadata_version,
        "name": meta.name,
        "version": meta.version.to_string(),
        "size": meta.size,
        "content_type": content_type(&meta.content_type),
        "written_at": timestamp(&meta.written_at),
        "user_metadata": meta.user_metadata,
        "is_deleted": matches!(meta.content_type, ContentType::Deleted),
    });
    result["user_metadata"].sort_all_objects();
    if let Some(uri) = uri {
        result["uri"] = uri.into();
    }
    result
}

pub fn list_entry(entry: &ListEntry, uri: Option<String>) -> Value {
    let mut result = json!({
        "name": entry.name,
        "version": entry.version.to_string(),
        "is_deleted": entry.is_deleted,
    });
    if let Some(uri) = uri {
        result["uri"] = uri.into();
    }
    result
}

pub fn prefix(name: &str, labels: Option<&[String]>) -> Value {
    let mut record = json!({"name": name, "type": "prefix"});
    if let Some(labels) = labels {
        record["labels"] = json!(labels);
    }
    record
}

pub fn prefix_labels(name: &str, labels: &[String], json: bool) -> io::Result<()> {
    if json {
        emit_json(&json!({"name": name, "labels": labels}))
    } else {
        for label in labels {
            line(label)?;
        }
        Ok(())
    }
}

fn listing_name(entry: &Value) -> String {
    let name = entry["name"].as_str().unwrap_or_default();
    if entry["type"] == "prefix" {
        if let Some(labels) = entry["labels"].as_array().filter(|labels| !labels.is_empty()) {
            let labels = labels
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            return format!("{name} [{labels}]");
        }
    }
    name.to_owned()
}

pub fn leaf(mut record: Value) -> Value {
    record["type"] = "leaf".into();
    record
}

/// Metadata prefix leaves put the discriminator first and deliberately omit URI.
pub fn metadata_leaf(meta: &SystemMetadata) -> Value {
    let mut fields = Map::new();
    fields.insert("type".into(), "leaf".into());
    fields.extend(metadata(meta, None).as_object().unwrap().clone());
    Value::Object(fields)
}

/// Match Python's fixed/scientific threshold and signed, padded exponents.
fn number_text(number: &serde_json::Number) -> String {
    if !number.is_f64() {
        return number.to_string();
    }
    let text = number.to_string();
    let (sign, unsigned) = text
        .strip_prefix('-')
        .map_or(("", text.as_str()), |s| ("-", s));
    let (mantissa, exponent) = unsigned
        .split_once(['e', 'E'])
        .map_or((unsigned, 0), |(m, e)| (m, e.parse::<i32>().unwrap()));
    let decimal = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let leading = digits.chars().take_while(|c| *c == '0').count();
    let significant = digits[leading..].trim_end_matches('0');
    if significant.is_empty() {
        return format!("{sign}0.0");
    }
    let power = decimal + exponent - leading as i32 - 1;
    if !(-4..16).contains(&power) {
        let mut coefficient = significant[..1].to_string();
        if significant.len() > 1 {
            coefficient.push('.');
            coefficient.push_str(&significant[1..]);
        }
        return format!(
            "{sign}{coefficient}e{}{:02}",
            if power < 0 { '-' } else { '+' },
            power.abs()
        );
    }
    let point = power + 1;
    if point <= 0 {
        format!("{sign}0.{}{significant}", "0".repeat((-point) as usize))
    } else if point as usize >= significant.len() {
        format!(
            "{sign}{significant}{}.0",
            "0".repeat(point as usize - significant.len())
        )
    } else {
        format!(
            "{sign}{}.{}",
            &significant[..point as usize],
            &significant[point as usize..]
        )
    }
}

fn quoted(value: &str) -> String {
    let encoded = serde_json::to_string(value).expect("strings serialize");
    let mut result = String::new();
    for ch in encoded.chars() {
        if ch.is_ascii() && ch != '\u{7f}' {
            result.push(ch);
        } else {
            for unit in ch.encode_utf16(&mut [0; 2]) {
                result.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    result
}

/// Python's JSON separators and ensure_ascii, preserving record insertion order.
fn json_text(value: &Value, pretty: bool, depth: usize) -> String {
    let newline = if pretty { "\n" } else { "" };
    let indent = |level| {
        if pretty {
            "  ".repeat(level)
        } else {
            String::new()
        }
    };
    match value {
        Value::String(s) => quoted(s),
        Value::Array(items) if !items.is_empty() => {
            let separator = if pretty { ",\n" } else { ", " };
            let body = items
                .iter()
                .map(|v| format!("{}{}", indent(depth + 1), json_text(v, pretty, depth + 1)))
                .collect::<Vec<_>>()
                .join(separator);
            format!("[{newline}{body}{newline}{}]", indent(depth))
        }
        Value::Object(fields) if !fields.is_empty() => {
            let separator = if pretty { ",\n" } else { ", " };
            let body = fields
                .iter()
                .map(|(key, val)| {
                    format!(
                        "{}{}: {}",
                        indent(depth + 1),
                        quoted(key),
                        json_text(val, pretty, depth + 1)
                    )
                })
                .collect::<Vec<_>>()
                .join(separator);
            format!("{{{newline}{body}{newline}{}}}", indent(depth))
        }
        Value::Number(number) => number_text(number),
        _ => value.to_string(),
    }
}

fn emit_json(value: &Value) -> io::Result<()> {
    line(&json_text(value, true, 0))
}

fn line(text: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{text}")?;
    out.flush()
}

pub fn error(message: &str) -> io::Result<()> {
    writeln!(io::stderr().lock(), "Error: {message}")
}

pub fn missing_path(file: &str) -> io::Result<()> {
    error(&format!(
        "Invalid value for 'FILE': Path '{file}' does not exist."
    ))
}

pub fn invalid_json(file: Option<&str>) -> io::Result<()> {
    let source = file.map_or_else(|| "stdin".to_owned(), |file| format!("file '{file}'"));
    error(&format!("Invalid JSON from {source}."))
}

fn repr_string(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut result = String::from(quote);
    let categories = CodePointMapData::<GeneralCategory>::new();
    for ch in value.chars() {
        match ch {
            '\\' => result.push_str("\\\\"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            c if c == quote => {
                result.push('\\');
                result.push(c);
            }
            c if c != ' '
                && matches!(
                    categories.get(c),
                    GeneralCategory::Control
                        | GeneralCategory::Format
                        | GeneralCategory::PrivateUse
                        | GeneralCategory::Unassigned
                        | GeneralCategory::Surrogate
                        | GeneralCategory::SpaceSeparator
                        | GeneralCategory::LineSeparator
                        | GeneralCategory::ParagraphSeparator
                ) =>
            {
                if (c as u32) <= 255 {
                    result.push_str(&format!("\\x{:02x}", c as u32));
                } else if (c as u32) <= 0xffff {
                    result.push_str(&format!("\\u{:04x}", c as u32));
                } else {
                    result.push_str(&format!("\\U{:08x}", c as u32));
                }
            }
            c => result.push(c),
        }
    }
    result.push(quote);
    result
}

fn python_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => repr_string(s),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(python_repr).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(fields) => format!(
            "{{{}}}",
            fields
                .iter()
                .map(|(k, v)| format!("{}: {}", repr_string(k), python_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Number(number) => number_text(number),
    }
}

fn cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        _ => python_repr(value),
    }
}

fn metadata_text(meta: &Value) -> String {
    let mut lines = Vec::new();
    for key in [
        "name",
        "version",
        "uri",
        "size",
        "content_type",
        "written_at",
        "user_metadata",
        "is_deleted",
    ] {
        if let Some(value) = meta.get(key) {
            let text = if value.is_object() {
                json_text(value, false, 0)
            } else if value.is_null() {
                "None".into()
            } else if let Some(s) = value.as_str() {
                s.into()
            } else {
                python_repr(value)
            };
            lines.push(format!("{key}: {text}"));
        }
    }
    lines.join("\n")
}

pub fn emit_metadata(meta: &Value, json_output: bool) -> io::Result<()> {
    if json_output {
        emit_json(meta)
    } else {
        line(&metadata_text(meta))
    }
}

/// JSON downloads use the same pretty, ASCII-escaped representation as stdout.
pub fn json_document(mut data: Value) -> String {
    data.sort_all_objects();
    json_text(&data, true, 0)
}

pub fn get(path: &str, meta: &Value, json_output: bool) -> io::Result<()> {
    if json_output {
        emit_json(&json!({"file": path, "metadata": meta}))
    } else {
        line(&format!("wrote {path} ({} bytes)", cell(&meta["size"])))
    }
}

pub fn stdin_prompt() -> io::Result<()> {
    writeln!(
        io::stderr().lock(),
        "Reading from stdin (press Ctrl-D when done)..."
    )
}

pub fn deleted(name: &str, version: Option<&str>, json_output: bool) -> io::Result<()> {
    if json_output {
        emit_json(&json!({"deleted": name, "version": version}))
    } else {
        let suffix = version
            .map(|v| format!(" (version {v})"))
            .unwrap_or_default();
        line(&format!("deleted: {name}{suffix}"))
    }
}

fn batch_delete_record(outcome: &DeleteOutcome) -> Value {
    json!({
        "name": outcome.name,
        "version": outcome.version.as_ref().map(ToString::to_string),
        "deleted": outcome.result.is_ok(),
        "error": outcome.result.as_ref().err().map(ToString::to_string),
    })
}

fn batch_delete_text(outcome: &DeleteOutcome) -> (String, String) {
    let version = outcome.version.as_ref()
        .map(|version| format!(" {version}"))
        .unwrap_or_default();
    match &outcome.result {
        Ok(()) => (format!("deleted: {}{version}\n", outcome.name), String::new()),
        Err(error) => (
            String::new(),
            format!("error: {}{version}: {error}\n", outcome.name),
        ),
    }
}

fn emit_streams((stdout, stderr): (String, String)) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(stdout.as_bytes())?;
    out.flush()?;
    io::stderr().lock().write_all(stderr.as_bytes())
}

pub async fn batch_delete(outcomes: impl Stream<Item = DeleteOutcome>, json: bool) -> io::Result<()> {
    futures_util::pin_mut!(outcomes);
    let mut deleted = 0u64;
    let mut failed = 0u64;
    while let Some(outcome) = outcomes.next().await {
        if outcome.result.is_ok() {
            deleted += 1;
        } else {
            failed += 1;
        }
        if json {
            line(&json_text(&batch_delete_record(&outcome), false, 0))?;
        } else {
            emit_streams(batch_delete_text(&outcome))?;
        }
    }
    writeln!(
        io::stderr().lock(),
        "deleted: {}; failed: {}", deleted, failed,
    )
}

fn hard_delete_record(outcome: &HardDeleteOutcome) -> Value {
    let outcome = match outcome {
        HardDeleteOutcome::Label(LabelOutcome { prefix, label, result }) => {
            return json!({
                "prefix": prefix,
                "label": label,
                "status": match result {
                    LabelStatus::Planned => "planned",
                    LabelStatus::Removed => "removed",
                    LabelStatus::Failed => "failed",
                },
            });
        }
        HardDeleteOutcome::Version(outcome) => outcome,
    };
    let mut record = json!({
        "name": outcome.name,
        "version": outcome.version,
    });
    match &outcome.result {
        HardDeleteStatus::Removed { keys_deleted, failed_keys } => {
            record["status"] = "removed".into();
            record["keys_deleted"] = json!(keys_deleted);
            record["failed_keys"] = json!(failed_keys);
        }
        HardDeleteStatus::Planned { key_count } => {
            record["status"] = "planned".into();
            record["key_count"] = json!(key_count);
        }
        HardDeleteStatus::SkippedLive => record["status"] = "skipped_live".into(),
        HardDeleteStatus::MarkerWriteFailed { message } => {
            record["status"] = "marker_write_failed".into();
            record["message"] = message.clone().into();
        }
    }
    record
}

fn hard_delete_text(outcome: &HardDeleteOutcome) -> (String, String) {
    let outcome = match outcome {
        HardDeleteOutcome::Label(LabelOutcome { prefix, label, result }) => {
            let status = match result {
                LabelStatus::Planned => "planned",
                LabelStatus::Removed => "removed",
                LabelStatus::Failed => "failed",
            };
            let text = format!("{status}: label {label} on {}\n", prefix.escape_debug());
            return if matches!(result, LabelStatus::Failed) {
                (String::new(), text)
            } else {
                (text, String::new())
            };
        }
        HardDeleteOutcome::Version(outcome) => outcome,
    };
    let item = format!("{} {}", outcome.name.escape_debug(), outcome.version);
    match &outcome.result {
        HardDeleteStatus::Removed { keys_deleted, failed_keys } => {
            let text = format!(
                "{}: {item}; keys deleted: {}; keys failed: {}\n",
                if failed_keys.is_empty() { "removed" } else { "failed" },
                keys_deleted.len(), failed_keys.len(),
            );
            if failed_keys.is_empty() {
                (text, String::new())
            } else {
                (String::new(), text)
            }
        }
        HardDeleteStatus::Planned { key_count } => (
            format!("planned: {item}; keys: {key_count}\n"), String::new(),
        ),
        HardDeleteStatus::SkippedLive => (
            String::new(), format!("skipped: {item}; still live\n"),
        ),
        HardDeleteStatus::MarkerWriteFailed { message } => (
            String::new(), format!("failed: {item}; marker write failed: {}\n", message.escape_debug()),
        ),
    }
}

pub async fn hard_delete(
    outcomes: impl Stream<Item = Result<HardDeleteOutcome, HardDeleteError>>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    futures_util::pin_mut!(outcomes);
    let (mut removed, mut planned, mut skipped, mut failed) = (0u64, 0u64, 0u64, 0u64);
    let (mut keys_deleted, mut keys_failed) = (0u64, 0u64);
    let mut failure = None;
    while let Some(outcome) = outcomes.next().await {
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                failure = Some(error);
                break;
            }
        };
        match &outcome {
            HardDeleteOutcome::Label(LabelOutcome { result, .. }) => match result {
                LabelStatus::Planned => {}
                LabelStatus::Removed => keys_deleted += 1,
                LabelStatus::Failed => keys_failed += 1,
            },
            HardDeleteOutcome::Version(VersionOutcome { result, .. }) => match result {
                HardDeleteStatus::Removed { keys_deleted: deleted, failed_keys } => {
                    keys_deleted += deleted.len() as u64;
                    keys_failed += failed_keys.len() as u64;
                    if failed_keys.is_empty() {
                        removed += 1;
                    } else {
                        failed += 1;
                    }
                }
                HardDeleteStatus::Planned { .. } => planned += 1,
                HardDeleteStatus::SkippedLive => skipped += 1,
                HardDeleteStatus::MarkerWriteFailed { .. } => failed += 1,
            },
        }
        if json {
            line(&json_text(&hard_delete_record(&outcome), false, 0))?;
        } else {
            emit_streams(hard_delete_text(&outcome))?;
        }
    }
    writeln!(
        io::stderr().lock(),
        "removed: {removed}; planned: {planned}; skipped: {skipped}; failed: {failed}; keys deleted: {keys_deleted}; keys failed: {keys_failed}",
    )?;
    if let Some(error) = failure {
        return Err(error.into());
    }
    Ok(())
}

fn stream_item_text(value: &str) -> String {
    let categories = CodePointMapData::<GeneralCategory>::new();
    let mut text = String::new();
    for ch in value.chars() {
        // Format controls such as U+202E could visually disguise the item.
        if matches!(
            categories.get(ch),
            GeneralCategory::Control
                | GeneralCategory::Format
                | GeneralCategory::LineSeparator
                | GeneralCategory::ParagraphSeparator
        ) {
            text.extend(ch.escape_debug());
        } else {
            text.push(ch);
        }
    }
    text
}

/// Render one discovered stream without buffering the discovery listing.
pub fn uncommitted_stream(stream: &UncommittedStream, json: bool) -> io::Result<()> {
    if json {
        let mut record = json!({
            "name": stream.name,
            "version": stream.version.to_string(),
            "uri": stream.uri.to_string(),
            "durable_length": stream.durable_length,
            "content_type": content_type(&stream.content_type),
            "user_metadata": stream.user_metadata,
        });
        record["user_metadata"].sort_all_objects();
        line(&json_text(&record, false, 0))
    } else {
        let length = stream.durable_length.map_or_else(|| "-".into(), |n| n.to_string());
        line(&format!("{} {length}", stream_item_text(&stream.uri.to_string())))
    }
}

fn staging_record(outcome: &StagingOutcome, uri: Option<&str>, status: &str) -> Value {
    let mut record = json!({
        "tail": outcome.tail,
        "name": outcome.name,
        "version": outcome.version.as_ref().map(ToString::to_string),
        "uri": uri,
        "status": status,
    });
    match &outcome.result {
        StagingStatus::Kept => {},
        StagingStatus::Planned { key_count } => {
            record["key_count"] = json!(key_count);
        }
        StagingStatus::Removed { keys_deleted, failed_keys, failed_key_count } => {
            record["keys_deleted"] = json!(keys_deleted);
            record["failed_keys"] = json!(failed_keys);
            record["failed_key_count"] = json!(failed_key_count);
        }
    }
    record
}

/// Render cleanup outcomes with bounded counters, including totals on terminal errors.
pub async fn staging(
    outcomes: impl Stream<Item = Result<(StagingOutcome, Option<String>), HardDeleteError>>,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    futures_util::pin_mut!(outcomes);
    let (mut kept, mut planned, mut removed) = (0u64, 0u64, 0u64);
    let (mut keys_deleted, mut keys_failed) = (0u64, 0u64);
    let mut failure = None;
    while let Some(outcome) = outcomes.next().await {
        let (outcome, uri) = match outcome {
            Ok(pair) => pair,
            Err(error) => {
                failure = Some(error);
                break;
            }
        };
        let item = stream_item_text(uri.as_deref().unwrap_or(&outcome.tail));
        let (status, text, is_failure) = match &outcome.result {
            StagingStatus::Kept => {
                kept += 1;
                ("kept", format!("kept: {item}\n"), false)
            }
            StagingStatus::Planned { key_count } => {
                planned += 1;
                ("planned", format!("planned: {item}; keys: {key_count}\n"), false)
            }
            StagingStatus::Removed { keys_deleted: deleted, failed_key_count, .. } => {
                keys_deleted += *deleted as u64;
                keys_failed += *failed_key_count as u64;
                let is_failure = *failed_key_count != 0;
                if !is_failure {
                    removed += 1;
                }
                let status = if is_failure { "failed" } else { "removed" };
                (status, format!("{status}: {item}; keys deleted: {deleted}; keys failed: {failed_key_count}\n"), is_failure)
            }
        };
        if json {
            line(&json_text(&staging_record(&outcome, uri.as_deref(), status), false, 0))?;
        } else if is_failure {
            emit_streams((String::new(), text))?;
        } else {
            emit_streams((text, String::new()))?;
        }
    }
    writeln!(
        io::stderr().lock(),
        "kept: {kept}; planned: {planned}; removed: {removed}; keys deleted: {keys_deleted}; keys failed: {keys_failed}",
    )?;
    if let Some(error) = failure {
        return Err(error.into());
    }
    Ok(())
}

/// Write a cat stream chunk exactly as received, without decoding or warnings.
pub fn raw_chunk(bytes: &[u8]) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(bytes)?;
    out.flush()
}

fn padded(value: &str, width: usize) -> String {
    format!(
        "{value}{}",
        " ".repeat(width.saturating_sub(value.chars().count()))
    )
}

fn row_text(row: &[String], widths: &[usize], indent: &str) -> String {
    format!(
        "{indent}{}",
        row.iter()
            .zip(widths)
            .map(|(s, width)| padded(s, *width))
            .collect::<Vec<_>>()
            .join("  ")
    )
}

struct StreamingTable<W> {
    out: W,
    columns: Vec<String>,
    widths: Vec<usize>,
    buffer: Vec<Vec<String>>,
    flushed: bool,
}

impl<W: Write> StreamingTable<W> {
    fn new(columns: Vec<&str>, out: W) -> Self {
        Self {
            out,
            widths: columns.iter().map(|s| s.chars().count()).collect(),
            columns: columns.into_iter().map(str::to_owned).collect(),
            buffer: Vec::new(),
            flushed: false,
        }
    }

    fn add(&mut self, record: &Value) -> io::Result<()> {
        let row: Vec<_> = self
            .columns
            .iter()
            .map(|key| {
                let text = cell(&record[key]);
                if key == "written_at" {
                    text.replacen('T', " ", 1)
                } else {
                    text
                }
            })
            .collect();
        if self.flushed {
            writeln!(self.out, "{}", row_text(&row, &self.widths, ""))?;
            return self.out.flush();
        }
        for (width, value) in self.widths.iter_mut().zip(&row) {
            *width = (*width).max(value.chars().count());
        }
        self.buffer.push(row);
        if self.buffer.len() >= 64 {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.flushed {
            return Ok(());
        }
        self.flushed = true;
        if self.buffer.is_empty() {
            return Ok(());
        }
        writeln!(
            self.out,
            "{}",
            row_text(
                &self
                    .columns
                    .iter()
                    .map(|s| s.to_uppercase())
                    .collect::<Vec<_>>(),
                &self.widths,
                "",
            )
        )?;
        for row in self.buffer.drain(..) {
            writeln!(self.out, "{}", row_text(&row, &self.widths, ""))?;
        }
        self.out.flush()
    }
}

fn columns(long: bool) -> Vec<&'static str> {
    if long {
        vec!["name", "version", "size", "content_type", "written_at"]
    } else {
        vec!["name", "version"]
    }
}

pub struct Listing {
    mode: ListingMode,
}

enum ListingMode {
    Json,
    Names,
    Table(StreamingTable<io::Stdout>),
}

impl Listing {
    pub fn new(json: bool, recursive: bool, long: bool, include_deleted: bool) -> Self {
        let mode = if json {
            ListingMode::Json
        } else if !recursive && !long && !include_deleted {
            ListingMode::Names
        } else {
            ListingMode::Table(StreamingTable::new(columns(long), io::stdout()))
        };
        Self { mode }
    }

    pub fn add(&mut self, entry: Value) -> io::Result<()> {
        match &mut self.mode {
            ListingMode::Json => line(&json_text(&entry, false, 0))?,
            ListingMode::Names => line(&listing_name(&entry))?,
            ListingMode::Table(table) => {
                if entry["type"] == "prefix" {
                    table.flush()?;
                    line(&listing_name(&entry))?;
                } else {
                    table.add(&entry)?;
                }
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.mode {
            ListingMode::Json | ListingMode::Names => Ok(()),
            ListingMode::Table(table) => table.flush(),
        }
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.flush()
    }
}

pub fn history(json: bool, long: bool, include_deleted: bool) -> Listing {
    let mut columns = columns(long);
    if include_deleted {
        columns.push("is_deleted");
    }
    let mode = if json {
        ListingMode::Json
    } else {
        ListingMode::Table(StreamingTable::new(columns, io::stdout()))
    };
    Listing { mode }
}

fn table_text(
    rows: &[Value],
    columns: &[&str],
    uppercase_headers: bool,
    separator: bool,
    indent: &str,
    max_cell_width: usize,
) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let mut widths: Vec<_> = columns.iter().map(|s| s.chars().count()).collect();
    let strings: Vec<Vec<_>> = rows
        .iter()
        .map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, key)| {
                    let mut text = cell(&row[*key]);
                    if max_cell_width > 0 && text.chars().count() > max_cell_width {
                        text = text
                            .chars()
                            .take(max_cell_width.saturating_sub(3))
                            .collect::<String>()
                            + "...";
                    }
                    widths[index] = widths[index].max(text.chars().count());
                    text
                })
                .collect()
        })
        .collect();
    let headers: Vec<_> = columns
        .iter()
        .map(|s| {
            if uppercase_headers {
                s.to_uppercase()
            } else {
                s.to_string()
            }
        })
        .collect();
    let mut lines = vec![row_text(&headers, &widths, indent)];
    if separator {
        lines.push(row_text(
            &widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>(),
            &widths,
            indent,
        ));
    }
    lines.extend(strings.iter().map(|row| row_text(row, &widths, indent)));
    lines.join("\n")
}

fn emit_table(
    rows: &[Value],
    columns: &[&str],
    uppercase_headers: bool,
    separator: bool,
    indent: &str,
    max_cell_width: usize,
) -> io::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    line(&table_text(
        rows,
        columns,
        uppercase_headers,
        separator,
        indent,
        max_cell_width,
    ))
}

pub fn layers(roots: &[String], json_output: bool) -> io::Result<()> {
    if json_output {
        return emit_json(&json!(roots));
    }
    for root in roots {
        line(root)?;
    }
    Ok(())
}

pub fn cat_json(mut data: Value, meta: &Value, json_output: bool) -> io::Result<()> {
    data.sort_all_objects();
    if json_output {
        emit_json(&json!({"data": data, "metadata": meta}))
    } else {
        emit_json(&data)
    }
}

pub fn cat_binary(bytes: &[u8], meta: &Value, json_output: bool) -> io::Result<()> {
    if json_output {
        emit_json(&json!({"data": format!("<{} bytes>", bytes.len()), "metadata": meta}))
    } else {
        binary(bytes)
    }
}

pub fn cat_feather(
    batch: &RecordBatch,
    meta: &Value,
    json_output: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if json_output {
        emit_json(&json!({"data": feather_summary(batch)?, "metadata": meta}))?;
        Ok(())
    } else {
        feather(batch)
    }
}

fn binary(bytes: &[u8]) -> io::Result<()> {
    if io::stdout().is_terminal() {
        writeln!(
            io::stderr().lock(),
            "Warning: writing binary data to terminal. Pipe to a file or use `lds get -o FILE`."
        )?;
    }
    io::stdout().lock().write_all(bytes)
}

/// Convert decoded cells without interpreting their display representation as JSON.
fn arrow_cell(array: &dyn Array, row: usize) -> Result<Value, arrow::error::ArrowError> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    macro_rules! primitive {
        ($ty:ty) => {
            json!(array.as_primitive::<$ty>().value(row))
        };
    }
    fn children(array: &dyn Array) -> Result<Value, arrow::error::ArrowError> {
        (0..array.len()).map(|row| arrow_cell(array, row)).collect()
    }
    macro_rules! dictionary {
        ($ty:ty) => {{
            let dict = array.as_dictionary::<$ty>();
            return arrow_cell(dict.values().as_ref(), dict.key(row).unwrap());
        }};
    }
    let value = match array.data_type() {
        DataType::Boolean => json!(array.as_boolean().value(row)),
        DataType::Int8 => primitive!(Int8Type),
        DataType::Int16 => primitive!(Int16Type),
        DataType::Int32 => primitive!(Int32Type),
        DataType::Int64 => primitive!(Int64Type),
        DataType::UInt8 => primitive!(UInt8Type),
        DataType::UInt16 => primitive!(UInt16Type),
        DataType::UInt32 => primitive!(UInt32Type),
        DataType::UInt64 => primitive!(UInt64Type),
        DataType::Float16 => json!(array.as_primitive::<Float16Type>().value(row).to_f64()),
        DataType::Float32 => primitive!(Float32Type),
        DataType::Float64 => primitive!(Float64Type),
        DataType::Utf8 => json!(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => json!(array.as_string::<i64>().value(row)),
        DataType::Utf8View => json!(array.as_string_view().value(row)),
        DataType::Binary => json!(format!(
            "<{} bytes>",
            array.as_binary::<i32>().value(row).len()
        )),
        DataType::LargeBinary => json!(format!(
            "<{} bytes>",
            array.as_binary::<i64>().value(row).len()
        )),
        DataType::BinaryView => json!(format!(
            "<{} bytes>",
            array.as_binary_view().value(row).len()
        )),
        DataType::FixedSizeBinary(_) => json!(format!(
            "<{} bytes>",
            array.as_fixed_size_binary().value(row).len()
        )),
        DataType::List(_) => children(array.as_list::<i32>().value(row).as_ref())?,
        DataType::LargeList(_) => children(array.as_list::<i64>().value(row).as_ref())?,
        DataType::ListView(_) => children(array.as_list_view::<i32>().value(row).as_ref())?,
        DataType::LargeListView(_) => children(array.as_list_view::<i64>().value(row).as_ref())?,
        DataType::FixedSizeList(_, _) => children(array.as_fixed_size_list().value(row).as_ref())?,
        DataType::Struct(fields) => {
            let columns = array.as_struct();
            let mut values = Map::new();
            for (field, column) in fields.iter().zip(columns.columns()) {
                values.insert(field.name().clone(), arrow_cell(column.as_ref(), row)?);
            }
            Value::Object(values)
        }
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let mut pairs = Vec::new();
            for index in 0..entries.len() {
                pairs.push(Value::Array(vec![
                    arrow_cell(entries.column(0).as_ref(), index)?,
                    arrow_cell(entries.column(1).as_ref(), index)?,
                ]));
            }
            Value::Array(pairs)
        }
        DataType::Dictionary(key, _) => match key.as_ref() {
            DataType::Int8 => dictionary!(Int8Type),
            DataType::Int16 => dictionary!(Int16Type),
            DataType::Int32 => dictionary!(Int32Type),
            DataType::Int64 => dictionary!(Int64Type),
            DataType::UInt8 => dictionary!(UInt8Type),
            DataType::UInt16 => dictionary!(UInt16Type),
            DataType::UInt32 => dictionary!(UInt32Type),
            DataType::UInt64 => dictionary!(UInt64Type),
            _ => unreachable!("Arrow dictionary keys are integers"),
        },
        _ => Value::String(array_value_to_string(array, row)?),
    };
    Ok(value)
}

fn feather_summary(batch: &RecordBatch) -> Result<Value, arrow::error::ArrowError> {
    let fields = batch.schema();
    let mut head = Vec::new();
    for row in 0..batch.num_rows().min(20) {
        let mut values = Map::new();
        for (field, array) in fields.fields().iter().zip(batch.columns()) {
            let value = arrow_cell(array.as_ref(), row)?;
            values.insert(field.name().clone(), value);
        }
        head.push(Value::Object(values));
    }
    Ok(json!({
        "num_rows": batch.num_rows(),
        "num_columns": batch.num_columns(),
        "schema": fields.fields().iter().map(|f| json!({"name": f.name(), "type": f.data_type().to_string()})).collect::<Vec<_>>(),
        "head": head,
    }))
}

fn feather(batch: &RecordBatch) -> Result<(), Box<dyn std::error::Error>> {
    line(&format!(
        "rows: {}  columns: {}",
        batch.num_rows(),
        batch.num_columns()
    ))?;
    line("")?;
    let schema = batch.schema();
    for field in schema.fields() {
        line(&format!("  {}: {}", field.name(), field.data_type()))?;
    }
    if batch.num_rows() == 0 {
        return Ok(());
    }
    line("")?;
    let columns: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut head = Vec::new();
    for row in 0..batch.num_rows().min(20) {
        let mut values = Map::new();
        for (field, array) in schema.fields().iter().zip(batch.columns()) {
            values.insert(
                field.name().clone(),
                array_value_to_string(array.as_ref(), row)?.into(),
            );
        }
        head.push(Value::Object(values));
    }
    emit_table(&head, &columns, false, true, "  ", 40)?;
    line("")?;
    line(&format!(
        "({} rows × {} columns)",
        batch.num_rows(),
        batch.num_columns()
    ))?;
    Ok(())
}

pub fn lineage_node(
    metadata: Value,
    parents: &[String],
    children: &[String],
    latest_version: Option<String>,
) -> Value {
    json!({
        "metadata": metadata,
        "parents": parents,
        "children": children,
        "latest_version": latest_version,
    })
}

pub fn lineage(mut nodes: Vec<(String, Value)>, json_output: bool) -> io::Result<()> {
    nodes.sort_by(|(left, _), (right, _)| left.cmp(right));
    if json_output {
        return emit_json(&Value::Object(nodes.into_iter().collect()));
    }
    for (uri, node) in nodes {
        line(&uri)?;
        let version = node["metadata"]["version"].as_str().unwrap_or("?");
        line(&format!("  version:  {version}"))?;
        if let Some(latest) = node["latest_version"].as_str().filter(|s| !s.is_empty()) {
            line(&format!(
                "  fresh:    {} (latest: {latest})",
                if latest == version { "yes" } else { "no" }
            ))?;
        }
        for (key, label) in [("parents", "  parents:  "), ("children", "  children: ")] {
            if let Some(items) = node[key].as_array().filter(|a| !a.is_empty()) {
                line(&format!(
                    "{label}{}",
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                ))?;
            }
        }
        line("")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use liminal_ds::{FeatherCompression, JsonCompression};

    #[test]
    fn rendering_contract() {
        let meta: SystemMetadata = serde_json::from_value(json!({
            "metadata_version": 1,
            "name": "example",
            "version": "LDS20260415.232034.000000Z.00000000000000000000000000000001",
            "size": 12,
            "content_type": {"content_type": "json"},
            "written_at": "2026-04-15T23:20:34Z",
            "user_metadata": {"z": [{"z": 1, "a": 2}], "label": "é😀", "a": 0}
        }))
        .unwrap();
        let record = metadata(
            &meta,
            Some("lds://s3:bucket/example?version=LDS20260415.232034.000000Z.00000000000000000000000000000001".into()),
        );
        let json_expected = concat!(
            "{\n  \"metadata_version\": 1,\n",
            "  \"name\": \"example\",\n  \"version\": \"LDS20260415.232034.000000Z.00000000000000000000000000000001\",\n  \"size\": 12,\n",
            "  \"content_type\": {\n    \"type\": \"json\",\n    \"compression\": \"none\"\n  },\n",
            "  \"written_at\": \"2026-04-15T23:20:34+00:00\",\n  \"user_metadata\": {\n    \"a\": 0,\n    \"label\": \"\\u00e9\\ud83d\\ude00\",\n    \"z\": [\n      {\n        \"a\": 2,\n        \"z\": 1\n      }\n    ]\n  },\n",
            "  \"is_deleted\": false,\n  \"uri\": \"lds://s3:bucket/example?version=LDS20260415.232034.000000Z.00000000000000000000000000000001\"\n}"
        );
        let metadata_expected = concat!(
            "name: example\nversion: LDS20260415.232034.000000Z.00000000000000000000000000000001\nuri: lds://s3:bucket/example?version=LDS20260415.232034.000000Z.00000000000000000000000000000001\n",
            "size: 12\ncontent_type: {\"type\": \"json\", \"compression\": \"none\"}\n",
            "written_at: 2026-04-15T23:20:34+00:00\nuser_metadata: {\"a\": 0, \"label\": \"\\u00e9\\ud83d\\ude00\", \"z\": [{\"a\": 2, \"z\": 1}]}\nis_deleted: False"
        );
        let mut listing = Vec::new();
        let mut table = StreamingTable::new(vec!["content_type", "written_at"], &mut listing);
        table.add(&record).unwrap();
        table.flush().unwrap();

        use arrow::array::{BinaryArray, Int32Array, ListArray, StringArray, StructArray};
        use std::sync::Arc;
        let nested = StructArray::from(vec![
            (
                Arc::new(Field::new("value", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![None])) as arrow::array::ArrayRef,
            ),
            (
                Arc::new(Field::new("literal", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["[1,2]"])) as arrow::array::ArrayRef,
            ),
        ]);
        let batch = RecordBatch::try_from_iter(vec![
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(1), Some(2)]),
                ])) as arrow::array::ArrayRef,
            ),
            ("struct", Arc::new(nested) as arrow::array::ArrayRef),
            (
                "binary",
                Arc::new(BinaryArray::from(vec![Some(b"abc".as_slice())]))
                    as arrow::array::ArrayRef,
            ),
        ])
        .unwrap();
        let summary = feather_summary(&batch).unwrap();
        assert_eq!(
            summary["head"],
            json!([{"list": [1, 2], "struct": {"value": null, "literal": "[1,2]"}, "binary": "<3 bytes>"}])
        );
        let deleted = DeleteOutcome {
            name: "example".into(),
            version: Some("LDS20260415.232034.000000Z.00000000000000000000000000000001".parse().unwrap()),
            result: Ok(()),
        };
        let hard = HardDeleteOutcome::Version(VersionOutcome {
            name: "example\nitem".into(),
            version: "LDS20260415.232034.000000Z.00000000000000000000000000000001".into(),
            result: HardDeleteStatus::Planned { key_count: 4 },
        });
        let (batch_stdout, batch_stderr) = batch_delete_text(&deleted);
        let (hard_stdout, hard_stderr) = hard_delete_text(&hard);
        let mut cases = vec![
            ("batch delete text", batch_stdout, "deleted: example LDS20260415.232034.000000Z.00000000000000000000000000000001\n".into()),
            ("batch delete stderr", batch_stderr, "".into()),
            ("hard delete text", hard_stdout,
                "planned: example\\nitem LDS20260415.232034.000000Z.00000000000000000000000000000001; keys: 4\n".into()),
            ("hard delete stderr", hard_stderr, "".into()),
            ("JSON scalars", json_text(&json!([1e-7, 1e20, 1e-5, 1.0, -0.0, "\u{7f}"]), false, 0),
                "[1e-07, 1e+20, 1e-05, 1.0, -0.0, \"\\u007f\"]".into()),
            ("stream item text", stream_item_text("a\u{202e}b\u{2028}c\nd"),
                "a\\u{202e}b\\u{2028}c\\nd".into()),
            ("dict repr", python_repr(&json!({"value": "\u{2028}\u{200b}"})),
                "{'value': '\\u2028\\u200b'}".into()),
            ("metadata JSON", json_text(&record, true, 0), json_expected.to_owned()),
            ("metadata text", metadata_text(&record), metadata_expected.to_owned()),
            ("long listing", String::from_utf8(listing).unwrap(),
                "CONTENT_TYPE                             WRITTEN_AT               \n{'type': 'json', 'compression': 'none'}  2026-04-15 23:20:34+00:00\n".into()),
            ("Feather strings", table_text(&[json!({"written_at": "TBD"})], &["written_at"], false, true, "", 0),
                "written_at\n----------\nTBD       ".into()),
            ("JSON type", json_text(&content_type(&ContentType::Json { compression: JsonCompression::None }), false, 0), "{\"type\": \"json\", \"compression\": \"none\"}".into()),
            ("Feather type", json_text(&content_type(&ContentType::Feather { compression: FeatherCompression::Lz4 }), false, 0), "{\"type\": \"feather\", \"compression\": \"lz4\"}".into()),
            ("binary type", json_text(&content_type(&ContentType::Binary { mime_type: "application/octet-stream".into() }), false, 0), "{\"type\": \"binary\", \"mime_type\": \"application/octet-stream\"}".into()),
            ("deleted type", json_text(&content_type(&ContentType::Deleted), false, 0), "{\"type\": \"deleted\"}".into()),
        ];
        for (status, result, fails) in [
            ("planned", LabelStatus::Planned, false),
            ("removed", LabelStatus::Removed, false),
            ("failed", LabelStatus::Failed, true),
        ] {
            let outcome = HardDeleteOutcome::Label(LabelOutcome {
                prefix: "sensors/temperature\n/".into(),
                label: "approved".into(),
                result,
            });
            let (stdout, stderr) = hard_delete_text(&outcome);
            let text = format!("{status}: label approved on sensors/temperature\\n/\n");
            cases.push(("label stdout", stdout, if fails { String::new() } else { text.clone() }));
            cases.push(("label stderr", stderr, if fails { text } else { String::new() }));
            cases.push(("label JSON", json_text(&hard_delete_record(&outcome), false, 0),
                format!("{{\"prefix\": \"sensors/temperature\\n/\", \"label\": \"approved\", \"status\": \"{status}\"}}")));
        }
        for (name, actual, expected) in cases {
            assert_eq!(actual, expected, "{name}");
        }
    }
}
