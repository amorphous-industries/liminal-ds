//! Command options, validation, and store operations. Rendering belongs to output.
use std::collections::VecDeque;
use std::error::Error;
use std::io::{self, IsTerminal, Read, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::ExitCode;

use clap::{Args, Subcommand};
use futures_util::{Stream, StreamExt};
use liminal_ds::{
    get_lineage, BatchDeleteSpec, ContentType, LdsUri, LdsVersion, LiminalDS, PrefixEntry, StreamStatus,
};
use liminal_ds_deleter::{HardDeleteError, StagingOutcome};
use serde_json::Value;

use crate::{output, store_choice::StoreChoice};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Records<'a> = Pin<Box<dyn Stream<Item = Result<Value>> + Send + 'a>>;

#[derive(Subcommand)]
pub enum Command {
    /// List items in the store. With --json, print one JSON object per line.
    Ls(ListOptions),
    /// Print or edit labels of an exact store-relative prefix ending in / (no inheritance).
    /// Uses the default store. Edits are silent; queries print labels or one JSON object.
    Label(LabelOptions),
    /// Show version history oldest first. With --json, print one JSON object per line.
    History(HistoryOptions),
    /// Show metadata without downloading data.
    Info(ItemOptions),
    /// Print item content to stdout.
    Cat(CatOptions),
    /// Download item data to a file.
    Get(GetOptions),
    /// Store data from FILE or stdin.
    Put(PutOptions),
    /// Delete items. With --json, -R and --all-versions print one JSON object per line.
    Rm(RemoveOptions),
    /// Remove committed and orphaned staging. With --json, print JSONL.
    PurgeStaging(StagingOptions),
    /// Abandon an uncommitted stream. Its writer must be gone.
    Abandon(AbandonOptions),
    /// Show configured store layers.
    Layers,
    /// Trace data provenance via parent metadata.
    Lineage(LineageOptions),
}

#[derive(Args)]
pub struct LabelOptions {
    /// Exact store-relative prefix ending in /.
    prefix: String,
    /// Add one label (repeatable). Can be combined with --remove.
    #[arg(long, value_name = "LABEL", allow_hyphen_values = true)]
    add: Vec<String>,
    /// Remove one label (repeatable). Can be combined with --add.
    #[arg(long, value_name = "LABEL", allow_hyphen_values = true)]
    remove: Vec<String>,
}

#[derive(Args)]
pub struct ListOptions {
    prefix: Option<String>,
    /// List unpublished streams and their durable lengths.
    #[arg(long, conflicts_with_all = ["long", "include_deleted", "recursive", "limit", "labels"])]
    uncommitted: bool,
    /// Long format (fetch full metadata).
    #[arg(short = 'l')]
    long: bool,
    /// Include deleted items.
    #[arg(short = 'a', long)]
    include_deleted: bool,
    /// List all items recursively.
    #[arg(short = 'R', long)]
    recursive: bool,
    /// Show all exact-prefix labels; with -R, include labeled prefixes among items.
    #[arg(long)]
    labels: bool,
    /// Max items to show (including labeled prefixes with --labels -R).
    #[arg(long, allow_hyphen_values = true)]
    limit: Option<i64>,
}

#[derive(Args)]
pub struct HistoryOptions {
    name: String,
    /// Long format (fetch full metadata).
    #[arg(short = 'l')]
    long: bool,
    /// Include deletion markers.
    #[arg(short = 'a', long)]
    include_deleted: bool,
    /// Show the oldest N versions (at least 1).
    #[arg(long, conflicts_with = "last")]
    limit: Option<NonZeroUsize>,
    /// Show the newest N versions, oldest first (at least 1).
    #[arg(long)]
    last: Option<NonZeroUsize>,
}

#[derive(Args)]
pub struct ItemOptions {
    name: String,
    /// LDS version.
    #[arg(long)]
    version: Option<String>,
}

#[derive(Args)]
pub struct CatOptions {
    name: String,
    /// LDS version.
    #[arg(long)]
    version: Option<String>,
    /// Raw stored byte range START..END.
    #[arg(long, value_parser = parse_range)]
    range: Option<std::ops::Range<u64>>,
}

fn parse_range(value: &str) -> std::result::Result<std::ops::Range<u64>, String> {
    let invalid = || "expected START..END with unsigned byte offsets and START <= END".to_owned();
    let (start, end) = value.split_once("..").ok_or_else(invalid)?;
    let start = start.parse::<u64>().map_err(|_| invalid())?;
    let end = end.parse::<u64>().map_err(|_| invalid())?;
    if start > end {
        return Err(invalid());
    }
    Ok(start..end)
}

#[derive(Args)]
pub struct StagingOptions {
    /// Preview cleanup without mutating.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
pub struct AbandonOptions {
    uri: String,
    /// Preview abandonment without mutating.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
pub struct GetOptions {
    name: String,
    /// LDS version.
    #[arg(long)]
    version: Option<String>,
    /// Output file path.
    #[arg(short, long)]
    output: PathBuf,
    /// Raw stored byte range START..END.
    #[arg(long, value_parser = parse_range)]
    range: Option<std::ops::Range<u64>>,
}

#[derive(Args)]
pub struct PutOptions {
    name: String,
    file: Option<String>,
    /// Content type. Inferred from file extension if omitted.
    #[arg(long, value_parser = ["json", "feather", "binary"])]
    content_type: Option<String>,
    /// Compression codec.
    #[arg(long, value_parser = ["none", "lz4", "zstd"])]
    compression: Option<String>,
    /// JSON string for user_metadata.
    #[arg(long)]
    user_metadata: Option<String>,
}

#[derive(Args)]
pub struct RemoveOptions {
    name: Option<String>,
    /// LDS version.
    #[arg(long)]
    version: Option<String>,
    /// Delete every version of NAME. With --json, print one JSON object per line.
    #[arg(long)]
    all_versions: bool,
    /// Delete all items under NAME as a prefix. With --json, print one JSON object per line.
    #[arg(short = 'R', long)]
    recursive: bool,
    /// Hard delete (physical S3 or local file removal).
    #[arg(long)]
    hard: bool,
    /// Preview hard deletion without mutating.
    #[arg(long)]
    dry_run: bool,
    /// Concurrency for recursive delete.
    #[arg(long, allow_hyphen_values = true)]
    concurrency: Option<i64>,
}

#[derive(Args)]
pub struct LineageOptions {
    name: String,
    /// LDS version.
    #[arg(long)]
    version: Option<String>,
    /// Max hops to follow.
    #[arg(long, allow_hyphen_values = true)]
    depth: Option<i64>,
    /// Check if each item is at latest version.
    #[arg(long)]
    check_fresh: bool,
}

fn uri(store: &LiminalDS, index: usize, name: &str, version: &LdsVersion) -> Result<String> {
    let layer = store.layer(index).ok_or("invalid layer index")?;
    Ok(LdsUri::absolute(layer, name, version).to_string())
}

fn listing<'a>(store: &'a LiminalDS, options: &ListOptions) -> Records<'a> {
    let prefix = options.prefix.as_deref();
    let deleted = options.include_deleted;
    let labels = options.labels;
    if options.recursive && labels {
        if options.long {
            Box::pin(store.list_with_labels_and_metadata(prefix, deleted).map(move |entry| {
                Ok(match entry? {
                    PrefixEntry::Directory { name, labels } => output::prefix(&name, Some(&labels)),
                    PrefixEntry::Leaf((meta, index)) => {
                        let absolute = uri(store, index, &meta.name, &meta.version)?;
                        output::leaf(output::metadata(&meta, Some(absolute)))
                    }
                })
            }))
        } else {
            Box::pin(store.list_with_labels(prefix, deleted).map(move |entry| {
                Ok(match entry? {
                    PrefixEntry::Directory { name, labels } => output::prefix(&name, Some(&labels)),
                    PrefixEntry::Leaf((entry, index)) => {
                        let absolute = uri(store, index, &entry.name, &entry.version)?;
                        output::leaf(output::list_entry(&entry, Some(absolute)))
                    }
                })
            }))
        }
    } else if options.recursive {
        if options.long {
            Box::pin(store.list_with_metadata(prefix, deleted).map(move |entry| {
                let (meta, index) = entry?;
                let absolute = uri(store, index, &meta.name, &meta.version)?;
                Ok(output::metadata(&meta, Some(absolute)))
            }))
        } else {
            Box::pin(store.list(prefix, deleted).map(move |entry| {
                let (entry, index) = entry?;
                let absolute = uri(store, index, &entry.name, &entry.version)?;
                Ok(output::list_entry(&entry, Some(absolute)))
            }))
        }
    } else if options.long {
        Box::pin(
            store
                .list_prefixes_with_metadata(prefix, deleted)
                .map(move |entry| {
                    Ok(match entry? {
                        PrefixEntry::Directory { name, labels: prefix_labels } => {
                            output::prefix(&name, labels.then_some(prefix_labels.as_slice()))
                        },
                        PrefixEntry::Leaf(meta) => output::metadata_leaf(&meta),
                    })
                }),
        )
    } else {
        Box::pin(store.list_prefixes(prefix, deleted).map(move |entry| {
            Ok(match entry? {
                PrefixEntry::Directory { name, labels: prefix_labels } => {
                    output::prefix(&name, labels.then_some(prefix_labels.as_slice()))
                },
                PrefixEntry::Leaf((entry, index)) => {
                    let absolute = uri(store, index, &entry.name, &entry.version)?;
                    output::leaf(output::list_entry(&entry, Some(absolute)))
                }
            })
        }))
    }
}

async fn ls(store: &LiminalDS, options: &ListOptions, json: bool) -> Result<()> {
    if options.uncommitted {
        let mut entries = store.list_uncommitted_streams(options.prefix.as_deref());
        while let Some(entry) = entries.next().await {
            output::uncommitted_stream(&entry?, json)?;
        }
        return Ok(());
    }
    let mut entries = listing(store, options);
    let mut output = output::Listing::new(
        json,
        options.recursive,
        options.long,
        options.include_deleted,
    );
    let mut count = 0i64;
    while let Some(entry) = entries.next().await {
        output.add(entry?)?;
        count += 1;
        if options.limit.is_some_and(|limit| count >= limit) {
            break;
        }
    }
    output.finish()?;
    Ok(())
}

async fn history(store: &LiminalDS, options: &HistoryOptions, json: bool) -> Result<()> {
    let mut entries: Records<'_> = if options.long {
        Box::pin(
            store
                .get_history_with_metadata(&options.name, options.include_deleted)?
                .map(|entry| {
                    let (meta, index) = entry?;
                    let absolute = uri(store, index, &meta.name, &meta.version)?;
                    Ok(output::metadata(&meta, Some(absolute)))
                }),
        )
    } else {
        Box::pin(
            store
                .get_history(&options.name, options.include_deleted)?
                .map(|entry| {
                    let (entry, index) = entry?;
                    let absolute = uri(store, index, &entry.name, &entry.version)?;
                    Ok(output::list_entry(&entry, Some(absolute)))
                }),
        )
    };
    let mut output = output::history(json, options.long, options.include_deleted);
    if let Some(last) = options.last {
        let mut items = VecDeque::new();
        while let Some(entry) = entries.next().await {
            let entry = entry?;
            if items.len() == last.get() {
                items.pop_front();
            }
            items.push_back(entry);
        }
        for entry in items {
            output.add(entry)?;
        }
    } else {
        let mut count = 0;
        while let Some(entry) = entries.next().await {
            output.add(entry?)?;
            count += 1;
            if options.limit.is_some_and(|limit| count >= limit.get()) {
                break;
            }
        }
    }
    output.finish()?;
    Ok(())
}

async fn get(store: &LiminalDS, options: GetOptions, json: bool) -> Result<()> {
    let version = options
        .version
        .as_deref()
        .map(str::parse::<LdsVersion>)
        .transpose()?;
    let path: PathBuf = options
        .output
        .components()
        .filter(|component| *component != std::path::Component::CurDir)
        .collect();
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path.as_path()
    };
    let (meta, index) = if let Some(range) = options.range {
        let (meta, index, mut chunks) = store
            .stream(&options.name, version.as_ref(), Some(range))
            .await?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        while let Some(chunk) = chunks.next().await {
            file.write_all(&chunk?)?;
        }
        file.persist(path)?;
        (meta, index)
    } else {
        let (bytes, meta, index) = store.get(&options.name, version.as_ref()).await?;
        if let ContentType::Json { compression } = meta.content_type {
            let decoded = liminal_ds::json_codec::decompress(bytes, compression)?;
            let data = serde_json::from_slice(&decoded)?;
            std::fs::write(path, output::json_document(data))?;
        } else {
            std::fs::write(path, bytes)?;
        }
        (meta, index)
    };
    let absolute = uri(store, index, &meta.name, &meta.version)?;
    let record = output::metadata(&meta, Some(absolute));
    output::get(&path.to_string_lossy(), &record, json)?;
    Ok(())
}

// JSON byte inputs follow the BOM and zero-pattern encoding detection used by json.loads.
fn parse_json_input(raw: &[u8]) -> Option<Value> {
    let (bytes, width, little_endian) = match raw {
        [0, 0, 0xfe, 0xff, rest @ ..] => (rest, 4, false),
        [0xff, 0xfe, 0, 0, rest @ ..] => (rest, 4, true),
        [0xfe, 0xff, rest @ ..] => (rest, 2, false),
        [0xff, 0xfe, rest @ ..] => (rest, 2, true),
        [0xef, 0xbb, 0xbf, rest @ ..] => return serde_json::from_slice(rest).ok(),
        [0, 0, _, _, ..] => (raw, 4, false),
        [0, _, _, _, ..] => (raw, 2, false),
        [_, 0, 0, 0, ..] => (raw, 4, true),
        [_, 0, _, _, ..] => (raw, 2, true),
        [0, _] => (raw, 2, false),
        [_, 0] => (raw, 2, true),
        _ => return serde_json::from_slice(raw).ok(),
    };
    if bytes.len() % width != 0 {
        return None;
    }
    let text = if width == 2 {
        let units = bytes.chunks_exact(2).map(|unit| {
            let unit = [unit[0], unit[1]];
            if little_endian {
                u16::from_le_bytes(unit)
            } else {
                u16::from_be_bytes(unit)
            }
        });
        char::decode_utf16(units)
            .collect::<std::result::Result<String, _>>()
            .ok()?
    } else {
        bytes
            .chunks_exact(4)
            .map(|unit| {
                let unit = [unit[0], unit[1], unit[2], unit[3]];
                char::from_u32(if little_endian {
                    u32::from_le_bytes(unit)
                } else {
                    u32::from_be_bytes(unit)
                })
            })
            .collect::<Option<String>>()?
    };
    serde_json::from_str(&text).ok()
}

async fn put(choice: &mut StoreChoice, options: PutOptions, json: bool) -> Result<ExitCode> {
    let file = options.file.as_deref().filter(|file| *file != "-");
    let extension = file
        .and_then(|file| Path::new(file).extension())
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_lowercase();
    let content_type = options
        .content_type
        .as_deref()
        .unwrap_or(match extension.as_str() {
            "json" => "json",
            "feather" | "arrow" => "feather",
            _ => "binary",
        });
    if content_type == "binary" && options.compression.is_some() {
        output::error("--compression cannot be used with binary input.")?;
        return Ok(ExitCode::from(2));
    }
    let store = choice.for_name(&options.name).await?;
    let raw = if let Some(file) = file {
        if !Path::new(file).exists() {
            output::missing_path(file)?;
            return Ok(ExitCode::from(2));
        }
        std::fs::read(file)?
    } else {
        if options.file.is_none() && io::stdin().is_terminal() {
            output::stdin_prompt()?;
        }
        let mut bytes = Vec::new();
        io::stdin().read_to_end(&mut bytes)?;
        bytes
    };
    let user_metadata = match options
        .user_metadata
        .as_deref()
        .filter(|text| !text.is_empty())
    {
        Some(text) => match serde_json::from_str(text) {
            Ok(value) => value,
            Err(_) => {
                output::error("Invalid value: Invalid JSON for --user-metadata.")?;
                return Ok(ExitCode::from(2));
            }
        },
        None => Value::Null,
    };
    let meta = match content_type {
        "json" => {
            let Some(data) = parse_json_input(&raw) else {
                output::invalid_json(file)?;
                return Ok(ExitCode::FAILURE);
            };
            let compression = options.compression.as_deref().unwrap_or("none").parse()?;
            store
                .put_json(&options.name, &data, compression, user_metadata)
                .await?
        }
        "feather" => {
            let batch = liminal_ds::feather::decode(&raw)?;
            let compression = options.compression.as_deref().unwrap_or("lz4").parse()?;
            store
                .put_feather(&options.name, &batch, compression, user_metadata)
                .await?
        }
        _ => {
            store
                .put(
                    &options.name,
                    raw.into(),
                    ContentType::Binary {
                        mime_type: "application/octet-stream".into(),
                    },
                    user_metadata,
                )
                .await?
        }
    };
    let layer = store.write_layer().ok_or("no layers configured")?;
    let absolute = LdsUri::absolute(layer, &meta.name, &meta.version).to_string();
    output::emit_metadata(&output::metadata(&meta, Some(absolute)), json)?;
    Ok(ExitCode::SUCCESS)
}

async fn rm(choice: &mut StoreChoice, options: RemoveOptions, json: bool) -> Result<ExitCode> {
    let selectors = usize::from(options.version.is_some())
        + usize::from(options.all_versions)
        + usize::from(options.recursive);
    if selectors != 1
        || options.name.is_none()
        || (options.dry_run && !options.hard)
        || (options.hard && !options.recursive)
        || (options.concurrency.is_some() && !options.recursive)
    {
        output::error(
            "Valid forms: lds rm NAME --version V; \
             lds rm NAME --all-versions; lds rm -R PREFIX; \
             lds rm --hard -R PREFIX [--dry-run].",
        )?;
        return Ok(ExitCode::from(2));
    }
    let name = options.name.as_deref().expect("NAME was validated");
    let store = choice.for_name(name).await?;
    if options.hard {
        let outcomes = liminal_ds_deleter::hard_delete(store, name, options.dry_run).await?;
        output::hard_delete(outcomes, json).await?;
    } else if options.all_versions {
        let spec = BatchDeleteSpec {
            all_versions: vec![name],
            ..Default::default()
        };
        output::batch_delete(store.batch_delete(spec), json).await?;
    } else if options.recursive {
        let concurrency = options
            .concurrency
            .map(usize::try_from)
            .transpose()
            .map_err(|_| "can't convert negative int to unsigned")?;
        if concurrency == Some(0) {
            return Err("`concurrency` must be >= 1; got 0".into());
        }
        let spec = BatchDeleteSpec {
            prefixes: vec![name],
            concurrency,
            ..Default::default()
        };
        output::batch_delete(store.batch_delete(spec), json).await?;
    } else {
        let version = options
            .version
            .as_deref()
            .expect("--version was validated")
            .parse::<LdsVersion>()?;
        store.delete(name, &version).await?;
        output::deleted(name, options.version.as_deref(), json)?;
    }
    Ok(ExitCode::SUCCESS)
}

async fn report_staging(
    store: &LiminalDS,
    outcomes: impl Stream<Item = std::result::Result<StagingOutcome, HardDeleteError>>,
    json: bool,
) -> Result<()> {
    let layer = store.write_layer();
    let outcomes = outcomes.map(|result| {
        result.map(|outcome| {
            let uri = match (layer, outcome.name.as_deref(), outcome.version.as_ref()) {
                (Some(layer), Some(name), Some(version)) => {
                    Some(LdsUri::absolute(layer, name, version).to_string())
                }
                _ => None,
            };
            (outcome, uri)
        })
    });
    output::staging(outcomes, json).await
}

pub async fn run(command: Command, choice: &mut StoreChoice, json: bool) -> Result<ExitCode> {
    match command {
        Command::Ls(options) => {
            let store = match options.prefix.as_deref() {
                Some(name) => choice.for_name(name).await?,
                None => choice.default().await?,
            };
            ls(store, &options, json).await?;
        }
        Command::Label(options) => {
            let store = choice.default().await?;
            if options.add.is_empty() && options.remove.is_empty() {
                let labels = store.get_prefix_labels(&options.prefix).await?;
                output::prefix_labels(&options.prefix, &labels, json)?;
            } else {
                let add: Vec<_> = options.add.iter().map(String::as_str).collect();
                let remove: Vec<_> = options.remove.iter().map(String::as_str).collect();
                store.set_prefix_labels(&options.prefix, &add, &remove).await?;
            }
        }
        Command::History(options) => {
            let store = choice.for_name(&options.name).await?;
            history(store, &options, json).await?;
        }
        Command::Info(options) => {
            let store = choice.for_name(&options.name).await?;
            if options.version.is_some() && options.name.contains('?') {
                output::error("Cannot use --version when NAME already contains a query string.")?;
                return Ok(ExitCode::from(2));
            }
            let version = options
                .version
                .as_deref()
                .map(str::parse::<LdsVersion>)
                .transpose()?;
            let (meta, index) = store.get_metadata(&options.name, version.as_ref()).await?;
            let absolute = uri(store, index, &meta.name, &meta.version)?;
            output::emit_metadata(&output::metadata(&meta, Some(absolute)), json)?;
        }
        Command::Cat(options) => {
            let absolute_versioned = LdsUri::parse(&options.name)
                .is_ok_and(|uri| uri.is_absolute() && uri.is_versioned());
            let store = choice.for_name(&options.name).await?;
            if absolute_versioned && options.version.is_none()
                && store.stream_status(&options.name).await? == StreamStatus::Uncommitted
            {
                let mut chunks = store
                    .read_range(&options.name, options.range.unwrap_or(0..u64::MAX));
                while let Some(chunk) = chunks.next().await {
                    output::raw_chunk(&chunk?)?;
                }
                return Ok(ExitCode::SUCCESS);
            }
            let version = options
                .version
                .as_deref()
                .map(str::parse::<LdsVersion>)
                .transpose()?;
            if let Some(range) = options.range {
                let (_, _, mut chunks) = store
                    .stream(&options.name, version.as_ref(), Some(range))
                    .await?;
                while let Some(chunk) = chunks.next().await {
                    output::raw_chunk(&chunk?)?;
                }
                return Ok(ExitCode::SUCCESS);
            }
            let (bytes, meta, index) = store.get(&options.name, version.as_ref()).await?;
            let absolute = uri(store, index, &meta.name, &meta.version)?;
            let record = output::metadata(&meta, Some(absolute));
            match meta.content_type {
                ContentType::Json { compression } => {
                    let decoded = liminal_ds::json_codec::decompress(bytes, compression)?;
                    let data = serde_json::from_slice(&decoded)?;
                    output::cat_json(data, &record, json)?;
                }
                ContentType::Feather { .. } => {
                    let batch = liminal_ds::feather::decode(&bytes)?;
                    output::cat_feather(&batch, &record, json)?;
                }
                _ => output::cat_binary(&bytes, &record, json)?,
            }
        }
        Command::Get(options) => {
            let store = choice.for_name(&options.name).await?;
            get(store, options, json).await?;
        }
        Command::Put(options) => return put(choice, options, json).await,
        Command::Rm(options) => return rm(choice, options, json).await,
        Command::PurgeStaging(options) => {
            let store = choice.default().await?;
            let outcomes = liminal_ds_deleter::purge_staging(store, options.dry_run).await?;
            report_staging(store, outcomes, json).await?;
        }
        Command::Abandon(options) => {
            let store = choice.for_name(&options.uri).await?;
            let outcome = liminal_ds_deleter::abandon_stream(store, &options.uri, options.dry_run).await?;
            report_staging(store, futures_util::stream::once(async { Ok(outcome) }), json).await?;
        }
        Command::Layers => {
            let store = choice.default().await?;
            let roots = store
                .layer_roots()
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            output::layers(&roots, json)?;
        }
        Command::Lineage(options) => {
            let store = choice.for_name(&options.name).await?;
            let version = options
                .version
                .as_deref()
                .map(str::parse::<LdsVersion>)
                .transpose()?;
            let graph = get_lineage(
                &[store],
                &options.name,
                version.as_ref(),
                options
                    .depth
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|_| "can't convert negative int to unsigned")?,
                options.check_fresh,
                None,
            )
            .await?;
            let mut records = Vec::new();
            for (key, node) in graph {
                let absolute = uri(
                    store,
                    node.layer_idx,
                    &node.metadata.name,
                    &node.metadata.version,
                )?;
                let meta = output::metadata(&node.metadata, Some(absolute));
                records.push((
                    key,
                    output::lineage_node(
                        meta,
                        &node.parents,
                        &node.children,
                        node.latest_version.map(|version| version.to_string()),
                    ),
                ));
            }
            output::lineage(records, json)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
