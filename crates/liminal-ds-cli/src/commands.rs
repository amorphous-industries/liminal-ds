//! Command options, validation, and store operations. Rendering belongs to output.
use std::error::Error;
use std::pin::Pin;
use std::process::ExitCode;

use clap::{Args, Subcommand};
use futures_util::{Stream, StreamExt};
use liminal_ds::{get_lineage, ContentType, LdsTimestamp, LdsUri, LiminalDS, PrefixEntry};
use serde_json::Value;

use crate::{output, store_choice::StoreChoice};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Records<'a> = Pin<Box<dyn Stream<Item = Result<Value>> + Send + 'a>>;

#[derive(Subcommand)]
pub enum Command {
    /// List items in the store.
    Ls(ListOptions),
    /// Show version history of an item (newest first).
    History(HistoryOptions),
    /// Show metadata without downloading data.
    Info(ItemOptions),
    /// Print item content to stdout.
    Cat(ItemOptions),
    /// Show configured store layers.
    Layers,
    /// Trace data provenance via parent metadata.
    Lineage(LineageOptions),
}

#[derive(Args)]
pub struct ListOptions {
    prefix: Option<String>,
    /// Long format (fetch full metadata).
    #[arg(short = 'l')]
    long: bool,
    /// Include deleted items.
    #[arg(short = 'a', long)]
    include_deleted: bool,
    /// List all items recursively.
    #[arg(short = 'R', long)]
    recursive: bool,
    /// Max items to show.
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
    /// Max versions to show.
    #[arg(long, allow_hyphen_values = true)]
    limit: Option<i64>,
}

#[derive(Args)]
pub struct ItemOptions {
    name: String,
    /// LDS timestamp.
    #[arg(long)]
    version: Option<String>,
}

#[derive(Args)]
pub struct LineageOptions {
    name: String,
    /// LDS timestamp.
    #[arg(long)]
    version: Option<String>,
    /// Max hops to follow.
    #[arg(long, allow_hyphen_values = true)]
    depth: Option<i64>,
    /// Check if each item is at latest version.
    #[arg(long)]
    check_fresh: bool,
}

fn uri(store: &LiminalDS, index: usize, name: &str, version: &LdsTimestamp) -> Result<String> {
    let layer = store.layer(index).ok_or("invalid layer index")?;
    Ok(LdsUri::absolute(layer, name, version).to_string())
}

fn listing<'a>(store: &'a LiminalDS, options: &ListOptions) -> Records<'a> {
    let prefix = options.prefix.as_deref();
    let deleted = options.include_deleted;
    if options.recursive {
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
                .map(|entry| {
                    Ok(match entry? {
                        PrefixEntry::Directory(name) => output::prefix(&name),
                        PrefixEntry::Leaf(meta) => output::metadata_leaf(&meta),
                    })
                }),
        )
    } else {
        Box::pin(store.list_prefixes(prefix, deleted).map(move |entry| {
            Ok(match entry? {
                PrefixEntry::Directory(name) => output::prefix(&name),
                PrefixEntry::Leaf((entry, index)) => {
                    let absolute = uri(store, index, &entry.name, &entry.version)?;
                    output::leaf(output::list_entry(&entry, Some(absolute)))
                }
            })
        }))
    }
}

async fn ls(store: &LiminalDS, options: &ListOptions, json: bool) -> Result<()> {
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
    let mut items = Vec::new();
    while let Some(entry) = entries.next().await {
        items.push(entry?);
    }
    items.reverse();
    if let Some(limit) = options.limit {
        let end = if limit < 0 {
            items.len().saturating_sub(limit.unsigned_abs() as usize)
        } else {
            limit as usize
        };
        items.truncate(end);
    }
    output::history(items, json, options.long, options.include_deleted)?;
    Ok(())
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
        Command::History(options) => {
            let store = choice.for_name(&options.name).await?;
            history(store, &options, json).await?;
        }
        Command::Info(options) => {
            let store = choice.for_name(&options.name).await?;
            if options
                .version
                .as_ref()
                .is_some_and(|version| !version.is_empty())
                && options.name.contains('?')
            {
                output::error("Cannot use --version when NAME already contains a query string.")?;
                return Ok(ExitCode::from(2));
            }
            let name = match options.version.filter(|version| !version.is_empty()) {
                Some(version) => format!("{}?version={version}", options.name),
                None => options.name,
            };
            let (meta, index) = store.get_metadata(&name, None).await?;
            let absolute = uri(store, index, &meta.name, &meta.version)?;
            output::emit_metadata(&output::metadata(&meta, Some(absolute)), json)?;
        }
        Command::Cat(options) => {
            let store = choice.for_name(&options.name).await?;
            let version = options
                .version
                .as_deref()
                .map(str::parse::<LdsTimestamp>)
                .transpose()?;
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
                .map(str::parse::<LdsTimestamp>)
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
