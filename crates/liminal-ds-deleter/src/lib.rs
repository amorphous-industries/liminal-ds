//! Two-phase physical deletion for single-layer LiminalDS stores.
//!
//! All live versions are logically deleted before any physical removal begins.
//! A second listing skips live winners and removes marked versions in bounded,
//! index-first batches. Labels go last after complete version removal.
//! Per-version and per-label outcomes are streamed to the caller.

use std::pin::Pin;

use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt, TryStreamExt};
use liminal_ds::object_key::{
    data_key, deletion_key, metadata_key, object_key, staging_tail, stream_event_key,
};
use liminal_ds::{
    BatchDeleteSpec, LdsUri, LdsVersion, LiminalDS, ListEntry, Location, PrefixLabelKey,
    StagedStream, StagedStreamState, StreamStatus,
};
use thiserror::Error;

const BATCH_SIZE: usize = 250;
const KEY_BATCH_SIZE: usize = 1_000;

/// One stream's staging cleanup outcome. Orphans may have no identity.
#[derive(Debug)]
pub struct StagingOutcome {
    pub tail: String,
    pub name: Option<String>,
    pub version: Option<LdsVersion>,
    pub result: StagingStatus,
}

/// Cleanup counts stay bounded even when a stream has arbitrarily many keys.
#[derive(Debug)]
pub enum StagingStatus {
    Kept,
    Planned { key_count: usize },
    Removed {
        keys_deleted: usize,
        /// Root-relative sample of at most 1,000 failed keys.
        failed_keys: Vec<String>,
        /// Total failures, including any beyond the sample.
        failed_key_count: usize,
    },
}

fn single_location(store: &LiminalDS) -> Result<&Location, HardDeleteError> {
    let layers = store.layers();
    if layers.len() != 1 {
        return Err(HardDeleteError::LayerCount(layers.len()));
    }
    let location = layers[0].location();
    #[cfg(not(feature = "s3"))]
    if matches!(location, Location::S3 { .. }) {
        return Err(HardDeleteError::BackendNotBuilt);
    }
    Ok(location)
}

/// Removes committed and orphaned staging on a single layer; uncommitted
/// staging is always kept. Only staging keys are touched. Listing or request
/// failures terminate the stream. Dropping the stream cancels further work.
pub async fn purge_staging(
    store: &LiminalDS,
    dry_run: bool,
) -> Result<
    Pin<Box<dyn Stream<Item = Result<StagingOutcome, HardDeleteError>> + Send + '_>>,
    HardDeleteError,
> {
    let remove = key_remover(single_location(store)?);
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let producer = async move {
        let work = async {
            let mut streams = store.staged_streams(0);
            while let Some(stream) = streams.try_next().await
                .map_err(|error| HardDeleteError::Listing(error.to_string()))?
            {
                let result = if stream.state == StagedStreamState::Uncommitted {
                    StagingStatus::Kept
                } else {
                    clean_staging(store, &remove, &stream.tail, None, dry_run).await?
                };
                if sender.send(Ok(staging_outcome(stream, result))).await.is_err() {
                    break;
                }
            }
            Ok::<_, HardDeleteError>(())
        }.await;
        if let Err(error) = work {
            let _ = sender.send(Err(error)).await;
        }
    };
    let outcomes = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|outcome| (outcome, receiver))
    });
    let work = futures_util::stream::once(producer)
        .filter_map(|()| futures_util::future::ready(None));
    Ok(Box::pin(futures_util::stream::select(outcomes, work)))
}

/// Permanently abandons an uncommitted stream. The caller must know its writer
/// is gone. Removes the start event before staging, so interruption leaves
/// orphaned staging that `purge_staging` can remove. Dry runs write nothing.
pub async fn abandon_stream(
    store: &LiminalDS,
    uri: &str,
    dry_run: bool,
) -> Result<StagingOutcome, HardDeleteError> {
    let remove = key_remover(single_location(store)?);
    let target = LdsUri::parse(uri)
        .map_err(|error| HardDeleteError::InvalidTarget(error.to_string()))?;
    let name = target.resolve_best(store.layers()).map(|(_, name)| name)
        .filter(|_| target.is_absolute())
        .ok_or_else(|| HardDeleteError::InvalidTarget(
            "expected an absolute stream URI matching the store layer".into(),
        ))?;
    let version = target.version.ok_or_else(|| HardDeleteError::InvalidTarget(
        "expected a versioned stream URI".into(),
    ))?;
    if store.stream_status(uri).await
        .map_err(|error| HardDeleteError::InvalidTarget(error.to_string()))?
        != StreamStatus::Uncommitted
    {
        return Err(HardDeleteError::InvalidTarget("stream is not uncommitted".into()));
    }
    let tail = staging_tail(&version);
    let result = clean_staging(
        store, &remove, &tail, Some(stream_event_key(&name, &version)), dry_run,
    ).await?;
    Ok(StagingOutcome { tail, name: Some(name), version: Some(version), result })
}

fn staging_outcome(stream: StagedStream, result: StagingStatus) -> StagingOutcome {
    StagingOutcome { tail: stream.tail, name: stream.name, version: stream.version, result }
}

#[derive(Default)]
struct RemovalCounts {
    attempted: usize,
    failed_key_count: usize,
    failed_keys: Vec<String>,
}

impl RemovalCounts {
    async fn remove(&mut self, remove: &KeyRemover, keys: Vec<String>) -> Result<bool, HardDeleteError> {
        self.attempted += keys.len();
        let failed = remove(keys).await?;
        let succeeded = failed.is_empty();
        self.failed_key_count += failed.len();
        self.failed_keys.extend(failed.into_iter().take(KEY_BATCH_SIZE - self.failed_keys.len()));
        Ok(succeeded)
    }

    fn status(self, dry_run: bool) -> StagingStatus {
        if dry_run {
            StagingStatus::Planned { key_count: self.attempted }
        } else {
            StagingStatus::Removed {
                keys_deleted: self.attempted - self.failed_key_count,
                failed_keys: self.failed_keys,
                failed_key_count: self.failed_key_count,
            }
        }
    }
}

async fn clean_staging(
    store: &LiminalDS,
    remove: &KeyRemover,
    tail: &str,
    event: Option<String>,
    dry_run: bool,
) -> Result<StagingStatus, HardDeleteError> {
    let mut counts = RemovalCounts::default();
    if let Some(event) = event {
        if dry_run {
            counts.attempted += 1;
        } else if !counts.remove(remove, vec![event]).await? {
            // Do not destroy staging while the start event still advertises it.
            return Ok(counts.status(false));
        }
    }
    let mut keys = store.staging_keys(0, tail);
    let mut batch = Vec::with_capacity(KEY_BATCH_SIZE);
    while let Some(key) = keys.try_next().await
        .map_err(|error| HardDeleteError::Listing(error.to_string()))?
    {
        if dry_run {
            counts.attempted += 1;
        } else {
            batch.push(key);
            if batch.len() == KEY_BATCH_SIZE {
                counts.remove(remove, std::mem::take(&mut batch)).await?;
            }
        }
    }
    if !batch.is_empty() {
        counts.remove(remove, batch).await?;
    }
    Ok(counts.status(dry_run))
}

/// One version or physical prefix label outcome.
#[derive(Debug)]
pub enum HardDeleteOutcome {
    Version(VersionOutcome),
    Label(LabelOutcome),
}

/// One physical prefix label key's outcome.
#[derive(Debug)]
pub struct LabelOutcome {
    pub prefix: String,
    pub label: String,
    pub result: LabelStatus,
}

/// Recoverable outcomes of planning or removing a label key.
#[derive(Debug)]
pub enum LabelStatus {
    Planned,
    Removed,
    Failed,
}

/// One version's outcome, emitted as work completes.
#[derive(Debug)]
pub struct VersionOutcome {
    pub name: String,
    pub version: String,
    pub result: HardDeleteStatus,
}

/// Recoverable outcomes of marking, planning or removing a version.
#[derive(Debug)]
pub enum HardDeleteStatus {
    /// Keys are relative to the store root. An index failure leaves all other
    /// keys untouched. An event failure leaves marker, metadata and data untouched.
    /// Only attempted keys appear in `keys_deleted` and `failed_keys`.
    Removed {
        keys_deleted: Vec<String>,
        failed_keys: Vec<String>,
    },
    Planned {
        key_count: usize,
    },
    SkippedLive,
    MarkerWriteFailed {
        message: String,
    },
}

/// Failures that prevent hard deletion from completing.
#[derive(Debug, Error)]
pub enum HardDeleteError {
    #[error("hard deletion requires exactly one layer, found {0}")]
    LayerCount(usize),
    #[error("this build does not include the S3 backend")]
    BackendNotBuilt,
    #[error("invalid hard-delete target: {0}")]
    InvalidTarget(String),
    #[error("listing failed: {0}")]
    Listing(String),
    #[error("DeleteObjects request failed: {0}")]
    DeleteObjects(String),
    #[error("local deletion task failed: {0}")]
    LocalTask(String),
}

/// Hard-delete all versions matching a prefix, item name or unversioned URI.
///
/// Validation happens before returning the stream. Consuming it first marks
/// every live version, then lists again and removes only deleted winners, in
/// batches of at most 250 versions. Live winners (including concurrent writes)
/// are never removed. A dry run writes nothing and plans each version's keys,
/// including the marker that a real run would write for a live version.
/// Matching present and removed label keys go last, only if no version was
/// skipped or failed. Dry runs plan labels after versions without writing.
/// Listing and request failures end the stream after yielding an error.
pub async fn hard_delete<'a>(
    store: &'a LiminalDS,
    target: &str,
    dry_run: bool,
) -> Result<
    Pin<Box<dyn Stream<Item = Result<HardDeleteOutcome, HardDeleteError>> + Send + 'a>>,
    HardDeleteError,
> {
    let location = single_location(store)?;
    let layers = store.layers();
    let prefix = if target.starts_with("lds://") || target.contains('?') {
        let uri =
            LdsUri::parse(target).map_err(|e| HardDeleteError::InvalidTarget(e.to_string()))?;
        if uri.is_versioned() {
            return Err(HardDeleteError::InvalidTarget(
                "version-pinned URIs are not supported".to_string(),
            ));
        }
        if uri.is_absolute() {
            uri.resolve_best(layers)
                .map(|(_, name)| name)
                .ok_or_else(|| {
                    HardDeleteError::InvalidTarget("URI does not match the store layer".to_string())
                })?
        } else {
            target.to_string()
        }
    } else {
        target.to_string()
    };

    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let producer = async move {
        if let Err(error) = delete_versions(store, location, &prefix, dry_run, &sender).await {
            let _ = sender.send(Err(error)).await;
        }
    };
    let outcomes = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|outcome| (outcome, receiver))
    });
    // Drive the producer only while the returned stream is polled. Dropping
    // the stream drops both sides, and at most one outcome is queued.
    let work = futures_util::stream::once(producer)
        .filter_map(|()| futures_util::future::ready(None));
    Ok(Box::pin(futures_util::stream::select(outcomes, work)))
}

async fn delete_versions(
    store: &LiminalDS,
    location: &Location,
    prefix: &str,
    dry_run: bool,
    sender: &tokio::sync::mpsc::Sender<Result<HardDeleteOutcome, HardDeleteError>>,
) -> Result<(), HardDeleteError> {
    let mut versions_complete = true;
    if !dry_run {
        let outcomes = store.batch_delete(BatchDeleteSpec {
            prefixes: vec![prefix],
            concurrency: Some(64),
            ..Default::default()
        });
        futures_util::pin_mut!(outcomes);
        while let Some(outcome) = outcomes.next().await {
            if let Err(error) = outcome.result {
                // Source-listing failures have no version and stop the run.
                let version = outcome.version
                    .ok_or_else(|| HardDeleteError::Listing(error.to_string()))?;
                versions_complete = false;
                let _ = sender.send(Ok(HardDeleteOutcome::Version(VersionOutcome {
                    name: outcome.name,
                    version: version.to_string(),
                    result: HardDeleteStatus::MarkerWriteFailed { message: error.to_string() },
                }))).await;
            }
        }
    }

    // Do not create this listing until all marker writes have completed.
    let remove_keys = key_remover(location);
    let mut entries = store.list(Some(prefix), true);
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    while let Some((mut entry, _)) = entries.try_next().await
        .map_err(|error| HardDeleteError::Listing(error.to_string()))?
    {
        if !entry.name.starts_with(prefix) {
            continue;
        }
        if dry_run {
            entry.is_deleted = true;
            let plan = plan_keys(&entry);
            let _ = sender.send(Ok(HardDeleteOutcome::Version(VersionOutcome {
                name: entry.name,
                version: entry.version.to_string(),
                result: HardDeleteStatus::Planned {
                    key_count: usize::from(plan.index.is_some())
                        + usize::from(plan.event.is_some()) + plan.remaining.len(),
                },
            }))).await;
        } else if !entry.is_deleted {
            versions_complete = false;
            let _ = sender.send(Ok(HardDeleteOutcome::Version(VersionOutcome {
                name: entry.name,
                version: entry.version.to_string(),
                result: HardDeleteStatus::SkippedLive,
            }))).await;
        } else {
            batch.push(entry);
            if batch.len() == BATCH_SIZE {
                for outcome in delete_batch(&remove_keys, std::mem::take(&mut batch)).await? {
                    if let HardDeleteStatus::Removed { failed_keys, .. } = &outcome.result {
                        versions_complete &= failed_keys.is_empty();
                    }
                    let _ = sender.send(Ok(HardDeleteOutcome::Version(outcome))).await;
                }
            }
        }
    }
    if !batch.is_empty() {
        for outcome in delete_batch(&remove_keys, batch).await? {
            if let HardDeleteStatus::Removed { failed_keys, .. } = &outcome.result {
                versions_complete &= failed_keys.is_empty();
            }
            let _ = sender.send(Ok(HardDeleteOutcome::Version(outcome))).await;
        }
    }
    if versions_complete {
        let mut labels = store.prefix_label_keys(0, prefix);
        let mut batch = Vec::with_capacity(KEY_BATCH_SIZE);
        while let Some(label) = labels.try_next().await
            .map_err(|error| HardDeleteError::Listing(error.to_string()))?
        {
            if dry_run {
                let _ = sender.send(Ok(HardDeleteOutcome::Label(LabelOutcome {
                    prefix: label.prefix, label: label.label, result: LabelStatus::Planned,
                }))).await;
            } else {
                batch.push(label);
                if batch.len() == KEY_BATCH_SIZE {
                    delete_labels(&remove_keys, std::mem::take(&mut batch), sender).await?;
                }
            }
        }
        if !batch.is_empty() {
            delete_labels(&remove_keys, batch, sender).await?;
        }
    }
    Ok(())
}

async fn delete_labels(
    remove_keys: &KeyRemover,
    labels: Vec<PrefixLabelKey>,
    sender: &tokio::sync::mpsc::Sender<Result<HardDeleteOutcome, HardDeleteError>>,
) -> Result<(), HardDeleteError> {
    let failed = remove_keys(labels.iter().map(|label| label.key.clone()).collect()).await?;
    for label in labels {
        let result = if failed.contains(&label.key) {
            LabelStatus::Failed
        } else {
            LabelStatus::Removed
        };
        let _ = sender.send(Ok(HardDeleteOutcome::Label(LabelOutcome {
            prefix: label.prefix, label: label.label, result,
        }))).await;
    }
    Ok(())
}

struct KeyPlan {
    index: Option<String>,
    event: Option<String>,
    remaining: Vec<String>,
}

// Physical plans never include live entries. Dry runs explicitly project a
// live entry to the deleted state that phase 1 would establish.
fn plan_keys(entry: &ListEntry) -> KeyPlan {
    if !entry.is_deleted {
        return KeyPlan {
            index: None,
            event: None,
            remaining: Vec::new(),
        };
    }
    let marker = deletion_key(&entry.name, &entry.version);
    KeyPlan {
        index: Some(object_key(&entry.name, &entry.version)),
        event: Some(stream_event_key(&entry.name, &entry.version)),
        remaining: vec![marker, metadata_key(&entry.version), data_key(&entry.version)],
    }
}

async fn delete_batch(
    remove_keys: &KeyRemover,
    entries: Vec<ListEntry>,
) -> Result<Vec<VersionOutcome>, HardDeleteError> {
    let plans: Vec<_> = entries.iter().map(plan_keys).collect();
    let indexes = plans.iter().filter_map(|plan| plan.index.clone()).collect();
    // The first request contains indexes only. A failed index prevents all
    // further removal for that version, preserving its marker and payload.
    let failed_indexes = remove_keys(indexes).await?;
    let index_failed = |plan: &KeyPlan| {
        plan.index
            .as_ref()
            .is_some_and(|key| failed_indexes.contains(key))
    };
    // Keep the marker until the start event is gone, so a partial deletion
    // cannot make a deleted stream look uncommitted and expose staged bytes.
    let events = plans.iter()
        .filter(|plan| !index_failed(plan))
        .filter_map(|plan| plan.event.clone())
        .collect();
    let failed_events = remove_keys(events).await?;
    let event_failed = |plan: &KeyPlan| {
        plan.event
            .as_ref()
            .is_some_and(|key| failed_events.contains(key))
    };
    let remaining = plans
        .iter()
        .filter(|plan| !index_failed(plan) && !event_failed(plan))
        .flat_map(|plan| plan.remaining.iter().cloned())
        .collect();
    let failed_remaining = remove_keys(remaining).await?;

    Ok(entries
        .into_iter()
        .zip(plans)
        .map(|(entry, plan)| {
            let failed = index_failed(&plan);
            let failed_event = event_failed(&plan);
            let mut keys_deleted = Vec::new();
            let mut failed_keys = Vec::new();
            if let Some(key) = plan.index {
                if failed {
                    failed_keys.push(key);
                } else {
                    keys_deleted.push(key);
                }
            }
            if !failed {
                if let Some(key) = plan.event {
                    if failed_event {
                        failed_keys.push(key);
                    } else {
                        keys_deleted.push(key);
                    }
                }
            }
            if !failed && !failed_event {
                for key in plan.remaining {
                    if failed_remaining.contains(&key) {
                        failed_keys.push(key);
                    } else {
                        keys_deleted.push(key);
                    }
                }
            }
            VersionOutcome {
                name: entry.name,
                version: entry.version.to_string(),
                result: HardDeleteStatus::Removed {
                    keys_deleted,
                    failed_keys,
                },
            }
        })
        .collect())
}

type KeyRemover = Box<
    dyn Fn(Vec<String>) -> BoxFuture<'static, Result<Vec<String>, HardDeleteError>> + Send + Sync,
>;

fn key_remover(location: &Location) -> KeyRemover {
    match location {
        #[cfg(not(feature = "s3"))]
        Location::S3 { .. } => Box::new(|_| Box::pin(async {
            Err(HardDeleteError::BackendNotBuilt)
        })),
        #[cfg(feature = "s3")]
        Location::S3 { bucket, prefix } => {
            let remove = liminal_ds_s3_backend::delete_objects(bucket, prefix);
            Box::new(move |keys| {
                let removal = remove(keys);
                Box::pin(async move {
                    removal.await
                        .map_err(|error| HardDeleteError::DeleteObjects(error.to_string()))
                })
            })
        }
        Location::Local { path } => {
            let path = path.clone();
            Box::new(move |keys| {
                let path = path.clone();
                Box::pin(async move {
                    if keys.is_empty() {
                        return Ok(Vec::new());
                    }
                    tokio::task::spawn_blocking(move || {
                        let mut failed = Vec::new();
                        for key in &keys {
                            if liminal_ds_local_backend::remove_file(&path, key).is_err() {
                                failed.push(key.clone());
                            }
                        }
                        liminal_ds_local_backend::prune_empty_directories(
                            &path,
                            keys.iter()
                                .filter(|key| !failed.contains(key))
                                .map(String::as_str),
                        );
                        failed
                    })
                    .await
                    .map_err(|error| HardDeleteError::LocalTask(error.to_string()))
                })
            })
        }
    }
}
