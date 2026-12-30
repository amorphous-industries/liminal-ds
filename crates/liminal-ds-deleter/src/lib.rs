//! Two-phase physical deletion for single-layer LiminalDS stores.
//!
//! All live versions are logically deleted before any physical removal begins.
//! A second listing skips live winners and removes marked versions in bounded,
//! index-first batches. Per-version outcomes are streamed to the caller.

use std::pin::Pin;

use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt, TryStreamExt};
use liminal_ds::object_key::{data_key, deletion_key, metadata_key, object_key};
use liminal_ds::{BatchDeleteSpec, LdsUri, LiminalDS, ListEntry, Location};
use thiserror::Error;
use uuid::Uuid;

const BATCH_SIZE: usize = 250;

/// One version's outcome, emitted as work completes.
#[derive(Debug)]
pub struct HardDeleteOutcome {
    pub name: String,
    pub version: String,
    pub result: HardDeleteStatus,
}

/// Recoverable outcomes of marking, planning or removing a version.
#[derive(Debug)]
pub enum HardDeleteStatus {
    /// Keys are relative to the store root. An index failure leaves all other
    /// keys untouched; only attempted, failed keys appear in `failed_keys`.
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
/// Listing and request failures end the stream after yielding an error.
pub async fn hard_delete<'a>(
    store: &'a LiminalDS,
    target: &str,
    dry_run: bool,
) -> Result<
    Pin<Box<dyn Stream<Item = Result<HardDeleteOutcome, HardDeleteError>> + Send + 'a>>,
    HardDeleteError,
> {
    let layers = store.layers();
    if layers.len() != 1 {
        return Err(HardDeleteError::LayerCount(layers.len()));
    }
    let layer = &layers[0];
    #[cfg(not(feature = "s3"))]
    if matches!(layer.location(), Location::S3 { .. }) {
        return Err(HardDeleteError::BackendNotBuilt);
    }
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
        if let Err(error) = delete_versions(store, layer.location(), &prefix, dry_run, &sender).await {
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
                let _ = sender.send(Ok(HardDeleteOutcome {
                    name: outcome.name,
                    version: version.to_string(),
                    result: HardDeleteStatus::MarkerWriteFailed { message: error.to_string() },
                })).await;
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
            let _ = sender.send(Ok(HardDeleteOutcome {
                name: entry.name,
                version: entry.version.to_string(),
                result: HardDeleteStatus::Planned {
                    key_count: usize::from(plan.index.is_some()) + plan.remaining.len(),
                },
            })).await;
        } else if !entry.is_deleted {
            let _ = sender.send(Ok(HardDeleteOutcome {
                name: entry.name,
                version: entry.version.to_string(),
                result: HardDeleteStatus::SkippedLive,
            })).await;
        } else {
            batch.push(entry);
            if batch.len() == BATCH_SIZE {
                for outcome in delete_batch(&remove_keys, std::mem::take(&mut batch)).await? {
                    let _ = sender.send(Ok(outcome)).await;
                }
            }
        }
    }
    if !batch.is_empty() {
        for outcome in delete_batch(&remove_keys, batch).await? {
            let _ = sender.send(Ok(outcome)).await;
        }
    }
    Ok(())
}

struct KeyPlan {
    index: Option<String>,
    remaining: Vec<String>,
}

// Physical plans never include live entries. Dry runs explicitly project a
// live entry to the deleted state that phase 1 would establish.
fn plan_keys(entry: &ListEntry) -> KeyPlan {
    if !entry.is_deleted {
        return KeyPlan {
            index: None,
            remaining: Vec::new(),
        };
    }
    let marker = deletion_key(&entry.name, &entry.version, &entry.id);
    if entry.id == Uuid::nil() {
        return KeyPlan {
            index: None,
            remaining: vec![marker],
        };
    }
    KeyPlan {
        index: Some(object_key(&entry.name, &entry.version, &entry.id)),
        remaining: vec![marker, metadata_key(&entry.id), data_key(&entry.id)],
    }
}

async fn delete_batch(
    remove_keys: &KeyRemover,
    entries: Vec<ListEntry>,
) -> Result<Vec<HardDeleteOutcome>, HardDeleteError> {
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
    let remaining = plans
        .iter()
        .filter(|plan| !index_failed(plan))
        .flat_map(|plan| plan.remaining.iter().cloned())
        .collect();
    let failed_remaining = remove_keys(remaining).await?;

    Ok(entries
        .into_iter()
        .zip(plans)
        .map(|(entry, plan)| {
            let failed = index_failed(&plan);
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
                for key in plan.remaining {
                    if failed_remaining.contains(&key) {
                        failed_keys.push(key);
                    } else {
                        keys_deleted.push(key);
                    }
                }
            }
            HardDeleteOutcome {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_planning() {
        let version = "LDS20260307.191028.123456Z".parse().unwrap();
        let id = Uuid::from_u128(42);
        let mut entry = ListEntry {
            name: "item".to_string(),
            version,
            id,
            is_deleted: true,
        };
        let plan = plan_keys(&entry);
        assert_eq!(plan.index, Some(object_key("item", &version, &id)));
        assert_eq!(
            plan.remaining,
            vec![
                deletion_key("item", &version, &id),
                metadata_key(&id),
                data_key(&id),
            ]
        );

        entry.id = Uuid::nil();
        let plan = plan_keys(&entry);
        assert_eq!(plan.index, None);
        assert_eq!(
            plan.remaining,
            vec![deletion_key("item", &version, &Uuid::nil())]
        );

        entry.id = id;
        entry.is_deleted = false;
        let plan = plan_keys(&entry);
        assert_eq!(plan.index, None);
        assert!(plan.remaining.is_empty());
    }
}
