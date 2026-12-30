//! Physical deletion for single-layer LiminalDS stores.
//!
//! Listing and logical deletion remain owned by `liminal-ds`. This crate
//! removes the associated S3 objects or local files after marking live items
//! logically deleted. Empty local directories are pruned without removing the
//! store root or its `objects/`, `metadata/` and `data/` directories. Results
//! report `total_keys_deleted`, `total_keys_failed` and per-item `keys_targeted`
//! for either backend.

use std::collections::{BTreeMap, HashSet};
use std::io::ErrorKind;
use std::path::Path;

use aws_config::BehaviorVersion;
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use futures_util::{stream, StreamExt, TryStreamExt};
use liminal_ds::object_key::{data_key, deletion_key, metadata_key, object_key};
use liminal_ds::{BatchDeleteSpec, LdsUri, LiminalDS, ListEntry, Location};
use thiserror::Error;
use uuid::Uuid;

/// The outcome of a hard deletion, including recoverable item and key failures.
#[derive(Debug, Default)]
pub struct HardDeleteResult {
    pub target: String,
    pub dry_run: bool,
    pub items: Vec<ItemDeleteDetail>,
    pub total_keys_deleted: usize,
    pub total_keys_failed: usize,
    pub failed_keys: Vec<String>,
    pub errors: Vec<String>,
}

/// The versions and keys targeted for one item name.
#[derive(Debug)]
pub struct ItemDeleteDetail {
    pub name: String,
    pub versions_found: usize,
    pub keys_targeted: usize,
    pub logical_delete_performed: bool,
}

/// Failures that prevent hard deletion from completing.
#[derive(Debug, Error)]
pub enum HardDeleteError {
    #[error("hard deletion requires exactly one layer, found {0}")]
    LayerCount(usize),
    #[error("invalid hard-delete target: {0}")]
    InvalidTarget(String),
    #[error("listing failed: {0}")]
    Listing(String),
    #[error("DeleteObjects request failed: {0}")]
    DeleteObjects(String),
    #[error("local deletion task failed: {0}")]
    LocalTask(String),
}

/// Hard-delete all versions matching a prefix, item name or absolute `lds://` URI.
///
/// Version-pinned URIs and stores without exactly one S3 or local layer are rejected
/// before listing. A dry run plans the same keys but makes no changes. Per-item
/// logical deletion failures and per-key failures are reported in the returned result.
/// This operation is not atomic: concurrent writes may survive enumeration.
pub async fn hard_delete(
    store: &LiminalDS,
    target: &str,
    dry_run: bool,
) -> Result<HardDeleteResult, HardDeleteError> {
    let layers = store.layers();
    if layers.len() != 1 {
        return Err(HardDeleteError::LayerCount(layers.len()));
    }
    let layer = &layers[0];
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

    let mut result = HardDeleteResult {
        target: target.to_string(),
        dry_run,
        ..Default::default()
    };
    let mut groups: BTreeMap<String, Vec<ListEntry>> = BTreeMap::new();
    let mut entries = store.list(Some(&prefix), true);
    while let Some((entry, _)) = entries
        .try_next()
        .await
        .map_err(|e| HardDeleteError::Listing(e.to_string()))?
    {
        if entry.name.starts_with(&prefix) {
            groups.entry(entry.name.clone()).or_default().push(entry);
        }
    }
    if groups.is_empty() {
        return Ok(result);
    }
    for versions in groups.values_mut() {
        versions.sort_by_key(|entry| entry.version);
    }
    let ordered_groups: Vec<_> = groups
        .iter()
        .map(|(name, versions)| {
            let latest_live = versions.last().filter(|entry| !entry.is_deleted);
            (name, versions, latest_live)
        })
        .collect();
    let mut logically_deleted = HashSet::new();
    if !dry_run {
        let versions: Vec<_> = ordered_groups
            .iter()
            .filter_map(|(_, _, latest_live)| *latest_live)
            .map(|entry| (entry.name.as_str(), &entry.version, Some(entry.id)))
            .collect();
        if !versions.is_empty() {
            let deleted = store
                .batch_delete(&BatchDeleteSpec {
                    versions,
                    ..Default::default()
                })
                .await;
            logically_deleted.extend(deleted.deleted);
            result.errors.extend(
                deleted
                    .errors
                    .into_iter()
                    .map(|(name, message)| format!("Logical delete of '{name}' failed: {message}")),
            );
        }
    }

    let mut keys = Vec::new();
    for (name, versions, latest_live) in ordered_groups {
        let marker = latest_live.filter(|_| dry_run || logically_deleted.contains(name));
        let planned = plan_keys(versions, marker);
        result.items.push(ItemDeleteDetail {
            name: name.clone(),
            versions_found: versions.len(),
            keys_targeted: planned.iter().map(Vec::len).sum(),
            logical_delete_performed: marker.is_some(),
        });
        keys.extend(planned);
    }
    if dry_run {
        result.total_keys_deleted = keys.iter().map(Vec::len).sum();
        return Ok(result);
    }

    match layer.location() {
        Location::S3 { bucket, prefix } => {
            for (entry, group) in groups.values().flatten().zip(keys.iter_mut()) {
                if entry.is_deleted && entry.id != Uuid::nil() {
                    // S3 previously sent existing markers first, but newly written markers last.
                    group.rotate_right(1);
                }
            }
            let keys = keys
                .into_iter()
                .flatten()
                .map(|key| join_key(prefix, &key))
                .collect();
            delete_s3(bucket, keys, result).await
        }
        Location::Local { path } => {
            let path = path.clone();
            tokio::task::spawn_blocking(move || delete_local(&path, &keys, result))
                .await
                .map_err(|error| HardDeleteError::LocalTask(error.to_string()))
        }
    }
}

async fn delete_s3(
    bucket: &str,
    keys: Vec<String>,
    mut result: HardDeleteResult,
) -> Result<HardDeleteResult, HardDeleteError> {
    let config = aws_config::defaults(BehaviorVersion::latest()).load().await;
    let client = aws_sdk_s3::Client::new(&config);
    let requests = stream::iter(keys.chunks(1000).map(|chunk| {
        let client = &client;
        async move {
            let objects = chunk
                .iter()
                .map(|key| ObjectIdentifier::builder().key(key).build())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| HardDeleteError::DeleteObjects(e.to_string()))?;
            let delete = Delete::builder()
                .set_objects(Some(objects))
                .quiet(true)
                .build()
                .map_err(|e| HardDeleteError::DeleteObjects(e.to_string()))?;
            let response = client
                .delete_objects()
                .bucket(bucket)
                .delete(delete)
                .send()
                .await
                .map_err(|e| HardDeleteError::DeleteObjects(e.to_string()))?;
            Ok::<_, HardDeleteError>((chunk.len(), response))
        }
    }))
    .buffer_unordered(16);
    futures_util::pin_mut!(requests);
    let mut request_error = None;
    while let Some(response) = requests.next().await {
        match response {
            Err(error) => {
                request_error.get_or_insert(error);
            }
            Ok((sent, response)) => {
                result.total_keys_deleted += sent - response.errors().len();
                for error in response.errors() {
                    result
                        .failed_keys
                        .push(format!("s3://{bucket}/{}", error.key().unwrap_or_default()));
                }
            }
        }
    }
    if let Some(error) = request_error {
        return Err(error);
    }
    result.total_keys_failed = result.failed_keys.len();
    Ok(result)
}

fn delete_local(path: &str, groups: &[Vec<String>], mut result: HardDeleteResult) -> HardDeleteResult {
    let root = Path::new(path);
    for group in groups {
        let Some((index, remaining)) = group.split_first() else {
            continue;
        };
        match std::fs::remove_file(root.join(index)) {
            Ok(()) => result.total_keys_deleted += 1,
            Err(error) if error.kind() == ErrorKind::NotFound => result.total_keys_deleted += 1,
            Err(_) => {
                result.failed_keys.extend(
                    group.iter().map(|key| format!("file://{path}/{key}")),
                );
                continue;
            }
        }
        for key in remaining {
            match std::fs::remove_file(root.join(key)) {
                Ok(()) => result.total_keys_deleted += 1,
                Err(error) if error.kind() == ErrorKind::NotFound => result.total_keys_deleted += 1,
                Err(_) => result.failed_keys.push(format!("file://{path}/{key}")),
            }
        }
    }
    for key in groups.iter().flatten() {
        let relative = Path::new(key);
        let Some(top) = relative.components().next() else {
            continue;
        };
        let boundary = root.join(top);
        let file = root.join(relative);
        let mut parent = file.parent();
        while let Some(directory) = parent {
            if directory == boundary {
                break;
            }
            match std::fs::remove_dir(directory) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(_) => break,
            }
            parent = directory.parent();
        }
    }
    result.total_keys_failed = result.failed_keys.len();
    result
}

// Entries for one name, sorted by ascending version; latest_live is the last entry.
fn plan_keys(versions: &[ListEntry], latest_live: Option<&ListEntry>) -> Vec<Vec<String>> {
    let mut groups = Vec::new();
    for entry in versions {
        if entry.is_deleted && entry.id == Uuid::nil() {
            groups.push(vec![deletion_key(&entry.name, &entry.version, &entry.id)]);
            continue;
        }
        let mut keys = Vec::new();
        keys.push(object_key(&entry.name, &entry.version, &entry.id));
        if entry.id != Uuid::nil() {
            keys.push(metadata_key(&entry.id));
            keys.push(data_key(&entry.id));
        }
        if entry.is_deleted {
            keys.push(deletion_key(&entry.name, &entry.version, &entry.id));
        }
        groups.push(keys);
    }
    if let (Some(latest), Some(keys)) = (latest_live, groups.last_mut()) {
        keys.push(deletion_key(&latest.name, &latest.version, &latest.id));
    }
    groups
}

fn join_key(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_string()
    } else {
        format!("{prefix}/{key}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_planning() {
        let version = "LDS20260307.191028.123456Z".parse().unwrap();
        let id = Uuid::from_u128(42);
        let live = ListEntry {
            name: "item".to_string(),
            version,
            id,
            is_deleted: false,
        };
        let deleted = ListEntry {
            is_deleted: true,
            ..live.clone()
        };
        let nil = ListEntry {
            id: Uuid::nil(),
            ..live.clone()
        };
        let rows = [
            (
                "live version",
                &live,
                vec![
                    object_key("item", &version, &id),
                    metadata_key(&id),
                    data_key(&id),
                ],
            ),
            (
                "nil live version",
                &nil,
                vec![object_key("item", &version, &Uuid::nil())],
            ),
        ];
        for (label, entry, expected) in rows {
            let mut actual: Vec<_> = plan_keys(std::slice::from_ref(entry), None)
                .into_iter()
                .flatten()
                .collect();
            let mut expected = expected;
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{label}");
        }

        let nil_marker = ListEntry {
            version: "LDS20260307.191029.123456Z".parse().unwrap(),
            is_deleted: true,
            ..nil
        };
        let latest = ListEntry {
            version: "LDS20260307.191030.123456Z".parse().unwrap(),
            id: Uuid::from_u128(43),
            ..live
        };
        assert_eq!(
            plan_keys(
                &[deleted.clone(), nil_marker.clone(), latest.clone()],
                Some(&latest),
            ),
            vec![
                vec![
                    object_key("item", &deleted.version, &deleted.id),
                    metadata_key(&deleted.id),
                    data_key(&deleted.id),
                    deletion_key("item", &deleted.version, &deleted.id),
                ],
                vec![deletion_key("item", &nil_marker.version, &nil_marker.id)],
                vec![
                    object_key("item", &latest.version, &latest.id),
                    metadata_key(&latest.id),
                    data_key(&latest.id),
                    deletion_key("item", &latest.version, &latest.id),
                ],
            ]
        );
    }
}
