//! Physical deletion for single-layer LiminalDS stores.
//!
//! Listing and logical deletion remain owned by `liminal-ds`. This crate
//! removes the associated S3 keys after marking live items logically deleted.

use std::collections::{BTreeMap, HashSet};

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
    pub total_s3_keys_deleted: usize,
    pub total_s3_keys_failed: usize,
    pub failed_keys: Vec<String>,
    pub errors: Vec<String>,
}

/// The versions and keys targeted for one item name.
#[derive(Debug)]
pub struct ItemDeleteDetail {
    pub name: String,
    pub versions_found: usize,
    pub s3_keys_targeted: usize,
    pub logical_delete_performed: bool,
}

/// Failures that prevent hard deletion from completing.
#[derive(Debug, Error)]
pub enum HardDeleteError {
    #[error("hard deletion requires exactly one layer, found {0}")]
    LayerCount(usize),
    #[error("hard deletion requires an S3 layer, found {0}")]
    UnsupportedLayer(String),
    #[error("invalid hard-delete target: {0}")]
    InvalidTarget(String),
    #[error("listing failed: {0}")]
    Listing(String),
    #[error("DeleteObjects request failed: {0}")]
    DeleteObjects(String),
}

/// Hard-delete all versions matching a prefix, item name or absolute `lds://s3:{bucket}/{path}` URI.
///
/// Version-pinned URIs and stores without exactly one S3 layer are rejected before
/// listing. A dry run plans the same keys but makes no changes. Per-item logical
/// deletion failures and per-key S3 failures are reported in the returned result.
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
    let Location::S3 {
        bucket,
        prefix: key_prefix,
    } = layer.location() else {
        return Err(HardDeleteError::UnsupportedLayer(layer.root().to_string()));
    };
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
        let planned = plan_keys(key_prefix, versions, marker);
        result.items.push(ItemDeleteDetail {
            name: name.clone(),
            versions_found: versions.len(),
            s3_keys_targeted: planned.len(),
            logical_delete_performed: marker.is_some(),
        });
        keys.extend(planned);
    }
    if dry_run {
        result.total_s3_keys_deleted = keys.len();
        return Ok(result);
    }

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
                result.total_s3_keys_deleted += sent - response.errors().len();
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
    result.total_s3_keys_failed = result.failed_keys.len();
    Ok(result)
}

// Entries for one name, sorted by ascending version.
fn plan_keys(
    prefix: &str,
    versions: &[ListEntry],
    latest_live: Option<&ListEntry>,
) -> Vec<String> {
    let mut keys = Vec::new();
    for entry in versions {
        if entry.is_deleted {
            keys.push(deletion_key(&entry.name, &entry.version, &entry.id));
            if entry.id == Uuid::nil() {
                continue;
            }
        }
        keys.push(object_key(&entry.name, &entry.version, &entry.id));
        if entry.id != Uuid::nil() {
            keys.push(metadata_key(&entry.id));
            keys.push(data_key(&entry.id));
        }
    }
    if let Some(latest) = latest_live {
        keys.push(deletion_key(&latest.name, &latest.version, &latest.id));
    }
    keys.into_iter().map(|key| join_key(prefix, &key)).collect()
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
        let layer = liminal_ds::Layer::parse("s3://bucket/root").unwrap();
        let Location::S3 { prefix, .. } = layer.location() else {
            panic!("expected S3 location");
        };
        let version = "LDS20260307.191028.123456Z".parse().unwrap();
        let id = Uuid::from_u128(42);
        let live = ListEntry {
            name: "item".to_string(),
            version,
            id,
            is_deleted: false,
        };
        let marker = ListEntry {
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
                None,
                vec![
                    object_key("item", &version, &id),
                    metadata_key(&id),
                    data_key(&id),
                ],
            ),
            (
                "nil live version",
                &nil,
                None,
                vec![object_key("item", &version, &Uuid::nil())],
            ),
            (
                "existing marker",
                &marker,
                None,
                vec![
                    object_key("item", &version, &id),
                    metadata_key(&id),
                    data_key(&id),
                    deletion_key("item", &version, &id),
                ],
            ),
            (
                "latest live adds its own marker",
                &live,
                Some(&live),
                vec![
                    object_key("item", &version, &id),
                    metadata_key(&id),
                    data_key(&id),
                    deletion_key("item", &version, &id),
                ],
            ),
        ];
        for (label, entry, latest_live, expected) in rows {
            let mut actual = plan_keys(prefix, std::slice::from_ref(entry), latest_live);
            let mut expected: Vec<_> = expected.iter().map(|key| format!("root/{key}")).collect();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{label}");
        }
    }
}
