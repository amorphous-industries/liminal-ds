use std::io::{self, Write};
use std::path::{Path, PathBuf};

use async_stream::try_stream;
use bytes::Bytes;
use futures_util::{future::BoxFuture, stream::BoxStream};
use uuid::Uuid;

use liminal_ds_storage::{Storage, StorageEntry, StorageError};

pub struct LocalStorage {
    root: PathBuf,
}

fn io_error(path: &Path, error: io::Error) -> StorageError {
    StorageError::Other(format!("{}: {error}", path.display()))
}

fn is_relative_key(key: &str) -> bool {
    key.split('/')
        .all(|segment| !matches!(segment, "" | "." | "..") && !segment.contains('\0'))
}

fn sync_directory(path: &Path) -> Result<(), StorageError> {
    std::fs::File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io_error(path, error))
}

impl LocalStorage {
    pub fn new(path: &str) -> Self {
        Self {
            root: PathBuf::from(path),
        }
    }

    fn key_path(&self, key: &str) -> Result<PathBuf, StorageError> {
        if !is_relative_key(key) {
            return Err(StorageError::Other(format!("invalid local key: {key:?}")));
        }
        Ok(self.root.join(key))
    }

    /// Sort one directory, treating directories as slash-terminated keys.
    async fn entries(&self, prefix: &str) -> Result<Vec<StorageEntry>, StorageError> {
        let (directory, partial) = match prefix.rsplit_once('/') {
            Some((directory, partial)) => {
                if !is_relative_key(directory) {
                    return Ok(Vec::new());
                }
                (format!("{directory}/"), partial)
            }
            None => (String::new(), prefix),
        };
        let path = self.root.join(&directory);
        let mut reader = match tokio::fs::read_dir(&path).await {
            Ok(reader) => reader,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io_error(&path, error)),
        };
        let mut entries = Vec::new();
        while let Some(entry) = reader
            .next_entry()
            .await
            .map_err(|error| io_error(&path, error))?
        {
            let name = entry.file_name().into_string().map_err(|name| {
                StorageError::Other(format!("{}: non-UTF-8 filename {name:?}", path.display()))
            })?;
            if !name.starts_with(partial) {
                continue;
            }
            let kind = entry
                .file_type()
                .await
                .map_err(|error| io_error(&entry.path(), error))?;
            if kind.is_dir() {
                entries.push(StorageEntry::Prefix(format!("{directory}{name}/")));
            } else if kind.is_file() {
                entries.push(StorageEntry::Key(format!("{directory}{name}")));
            }
        }
        fn key(entry: &StorageEntry) -> &[u8] {
            match entry {
                StorageEntry::Key(key) | StorageEntry::Prefix(key) => key.as_bytes(),
            }
        }
        entries.sort_by(|a, b| key(a).cmp(key(b)));
        Ok(entries)
    }
}

impl Storage for LocalStorage {
    fn put<'a>(&'a self, key: &'a str, data: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let path = self.key_path(key)?;
            let temporary_directory = self.root.join(".tmp");
            tokio::task::spawn_blocking(move || {
                let parent = path.parent().expect("key has a parent directory");
                std::fs::create_dir_all(parent).map_err(|error| io_error(parent, error))?;
                std::fs::create_dir_all(&temporary_directory)
                    .map_err(|error| io_error(&temporary_directory, error))?;
                let temporary = temporary_directory.join(Uuid::new_v4().simple().to_string());
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temporary)
                    .map_err(|error| io_error(&temporary, error))?;
                file.write_all(&data)
                    .map_err(|error| io_error(&temporary, error))?;
                file.sync_all()
                    .map_err(|error| io_error(&temporary, error))?;
                std::fs::rename(&temporary, &path).map_err(|error| io_error(&path, error))?;

                // A visible directory may have an unsynced parent from a concurrent
                // creator. Persist the rename and every ancestor through /, including
                // the store root and its parents, which create_dir_all may also create.
                sync_directory(&temporary_directory)?;
                for directory in parent.ancestors() {
                    sync_directory(directory)?;
                }
                Ok(())
            })
            .await
            .map_err(|error| StorageError::Other(error.to_string()))?
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
        Box::pin(async move {
            let path = self.key_path(key)?;
            match tokio::fs::read(&path).await {
                Ok(data) => Ok(Bytes::from(data)),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    Err(StorageError::NotFound)
                }
                Err(error) => Err(io_error(&path, error)),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxStream<'a, Result<String, StorageError>> {
        Box::pin(try_stream! {
            let entries = self.entries(prefix).await?;
            let mut stack = vec![entries.into_iter()];
            while let Some(entries) = stack.last_mut() {
                match entries.next() {
                    Some(StorageEntry::Key(key)) => yield key,
                    Some(StorageEntry::Prefix(prefix)) => {
                        stack.push(self.entries(&prefix).await?.into_iter());
                    }
                    None => { stack.pop(); }
                }
            }
        })
    }

    fn list_delimited<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
        Box::pin(try_stream! {
            for entry in self.entries(prefix).await? {
                yield entry;
            }
        })
    }
}

/// Physically remove a root-relative file. An already missing file is success.
#[cfg(feature = "hard-delete")]
pub fn remove_file(root: &str, key: &str) -> Result<(), StorageError> {
    let storage = LocalStorage::new(root);
    let path = storage.key_path(key)?;
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(&path, error)),
    }
}

/// Best-effort pruning of empty parents, preserving each key's first segment.
///
/// Invalid keys are skipped. Missing directories are skipped; any other removal
/// error stops ascent for that key.
#[cfg(feature = "hard-delete")]
pub fn prune_empty_directories<'a>(root: &str, keys: impl IntoIterator<Item = &'a str>) {
    let storage = LocalStorage::new(root);
    for key in keys {
        let Ok(path) = storage.key_path(key) else {
            continue;
        };
        let boundary = storage.root.join(key.split('/').next().expect("validated key"));
        let mut parent = path.parent();
        while let Some(directory) = parent {
            if directory == boundary || directory == storage.root {
                break;
            }
            match std::fs::remove_dir(directory) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => break,
            }
            parent = directory.parent();
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::TryStreamExt;

    use super::*;

    #[tokio::test]
    async fn listings_follow_key_order_and_string_prefixes() {
        let root = tempfile::tempdir().unwrap();
        let storage = LocalStorage::new(root.path().to_str().unwrap());
        let keys = [
            "objects/a.LDS1",
            "objects/a/b.LDS1",
            "objects/a0.LDS1",
            "objects/ab/c.LDS1",
            "objects/z.LDS1",
        ];
        for key in keys {
            storage
                .put(key, Bytes::from_static(b"payload"))
                .await
                .unwrap();
        }
        for (prefix, expected) in [
            ("objects/", keys.to_vec()),
            ("objects/a", keys[..4].to_vec()),
            ("objects/../objects/", Vec::new()),
        ] {
            assert_eq!(
                storage.list(prefix).try_collect::<Vec<_>>().await.unwrap(),
                expected
            );
        }
        for (prefix, expected) in [
            ("objects/../objects/", Vec::new()),
            (
                "objects/",
                vec![
                    StorageEntry::Key("objects/a.LDS1".into()),
                    StorageEntry::Prefix("objects/a/".into()),
                    StorageEntry::Key("objects/a0.LDS1".into()),
                    StorageEntry::Prefix("objects/ab/".into()),
                    StorageEntry::Key("objects/z.LDS1".into()),
                ],
            ),
            (
                "objects/a",
                vec![
                    StorageEntry::Key("objects/a.LDS1".into()),
                    StorageEntry::Prefix("objects/a/".into()),
                    StorageEntry::Key("objects/a0.LDS1".into()),
                    StorageEntry::Prefix("objects/ab/".into()),
                ],
            ),
        ] {
            assert_eq!(
                storage
                    .list_delimited(prefix)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
                expected
            );
        }
        assert!(matches!(
            storage.get("missing").await,
            Err(StorageError::NotFound)
        ));
    }
}
