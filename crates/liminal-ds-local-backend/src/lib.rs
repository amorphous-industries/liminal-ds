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

#[cfg(target_os = "macos")]
fn true_path(file: &impl std::os::fd::AsRawFd) -> io::Result<PathBuf> {
    use std::ffi::CStr;
    use std::os::unix::ffi::OsStrExt;

    let mut buffer = [0 as libc::c_char; libc::PATH_MAX as usize];
    // SAFETY: F_GETPATH writes a NUL-terminated path into a PATH_MAX-sized buffer.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETPATH, buffer.as_mut_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful F_GETPATH call initialized the NUL-terminated path.
    let path = unsafe { CStr::from_ptr(buffer.as_ptr()) };
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(path.to_bytes())))
}

#[cfg(target_os = "macos")]
fn true_relative_path(
    root: &Path,
    file: &impl std::os::fd::AsRawFd,
) -> Result<PathBuf, StorageError> {
    let root_file = std::fs::File::open(root).map_err(|error| io_error(root, error))?;
    let root_path = true_path(&root_file).map_err(|error| io_error(root, error))?;
    let path = true_path(file).map_err(|error| io_error(root, error))?;
    path.strip_prefix(&root_path)
        .map(Path::to_path_buf)
        .map_err(|error| StorageError::Other(format!("{}: {error}", path.display())))
}

#[cfg(target_os = "macos")]
fn open_exact(
    root: &Path,
    path: &Path,
    requested: &Path,
) -> Result<Option<std::fs::File>, StorageError> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(path, error)),
    };
    if true_relative_path(root, &file)? == requested {
        Ok(Some(file))
    } else {
        Ok(None)
    }
}

async fn read_dir_if_present(path: &Path) -> Result<Option<tokio::fs::ReadDir>, StorageError> {
    match tokio::fs::read_dir(path).await {
        Ok(reader) => Ok(Some(reader)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error(path, error)),
    }
}

/// Search depth-first without retaining an entire subtree, stopping at its first file.
async fn contains_file(path: &Path) -> Result<bool, StorageError> {
    let Some(reader) = read_dir_if_present(path).await? else {
        return Ok(false);
    };
    let mut stack = vec![(path.to_path_buf(), reader)];
    while let Some((directory, reader)) = stack.last_mut() {
        let Some(entry) = reader
            .next_entry()
            .await
            .map_err(|error| io_error(directory, error))?
        else {
            stack.pop();
            continue;
        };
        let path = entry.path();
        let kind = entry
            .file_type()
            .await
            .map_err(|error| io_error(&path, error))?;
        if kind.is_file() {
            return Ok(true);
        }
        if kind.is_dir() {
            if let Some(reader) = read_dir_if_present(&path).await? {
                stack.push((path, reader));
            }
        }
    }
    Ok(false)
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
        #[cfg(target_os = "macos")]
        {
            let root = self.root.clone();
            let path = path.clone();
            let requested = PathBuf::from(&directory);
            let present = tokio::task::spawn_blocking(move || {
                open_exact(&root, &path, &requested).map(|file| file.is_some())
            })
            .await
            .map_err(|error| StorageError::Other(error.to_string()))??;
            if !present {
                return Ok(Vec::new());
            }
        }
        let Some(mut reader) = read_dir_if_present(&path).await? else {
            return Ok(Vec::new());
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
            #[cfg(target_os = "macos")]
            let root = self.root.clone();
            #[cfg(target_os = "macos")]
            let requested_key = key.to_owned();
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
                let result = (|| -> Result<(), StorageError> {
                    file.write_all(&data)
                        .map_err(|error| io_error(&temporary, error))?;
                    file.sync_all()
                        .map_err(|error| io_error(&temporary, error))?;
                    #[cfg(target_os = "macos")]
                    let _directory = {
                        let directory = std::fs::File::open(parent)
                            .map_err(|error| io_error(parent, error))?;
                        directory.lock().map_err(|error| io_error(parent, error))?;
                        let existing = true_relative_path(&root, &directory)?;
                        let requested = Path::new(&requested_key).parent().expect("key has a parent");
                        if existing != requested {
                            return Err(StorageError::Other(format!(
                                "key {requested_key:?}: existing directory spelling is {:?}",
                                existing.display()
                            )));
                        }
                        match std::fs::File::open(&path) {
                            Ok(file) => {
                                let existing = true_relative_path(&root, &file)?;
                                if existing != Path::new(&requested_key) {
                                    return Err(StorageError::Other(format!(
                                        "key {requested_key:?}: existing file spelling is {:?}",
                                        existing.display()
                                    )));
                                }
                            }
                            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                            Err(error) => return Err(io_error(&path, error)),
                        }
                        // Keep the directory locked until the checked rename completes.
                        directory
                    };
                    std::fs::rename(&temporary, &path).map_err(|error| io_error(&path, error))?;
                    Ok(())
                })();
                if let Err(error) = result {
                    let _ = std::fs::remove_file(&temporary);
                    return Err(error);
                }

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
            #[cfg(not(target_os = "macos"))]
            {
                match tokio::fs::read(&path).await {
                    Ok(data) => Ok(Bytes::from(data)),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        Err(StorageError::NotFound)
                    }
                    Err(error) => Err(io_error(&path, error)),
                }
            }
            #[cfg(target_os = "macos")]
            {
                let root = self.root.clone();
                let requested = PathBuf::from(key);
                tokio::task::spawn_blocking(move || {
                    use std::io::Read;

                    let mut file = open_exact(&root, &path, &requested)?
                        .ok_or(StorageError::NotFound)?;
                    let mut data = Vec::new();
                    file.read_to_end(&mut data)
                        .map_err(|error| io_error(&path, error))?;
                    Ok(Bytes::from(data))
                })
                .await
                .map_err(|error| StorageError::Other(error.to_string()))?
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
                if let StorageEntry::Prefix(directory) = &entry {
                    if !contains_file(&self.root.join(directory)).await? {
                        continue;
                    }
                }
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

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn keys_require_exact_case() {
        let root = tempfile::tempdir().unwrap();
        let storage = LocalStorage::new(root.path().to_str().unwrap());
        storage
            .put("objects/Foo.LDS1", Bytes::from_static(b"original"))
            .await
            .unwrap();
        assert!(matches!(
            storage
                .put("objects/foo.LDS1", Bytes::from_static(b"replacement"))
                .await,
            Err(StorageError::Other(_))
        ));
        assert_eq!(
            storage.get("objects/Foo.LDS1").await.unwrap(),
            Bytes::from_static(b"original")
        );
        let key = "objects/sensors/a.LDS1";
        storage
            .put(key, Bytes::from_static(b"payload"))
            .await
            .unwrap();
        assert!(matches!(
            storage
                .put("objects/Sensors/b.LDS1", Bytes::from_static(b"other"))
                .await,
            Err(StorageError::Other(_))
        ));
        assert!(matches!(
            storage.get("objects/Sensors/a.LDS1").await,
            Err(StorageError::NotFound)
        ));
        assert!(storage
            .list("objects/Sensors/")
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty());
        assert!(storage
            .list_delimited("objects/Sensors/")
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty());
        assert_eq!(storage.get(key).await.unwrap(), Bytes::from_static(b"payload"));
        assert_eq!(
            storage.list("objects/sensors/").try_collect::<Vec<_>>().await.unwrap(),
            vec![key]
        );
        assert_eq!(
            storage
                .list_delimited("objects/sensors/")
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![StorageEntry::Key(key.into())]
        );
    }

    #[tokio::test]
    async fn listings_follow_key_order_and_string_prefixes() {
        let root = tempfile::tempdir().unwrap();
        let storage = LocalStorage::new(root.path().to_str().unwrap());
        std::fs::create_dir_all(root.path().join("objects/a")).unwrap();
        std::fs::create_dir_all(root.path().join("objects/empty")).unwrap();
        std::fs::create_dir_all(root.path().join("objects/nested/empty")).unwrap();
        assert!(storage
            .list_delimited("objects/")
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty());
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
