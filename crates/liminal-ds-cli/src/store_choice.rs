use std::cell::OnceCell;
use std::collections::HashMap;
use std::error::Error;
use std::path::PathBuf;

use liminal_ds::{ClockCheck, Layer, LdsUri, LiminalDS};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

struct LoadedConfig {
    path: PathBuf,
    value: toml::Value,
}

/// Owns configuration, root selection, and lazily constructed store clients.
pub struct StoreChoice {
    flags: Vec<String>,
    config: Option<Vec<String>>,
    document: OnceCell<Option<LoadedConfig>>,
    clock_check: OnceCell<Option<ClockCheck>>,
    default_store: Option<LiminalDS>,
    uri_stores: HashMap<String, LiminalDS>,
}

impl StoreChoice {
    pub fn new(flags: Vec<String>) -> Self {
        Self {
            flags,
            config: None,
            document: OnceCell::new(),
            clock_check: OnceCell::new(),
            default_store: None,
            uri_stores: HashMap::new(),
        }
    }

    pub fn with_clock_check(mut self, clock_check: Option<ClockCheck>) -> Self {
        self.clock_check = match clock_check {
            Some(policy) => OnceCell::from(Some(policy)),
            None => OnceCell::new(),
        };
        self
    }

    fn config_path() -> Result<PathBuf> {
        let home = std::env::var_os("HOME").ok_or("Cannot determine home directory.")?;
        Ok(PathBuf::from(home).join(".config/liminal_ds/config.toml"))
    }

    fn document(&self) -> Result<Option<&LoadedConfig>> {
        if self.document.get().is_none() {
            let document = match std::env::var_os("HOME") {
                None => None,
                Some(home) => {
                    let path = PathBuf::from(home).join(".config/liminal_ds/config.toml");
                    match std::fs::read_to_string(&path) {
                        Ok(text) => Some(LoadedConfig {
                            path,
                            value: toml::from_str(&text)?,
                        }),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                        Err(error) => return Err(error.into()),
                    }
                }
            };
            self.document.set(document).ok();
        }
        Ok(self.document.get().expect("configuration was loaded").as_ref())
    }

    fn resolve_clock_check(&self) -> Result<Option<ClockCheck>> {
        if let Some(policy) = self.clock_check.get() {
            return Ok(*policy);
        }
        let policy = match self.document()? {
            None => None,
            Some(document) => document
                .value
                .get("clock_check")
                .map(|value| {
                    let value = value.as_str().ok_or_else(|| {
                        format!(
                            "'clock_check' in {} must be a string.",
                            document.path.display()
                        )
                    })?;
                    value.parse::<ClockCheck>().map_err(|error| {
                        format!(
                            "Invalid 'clock_check' in {}: {error}",
                            document.path.display()
                        )
                    })
                })
                .transpose()?,
        };
        self.clock_check.set(policy).ok();
        Ok(policy)
    }

    fn config_roots(&mut self) -> Result<&[String]> {
        if self.config.is_none() {
            Self::config_path()?;
            let roots = match self.document()? {
                None => Vec::new(),
                Some(document) => match document.value.get("stores") {
                    None => Vec::new(),
                    Some(value) => value
                        .as_array()
                        .and_then(|values| {
                            values
                                .iter()
                                .map(|value| value.as_str().map(String::from))
                                .collect()
                        })
                        .ok_or_else(|| {
                            format!(
                                "'stores' in {} must be a list of strings.",
                                document.path.display()
                            )
                        })?,
                },
            };
            self.config = Some(roots);
        }
        Ok(self.config.as_deref().expect("configuration was loaded"))
    }

    async fn construct(&mut self, roots: Vec<String>) -> Result<LiminalDS> {
        Ok(match self.resolve_clock_check()? {
            Some(clock_check) => LiminalDS::with_clock_check(roots, clock_check).await?,
            None => LiminalDS::new(roots).await?,
        })
    }

    pub async fn default(&mut self) -> Result<&LiminalDS> {
        if self.default_store.is_none() {
            let roots = if self.flags.is_empty() {
                self.config_roots()?.to_vec()
            } else {
                self.flags.clone()
            };
            if roots.is_empty() {
                return Err(format!(
                    "No stores configured. Use --store or add stores to {}.",
                    Self::config_path()?.display()
                )
                .into());
            }
            self.default_store = Some(self.construct(roots).await?);
        }
        Ok(self
            .default_store
            .as_ref()
            .expect("default store was constructed"))
    }

    pub async fn for_name(&mut self, name: &str) -> Result<&LiminalDS> {
        if let Some(uri) = LdsUri::parse(name).ok().filter(LdsUri::is_absolute) {
            let config = self.config_roots()?.to_vec();
            if let Some(root) = matching_root(&uri, &config, &self.flags)? {
                if !self.uri_stores.contains_key(&root) {
                    let store = self.construct(vec![root.clone()]).await?;
                    self.uri_stores.insert(root.clone(), store);
                }
                return Ok(self
                    .uri_stores
                    .get(&root)
                    .expect("URI store was constructed"));
            }
        }
        self.default().await
    }
}

/// Resolve each candidate independently so ties preserve configuration-first order.
fn matching_root(uri: &LdsUri, config: &[String], flags: &[String]) -> Result<Option<String>> {
    let candidates = config
        .iter()
        .chain(flags)
        .map(|root| Layer::parse(root).map(|layer| (root, layer)))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut seen = std::collections::HashSet::new();
    let mut best: Option<(usize, &String)> = None;
    for (root, layer) in candidates {
        if !seen.insert(root) {
            continue;
        }
        if uri.names_root(&layer) {
            return Ok(Some(root.clone()));
        }
        if let Some((length, _)) = uri.resolve_best(&[layer]) {
            if best
                .as_ref()
                .map_or(true, |(previous, _)| length > *previous)
            {
                best = Some((length, root));
            }
        }
    }
    Ok(best.map(|(_, root)| root.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn store_selection() {
        let mut choice = StoreChoice::new(vec![
            "s3://bucket/project/deep".to_string(),
            "s3://extra".to_string(),
        ]);
        choice.config = Some(vec![
            "s3://bucket".to_string(),
            "s3://bucket/project".to_string(),
            "file:///data".to_string(),
            "file:///data/store".to_string(),
        ]);
        for (name, expected) in [
            ("lds://s3:bucket/project", vec!["s3://bucket/project"]),
            ("lds://file:/data/store", vec!["file:///data/store"]),
            ("lds://file:/data/store/a/b", vec!["file:///data/store"]),
            (
                "lds://s3:bucket/project/deep/item",
                vec!["s3://bucket/project/deep"],
            ),
            ("lds://s3:bucket/elsewhere/item", vec!["s3://bucket"]),
            (
                "lds://s3:other/item",
                vec!["s3://bucket/project/deep", "s3://extra"],
            ),
            ("item", vec!["s3://bucket/project/deep", "s3://extra"]),
        ] {
            let selected = choice.for_name(name).await.unwrap();
            assert_eq!(selected.layer_roots(), expected, "{name}");
        }
    }
}
