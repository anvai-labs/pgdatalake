//! Listing under a prefix, for table maintenance
//! (specs/lakehouse/modules/retention.md). Read-only.

use futures_util::StreamExt;

use super::{provider_read_error, StorageError, StorageIo};

/// One object a listing returned. `key` is the provider's own spelling,
/// from the root the handle was opened at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub last_modified_ms: i64,
}

impl StorageIo {
    /// Every object under `prefix`, in key order. The prefix names whole
    /// path segments: `a/b` lists `a/b/x` and never `a/bc/x`. An empty
    /// prefix lists the handle's whole root.
    ///
    /// A listing is complete or it is an error: more than `limit` objects
    /// refuse the call, and so does any page the provider fails to return.
    /// A caller deciding what is unreferenced must never see a partial list.
    pub fn list_prefix(
        &self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<ListedObject>, StorageError> {
        self.read(self.list_prefix_async(prefix, limit))
    }

    async fn list_prefix_async(
        &self,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<ListedObject>, StorageError> {
        let prefix = prefix.trim_matches('/');
        let path = (!prefix.is_empty()).then(|| Self::full_path(prefix));
        let mut pages = self.store.list(path.as_ref());
        let mut objects = Vec::new();
        while let Some(object) = pages.next().await {
            let object = object.map_err(provider_read_error)?;
            if objects.len() == limit {
                return Err(StorageError::Config(format!(
                    "listing exceeds its limit of {limit} objects"
                )));
            }
            objects.push(ListedObject {
                key: object.location.as_ref().to_string(),
                size: object.size,
                last_modified_ms: object.last_modified.timestamp_millis(),
            });
        }
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(objects)
    }

    /// Whether `key` reaches the provider as written. A key the path type
    /// would re-encode (a `%`, a control character, an empty segment) can
    /// name one object in a manifest and another in a listing, so
    /// maintenance refuses it instead of comparing spellings.
    pub(crate) fn key_is_plain(key: &str) -> bool {
        Self::full_path(key).as_ref() == key
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};

    use super::*;

    fn seeded(keys: &[&str]) -> StorageIo {
        let store = Arc::new(InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for key in keys {
            runtime
                .block_on(store.put(&Path::from(*key), vec![7u8; key.len()].into()))
                .unwrap();
        }
        let store: Arc<dyn ObjectStore> = store;
        StorageIo::test_handle(Box::new(store), "listing")
    }

    #[test]
    fn lists_whole_segments_in_key_order_with_sizes() {
        let io = seeded(&[
            "w/t/data/b.parquet",
            "w/t/data/a.parquet",
            "w/t2/data/c.parquet",
            "w/tx",
        ]);
        let listed = io.list_prefix("w/t", 10).unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|o| (o.key.as_str(), o.size))
                .collect::<Vec<_>>(),
            [("w/t/data/a.parquet", 18), ("w/t/data/b.parquet", 18)]
        );
        assert!(listed.iter().all(|o| o.last_modified_ms > 0));
        // a trailing or leading delimiter names the same prefix
        assert_eq!(io.list_prefix("/w/t/", 10).unwrap(), listed);
        assert_eq!(io.list_prefix("", 10).unwrap().len(), 4);
        assert_eq!(io.list_prefix("w/none", 10).unwrap(), []);
    }

    #[test]
    fn a_listing_over_its_limit_is_refused_not_truncated() {
        let io = seeded(&["t/1", "t/2", "t/3"]);
        assert_eq!(io.list_prefix("t", 3).unwrap().len(), 3);
        assert!(matches!(
            io.list_prefix("t", 2),
            Err(StorageError::Config(_))
        ));
    }

    #[test]
    fn only_a_key_the_path_type_leaves_alone_is_plain() {
        assert!(StorageIo::key_is_plain("w/t/data/00000-0-a.parquet"));
        assert!(StorageIo::key_is_plain("w/t/data/year=2026/a b.parquet"));
        for key in ["w/t/a%20b", "w//t", "w/t/", "/w/t", "w/t/a\nb"] {
            assert!(!StorageIo::key_is_plain(key), "{key:?}");
        }
    }
}
