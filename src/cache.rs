use anyhow::Context;
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sqlite_cache::{Cache, CacheConfig};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub static CACHE: Lazy<ArcSwap<Cache>> =
    Lazy::new(|| open_cache().expect("failed to initialize cache").into());

fn cache_file_name() -> PathBuf {
    let cache_dir = std::env::var("GOVEE_CACHE_DIR")
        .ok()
        .map(PathBuf::from)
        .or_else(|| dirs_next::cache_dir())
        .expect("failed to resolve cache dir");

    cache_dir.join("govee2mqtt-cache.sqlite")
}

fn open_cache() -> anyhow::Result<Arc<Cache>> {
    let cache_file = cache_file_name();
    let conn = sqlite_cache::rusqlite::Connection::open(&cache_file)
        .expect(&format!("failed to open {cache_file:?}"));
    Ok(Arc::new(Cache::new(
        // We have low cardinality and can be pretty relaxed
        CacheConfig {
            flush_gc_ratio: 1024,
            flush_interval: Duration::from_secs(900),
            max_ttl: None,
        },
        conn,
    )?))
}

pub fn purge_cache() -> anyhow::Result<()> {
    let cache_file = cache_file_name();
    std::fs::remove_file(&cache_file)
        .with_context(|| format!("removing cache file {cache_file:?}"))?;
    CACHE.store(open_cache()?.into());
    Ok(())
}

#[derive(Deserialize, Serialize, Debug)]
struct CacheEntry<T> {
    expires: DateTime<Utc>,
    result: CacheResult<T>,
}

#[derive(Deserialize, Serialize, Debug)]
enum CacheResult<T> {
    Ok(T),
    Err(String),
}

impl<T> CacheResult<T> {
    fn into_result(self) -> anyhow::Result<T> {
        match self {
            Self::Ok(v) => Ok(v),
            Self::Err(err) => anyhow::bail!("{err}"),
        }
    }
}

#[derive(Copy, Clone, Debug)]
pub struct CacheGetOptions<'a> {
    pub key: &'a str,
    pub topic: &'a str,
    pub soft_ttl: Duration,
    pub hard_ttl: Duration,
    pub negative_ttl: Duration,
    pub allow_stale: bool,
}

pub enum CacheComputeResult<T> {
    Value(T),
    WithTtl(T, Duration),
}

impl<T> CacheComputeResult<T> {
    #[allow(dead_code)]
    pub fn into_inner(self) -> T {
        match self {
            Self::Value(v) | Self::WithTtl(v, _) => v,
        }
    }
}

pub fn invalidate_key(topic: &str, key: &str) -> anyhow::Result<()> {
    let topic = CACHE.load().topic(topic)?;
    Ok(topic.delete(key)?)
}

/// Cache an item with a soft TTL; we'll retry the operation
/// if the TTL has expired, but allow stale reads
pub async fn cache_get<T, Fut>(options: CacheGetOptions<'_>, future: Fut) -> anyhow::Result<T>
where
    T: Serialize + DeserializeOwned + std::fmt::Debug + Clone,
    Fut: Future<Output = anyhow::Result<CacheComputeResult<T>>>,
{
    let cache = CACHE.load_full();
    cache_get_from(&cache, options, future).await
}

fn report_cache_error<E: std::fmt::Display>(error: E) -> E {
    log::warn!("Cache operation failed: {error}");
    error
}

async fn cache_get_from<T, Fut>(
    cache: &Cache,
    options: CacheGetOptions<'_>,
    future: Fut,
) -> anyhow::Result<T>
where
    T: Serialize + DeserializeOwned + std::fmt::Debug + Clone,
    Fut: Future<Output = anyhow::Result<CacheComputeResult<T>>>,
{
    let topic = cache.topic(options.topic).map_err(report_cache_error)?;
    let (updater, current_value) = topic
        .get_for_update(options.key)
        .await
        .map_err(report_cache_error)?;
    let now = Utc::now();

    let mut cache_entry: Option<CacheEntry<T>> = None;

    if let Some(current) = &current_value {
        match serde_json::from_slice::<CacheEntry<T>>(&current.data) {
            Ok(entry) => {
                if now < entry.expires {
                    log::trace!("cache hit for {}", options.key);
                    return entry.result.into_result();
                }

                cache_entry.replace(entry);
            }
            Err(err) => {
                log::warn!(
                    "Invalid cache entry for {}/{}: {err:#}",
                    options.topic,
                    options.key
                );
            }
        }
    }

    log::trace!("cache miss for {}", options.key);
    let value: anyhow::Result<CacheComputeResult<T>> = future.await;
    match value {
        Ok(CacheComputeResult::WithTtl(value, ttl)) => {
            let entry = CacheEntry {
                expires: Utc::now() + ttl,
                result: CacheResult::Ok(value.clone()),
            };

            let data = serde_json::to_string_pretty(&entry).map_err(report_cache_error)?;
            updater
                .write(data.as_bytes(), options.hard_ttl)
                .map_err(report_cache_error)?;
            Ok(value)
        }
        Ok(CacheComputeResult::Value(value)) => {
            let entry = CacheEntry {
                expires: Utc::now() + options.soft_ttl,
                result: CacheResult::Ok(value.clone()),
            };

            let data = serde_json::to_string_pretty(&entry).map_err(report_cache_error)?;
            updater
                .write(data.as_bytes(), options.hard_ttl)
                .map_err(report_cache_error)?;
            Ok(value)
        }
        Err(err) => {
            log::warn!(
                "Cache refresh failed for {}/{}: {err:#}",
                options.topic,
                options.key
            );
            match cache_entry.take() {
                Some(mut entry) if options.allow_stale => {
                    entry.expires = Utc::now() + options.negative_ttl;

                    log::debug!("Using prior results for {}/{}", options.topic, options.key);
                    if matches!(&entry.result, CacheResult::Err(_)) {
                        entry.result = CacheResult::Err(format!("{err:#}"));
                    }

                    let data = serde_json::to_string_pretty(&entry).map_err(report_cache_error)?;
                    updater
                        .write(data.as_bytes(), options.hard_ttl)
                        .map_err(report_cache_error)?;

                    entry.result.into_result()
                }
                _ => {
                    let entry = CacheEntry {
                        expires: Utc::now() + options.negative_ttl,
                        result: CacheResult::Err(format!("{err:#}")),
                    };

                    let data = serde_json::to_string_pretty(&entry).map_err(report_cache_error)?;
                    updater
                        .write(data.as_bytes(), options.hard_ttl)
                        .map_err(report_cache_error)?;
                    entry.result.into_result()
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn memory_cache() -> Cache {
        Cache::new(
            CacheConfig {
                flush_gc_ratio: 1024,
                flush_interval: Duration::from_secs(900),
                max_ttl: None,
            },
            sqlite_cache::rusqlite::Connection::open_in_memory().unwrap(),
        )
        .unwrap()
    }

    fn options() -> CacheGetOptions<'static> {
        CacheGetOptions {
            topic: "test-scenes",
            key: "sku",
            soft_ttl: Duration::from_secs(86_400),
            hard_ttl: Duration::from_secs(604_800),
            negative_ttl: Duration::from_secs(900),
            allow_stale: true,
        }
    }

    #[tokio::test]
    async fn cached_failures_do_not_repeat_the_request() {
        let cache = memory_cache();
        let requests = AtomicUsize::new(0);
        for _ in 0..10 {
            let result: anyhow::Result<String> = cache_get_from(&cache, options(), async {
                requests.fetch_add(1, Ordering::SeqCst);
                anyhow::bail!("scene catalog unavailable")
            })
            .await;
            assert!(result.is_err());
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failed_refresh_preserves_the_prior_catalog_during_backoff() {
        let cache = memory_cache();
        let expired = CacheGetOptions {
            soft_ttl: Duration::ZERO,
            ..options()
        };
        cache_get_from(&cache, expired, async {
            Ok(CacheComputeResult::Value("prior catalog".to_owned()))
        })
        .await
        .unwrap();
        let requests = AtomicUsize::new(0);
        for _ in 0..10 {
            let value: String = cache_get_from(&cache, options(), async {
                requests.fetch_add(1, Ordering::SeqCst);
                anyhow::bail!("scene catalog unavailable")
            })
            .await
            .unwrap();
            assert_eq!(value, "prior catalog");
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_successful_retry_replaces_an_expired_error() {
        let cache = memory_cache();
        let expired = CacheGetOptions {
            negative_ttl: Duration::ZERO,
            ..options()
        };
        let failure: anyhow::Result<String> = cache_get_from(&cache, expired, async {
            anyhow::bail!("scene catalog unavailable")
        })
        .await;
        assert!(failure.is_err());
        let value = cache_get_from(&cache, options(), async {
            Ok(CacheComputeResult::Value("new catalog".to_owned()))
        })
        .await
        .unwrap();
        assert_eq!(value, "new catalog");
    }
}
