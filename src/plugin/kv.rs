//! Native KV authority: Home never falls back to the local bbolt file.
use crate::{
    home::HomeClient,
    runtime::kv::{BoltStore, SetOptions},
};
use bytes::Bytes;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub enum KvService {
    Local(Arc<BoltStore>),
    Home(Arc<HomeClient>),
}
impl KvService {
    pub async fn get(
        &self,
        key: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Bytes>, String> {
        match self {
            Self::Home(home) => home.kv_get(key, cancel).await.map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store
                        .get(&key)
                        .map(|value| value.map(Bytes::from))
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn set(
        &self,
        key: &str,
        value: Bytes,
        options: SetOptions,
        cancel: &CancellationToken,
    ) -> Result<bool, String> {
        match self {
            Self::Home(home) => home
                .kv_set(key, &value, options, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store.set(&key, &value, options).map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<Bytes>,
        value: Bytes,
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool, String> {
        match self {
            Self::Home(home) => home
                .kv_cas(key, expected.as_deref(), &value, ttl, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store
                        .compare_and_swap(&key, expected.as_deref(), &value, ttl)
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn delete(&self, keys: &[&str], cancel: &CancellationToken) -> Result<i64, String> {
        match self {
            Self::Home(home) => home
                .kv_delete(keys, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let keys: Vec<_> = keys.iter().map(|key| (*key).to_owned()).collect();
                tokio::task::spawn_blocking(move || {
                    store
                        .delete(&keys.iter().map(String::as_str).collect::<Vec<_>>())
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn expire(
        &self,
        key: &str,
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool, String> {
        match self {
            Self::Home(home) => home
                .kv_expire(key, ttl, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store.expire(&key, Some(ttl)).map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn ttl(
        &self,
        key: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Duration>, String> {
        match self {
            Self::Home(home) => home.kv_ttl(key, cancel).await.map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.ttl(&key).map_err(|e| e.to_string()))
                    .await
                    .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn increment(
        &self,
        key: &str,
        delta: i64,
        cancel: &CancellationToken,
    ) -> Result<i64, String> {
        match self {
            Self::Home(home) => home
                .kv_increment(key, delta, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store.increment(&key, delta).map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn mget(
        &self,
        keys: &[&str],
        cancel: &CancellationToken,
    ) -> Result<Vec<Option<Bytes>>, String> {
        match self {
            Self::Home(home) => home.kv_mget(keys, cancel).await.map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let keys: Vec<_> = keys.iter().map(|key| (*key).to_owned()).collect();
                tokio::task::spawn_blocking(move || {
                    store
                        .mget(&keys.iter().map(String::as_str).collect::<Vec<_>>())
                        .map(|values| {
                            values
                                .into_iter()
                                .map(|value| value.map(Bytes::from))
                                .collect()
                        })
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }
    }
    pub async fn mset(
        &self,
        values: &BTreeMap<String, Bytes>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        match self {
            Self::Home(home) => home
                .kv_mset(values, cancel)
                .await
                .map_err(|e| e.to_string()),
            Self::Local(store) => {
                let store = store.clone();
                let values = values
                    .iter()
                    .map(|(key, value)| (key.clone(), value.to_vec()))
                    .collect();
                tokio::task::spawn_blocking(move || store.mset(&values).map_err(|e| e.to_string()))
                    .await
                    .map_err(|e| e.to_string())?
            }
        }
    }
}
