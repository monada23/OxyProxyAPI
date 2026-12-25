mod lifecycle;
use super::{Result, RuntimeError};
use bbolt_rs::{
    Bolt, BoltOptions, BucketApi, BucketRwApi, DbApi, DbRwAPI, TxApi, TxRwApi, TxRwRefApi,
};
pub use lifecycle::{KvLifecycle, KvStoreHandle, configured_path, resolve_configured_path};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

const BUCKET: &[u8] = b"cpa_kv";
#[derive(Clone, Copy, Debug, Default)]
pub struct SetOptions {
    pub ex: Duration,
    pub px: Duration,
    pub nx: bool,
    pub xx: bool,
}
impl SetOptions {
    pub fn ttl(&self) -> Result<Duration> {
        if (!self.ex.is_zero() && !self.px.is_zero()) || (self.nx && self.xx) {
            return Err(RuntimeError::Invalid("conflicting KV set options".into()));
        }
        let (value, unit) = if !self.ex.is_zero() {
            (self.ex, 1_000_000_000u128)
        } else {
            (self.px, 1_000_000u128)
        };
        let nanoseconds = value
            .as_nanos()
            .div_ceil(unit)
            .checked_mul(unit)
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value <= i64::MAX as u64)
            .ok_or_else(|| RuntimeError::Invalid("KV TTL overflow".into()))?;
        Ok(Duration::from_nanos(nanoseconds))
    }
}
fn key(value: &str) -> Result<&str> {
    let value = value.trim();
    if value.is_empty() {
        return Err(RuntimeError::Invalid("home kv: key is empty".into()));
    }
    Ok(value)
}
fn decode(raw: &[u8], now: i64) -> Result<Option<(&[u8], i64)>> {
    if raw.len() < 9 || raw[0] != 1 {
        return Err(RuntimeError::Invalid("corrupt KV envelope".into()));
    }
    let expiry = i64::from_be_bytes(raw[1..9].try_into().unwrap());
    Ok(if expiry > 0 && now >= expiry {
        None
    } else {
        Some((&raw[9..], expiry))
    })
}
fn encode(value: &[u8], expiry: i64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(9 + value.len());
    bytes.push(1);
    bytes.extend_from_slice(&expiry.to_be_bytes());
    bytes.extend_from_slice(value);
    bytes
}
fn expires(now: i64, ttl: Duration) -> Result<i64> {
    if ttl.is_zero() {
        return Ok(0);
    }
    if now == 0 {
        return Err(RuntimeError::Invalid("KV current time is zero".into()));
    }
    now.checked_add(
        i64::try_from(ttl.as_nanos())
            .map_err(|_| RuntimeError::Invalid("KV TTL overflow".into()))?,
    )
    .ok_or_else(|| RuntimeError::Invalid("KV expiry overflow".into()))
}
fn storage(error: bbolt_rs::Error) -> RuntimeError {
    RuntimeError::Storage(error.to_string())
}

pub struct BoltStore {
    db: Mutex<Option<Bolt>>,
    path: PathBuf,
    now: Arc<dyn Fn() -> i64 + Send + Sync>,
}
impl BoltStore {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_clock(
            path,
            Arc::new(|| {
                chrono::Utc::now()
                    .timestamp_nanos_opt()
                    .expect("current timestamp fits nanos")
            }),
        )
    }
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_clock(Arc::new(|| {
            chrono::Utc::now()
                .timestamp_nanos_opt()
                .expect("current timestamp fits nanos")
        }))
    }
    fn open_in_memory_with_clock(now: Arc<dyn Fn() -> i64 + Send + Sync>) -> Result<Self> {
        let mut db = BoltOptions::builder().build().open_mem().map_err(storage)?;
        db.update(|mut tx| {
            tx.create_bucket_if_not_exists(BUCKET)?;
            Ok(())
        })
        .map_err(storage)?;
        Ok(Self {
            db: Mutex::new(Some(db)),
            path: PathBuf::new(),
            now,
        })
    }
    pub fn open_with_clock(path: &Path, now: Arc<dyn Fn() -> i64 + Send + Sync>) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut db = BoltOptions::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .open(path)
            .map_err(storage)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        }
        db.update(|mut tx| {
            tx.create_bucket_if_not_exists(BUCKET)?;
            Ok(())
        })
        .map_err(storage)?;
        Ok(Self {
            db: Mutex::new(Some(db)),
            path: path.to_owned(),
            now,
        })
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn close(&self) {
        if let Some(db) = self
            .db
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            db.close();
        }
    }
    pub fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let name = key(name)?;
        let now = (self.now)();
        let guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let tx = db.begin().map_err(storage)?;
        let bucket = tx
            .bucket(BUCKET)
            .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
        bucket
            .get(name)
            .map(|bytes| decode(bytes, now).map(|entry| entry.map(|(value, _)| value.to_vec())))
            .unwrap_or(Ok(None))
    }
    pub fn set(&self, name: &str, value: &[u8], options: SetOptions) -> Result<bool> {
        let name = key(name)?;
        let now = (self.now)();
        let expiry = expires(now, options.ttl()?)?;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            let exists = bucket
                .get(name)
                .map(|bytes| decode(bytes, now).map(|entry| entry.is_some()))
                .transpose()?
                .unwrap_or(false);
            if options.nx && exists || options.xx && !exists {
                return Ok(false);
            }
            bucket.put(name, encode(value, expiry)).map_err(storage)?;
        }
        tx.commit().map_err(storage)?;
        Ok(true)
    }
    pub fn compare_and_swap(
        &self,
        name: &str,
        expected: Option<&[u8]>,
        value: &[u8],
        ttl: Duration,
    ) -> Result<bool> {
        let name = key(name)?;
        let now = (self.now)();
        let expiry = expires(
            now,
            SetOptions {
                px: ttl,
                ..Default::default()
            }
            .ttl()?,
        )?;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            let current = bucket
                .get(name)
                .map(|bytes| decode(bytes, now))
                .transpose()?
                .flatten()
                .map(|(bytes, _)| bytes);
            if current != expected {
                return Ok(false);
            }
            bucket.put(name, encode(value, expiry)).map_err(storage)?;
        }
        tx.commit().map_err(storage)?;
        Ok(true)
    }
    pub fn delete(&self, names: &[&str]) -> Result<i64> {
        let now = (self.now)();
        let mut deleted = 0;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            for name in names
                .iter()
                .map(|name| name.trim())
                .filter(|name| !name.is_empty())
            {
                if let Some(raw) = bucket.get(name) {
                    if decode(raw, now).is_ok_and(|entry| entry.is_some()) {
                        deleted += 1;
                    }
                    bucket.delete(name).map_err(storage)?;
                }
            }
        }
        tx.commit().map_err(storage)?;
        Ok(deleted)
    }
    pub fn expire(&self, name: &str, ttl: Option<Duration>) -> Result<bool> {
        let name = key(name)?;
        let now = (self.now)();
        let expiry = expires(now, ttl.unwrap_or_default())?;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        let updated;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            let entry = bucket
                .get(name)
                .map(|bytes| decode(bytes, now))
                .transpose()?
                .flatten();
            updated = entry.is_some();
            let replacement = entry
                .filter(|_| ttl.is_some_and(|ttl| !ttl.is_zero()))
                .map(|(value, _)| encode(value, expiry));
            match replacement {
                Some(value) => bucket.put(name, value).map_err(storage)?,
                None => bucket.delete(name).map_err(storage)?,
            }
        }
        tx.commit().map_err(storage)?;
        Ok(updated)
    }
    pub fn ttl(&self, name: &str) -> Result<Option<Duration>> {
        let name = key(name)?;
        let now = (self.now)();
        let guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let tx = db.begin().map_err(storage)?;
        let bucket = tx
            .bucket(BUCKET)
            .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
        Ok(bucket
            .get(name)
            .map(|bytes| decode(bytes, now))
            .transpose()?
            .flatten()
            .map(|(_, expiry)| {
                if expiry <= 0 {
                    Duration::ZERO
                } else {
                    Duration::from_nanos((expiry - now) as u64)
                }
            }))
    }
    pub fn increment(&self, name: &str, delta: i64) -> Result<i64> {
        let name = key(name)?;
        let now = (self.now)();
        let result;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            let entry = bucket
                .get(name)
                .map(|bytes| decode(bytes, now))
                .transpose()?
                .flatten();
            let (old, expiry) = match entry {
                Some((value, expiry)) => (
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|text| text.parse::<i64>().ok())
                        .ok_or_else(|| {
                            RuntimeError::Invalid("KV value is not an integer".into())
                        })?,
                    expiry,
                ),
                None => (0, 0),
            };
            result = old
                .checked_add(delta)
                .ok_or_else(|| RuntimeError::Invalid("KV increment overflow".into()))?;
            bucket
                .put(name, encode(result.to_string().as_bytes(), expiry))
                .map_err(storage)?;
        }
        tx.commit().map_err(storage)?;
        Ok(result)
    }
    pub fn mget(&self, names: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        let now = (self.now)();
        let guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_ref()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let tx = db.begin().map_err(storage)?;
        let bucket = tx
            .bucket(BUCKET)
            .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
        names
            .iter()
            .map(|name| {
                if name.trim().is_empty() {
                    return Ok(None);
                }
                bucket
                    .get(key(name)?)
                    .map(|bytes| {
                        decode(bytes, now).map(|entry| entry.map(|(value, _)| value.to_vec()))
                    })
                    .unwrap_or(Ok(None))
            })
            .collect()
    }
    pub fn mset(&self, values: &BTreeMap<String, Vec<u8>>) -> Result<()> {
        for name in values.keys() {
            key(name)?;
        }
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            for (name, value) in values {
                bucket.put(name.trim(), encode(value, 0)).map_err(storage)?;
            }
        }
        tx.commit().map_err(storage)?;
        Ok(())
    }
    pub fn sweep(&self, limit: usize) -> Result<usize> {
        let now = (self.now)();
        let count;
        let mut guard = self.db.lock().unwrap_or_else(|poison| poison.into_inner());
        let db = guard
            .as_mut()
            .ok_or_else(|| RuntimeError::Storage("KV store closed".into()))?;
        let mut tx = db.begin_rw().map_err(storage)?;
        {
            let mut bucket = tx
                .bucket_mut(BUCKET)
                .ok_or_else(|| RuntimeError::Storage("KV bucket missing".into()))?;
            let expired: Vec<Vec<u8>> = bucket
                .iter_entries()
                .filter_map(|(key, value)| {
                    decode(value, now)
                        .ok()
                        .filter(Option::is_none)
                        .map(|_| key.to_vec())
                })
                .take(limit)
                .collect();
            count = expired.len();
            for name in expired {
                bucket.delete(name).map_err(storage)?;
            }
        }
        tx.commit().map_err(storage)?;
        Ok(count)
    }
    pub async fn run_sweeper(
        self: Arc<Self>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        let mut interval = tokio::time::interval(Duration::from_secs(300));
        loop {
            tokio::select! { _ = cancel.cancelled() => return Ok(()), _ = interval.tick() => { let store = self.clone(); tokio::task::spawn_blocking(move || store.sweep(256)).await??; } }
        }
    }
}
impl Drop for BoltStore {
    fn drop(&mut self) {
        if let Some(db) = self
            .db
            .get_mut()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            db.close();
        }
    }
}
