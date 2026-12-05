use std::{collections::VecDeque, sync::Mutex};
use wreq::tls::{TlsVersion, session::{Key, TlsSession, TlsSessionCache}};

/// Go's client cache bounds endpoint entries, not tickets per unbounded endpoint.
pub(super) struct SessionCache {
    capacity: usize,
    entries: Mutex<VecDeque<(Key, TlsSession)>>,
}
impl SessionCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(VecDeque::new()),
        }
    }
}
impl TlsSessionCache for SessionCache {
    fn put(&self, key: Key, session: TlsSession) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        entries.retain(|(candidate, _)| candidate != &key);
        if entries.len() == self.capacity {
            entries.pop_front();
        }
        entries.push_back((key, session));
    }
    fn pop(&self, key: &Key) -> Option<TlsSession> {
        let mut entries = self.entries.lock().ok()?;
        let index = entries.iter().position(|(candidate, _)| candidate == key)?;
        if entries[index].1.protocol_version() == TlsVersion::TLS_1_2 {
            return Some(entries[index].1.clone());
        }
        // TLS 1.3 tickets must not be concurrently reused by two handshakes.
        entries.remove(index).map(|(_, session)| session)
    }
}
