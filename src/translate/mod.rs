pub mod claude;
pub mod common;

use bytes::Bytes;
use std::sync::Arc;

pub type Format = Arc<str>;

pub struct TranslatedRequest {
    pub body: Bytes,
    pub configuration_updates_changed: bool,
}
