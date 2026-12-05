pub mod antigravity;
pub mod claude;
pub mod codex;
pub mod common;
pub mod gemini;
pub mod interactions;
pub mod openai;

use bytes::Bytes;
use std::sync::Arc;

pub type Format = Arc<str>;

pub struct TranslatedRequest {
    pub body: Bytes,
    pub configuration_updates_changed: bool,
}
