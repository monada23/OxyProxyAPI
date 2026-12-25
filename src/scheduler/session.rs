use http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

pub struct SessionInput<'a> {
    pub headers: &'a HeaderMap,
    pub body: &'a [u8],
    pub metadata: &'a BTreeMap<String, Value>,
    pub format: &'a str,
    pub count_tokens: bool,
}
#[derive(Clone, Debug, Default)]
pub struct SessionInfo {
    pub session_id: Option<Arc<str>>,
    pub parent_session_id: Option<Arc<str>>,
    pub fallback_session_id: Option<Arc<str>>,
    pub root_session_id: Option<Arc<str>>,
    pub aliases: Vec<Arc<str>>,
    pub caller_scope: Arc<str>,
    pub client_type: Arc<str>,
    pub agent_name: Arc<str>,
    pub is_fork: bool,
    pub is_subagent: bool,
    pub is_compaction: bool,
    pub count_tokens: bool,
    pub keepalive: bool,
    pub(crate) explicit: bool,
    pub(crate) authoritative_metadata: bool,
    pub(crate) turns: Vec<super::lcp::CanonicalTurn>,
    pub(crate) preferred_credential: Option<Arc<str>>,
}
impl SessionInfo {
    pub(crate) fn cache_identity(&self) -> Option<Arc<str>> {
        self.session_id.as_ref().map(|id| {
            if self.caller_scope.is_empty() {
                Arc::clone(id)
            } else {
                Arc::from(format!("{}\0{id}", self.caller_scope))
            }
        })
    }
}

pub fn normalize_explicit_id(raw: &str) -> Option<&str> {
    if raw.chars().any(char::is_control) {
        return None;
    }
    let raw = raw.trim();
    (!raw.is_empty() && raw.len() <= 256).then_some(raw)
}
pub fn bound_session_identity(raw: &str) -> Arc<str> {
    if raw.len() <= 256 {
        return Arc::from(raw);
    }
    let digest = hex_digest(raw.as_bytes());
    let mut end = 190;
    while !raw.is_char_boundary(end) {
        end -= 1;
    }
    Arc::from(format!("{}#{digest}", &raw[..end]))
}
pub fn caller_scope(secret: &str) -> String {
    let secret = secret.trim();
    if secret.is_empty() {
        return String::new();
    }
    let mut hash = Sha256::new();
    hash.update(b"cli-proxy-api:caller-scope:v1\0");
    hash.update(secret.as_bytes());
    hex(&hash.finalize())
}
pub(crate) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[usize::from(byte >> 4)] as char);
        result.push(HEX[usize::from(byte & 15)] as char);
    }
    result
}
pub(crate) fn hex_digest(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}
fn segment(raw: &str) -> String {
    raw.replace(":agent~", ":agent~~")
        .replace(":agent:", ":agent~;")
}
fn body_path<'a>(body: &'a Value, path: &str) -> Option<&'a Value> {
    let mut value = body;
    for part in path.split('.') {
        value = value.get(part)?;
    }
    Some(value)
}
fn candidate<'a>(body: &'a Value, path: &str) -> Option<&'a str> {
    body_path(body, path)
        .and_then(Value::as_str)
        .and_then(normalize_explicit_id)
}
fn first_body<'a>(root: &'a Value, nested: &'a Value, paths: &[&str]) -> Option<&'a str> {
    paths
        .iter()
        .find_map(|p| candidate(root, p).or_else(|| candidate(nested, p)))
}
fn header<'a>(headers: &'a HeaderMap, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| {
        headers
            .get_all(*name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .find_map(normalize_explicit_id)
    })
}

pub fn resolve_session(input: SessionInput<'_>) -> SessionInfo {
    // Session containers are first-wins, preventing duplicate labels/metadata from
    // smuggling an identity different from the outbound payload's first object.
    let root = first_wins_json(input.body).unwrap_or(Value::Null);
    let nested = if root.get("contents").is_none() {
        root.get("request").unwrap_or(&Value::Null)
    } else {
        &Value::Null
    };
    let mut info = SessionInfo {
        caller_scope: Arc::from(
            input
                .metadata
                .get("caller_scope")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim(),
        ),
        count_tokens: input.count_tokens,
        agent_name: Arc::from("main"),
        client_type: Arc::from("generic"),
        ..Default::default()
    };
    let cascade = first_body(&root, nested, &["labels.cascade_id"]);
    let root_cascade = first_body(&root, nested, &["labels.root_cascade_id"]);
    info.root_session_id =
        root_cascade.map(|id| bound_session_identity(&format!("session:{}", segment(id))));
    info.keepalive = first_body(&root, nested, &["labels.prompt_cache_keep_alive"])
        .is_some_and(|s| s.eq_ignore_ascii_case("true"))
        || first_body(&root, nested, &["labels.request_id"])
            .is_some_and(|s| s.contains("-keepalive-"))
        || body_path(&root, "labels.prompt_cache_keep_alive").and_then(Value::as_bool)
            == Some(true)
        || body_path(nested, "labels.prompt_cache_keep_alive").and_then(Value::as_bool)
            == Some(true);
    let user = body_path(&root, "metadata.user_id")
        .and_then(Value::as_str)
        .or_else(|| body_path(nested, "metadata.user_id").and_then(Value::as_str))
        .unwrap_or("")
        .trim();
    let user_json = if user.starts_with('{') {
        first_wins_json(user.as_bytes()).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let claude_session = candidate(&user_json, "session_id").or_else(|| {
        user.rsplit_once("_session_")
            .map(|(_, id)| id)
            .filter(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
            })
            .and_then(normalize_explicit_id)
    });
    let claude_parent = first_body(
        &user_json,
        &Value::Null,
        &["parent_session_id", "parent_agent_id", "parent_id"],
    )
    .or_else(|| {
        first_body(
            &root,
            nested,
            &[
                "metadata.parent_agent_id",
                "metadata.parent_session_id",
                "metadata.parent_id",
            ],
        )
    });
    let claude_agent = first_body(&user_json, &Value::Null, &["agent_id", "subagent_id"]);
    const PARENTS: &[&str] = &[
        "parent_session_id",
        "parentSessionId",
        "parentSessionID",
        "parent_thread_id",
        "parentThreadId",
        "parentThreadID",
        "forked_from_thread_id",
        "forked_from_id",
        "parent_conversation_id",
        "parentConversationId",
        "parentConversationID",
        "parent_id",
        "parentId",
        "parentID",
        "parent_task_id",
        "parentTaskId",
        "parentTaskID",
        "parent_action_id",
        "parentActionId",
        "parentActionID",
        "parent_session",
        "parentSession",
        "parent_subagent_id",
        "parentSubagentId",
        "forkSource.sessionId",
        "fork_source.session_id",
        "previousSessionId",
        "previous_session_id",
    ];
    let mut parent = first_body(&root, nested, PARENTS);
    if parent.is_none() {
        for container in ["metadata", "extra_body"] {
            parent = first_body(
                root.get(container).unwrap_or(&Value::Null),
                nested.get(container).unwrap_or(&Value::Null),
                PARENTS,
            );
            if parent.is_some() {
                break;
            }
        }
    }
    parent = parent
        .or_else(|| {
            first_body(&root, nested, &["labels.parent_cascade_id"])
                .or(root_cascade)
                .filter(|p| Some(*p) != cascade)
        })
        .or(claude_parent);
    let body_fork = first_body(
        &root,
        nested,
        &[
            "forked_from_thread_id",
            "forked_from_id",
            "metadata.forked_from_thread_id",
            "metadata.forked_from_id",
            "extra_body.forked_from_thread_id",
            "extra_body.forked_from_id",
        ],
    )
    .is_some();
    let generic_agent = first_body(
        &root,
        &Value::Null,
        &["metadata.agent_id", "metadata.subagent_id"],
    )
    .filter(|s| *s != "main")
    .or_else(|| {
        header(input.headers, &["x-claude-code-agent-id", "x-agent-id"]).filter(|s| *s != "main")
    })
    .or_else(|| {
        first_body(
            nested,
            &Value::Null,
            &["metadata.agent_id", "metadata.subagent_id"],
        )
        .filter(|s| *s != "main")
    });
    let parent_agent = first_body(
        &root,
        &Value::Null,
        &["metadata.parent_agent_id", "metadata.parentAgentId"],
    )
    .filter(|s| *s != "main")
    .or_else(|| {
        header(
            input.headers,
            &["x-claude-code-parent-agent-id", "x-parent-agent-id"],
        )
        .filter(|s| *s != "main")
    })
    .or_else(|| {
        first_body(
            nested,
            &Value::Null,
            &["metadata.parent_agent_id", "metadata.parentAgentId"],
        )
        .filter(|s| *s != "main")
    });
    let mut selected: Option<(String, String)> = None;
    if let Some(id) = header(input.headers, &["x-claude-code-session-id"]).or(claude_session) {
        let agent = header(input.headers, &["x-claude-code-agent-id"])
            .or_else(|| {
                first_body(
                    &root,
                    nested,
                    &["metadata.agent_id", "metadata.subagent_id"],
                )
            })
            .or(claude_agent)
            .filter(|s| *s != "main");
        let mut sid = format!("claude:{id}");
        let pid = if let Some(agent) = agent {
            sid.push_str(&format!(":agent:{agent}"));
            let parent_id = parent_agent
                .filter(|p| *p != agent)
                .map(|parent_agent| format!("claude:{id}:agent:{parent_agent}"))
                .or_else(|| parent.filter(|p| *p != id).map(|p| format!("claude:{p}")))
                .unwrap_or_else(|| format!("claude:{id}"));
            info.agent_name = Arc::from(agent);
            Some(parent_id)
        } else {
            parent.filter(|p| *p != id).map(|p| format!("claude:{p}"))
        };
        if pid.is_some() && info.agent_name.as_ref() == "main" {
            info.agent_name = Arc::from("subagent");
        }
        info.parent_session_id = pid.map(|p| bound_session_identity(&p));
        selected = Some((sid, "claude".into()));
    }
    let turn_meta = input
        .headers
        .get("x-codex-turn-metadata")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| first_wins_json(s.as_bytes()))
        .unwrap_or(Value::Null);
    if selected.is_none() {
        let sid = header(input.headers, &["session-id", "session_id"])
            .or_else(|| candidate(&turn_meta, "session_id"));
        let tid = header(input.headers, &["thread-id", "thread_id"])
            .or_else(|| candidate(&turn_meta, "thread_id"))
            .or_else(|| {
                sid.and_then(|_| {
                    first_body(
                        &root,
                        nested,
                        &["thread_id", "threadId", "metadata.thread_id"],
                    )
                })
            });
        if let Some(id) = sid.or(tid) {
            let parent_thread = header(input.headers, &["x-codex-parent-thread-id"])
                .or_else(|| candidate(&turn_meta, "parent_thread_id"));
            let fork = first_body(
                &turn_meta,
                &Value::Null,
                &["forked_from_thread_id", "forked_from_id"],
            )
            .or_else(|| {
                first_body(
                    &root,
                    nested,
                    &[
                        "forked_from_thread_id",
                        "forked_from_id",
                        "metadata.forked_from_thread_id",
                        "metadata.forked_from_id",
                        "extra_body.forked_from_thread_id",
                        "extra_body.forked_from_id",
                    ],
                )
            });
            let agent = candidate(&turn_meta, "agent_name")
                .map(|s| {
                    s.trim_start_matches("/root/")
                        .trim_start_matches('/')
                        .trim()
                })
                .filter(|s| !s.is_empty() && *s != "root" && *s != "main");
            let sub = header(input.headers, &["x-openai-subagent"])
                .is_some_and(|s| !s.eq_ignore_ascii_case("false") && s != "0")
                || candidate(&turn_meta, "subagent_kind") == Some("thread_spawn")
                || sid.zip(tid).is_some_and(|(s, t)| s != t)
                || parent_thread.is_some_and(|p| Some(p) != sid && Some(p) != tid);
            let (primary, pid) = if let Some(fork) = fork {
                let mut primary = tid.or(sid).unwrap().to_owned();
                if primary == fork {
                    if let Some(sid) = sid.filter(|s| *s != fork) {
                        primary = sid.to_owned();
                    }
                }
                info.is_fork = true;
                (primary, Some(fork.to_owned()))
            } else if sub {
                let mut primary = tid.or(sid).unwrap().to_owned();
                if let Some(agent) = agent
                    && let Some(sid) = sid
                {
                    primary = format!("{sid}:agent:{agent}");
                }
                let pid = parent_thread
                    .or(sid)
                    .filter(|p| *p != primary)
                    .or(parent.filter(|p| *p != primary))
                    .map(str::to_owned);
                info.is_subagent = true;
                info.agent_name = Arc::from(agent.unwrap_or("subagent"));
                (primary, pid)
            } else {
                let pid = parent_thread
                    .or(parent)
                    .filter(|p| *p != id)
                    .map(str::to_owned);
                info.is_subagent = pid.is_some();
                if info.is_subagent {
                    info.agent_name = Arc::from("subagent");
                }
                (id.to_owned(), pid)
            };
            info.parent_session_id = pid.map(|p| bound_session_identity(&format!("codex:{p}")));
            selected = Some((format!("codex:{primary}"), "codex".into()));
        }
    }
    if selected.is_none() {
        const HEADERS: &[(&[&str], &str, &str, &[&str])] = &[
            (
                &["x-http-session-id"],
                "agy",
                "agy",
                &["x-parent-session-id", "x-parent-id"],
            ),
            (
                &["x-session-id"],
                "header",
                "generic",
                &["x-parent-session-id", "x-parent-id"],
            ),
            (
                &["x-session-affinity"],
                "affinity",
                "opencode",
                &[
                    "x-parent-session-affinity",
                    "x-parent-session-id",
                    "x-parent-id",
                ],
            ),
            (
                &["x-slot-session-id"],
                "slot",
                "pi",
                &[
                    "x-parent-slot-session-id",
                    "x-parent-session-id",
                    "x-parent-id",
                ],
            ),
            (
                &["x-task-id", "x-task_id"],
                "task",
                "task",
                &["x-parent-task-id", "x-parent-session-id", "x-parent-id"],
            ),
            (
                &["x-conversation-id"],
                "conv",
                "conv",
                &["x-parent-conversation-id", "x-parent-id"],
            ),
            (
                &["x-thread-id"],
                "thread",
                "openai-thread",
                &["x-parent-thread-id", "x-parent-id"],
            ),
            (
                &["x-client-request-id"],
                "clientreq",
                "generic",
                &["x-parent-session-id", "x-parent-id"],
            ),
        ];
        for (names, prefix, client, parents) in HEADERS {
            if let Some(id) = header(input.headers, names) {
                let mut sid = format!("{prefix}:{}", segment(id));
                let explicit_parent = header(input.headers, parents).filter(|p| *p != id);
                let mut pid = explicit_parent
                    .or(parent.filter(|p| *p != id))
                    .map(|p| format!("{prefix}:{}", segment(p)));
                if explicit_parent.is_none()
                    && let Some(agent) = generic_agent
                {
                    sid.push_str(&format!(":agent:{}", segment(agent)));
                    pid = Some(if let Some(pa) = parent_agent.filter(|p| *p != agent) {
                        format!("{prefix}:{}:agent:{}", segment(id), segment(pa))
                    } else {
                        pid.unwrap_or_else(|| format!("{prefix}:{}", segment(id)))
                    });
                    info.agent_name = Arc::from(agent);
                }
                info.is_subagent = pid.is_some();
                if info.is_subagent && info.agent_name.as_ref() == "main" {
                    info.agent_name = Arc::from("subagent");
                }
                info.parent_session_id = pid.map(|p| bound_session_identity(&p));
                selected = Some((sid, (*client).into()));
                break;
            }
        }
    }
    if selected.is_none() {
        const BODIES: &[(&[&str], &str, &str)] = &[
            (
                &["cachedContent", "cached_content"],
                "geminicache",
                "gemini",
            ),
            (
                &["thread_id", "threadId", "metadata.thread_id"],
                "thread",
                "openai-thread",
            ),
            (
                &[
                    "labels.cascade_id",
                    "session_id",
                    "sessionId",
                    "sessionID",
                    "child_session_id",
                    "childSessionId",
                    "metadata.session_id",
                    "metadata.sessionId",
                    "metadata.sessionID",
                    "metadata.child_session_id",
                    "extra_body.session_id",
                    "extra_body.sessionId",
                    "extra_body.sessionID",
                ],
                "session",
                "generic",
            ),
            (
                &[
                    "task_id",
                    "taskId",
                    "taskID",
                    "action_id",
                    "actionId",
                    "actionID",
                    "metadata.task_id",
                    "metadata.taskId",
                    "metadata.taskID",
                    "metadata.action_id",
                    "metadata.actionId",
                    "metadata.actionID",
                    "extra_body.task_id",
                    "extra_body.taskId",
                    "extra_body.taskID",
                ],
                "task",
                "task",
            ),
            (&["prompt_cache_key", "promptCacheKey"], "pck", "generic"),
            (&["conversation.id", "conversation"], "conv", "conv"),
            (&["metadata.user_id"], "user", "generic"),
            (
                &[
                    "conversation_id",
                    "conversationId",
                    "chat_id",
                    "chatId",
                    "metadata.conversation_id",
                    "extra_body.conversation_id",
                ],
                "conv",
                "conv",
            ),
        ];
        for (paths, prefix, client) in BODIES {
            if let Some(id) = first_body(&root, nested, paths) {
                let mut sid = format!(
                    "{prefix}:{}",
                    if matches!(*prefix, "pck" | "user" | "geminicache") {
                        id.to_owned()
                    } else {
                        segment(id)
                    }
                );
                let mut pid = parent
                    .filter(|p| *p != id)
                    .map(|p| format!("{prefix}:{}", segment(p)));
                if *prefix == "session"
                    && let Some(agent) = generic_agent
                {
                    sid.push_str(&format!(":agent:{}", segment(agent)));
                    pid = Some(pid.unwrap_or_else(|| format!("session:{}", segment(id))));
                    info.agent_name = Arc::from(agent);
                    info.is_subagent = true;
                } else if pid.is_some() {
                    info.is_fork = body_fork;
                    info.is_subagent = !body_fork;
                    if info.is_subagent {
                        info.agent_name = Arc::from("subagent");
                    }
                }
                if *prefix == "pck" && pid.is_none() {
                    info.fallback_session_id =
                        first_body(&root, nested, &["conversation.id", "conversation"])
                            .map(|id| bound_session_identity(&format!("conv:{id}")));
                }
                info.parent_session_id = pid.map(|p| bound_session_identity(&p));
                selected = Some((sid, (*client).into()));
                break;
            }
        }
    }
    if selected.is_none() {
        if let Some(id) = input
            .metadata
            .get("execution_session_id")
            .and_then(Value::as_str)
            .and_then(normalize_explicit_id)
        {
            selected = Some((format!("execution:{id}"), "generic".into()));
        }
    }
    if let Some((id, client)) = selected {
        info.session_id = Some(bound_session_identity(&id));
        info.client_type = Arc::from(client);
        info.explicit = true;
        if let Some(cascade) = cascade {
            let canonical = format!("session:{}", segment(cascade));
            if id == canonical {
                if let Some(sid) =
                    first_body(&root, nested, &["session_id", "sessionId", "sessionID"])
                    && (sid == fnv_alias(cascade) || sid == fnv_alias(&cascade.replace(':', "-")))
                {
                    info.aliases
                        .push(bound_session_identity(&format!("session:{}", segment(sid))));
                }
            } else {
                info.aliases.push(bound_session_identity(&canonical));
                if let Some((prefix, _)) = id.split_once(':').filter(|(p, _)| *p != "session") {
                    info.aliases.push(bound_session_identity(&format!(
                        "{prefix}:{}",
                        segment(cascade)
                    )));
                }
            }
        }
    } else {
        info.turns = super::lcp::canonical_turns(input.format, &root);
        for key in [
            "canonical_session_id",
            "lcp_affinity_session_id",
            "derived_session_id",
        ] {
            if let Some(id) = input
                .metadata
                .get(key)
                .and_then(Value::as_str)
                .and_then(normalize_explicit_id)
            {
                info.session_id = Some(if key == "derived_session_id" {
                    bound_session_identity(&format!("derived:{id}"))
                } else {
                    bound_session_identity(id)
                });
                info.authoritative_metadata = key != "derived_session_id";
                break;
            }
        }
        if info.session_id.is_none()
            && let Some(id) =
                super::identity::derive_session_id(input.format, &root, &info.caller_scope)
        {
            info.session_id = Some(bound_session_identity(&format!("derived:{id}")));
        }
    }
    if info.parent_session_id == info.session_id {
        info.parent_session_id = None;
    }
    info.aliases.retain(|alias| {
        Some(alias) != info.session_id.as_ref() && Some(alias) != info.parent_session_id.as_ref()
    });
    info.aliases
        .truncate(super::affinity::MAX_STABLE_SESSION_ALIASES);
    info
}
pub fn verified_antigravity_alias(canonical: &str, candidate: &str) -> bool {
    let Some(cascade) = canonical.strip_prefix("session:") else {
        return false;
    };
    let Some(candidate) = candidate.strip_prefix("session:") else {
        return false;
    };
    if cascade.is_empty()
        || candidate.is_empty()
        || cascade.contains(":agent:")
        || candidate.contains(":agent:")
    {
        return false;
    }
    let cascade = cascade
        .replace(":agent~;", ":agent:")
        .replace(":agent~~", ":agent~");
    candidate == fnv_alias(&cascade)
        || (cascade.contains(':') && candidate == fnv_alias(&cascade.replace(':', "-")))
}
fn fnv_alias(value: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as i64).to_string()
}

fn first_wins_json(data: &[u8]) -> Option<Value> {
    use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
    struct First(Value);
    impl<'de> Deserialize<'de> for First {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = First;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("JSON")
                }
                fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<First, E> {
                    Ok(First(Value::String(v.into())))
                }
                fn visit_string<E: serde::de::Error>(self, v: String) -> Result<First, E> {
                    Ok(First(Value::String(v)))
                }
                fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<First, E> {
                    Ok(First(Value::Bool(v)))
                }
                fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<First, E> {
                    Ok(First(v.into()))
                }
                fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<First, E> {
                    Ok(First(v.into()))
                }
                fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<First, E> {
                    Ok(First(
                        serde_json::Number::from_f64(v)
                            .map(Value::Number)
                            .unwrap_or(Value::Null),
                    ))
                }
                fn visit_unit<E: serde::de::Error>(self) -> Result<First, E> {
                    Ok(First(Value::Null))
                }
                fn visit_none<E: serde::de::Error>(self) -> Result<First, E> {
                    Ok(First(Value::Null))
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<First, A::Error> {
                    let mut values = Vec::new();
                    while let Some(First(value)) = seq.next_element()? {
                        values.push(value);
                    }
                    Ok(First(Value::Array(values)))
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<First, A::Error> {
                    let mut values = serde_json::Map::new();
                    while let Some(key) = map.next_key::<String>()? {
                        let First(value) = map.next_value()?;
                        values.entry(key).or_insert(value);
                    }
                    if values.len() == 1 {
                        if let Some(raw) = values
                            .get("$serde_json::private::Number")
                            .and_then(Value::as_str)
                        {
                            if let Ok(number) = raw.parse::<serde_json::Number>() {
                                return Ok(First(Value::Number(number)));
                            }
                        }
                    }
                    Ok(First(Value::Object(values)))
                }
            }
            deserializer.deserialize_any(V)
        }
    }
    serde_json::from_slice::<First>(data).ok().map(|v| v.0)
}
