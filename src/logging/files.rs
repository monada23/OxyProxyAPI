use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Local, NaiveDateTime, TimeZone};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering as AtomicOrdering},
    time::{SystemTime, UNIX_EPOCH},
};
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

pub fn short_request_id(id: &str) -> &str {
    let id = id.trim();
    if id.len() <= 8 {
        return id;
    }
    let mut start = id.len() - 8;
    while !id.is_char_boundary(start) {
        start += 1;
    }
    &id[start..]
}
fn sanitize(path: &str) -> String {
    let mut result = String::new();
    for character in path.chars() {
        let character = if matches!(
            character,
            '/' | '\\' | ':' | '<' | '>' | '"' | '|' | '?' | '*'
        ) || character.is_whitespace()
        {
            '-'
        } else {
            character
        };
        result.push(character);
    }
    while result.contains("..") {
        result = result.replace("..", "-");
    }
    while result.contains("--") {
        result = result.replace("--", "-");
    }
    let result = result.trim_matches(['-', '.']);
    if result.is_empty() {
        "root".into()
    } else {
        result.into()
    }
}
pub(crate) fn filename(url: &str, id: &str, now: DateTime<Local>, error: bool) -> String {
    let path = url
        .split('?')
        .next()
        .unwrap_or(url)
        .strip_prefix('/')
        .unwrap_or(url.split('?').next().unwrap_or(url));
    let id = if id.is_empty() {
        (NEXT_ID.fetch_add(1, AtomicOrdering::Relaxed) + 1).to_string()
    } else {
        short_request_id(id).to_owned()
    };
    format!(
        "{}{}-{}-{id}.log",
        if error { "error-" } else { "" },
        sanitize(path),
        now.format("%Y-%m-%dT%H%M%S")
    )
}
fn safe_name(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0'])
}
pub(crate) fn create_unique(directory: &Path, name: &str) -> io::Result<(File, PathBuf)> {
    if !safe_name(name) || name.contains("..") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid log filename",
        ));
    }
    let base = name.strip_suffix(".log").unwrap_or(name);
    let (prefix, id) = base.rsplit_once('-').unwrap_or((base, ""));
    for sequence in 0..=1000 {
        let candidate = if sequence == 0 {
            name.to_owned()
        } else {
            format!("{prefix}_{sequence}-{id}.log")
        };
        let path = directory.join(candidate);
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o644);
        }
        match options.open(&path) {
            Ok(file) => return Ok((file, path)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("too many conflicting log files for {name}"),
    ))
}
#[derive(Debug, Serialize)]
pub struct ErrorLogFile {
    pub name: String,
    pub size: u64,
    pub modified: i64,
}
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct LogReadError {
    pub status: u16,
    pub message: String,
}
impl LogReadError {
    fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}
impl From<io::Error> for LogReadError {
    fn from(error: io::Error) -> Self {
        Self::new(500, error.to_string())
    }
}
#[derive(Debug, Serialize)]
pub struct LogRead {
    pub lines: Vec<String>,
    #[serde(rename = "line-count")]
    pub line_count: usize,
    #[serde(rename = "latest-timestamp")]
    pub latest_timestamp: i64,
    #[serde(rename = "next-cursor")]
    pub next_cursor: String,
    #[serde(rename = "cursor-reset", skip_serializing_if = "std::ops::Not::not")]
    pub cursor_reset: bool,
}
pub struct LogReader {
    directory: PathBuf,
    request_log: bool,
    logging_to_file: bool,
}
impl LogReader {
    pub fn new(directory: PathBuf, request_log: bool, logging_to_file: bool) -> Self {
        Self {
            directory,
            request_log,
            logging_to_file,
        }
    }
    pub fn error_logs(&self) -> Result<Vec<ErrorLogFile>, LogReadError> {
        if self.request_log {
            return Ok(Vec::new());
        }
        let entries = match fs::read_dir(&self.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(LogReadError::new(
                    500,
                    format!("failed to list request error logs: {error}"),
                ));
            }
        };
        let mut files = Vec::new();
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.starts_with("error-")
                || !name.ends_with(".log")
                || !entry.file_type()?.is_file()
            {
                continue;
            }
            let info = entry.metadata()?;
            files.push(ErrorLogFile {
                name,
                size: info.len(),
                modified: seconds(info.modified()?),
            });
        }
        files.sort_by_key(|file| std::cmp::Reverse(file.modified));
        Ok(files)
    }
    pub fn error_log(&self, name: &str) -> Result<PathBuf, LogReadError> {
        let name = name.trim();
        if !safe_name(name) {
            return Err(LogReadError::new(400, "invalid log file name"));
        }
        if !name.starts_with("error-") || !name.ends_with(".log") {
            return Err(LogReadError::new(404, "log file not found"));
        }
        self.download(name)
    }
    pub fn request_log(&self, id: &str) -> Result<PathBuf, LogReadError> {
        let id = id.trim();
        if id.is_empty() {
            return Err(LogReadError::new(400, "missing request ID"));
        }
        if id.contains(['/', '\\']) {
            return Err(LogReadError::new(400, "invalid request ID"));
        }
        let entries = fs::read_dir(&self.directory).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                LogReadError::new(404, "log directory not found")
            } else {
                error.into()
            }
        })?;
        let suffix = format!("-{}.log", short_request_id(id));
        let mut found: Option<(String, SystemTime)> = None;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(&suffix) || !entry.file_type()?.is_file() {
                continue;
            }
            let modified = entry.metadata()?.modified()?;
            if found
                .as_ref()
                .is_none_or(|(current, time)| newer(&name, modified, current, *time))
            {
                found = Some((name, modified));
            }
        }
        self.download(
            &found
                .ok_or_else(|| {
                    LogReadError::new(404, "log file not found for the given request ID")
                })?
                .0,
        )
    }
    fn download(&self, name: &str) -> Result<PathBuf, LogReadError> {
        if !safe_name(name) {
            return Err(LogReadError::new(400, "invalid log file path"));
        }
        let path = self.directory.join(name);
        let metadata = fs::symlink_metadata(&path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                LogReadError::new(404, "log file not found")
            } else {
                error.into()
            }
        })?;
        if !metadata.is_file() {
            return Err(LogReadError::new(400, "invalid log file"));
        }
        Ok(path)
    }
    pub fn delete_app_logs(&self) -> Result<usize, LogReadError> {
        self.require_file_logging()?;
        let entries = fs::read_dir(&self.directory).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                LogReadError::new(404, "log directory not found")
            } else {
                error.into()
            }
        })?;
        let mut removed = 0;
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == "main.log" {
                OpenOptions::new()
                    .write(true)
                    .open(entry.path())?
                    .set_len(0)?;
            } else if rotation_order(&name).is_some() {
                fs::remove_file(entry.path())?;
                removed += 1;
            }
        }
        Ok(removed)
    }
    fn require_file_logging(&self) -> Result<(), LogReadError> {
        if !self.logging_to_file {
            return Err(LogReadError::new(400, "logging to file disabled"));
        }
        if self.directory.as_os_str().is_empty() {
            return Err(LogReadError::new(500, "log directory not configured"));
        }
        Ok(())
    }
    pub fn read(&self, after: &str, limit: &str, cursor: &str) -> Result<LogRead, LogReadError> {
        self.require_file_logging()?;
        let cutoff = after.trim().parse::<i64>().unwrap_or(0).max(0);
        let mut result = LogRead {
            lines: Vec::new(),
            line_count: 0,
            latest_timestamp: cutoff,
            next_cursor: String::new(),
            cursor_reset: false,
        };
        let files = match self.collect() {
            Ok(files) => files,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if let Some(decoded) = Cursor::decode(cursor) {
                    result.latest_timestamp = cutoff.max(decoded.latest_timestamp);
                }
                result.cursor_reset = !cursor.trim().is_empty();
                return Ok(result);
            }
            Err(error) => return Err(error.into()),
        };
        let limit = if limit.trim().is_empty() {
            0
        } else {
            let value: usize = limit
                .trim()
                .parse()
                .map_err(|_| LogReadError::new(400, "invalid limit: must be a positive integer"))?;
            if value == 0 {
                return Err(LogReadError::new(
                    400,
                    "invalid limit: must be greater than zero",
                ));
            }
            value
        };
        if !cursor.trim().is_empty() {
            if let Some(decoded) = Cursor::decode(cursor) {
                result.latest_timestamp = decoded.latest_timestamp;
                if let Some(index) = locate(&files, &decoded)? {
                    let mut position = None;
                    for (i, path) in files.iter().enumerate().skip(index) {
                        let remaining = if limit == 0 {
                            0
                        } else {
                            limit.saturating_sub(result.lines.len())
                        };
                        if limit > 0 && remaining == 0 {
                            break;
                        }
                        let (lines, offset, latest) = match complete_lines(
                            path,
                            if i == index { decoded.offset } else { 0 },
                            None,
                            remaining,
                        ) {
                            Ok(read) => read,
                            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                                result.cursor_reset = true;
                                return tail(&files, limit, result).map_err(Into::into);
                            }
                            Err(error) => return Err(error.into()),
                        };
                        if !lines.is_empty() {
                            position = Some((path, offset));
                        }
                        result.lines.extend(lines);
                        result.latest_timestamp = result.latest_timestamp.max(latest);
                    }
                    result.next_cursor = match position {
                        Some((path, offset)) => {
                            Cursor::encode(path, offset, result.latest_timestamp)?
                        }
                        None => cursor.to_owned(),
                    };
                    result.line_count = result.lines.len();
                    return Ok(result);
                }
            }
            result.cursor_reset = true;
            return tail(&files, limit, result).map_err(Into::into);
        }
        if cutoff == 0 && limit > 0 {
            return tail(&files, limit, result).map_err(Into::into);
        }
        let mut lines = VecDeque::new();
        let mut include = false;
        for path in &files {
            let file = match File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let mut reader = BufReader::new(file);
            let mut line = Vec::new();
            loop {
                line.clear();
                if reader
                    .by_ref()
                    .take((8 << 20) + 1)
                    .read_until(b'\n', &mut line)?
                    == 0
                {
                    break;
                }
                if line.len() > 8 << 20 {
                    return Err(LogReadError::new(
                        500,
                        "failed to read log file: bufio.Scanner: token too long",
                    ));
                }
                let text = String::from_utf8_lossy(&line)
                    .trim_end_matches(['\r', '\n'])
                    .to_owned();
                result.line_count += 1;
                let timestamp = parse_timestamp(&text);
                result.latest_timestamp = result.latest_timestamp.max(timestamp);
                if timestamp > 0 {
                    include = cutoff == 0 || timestamp > cutoff;
                }
                if cutoff == 0 || include {
                    lines.push_back(text);
                    if limit > 0 && lines.len() > limit {
                        lines.pop_front();
                    }
                }
            }
        }
        result.lines = lines.into();
        result.next_cursor = latest_cursor(&files, result.latest_timestamp)?;
        Ok(result)
    }
    fn collect(&self) -> io::Result<Vec<PathBuf>> {
        let entries = fs::read_dir(&self.directory)?;
        let mut files = Vec::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == "main.log" {
                files.push((0, entry.path()));
            } else if let Some(order) = rotation_order(&name) {
                files.push((order, entry.path()));
            }
        }
        files.sort_by(|a, b| b.0.cmp(&a.0));
        Ok(files.into_iter().map(|(_, path)| path).collect())
    }
}
fn seconds(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
fn nanos(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}
fn metadata(name: &str) -> (String, Option<NaiveDateTime>, u64) {
    let base = name.strip_suffix(".log").unwrap_or(name);
    let before = base.rsplit_once('-').map_or(base, |(prefix, _)| prefix);
    let (before, sequence) = before
        .rsplit_once('_')
        .and_then(|(prefix, sequence)| sequence.parse().ok().map(|sequence| (prefix, sequence)))
        .unwrap_or((before, 0));
    if before.len() >= 17 && before.is_char_boundary(before.len() - 17) {
        let start = before.len() - 17;
        if let Ok(time) = NaiveDateTime::parse_from_str(&before[start..], "%Y-%m-%dT%H%M%S") {
            return (
                before[..start].trim_end_matches('-').into(),
                Some(time),
                sequence,
            );
        }
    }
    (before.into(), None, sequence)
}
fn newer(candidate: &str, time: SystemTime, current: &str, current_time: SystemTime) -> bool {
    match time.cmp(&current_time) {
        Ordering::Greater => return true,
        Ordering::Less => return false,
        Ordering::Equal => {}
    }
    let a = metadata(candidate);
    let b = metadata(current);
    if let (Some(at), Some(bt)) = (a.1, b.1) {
        if at != bt {
            return at > bt;
        }
        if a.0 == b.0 && a.2 != b.2 {
            return a.2 > b.2;
        }
    }
    candidate > current
}
pub(crate) fn cleanup_errors(directory: &Path, maximum: usize) -> io::Result<()> {
    if maximum == 0 {
        return Ok(());
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("error-") && name.ends_with(".log") && entry.file_type()?.is_file() {
            files.push((entry.metadata()?.modified()?, entry.path()));
        }
    }
    files.sort_by_key(|(time, _)| std::cmp::Reverse(*time));
    for (_, path) in files.into_iter().skip(maximum) {
        if let Err(error) = fs::remove_file(path) {
            tracing::warn!(%error, "failed to remove old error log");
        }
    }
    Ok(())
}
pub fn enforce_size_limit(
    directory: &Path,
    maximum_bytes: u64,
    protected: Option<&Path>,
) -> io::Result<usize> {
    if maximum_bytes == 0 {
        return Ok(0);
    }
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut total = 0u64;
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry
            .file_name()
            .to_string_lossy()
            .trim()
            .to_ascii_lowercase();
        if !(name.ends_with(".log") || name.ends_with(".log.gz")) || !entry.file_type()?.is_file() {
            continue;
        }
        let info = entry.metadata()?;
        total = total.saturating_add(info.len());
        files.push((info.modified()?, info.len(), entry.path()));
    }
    files.sort_by_key(|(time, _, _)| *time);
    let mut deleted = 0;
    for (_, size, path) in files {
        if total <= maximum_bytes {
            break;
        }
        if protected.is_some_and(|p| path == p || path == directory.join(p)) {
            continue;
        }
        if let Err(error) = fs::remove_file(&path) {
            tracing::warn!(%error, "failed to remove old log file");
            continue;
        }
        total = total.saturating_sub(size);
        deleted += 1;
    }
    Ok(deleted)
}
fn rotation_order(name: &str) -> Option<i64> {
    if let Some(suffix) = name.strip_prefix("main.log.") {
        return suffix.parse().ok();
    }
    let clean = name
        .strip_prefix("main-")?
        .strip_suffix(".gz")
        .unwrap_or(name.strip_prefix("main-")?);
    let clean = clean.strip_suffix(".log")?;
    let clean = clean.split('.').next()?;
    let time = NaiveDateTime::parse_from_str(clean, "%Y-%m-%dT%H-%M-%S").ok()?;
    Some(i64::MAX - Local.from_local_datetime(&time).earliest()?.timestamp())
}
fn parse_timestamp(line: &str) -> i64 {
    let line = line.strip_prefix('[').unwrap_or(line);
    line.get(..19)
        .and_then(|line| NaiveDateTime::parse_from_str(line, "%Y-%m-%d %H:%M:%S").ok())
        .and_then(|time| Local.from_local_datetime(&time).earliest())
        .map_or(0, |time| time.timestamp())
}
#[derive(Serialize, Deserialize)]
struct Cursor {
    #[serde(rename = "v")]
    version: u8,
    file: String,
    offset: u64,
    size: u64,
    #[serde(rename = "modTime")]
    mod_time: i64,
    #[serde(rename = "modTimeUnixNano", default)]
    mod_time_nanos: i64,
    #[serde(rename = "latestTimestamp")]
    latest_timestamp: i64,
    fingerprint: String,
}
impl Cursor {
    fn decode(raw: &str) -> Option<Self> {
        let bytes = URL_SAFE_NO_PAD
            .decode(raw.trim())
            .or_else(|_| URL_SAFE.decode(raw.trim()))
            .ok()?;
        let cursor: Self = serde_json::from_slice(&bytes).ok()?;
        if cursor.version != 1
            || !safe_name(&cursor.file)
            || cursor.file != "main.log" && rotation_order(&cursor.file).is_none()
            || cursor.offset > i64::MAX as u64
            || cursor.size > i64::MAX as u64
            || cursor.mod_time < 0
            || cursor.latest_timestamp < 0
            || cursor.fingerprint.trim().is_empty()
        {
            return None;
        }
        Some(cursor)
    }
    fn boundary(&self) -> u64 {
        if self.offset == 0 && self.size > 0 {
            self.size
        } else {
            self.offset
        }
    }
    fn nanos(&self) -> i64 {
        if self.mod_time_nanos > 0 {
            self.mod_time_nanos
        } else {
            self.mod_time.saturating_mul(1_000_000_000)
        }
    }
    fn matches(&self, path: &Path) -> io::Result<bool> {
        let info = match fs::metadata(path) {
            Ok(info) => info,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if info.len() < self.offset || info.len() < self.boundary() {
            return Ok(false);
        }
        match fingerprint(path, self.boundary()) {
            Ok(value) => Ok(value == self.fingerprint),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }
    fn encode(path: &Path, offset: u64, latest: i64) -> io::Result<String> {
        let info = fs::metadata(path)?;
        let cursor = Self {
            version: 1,
            file: path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            offset,
            size: info.len(),
            mod_time: seconds(info.modified()?),
            mod_time_nanos: nanos(info.modified()?),
            latest_timestamp: latest,
            fingerprint: fingerprint(
                path,
                if offset == 0 && info.len() > 0 {
                    info.len()
                } else {
                    offset
                },
            )?,
        };
        Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).map_err(io::Error::other)?))
    }
}
fn fingerprint(path: &Path, boundary: u64) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    hash.update(format!("log-cursor-v1:{boundary}:"));
    let length = boundary.min(4096) as usize;
    let mut buffer = [0; 4096];
    file.read_exact(&mut buffer[..length])?;
    hash.update(&buffer[..length]);
    let start = boundary - length as u64;
    hash.update(format!(":{start}:"));
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(&mut buffer[..length])?;
    hash.update(&buffer[..length]);
    Ok(URL_SAFE_NO_PAD.encode(&hash.finalize()[..12]))
}
fn locate(files: &[PathBuf], cursor: &Cursor) -> io::Result<Option<usize>> {
    let index = files.iter().position(|p| {
        p.file_name()
            .is_some_and(|name| name == cursor.file.as_str())
    });
    let empty = cursor.file == "main.log" && cursor.offset == 0 && cursor.size == 0;
    let changed = |path: &Path| -> bool {
        fs::metadata(path).is_ok_and(|info| {
            info.len() > 0
                && info
                    .modified()
                    .is_ok_and(|time| nanos(time) > cursor.nanos())
        })
    };
    if let Some(index) = index
        && cursor.matches(&files[index])?
    {
        let defer = empty
            && files
                .iter()
                .any(|p| p.file_name().is_some_and(|name| name != "main.log") && changed(p));
        let ambiguous = empty
            && fs::metadata(&files[index]).is_ok_and(|info| {
                (info.len() != cursor.size
                    || info
                        .modified()
                        .is_ok_and(|time| nanos(time) != cursor.nanos()))
                    && files.iter().enumerate().any(|(i, p)| {
                        i != index
                            && fs::metadata(p).is_ok_and(|info| info.len() > 0)
                            && !changed(p)
                    })
            });
        if !defer && !ambiguous {
            return Ok(Some(index));
        }
        if ambiguous && !defer {
            return Ok(None);
        }
    }
    if cursor.file != "main.log" {
        return Ok(None);
    }
    if empty {
        for (index, path) in files.iter().enumerate() {
            if path.file_name().is_some_and(|name| name != "main.log")
                && changed(path)
                && cursor.matches(path)?
            {
                return Ok(Some(index));
            }
        }
    } else {
        for (index, path) in files.iter().enumerate().rev() {
            if path.file_name().is_some_and(|name| name != "main.log") && cursor.matches(path)? {
                return Ok(Some(index));
            }
        }
    }
    Ok(None)
}
fn complete_lines(
    path: &Path,
    offset: u64,
    end: Option<u64>,
    limit: usize,
) -> io::Result<(Vec<String>, u64, i64)> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut reader =
        BufReader::new(file.take(end.map_or(u64::MAX, |end| end.saturating_sub(offset))));
    let mut lines = Vec::new();
    let mut line = Vec::new();
    let mut position = offset;
    let mut latest = 0;
    loop {
        line.clear();
        let count = reader
            .by_ref()
            .take((8 << 20) + 1)
            .read_until(b'\n', &mut line)?;
        if count == 0 {
            break;
        }
        if line.len() > 8 << 20 {
            return Err(io::Error::other("log line too long"));
        }
        if !line.ends_with(b"\n") {
            break;
        }
        position += count as u64;
        let text = String::from_utf8_lossy(&line)
            .trim_end_matches(['\r', '\n'])
            .to_owned();
        latest = latest.max(parse_timestamp(&text));
        lines.push(text);
        if limit > 0 && lines.len() >= limit {
            break;
        }
    }
    Ok((lines, position, latest))
}
fn boundary(path: &Path) -> io::Result<u64> {
    let mut file = File::open(path)?;
    let mut position = file.metadata()?.len();
    let mut buffer = [0; 32 * 1024];
    while position > 0 {
        let count = position.min(buffer.len() as u64) as usize;
        position -= count as u64;
        file.seek(SeekFrom::Start(position))?;
        file.read_exact(&mut buffer[..count])?;
        if let Some(index) = buffer[..count].iter().rposition(|b| *b == b'\n') {
            return Ok(position + index as u64 + 1);
        }
    }
    Ok(0)
}
fn latest_cursor(files: &[PathBuf], latest: i64) -> io::Result<String> {
    for path in files.iter().rev() {
        match boundary(path).and_then(|offset| Cursor::encode(path, offset, latest)) {
            Ok(cursor) => return Ok(cursor),
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(String::new())
}
fn tail(files: &[PathBuf], limit: usize, mut result: LogRead) -> io::Result<LogRead> {
    let mut collected = VecDeque::new();
    for path in files.iter().rev() {
        if limit > 0 && collected.len() >= limit {
            break;
        }
        let end = match boundary(path) {
            Ok(end) => end,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let remaining = limit.saturating_sub(collected.len());
        let mut start = 0;
        if limit > 0 {
            let mut file = match File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let mut position = end;
            let mut found = 0;
            let mut buffer = [0; 32 * 1024];
            'search: while position > 0 {
                let count = position.min(buffer.len() as u64) as usize;
                position -= count as u64;
                file.seek(SeekFrom::Start(position))?;
                file.read_exact(&mut buffer[..count])?;
                for i in (0..count).rev() {
                    if buffer[i] == b'\n' {
                        found += 1;
                        if found > remaining {
                            start = position + i as u64 + 1;
                            break 'search;
                        }
                    }
                }
            }
        }
        let (lines, _, latest) = match complete_lines(path, start, Some(end), remaining) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        result.latest_timestamp = result.latest_timestamp.max(latest);
        for line in lines.into_iter().rev() {
            collected.push_front(line);
        }
    }
    result.lines = collected.into();
    result.line_count = result.lines.len();
    result.next_cursor = latest_cursor(files, result.latest_timestamp)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn missing_log_directory_preserves_latest_timestamp_watermark() {
        let directory = tempfile::tempdir().unwrap();
        let logs = directory.path().join("logs");
        fs::create_dir(&logs).unwrap();
        let path = logs.join("main.log");
        fs::write(&path, "").unwrap();
        let cursor = Cursor::encode(&path, 0, 100).unwrap();
        let reader = LogReader::new(logs.clone(), false, true);

        let present = reader.read("150", "", &cursor).unwrap();
        assert_eq!(present.latest_timestamp, 100);
        assert_eq!(present.next_cursor, cursor);
        assert!(!present.cursor_reset);

        fs::remove_dir_all(&logs).unwrap();
        for (after, expected) in [("50", 100), ("100", 100), ("150", 150)] {
            let missing = reader.read(after, "", &cursor).unwrap();
            assert!(missing.lines.is_empty());
            assert_eq!(missing.line_count, 0);
            assert_eq!(missing.latest_timestamp, expected);
            assert!(missing.next_cursor.is_empty());
            assert!(missing.cursor_reset);
        }
    }

    #[test]
    fn missing_log_directory_precedes_limit_validation() {
        let directory = tempfile::tempdir().unwrap();
        let logs = directory.path().join("logs");
        let reader = LogReader::new(logs.clone(), false, true);

        let result = reader.read("150", "bad", "notbase64").unwrap();
        assert!(result.lines.is_empty());
        assert_eq!(result.line_count, 0);
        assert_eq!(result.latest_timestamp, 150);
        assert!(result.next_cursor.is_empty());
        assert!(result.cursor_reset);
    }

    #[test]
    fn tail_ignores_oversized_incomplete_suffix() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("main.log");
        let reader = LogReader::new(directory.path().into(), false, true);

        for prefix in ["ok\n", ""] {
            let mut file = File::create(&path).unwrap();
            file.write_all(prefix.as_bytes()).unwrap();
            file.set_len(prefix.len() as u64 + (8 << 20) + 1).unwrap();
            drop(file);

            for (limit, cursor) in [("2", ""), ("", "notbase64")] {
                let result = reader.read("", limit, cursor).unwrap();
                let expected: Vec<_> = prefix.lines().collect();
                assert_eq!(result.lines, expected);
                assert_eq!(result.line_count, expected.len());
                assert_eq!(result.latest_timestamp, 0);
                assert_eq!(result.cursor_reset, !cursor.is_empty());
                let next = Cursor::decode(&result.next_cursor).unwrap();
                assert_eq!(next.offset, prefix.len() as u64);
            }
        }
    }
}
