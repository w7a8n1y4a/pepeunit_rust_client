use std::{
    collections::{BTreeSet, VecDeque},
    future::Future,
    io::{Write, stdout},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, time::Instant};

use crate::{Result, SettingsHandle, file_manager};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum LogLevel {
    Debug,
    #[default]
    Info,
    Warning,
    Error,
    Critical,
}

impl LogLevel {
    fn from_setting(value: &str) -> Self {
        match value {
            "Debug" => Self::Debug,
            "Warning" => Self::Warning,
            "Error" => Self::Error,
            "Critical" => Self::Critical,
            _ => Self::Info,
        }
    }

    fn console_name(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warning => "WARNING",
            Self::Error => "ERROR",
            Self::Critical => "CRITICAL",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LogEntry {
    pub level: LogLevel,
    pub text: String,
    #[serde(default = "unknown_datetime", skip_serializing_if = "clock_unset")]
    pub create_datetime: DateTime<Utc>,
}

#[derive(Deserialize, Serialize)]
struct JournalRecord {
    #[serde(flatten)]
    entry: LogEntry,
    #[serde(default, rename = "_sequence")]
    sequence: Option<u64>,
}

#[derive(Default)]
struct Journal {
    sequence: Option<u64>,
    pending: BTreeSet<u64>,
}

pub(crate) type LogPublisher =
    Arc<dyn Fn(Bytes) -> Pin<Box<dyn Future<Output = Result<bool>> + Send>> + Send + Sync>;

#[derive(Clone)]
pub struct Logger(Arc<LogFile>);

struct LogFile {
    path: PathBuf,
    settings: SettingsHandle,
    console: bool,
    started_at: Instant,
    journal: Arc<Mutex<Journal>>,
    delivery: Mutex<()>,
    publish: Option<LogPublisher>,
}

impl Logger {
    const TEXT_BYTES: usize = 4096;

    pub fn new(path: impl Into<PathBuf>, settings: SettingsHandle, console: bool) -> Self {
        Self::with_publisher(path.into(), settings, console, Instant::now(), None)
    }

    pub(crate) fn with_publisher(
        path: PathBuf,
        settings: SettingsHandle,
        console: bool,
        started_at: Instant,
        publish: Option<LogPublisher>,
    ) -> Self {
        Self(Arc::new(LogFile {
            path,
            settings,
            console,
            started_at,
            journal: Arc::new(Mutex::new(Journal::default())),
            delivery: Mutex::new(()),
            publish,
        }))
    }

    pub fn path(&self) -> &Path {
        &self.0.path
    }

    pub async fn log(
        &self,
        level: LogLevel,
        message: impl Into<String>,
        file_only: bool,
    ) -> Result<()> {
        self.log_component(level, "unit", message, file_only).await
    }

    pub(crate) fn enabled(&self, level: LogLevel) -> bool {
        level >= LogLevel::from_setting(&self.0.settings.current().pu_min_log_level)
    }

    pub(crate) async fn log_component(
        &self,
        level: LogLevel,
        component: &'static str,
        message: impl Into<String>,
        file_only: bool,
    ) -> Result<()> {
        let settings = self.0.settings.current();
        if level < LogLevel::from_setting(&settings.pu_min_log_level) {
            return Ok(());
        }
        let message = message.into().replace(
            |character: char| {
                character.is_control() || matches!(character, '\u{2028}' | '\u{2029}')
            },
            " ",
        );
        let uptime = self.0.started_at.elapsed().as_millis();
        let entry = LogEntry {
            level,
            text: bounded_text(format!("{component}: {message}")),
            create_datetime: Utc::now(),
        };
        let publish = self.0.publish.as_ref().filter(|_| !file_only);
        let _delivery = if publish.is_some() {
            Some(self.0.delivery.lock().await)
        } else {
            None
        };
        let log = self.clone();
        let mut journal = self.0.journal.clone().lock_owned().await;
        let (entry, stored) = tokio::task::spawn_blocking(move || {
            if log.0.console {
                let _ = writeln!(stdout().lock(), "{}", console_line(uptime, &entry));
            }
            let result = if settings.pu_max_log_length == 0 {
                journal.pending.clear();
                Ok(None)
            } else {
                append_record(&mut journal, log.path(), &entry, settings.pu_max_log_length)
                    .map(Some)
            };
            (entry, result)
        })
        .await?;

        if let Some(publish) = publish
            && publish(serde_json::to_vec(&[entry])?.into())
                .await
                .unwrap_or(false)
            && let Ok(Some(sequence)) = stored
        {
            self.0.journal.lock().await.pending.remove(&sequence);
        }
        stored.map(|_| ())
    }

    pub async fn debug(&self, message: impl Into<String>) -> Result<()> {
        self.log(LogLevel::Debug, message, false).await
    }

    pub async fn info(&self, message: impl Into<String>) -> Result<()> {
        self.log(LogLevel::Info, message, false).await
    }

    pub async fn warning(&self, message: impl Into<String>) -> Result<()> {
        self.log(LogLevel::Warning, message, false).await
    }

    pub async fn error(&self, message: impl Into<String>) -> Result<()> {
        self.log(LogLevel::Error, message, false).await
    }

    pub async fn critical(&self, message: impl Into<String>) -> Result<()> {
        self.log(LogLevel::Critical, message, false).await
    }

    pub fn iter_log(&self) -> Result<impl Iterator<Item = LogEntry>> {
        file_manager::iter_ndjson(self.path())
    }

    pub async fn get_full_log(&self) -> Result<Vec<LogEntry>> {
        Ok(self
            .records(false)
            .await?
            .into_iter()
            .map(|record| record.entry)
            .collect())
    }

    async fn records(&self, pending_only: bool) -> Result<Vec<JournalRecord>> {
        let log = self.clone();
        let journal = self.0.journal.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let limit = log.0.settings.current().pu_max_log_length;
            if limit == 0 {
                return Ok(Vec::new());
            }
            let mut entries = VecDeque::new();
            for mut record in file_manager::iter_ndjson::<JournalRecord>(log.path())? {
                record.entry.text = bounded_text(record.entry.text);
                entries.push_back(record);
                if entries.len() > limit {
                    entries.pop_front();
                }
            }
            if pending_only {
                entries.retain(|record| {
                    record
                        .sequence
                        .is_some_and(|id| journal.pending.contains(&id))
                });
            }
            Ok(entries.into())
        })
        .await?
    }

    pub(crate) async fn publish_history(&self) -> Result<()> {
        self.replay(false).await
    }

    pub(crate) async fn publish_pending(&self) -> Result<()> {
        self.replay(true).await
    }

    async fn replay(&self, pending_only: bool) -> Result<()> {
        if let Some(publish) = &self.0.publish {
            let _delivery = self.0.delivery.lock().await;
            for batch in self.records(pending_only).await?.chunks(16) {
                let entries: Vec<_> = batch.iter().map(|record| &record.entry).collect();
                if !publish(serde_json::to_vec(&entries)?.into()).await? {
                    break;
                }
                let mut journal = self.0.journal.lock().await;
                for sequence in batch.iter().filter_map(|record| record.sequence) {
                    journal.pending.remove(&sequence);
                }
            }
        }
        Ok(())
    }

    pub async fn reset_log(&self) -> Result<()> {
        let log = self.clone();
        let mut journal = self.0.journal.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            file_manager::write_atomic(log.path(), &[])?;
            journal.pending.clear();
            Ok(())
        })
        .await?
    }
}

fn append_record(
    journal: &mut Journal,
    path: &Path,
    entry: &LogEntry,
    limit: usize,
) -> Result<u64> {
    let previous = match journal.sequence {
        Some(sequence) => sequence,
        None => file_manager::iter_ndjson::<JournalRecord>(path)?
            .filter_map(|record| record.sequence)
            .max()
            .unwrap_or(0),
    };
    let sequence = previous
        .checked_add(1)
        .ok_or_else(|| std::io::Error::other("Log sequence exhausted"))?;
    journal.sequence = Some(sequence);
    file_manager::append_ndjson_with_limit(
        path,
        &JournalRecord {
            entry: entry.clone(),
            sequence: Some(sequence),
        },
        limit,
    )?;
    journal.pending.insert(sequence);
    while journal.pending.len() > limit {
        journal.pending.pop_first();
    }
    Ok(sequence)
}

fn unknown_datetime() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH
}

fn clock_unset(time: &DateTime<Utc>) -> bool {
    time.timestamp() < 1_577_836_800
}

fn console_line(uptime: u128, entry: &LogEntry) -> String {
    format!("{uptime} ms {} {}", entry.level.console_name(), entry.text)
}

fn bounded_text(mut text: String) -> String {
    let mut end = text.len().min(Logger::TEXT_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_and_mqtt_log_formats_preserve_their_own_level_and_time() {
        let entry = LogEntry {
            level: LogLevel::Info,
            text: "mqtt: connected".into(),
            create_datetime: unknown_datetime(),
        };
        assert_eq!(console_line(1234, &entry), "1234 ms INFO mqtt: connected");
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"level":"Info","text":"mqtt: connected"})
        );
        assert_eq!(serde_json::from_value::<LogEntry>(json).unwrap(), entry);
    }

    #[tokio::test]
    async fn automatic_replay_drains_pending_entries_and_log_sync_retains_history() {
        let folder = tempfile::tempdir().unwrap();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let capture = sent.clone();
        let publisher: LogPublisher = Arc::new(move |data| {
            let capture = capture.clone();
            Box::pin(async move {
                capture
                    .lock()
                    .await
                    .push(serde_json::from_slice::<Vec<LogEntry>>(&data)?);
                Ok(true)
            })
        });
        let logger = Logger::with_publisher(
            folder.path().join("log.ndjson"),
            SettingsHandle::new(crate::Settings::default()),
            false,
            Instant::now(),
            Some(publisher),
        );
        logger.info("sent live").await.unwrap();
        logger
            .log(LogLevel::Error, "while offline", true)
            .await
            .unwrap();
        logger.publish_pending().await.unwrap();
        logger.publish_pending().await.unwrap();
        logger.publish_history().await.unwrap();
        let entries = sent.lock().await;
        let batches: Vec<Vec<_>> = entries
            .iter()
            .map(|batch| batch.iter().map(|entry| entry.text.as_str()).collect())
            .collect();
        assert_eq!(
            batches,
            [
                vec!["unit: sent live"],
                vec!["unit: while offline"],
                vec!["unit: sent live", "unit: while offline"],
            ]
        );
    }
}
