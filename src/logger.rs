use std::{
    future::Future,
    io::{Write, stdout},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{Result, SettingsHandle, file_manager};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum LogLevel {
    #[default]
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

impl LogLevel {
    fn from_setting(value: &str) -> Self {
        match value {
            "Info" => Self::Info,
            "Warning" => Self::Warning,
            "Error" => Self::Error,
            "Critical" => Self::Critical,
            _ => Self::Debug,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LogEntry {
    pub level: LogLevel,
    pub text: String,
    pub create_datetime: DateTime<Utc>,
}

pub(crate) type LogPublisher =
    Arc<dyn Fn(Bytes) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Clone)]
pub struct Logger(Arc<LogFile>);

struct LogFile {
    path: PathBuf,
    settings: SettingsHandle,
    console: bool,
    write: Arc<Mutex<()>>,
    publish: Option<LogPublisher>,
}

impl Logger {
    pub fn new(path: impl Into<PathBuf>, settings: SettingsHandle, console: bool) -> Self {
        Self::with_publisher(path.into(), settings, console, None)
    }

    pub(crate) fn with_publisher(
        path: PathBuf,
        settings: SettingsHandle,
        console: bool,
        publish: Option<LogPublisher>,
    ) -> Self {
        Self(Arc::new(LogFile {
            path,
            settings,
            console,
            write: Arc::new(Mutex::new(())),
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
        let settings = self.0.settings.current();
        if level < LogLevel::from_setting(&settings.pu_min_log_level) {
            return Ok(());
        }
        let entry = LogEntry {
            level,
            text: message.into(),
            create_datetime: Utc::now(),
        };
        let log = self.clone();
        let guard = self.0.write.clone().lock_owned().await;
        let (entry, stored) = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            if log.0.console
                && let Ok(line) = serde_json::to_string(&entry)
            {
                let _ = writeln!(stdout().lock(), "{line}");
            }
            let stored = file_manager::append_ndjson_with_limit(
                log.path(),
                &entry,
                settings.pu_max_log_length,
            );
            (entry, stored)
        })
        .await?;

        if !file_only && let Some(publish) = &self.0.publish {
            publish(serde_json::to_vec(&[entry])?.into()).await;
        }
        stored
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
        let log = self.clone();
        let guard = self.0.write.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            Ok(log.iter_log()?.collect())
        })
        .await?
    }

    pub async fn reset_log(&self) -> Result<()> {
        let log = self.clone();
        let guard = self.0.write.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            file_manager::write_atomic(log.path(), &[])
        })
        .await?
    }
}
