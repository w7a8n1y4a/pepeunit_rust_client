use std::{io, str::Utf8Error};

use thiserror::Error;

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    #[error("I/O: {0}")]
    Io(#[from] io::Error),
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("UTF-8: {0}")]
    Utf8(#[from] Utf8Error),
    #[error("HTTP: {0}")]
    Http(#[source] reqwest::Error),
    #[error("Unexpected HTTP status: {0}")]
    HttpStatus(reqwest::StatusCode),
    #[error("HTTP API {status} ({error_code:?}): {detail}")]
    HttpApi {
        status: reqwest::StatusCode,
        error_code: Option<u32>,
        detail: String,
    },
    #[error("HTTP response exceeds the configured file limit of {0} bytes")]
    HttpBodyLimit(usize),
    #[error("Invalid environment on line {line}: {reason}")]
    Environment { line: usize, reason: &'static str },
    #[error("Invalid device settings")]
    Settings(#[source] serde_json::Error),
    #[error("Invalid Unit JWT")]
    UnitToken,
    #[error("REST client is disabled")]
    RestDisabled,
    #[error("The configured REST transport does not implement {0}")]
    RestUnsupported(&'static str),
    #[error("MQTT client is disabled")]
    MqttDisabled,
    #[error("MQTT client is disconnected")]
    MqttDisconnected,
    #[error("MQTT {0} timed out")]
    MqttTimeout(&'static str),
    #[error("MQTT: {0}")]
    Mqtt(String),
    #[error("Invalid IO topics: {0}")]
    IoTopics(&'static str),
    #[error("IO topics YAML: {0}")]
    Yaml(#[from] yaml_rust2::ScanError),
    #[error("Invalid device command: {0}")]
    Command(&'static str),
    #[error("Firmware update: {0}")]
    Firmware(&'static str),
    #[error("AES-GCM: {0}")]
    Cipher(&'static str),
    #[error("Cryptography: {0}")]
    Crypto(#[from] openssl::error::ErrorStack),
    #[error("The main cycle is already running")]
    MainCycleRunning,
    #[error("The main cycle interval must be greater than zero")]
    CycleInterval,
    #[error("Background task: {0}")]
    Task(#[from] tokio::task::JoinError),
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
