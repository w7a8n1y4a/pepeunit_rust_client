use std::{io::ErrorKind, path::Path, sync::Arc};

use arc_swap::ArcSwap;
use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use serde::Deserialize;
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{Error, Result, file_manager};

#[derive(Clone, Deserialize)]
#[serde(default, rename_all = "SCREAMING_SNAKE_CASE")]
pub struct Settings {
    pub pu_domain: String,
    pub pu_http_type: String,
    pub pu_app_prefix: String,
    pub pu_api_actual_prefix: String,
    pub pu_mqtt_host: String,
    pub pu_mqtt_port: u16,
    pub pu_mqtt_ping_interval: u16,
    pub pu_mqtt_keepalive: u16,
    pub pu_auth_token: String,
    pub pu_secret_key: String,
    pub pu_encrypt_key: String,
    pub pu_state_send_interval: u64,
    pub pu_min_log_level: String,
    pub pu_max_log_length: usize,
    pub pu_commit_version: String,
    #[serde(flatten)]
    pub custom: Map<String, Value>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            pu_domain: String::new(),
            pu_http_type: "https".into(),
            pu_app_prefix: "/pepeunit".into(),
            pu_api_actual_prefix: "/api/v1".into(),
            pu_mqtt_host: String::new(),
            pu_mqtt_port: 1883,
            pu_mqtt_ping_interval: 20,
            pu_mqtt_keepalive: 60,
            pu_auth_token: String::new(),
            pu_secret_key: String::new(),
            pu_encrypt_key: String::new(),
            pu_state_send_interval: 60,
            pu_min_log_level: "Debug".into(),
            pu_max_log_length: 64,
            pu_commit_version: String::new(),
            custom: Map::new(),
        }
    }
}

impl Settings {
    pub fn from_env(content: &str) -> Result<Self> {
        Self::from_values(file_manager::parse_env(content)?)
    }

    pub fn load_from_file(path: impl AsRef<Path>) -> Result<Self> {
        match file_manager::read_env(path) {
            Ok(values) => Self::from_values(values),
            Err(Error::Io(error)) if error.kind() == ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error),
        }
    }

    pub fn unit_uuid(&self) -> Result<Uuid> {
        #[derive(Deserialize)]
        struct UnitClaims {
            uuid: Uuid,
        }

        let mut parts = self.pu_auth_token.split('.');
        let (Some(_), Some(payload), Some(_), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::UnitToken);
        };
        let decoded = URL_SAFE_NO_PAD
            .decode(payload)
            .or_else(|_| URL_SAFE.decode(payload))
            .map_err(|_| Error::UnitToken)?;
        serde_json::from_slice::<UnitClaims>(&decoded)
            .map(|claims| claims.uuid)
            .map_err(|_| Error::UnitToken)
    }

    pub fn base_url(&self) -> String {
        format!(
            "{}://{}{}{}",
            self.pu_http_type, self.pu_domain, self.pu_app_prefix, self.pu_api_actual_prefix
        )
    }

    pub fn get(&self, name: &str) -> Option<&Value> {
        self.custom.get(name)
    }

    pub(crate) fn from_values(values: Map<String, Value>) -> Result<Self> {
        serde_json::from_value(Value::Object(values)).map_err(Error::Settings)
    }
}

#[derive(Clone)]
pub struct SettingsHandle(Arc<ArcSwap<Settings>>);

impl SettingsHandle {
    pub fn new(settings: Settings) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(settings)))
    }

    pub fn current(&self) -> Arc<Settings> {
        self.0.load_full()
    }

    pub fn replace(&self, settings: Settings) {
        self.0.store(Arc::new(settings));
    }
}
