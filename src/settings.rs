use std::{io::ErrorKind, path::Path, sync::Arc};

use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{Error, Result, file_manager};

#[derive(Clone, Deserialize)]
#[serde(default, rename_all = "SCREAMING_SNAKE_CASE")]
pub struct Settings {
    pub pu_domain: String,
    pub pu_http_type: String,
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
    pub pu_tag_version: String,
    #[serde(flatten)]
    pub custom: Map<String, Value>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            pu_domain: String::new(),
            pu_http_type: "https".into(),
            pu_mqtt_host: String::new(),
            pu_mqtt_port: 1883,
            pu_mqtt_ping_interval: 20,
            pu_mqtt_keepalive: 60,
            pu_auth_token: String::new(),
            pu_secret_key: String::new(),
            pu_encrypt_key: String::new(),
            pu_state_send_interval: 60,
            pu_min_log_level: "Info".into(),
            pu_max_log_length: 64,
            pu_tag_version: String::new(),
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
            #[serde(rename = "type")]
            kind: String,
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
            .ok()
            .filter(|claims| claims.kind == "Unit")
            .map(|claims| claims.uuid)
            .ok_or(Error::UnitToken)
    }

    pub fn base_url(&self) -> String {
        format!("{}://{}/api/v1", self.pu_http_type, self.pu_domain)
    }

    pub fn get(&self, name: &str) -> Option<&Value> {
        self.custom.get(name)
    }

    pub(crate) fn from_values(values: Map<String, Value>) -> Result<Self> {
        let settings: Self =
            serde_json::from_value(Value::Object(values)).map_err(Error::Settings)?;
        if !matches!(settings.pu_http_type.as_str(), "http" | "https")
            || settings.pu_mqtt_port == 0
            || !(1..=600).contains(&settings.pu_mqtt_ping_interval)
            || !(1..=600).contains(&settings.pu_mqtt_keepalive)
            || !(1..=600).contains(&settings.pu_state_send_interval)
            || settings.pu_max_log_length > i32::MAX as usize
            || !matches!(
                settings.pu_min_log_level.as_str(),
                "Debug" | "Info" | "Warning" | "Error" | "Critical"
            )
        {
            return Err(Error::Environment {
                line: 0,
                reason: "reserved setting outside the Unit contract",
            });
        }
        Ok(settings)
    }

    pub(crate) fn same_connection(&self, other: &Self) -> bool {
        self.pu_domain == other.pu_domain
            && self.pu_http_type == other.pu_http_type
            && self.pu_mqtt_host == other.pu_mqtt_host
            && self.pu_mqtt_port == other.pu_mqtt_port
            && self.pu_mqtt_keepalive == other.pu_mqtt_keepalive
            && self.pu_mqtt_ping_interval == other.pu_mqtt_ping_interval
            && self.pu_auth_token == other.pu_auth_token
    }
}

#[derive(Clone)]
pub struct SettingsHandle(watch::Sender<Arc<Settings>>);

impl SettingsHandle {
    pub fn new(settings: Settings) -> Self {
        Self(watch::Sender::new(Arc::new(settings)))
    }

    pub fn current(&self) -> Arc<Settings> {
        self.0.borrow().clone()
    }

    pub fn replace(&self, settings: Settings) {
        self.0.send_replace(Arc::new(settings));
    }

    /// Watches applied device settings so injected transports can react to changes.
    pub fn subscribe(&self) -> watch::Receiver<Arc<Settings>> {
        self.0.subscribe()
    }
}
