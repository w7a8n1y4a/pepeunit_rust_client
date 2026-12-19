#![doc = include_str!("../README.md")]

mod cipher;
mod client;
mod command;
mod error;
pub mod file_manager;
mod io_topics;
mod logger;
mod mqtt;
mod rest;
mod settings;
mod system_state;

pub use cipher::AesGcmCipher;
pub use client::{ClientBuilder, PepeunitClient, RestartMode};
pub use command::{BaseInputTopic, BaseOutputTopic, UpdateCommand};
pub use error::{Error, Result};
pub use io_topics::{IoTopic, IoTopics};
pub use logger::{LogEntry, LogLevel, Logger};
pub use mqtt::{
    MqttInputHandler, MqttMessage, MqttOptions, MqttTls, MqttTopicRecovery, MqttTransport,
    PepeunitMqttClient, QoS,
};
pub use rest::{
    PageRequest, PepeunitRestClient, RestTransport, SelectedFirmware, Unit, UnitIo, UnitIoPage,
    UnitPage,
};
pub use settings::{Settings, SettingsHandle};
pub use system_state::{CpuState, MemoryState, NetworkState, SystemState, TimeState};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
