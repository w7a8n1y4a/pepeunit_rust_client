use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BaseInputTopic {
    Update,
    EnvUpdate,
    IoTopicsUpdate,
    LogSync,
    Reset,
}

impl BaseInputTopic {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Update => "update",
            Self::EnvUpdate => "env_update",
            Self::IoTopicsUpdate => "io_topics_update",
            Self::LogSync => "log_sync",
            Self::Reset => "reset",
        }
    }

    pub(crate) const fn command_name(self) -> &'static str {
        match self {
            Self::Update => "Update",
            Self::EnvUpdate => "EnvUpdate",
            Self::IoTopicsUpdate => "IOTopicsUpdate",
            Self::LogSync => "LogSync",
            Self::Reset => "Reset",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        [
            Self::Update,
            Self::EnvUpdate,
            Self::IoTopicsUpdate,
            Self::LogSync,
            Self::Reset,
        ]
        .into_iter()
        .find(|topic| topic.as_str() == name)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BaseOutputTopic {
    Log,
    State,
}

impl BaseOutputTopic {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::State => "state",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateCommand {
    pub pu_tag_version: String,
    pub asset_url: String,
    pub asset_name: String,
}

#[derive(Deserialize)]
#[serde(tag = "command", deny_unknown_fields)]
pub(crate) enum BackendCommand {
    Update(UpdateCommand),
    EnvUpdate {},
    #[serde(rename = "IOTopicsUpdate")]
    IoTopicsUpdate {},
    LogSync {},
    Reset {},
}

impl BackendCommand {
    pub(crate) const fn topic(&self) -> BaseInputTopic {
        match self {
            Self::Update(_) => BaseInputTopic::Update,
            Self::EnvUpdate {} => BaseInputTopic::EnvUpdate,
            Self::IoTopicsUpdate {} => BaseInputTopic::IoTopicsUpdate,
            Self::LogSync {} => BaseInputTopic::LogSync,
            Self::Reset {} => BaseInputTopic::Reset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BackendCommand, BaseInputTopic};

    #[test]
    fn built_in_commands_enforce_payload_shape() {
        let command = serde_json::from_str::<BackendCommand>(
            r#"{"command":"Update","pu_tag_version":"target","asset_url":"https://example.com/image","asset_name":"image"}"#,
        )
        .unwrap();
        assert_eq!(command.topic(), BaseInputTopic::Update);
        for invalid in [
            r#"{"command":"Update"}"#,
            r#"{"command":"Update","pu_tag_version":"target","asset_url":null,"asset_name":"image"}"#,
            r#"{"command":"Update","pu_tag_version":"target","unknown":true}"#,
            r#"{"command":"EnvUpdate","unknown":true}"#,
            r#"{"command":"IOTopicsUpdate","pu_tag_version":"target"}"#,
            r#"{"command":"LogSync","unknown":true}"#,
            r#"{"command":"Reset","unknown":true}"#,
        ] {
            assert!(
                serde_json::from_str::<BackendCommand>(invalid).is_err(),
                "{invalid}"
            );
        }
    }
}
