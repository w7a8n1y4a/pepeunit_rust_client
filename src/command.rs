use serde::{Deserialize, Deserializer, Serialize};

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
    pub pu_commit_version: String,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub compiled_firmware_link: Option<String>,
}

fn present_string<'de, D>(deserializer: D) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    String::deserialize(deserializer).map(Some)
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
            r#"{"command":"Update","pu_commit_version":"target","compiled_firmware_link":"https://example.com/image"}"#,
        )
        .unwrap();
        assert_eq!(command.topic(), BaseInputTopic::Update);
        for invalid in [
            r#"{"command":"Update"}"#,
            r#"{"command":"Update","pu_commit_version":"target","compiled_firmware_link":null}"#,
            r#"{"command":"Update","pu_commit_version":"target","unknown":true}"#,
            r#"{"command":"EnvUpdate","unknown":true}"#,
            r#"{"command":"IOTopicsUpdate","pu_commit_version":"target"}"#,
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
