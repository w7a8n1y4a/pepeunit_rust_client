use std::collections::BTreeMap;

use uuid::Uuid;
use yaml_rust2::{Yaml, YamlLoader};

use crate::{Error, QoS, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoTopic {
    topic: String,
    qos: QoS,
}

impl IoTopic {
    pub fn new(topic: impl Into<String>, qos: QoS) -> Result<Self> {
        let topic = topic.into();
        Self::uuid_from_topic(&topic)?;
        if qos == QoS::ExactlyOnce {
            return Err(Error::IoTopics("IO topic QoS must be 0 or 1"));
        }
        Ok(Self { topic, qos })
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn qos(&self) -> QoS {
        self.qos
    }

    pub fn uuid_from_topic(topic: &str) -> Result<Uuid> {
        let invalid = || Error::IoTopics("IO topic must have the form domain/uuid");
        let (domain, uuid) = topic.split_once('/').ok_or_else(invalid)?;
        if domain.is_empty() || domain.contains(['+', '#', '\0']) {
            return Err(invalid());
        }
        let parsed = Uuid::parse_str(uuid).map_err(|_| invalid())?;
        if parsed.hyphenated().to_string() != uuid {
            return Err(invalid());
        }
        Ok(parsed)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IoTopics {
    pub input: BTreeMap<String, IoTopic>,
    pub output: BTreeMap<String, IoTopic>,
}

impl IoTopics {
    const VERSION: i64 = 1;

    pub fn from_yaml(content: impl AsRef<[u8]>) -> Result<Self> {
        let documents = YamlLoader::load_from_str(std::str::from_utf8(content.as_ref())?)?;
        let [document] = documents.as_slice() else {
            return Err(Error::IoTopics("Expected one io_topics.yml document"));
        };
        if document["version"].as_i64() != Some(Self::VERSION) {
            return Err(Error::IoTopics("Unsupported io_topics.yml version"));
        }
        Ok(Self {
            input: Self::read_topics(&document["input"])?,
            output: Self::read_topics(&document["output"])?,
        })
    }

    pub fn input_name(&self, topic: &str) -> Option<&str> {
        self.input
            .iter()
            .find_map(|(name, entry)| (entry.topic() == topic).then_some(name.as_str()))
    }

    pub(crate) fn subscriptions(&self) -> BTreeMap<String, QoS> {
        self.input
            .values()
            .map(|entry| (entry.topic.clone(), entry.qos))
            .collect()
    }

    fn read_topics(node: &Yaml) -> Result<BTreeMap<String, IoTopic>> {
        let entries = node
            .as_hash()
            .ok_or(Error::IoTopics("Expected an input or output mapping"))?;
        entries
            .iter()
            .map(|(name, entry)| {
                let name = name
                    .as_str()
                    .ok_or(Error::IoTopics("IO topic names must be strings"))?;
                let fields = entry
                    .as_hash()
                    .ok_or(Error::IoTopics("IO topic entry must be a mapping"))?;
                let qos = match fields.get(&Yaml::String("qos".into())) {
                    None | Some(Yaml::Integer(0)) => QoS::AtMostOnce,
                    Some(Yaml::Integer(1)) => QoS::AtLeastOnce,
                    _ => return Err(Error::IoTopics("IO topic QoS must be 0 or 1")),
                };
                let topic = entry["topic"]
                    .as_str()
                    .ok_or(Error::IoTopics("IO topic entry requires a topic string"))?;
                Ok((name.into(), IoTopic::new(topic, qos)?))
            })
            .collect()
    }
}
