use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use pepeunit_client::{
    IoTopics, Logger, MqttOptions, MqttTransport, PageRequest, PepeunitClient, PepeunitMqttClient,
    QoS, RestTransport, Settings, SettingsHandle, UnitIoPage, UnitPage,
};
use rumqttc::{
    ConnAck, ConnectReturnCode, Packet, PubAck, Publish, SubAck, SubscribeReasonCode, UnsubAck,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};

const ORIGINAL: &str = "domain/12345678-9abc-4def-8123-456789abcdef";
const REPLACEMENT: &str = "domain/12345678-9abc-4def-8123-456789abcdee";
const STATE: &str = "domain/12345678-9abc-4def-8123-456789abcded";
const LOG: &str = "domain/12345678-9abc-4def-8123-456789abcdec";
const TOKEN_PAYLOAD: &str =
    "eyJ0eXBlIjoiVW5pdCIsInV1aWQiOiIxMjM0NTY3OC05YWJjLTRkZWYtODEyMy00NTY3ODlhYmNkZWYifQ";

#[tokio::test]
async fn mqtt_waits_for_acknowledgements_and_reconnects_with_current_settings() {
    timeout(Duration::from_secs(10), run_session())
        .await
        .unwrap();
}

async fn run_session() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let broker = tokio::spawn(async move {
        let mut connection = Broker::accept(&listener, "first").await;
        connection
            .expect_subscribe(ORIGINAL, QoS::AtLeastOnce)
            .await;
        for payload in [b"first".as_slice(), b"second".as_slice()] {
            connection
                .send(Packet::Publish(Publish::new(
                    ORIGINAL,
                    QoS::AtMostOnce,
                    payload,
                )))
                .await;
        }
        connection
            .expect_subscribe(REPLACEMENT, QoS::AtMostOnce)
            .await;
        let Packet::Unsubscribe(unsubscribe) = connection.read().await else {
            panic!("Expected UNSUBSCRIBE");
        };
        assert_eq!(unsubscribe.topics, [ORIGINAL]);
        connection
            .send(Packet::UnsubAck(UnsubAck {
                pkid: unsubscribe.pkid,
            }))
            .await;
        drop(connection);

        let mut connection = Broker::accept(&listener, "next").await;
        connection
            .expect_subscribe(REPLACEMENT, QoS::AtMostOnce)
            .await;
        connection
            .send(Packet::Publish(Publish::new(
                REPLACEMENT,
                QoS::AtMostOnce,
                b"third",
            )))
            .await;
        let state = loop {
            match connection.read().await {
                Packet::Publish(state) => break state,
                Packet::Unsubscribe(unsubscribe) => {
                    assert_eq!(unsubscribe.topics, [ORIGINAL]);
                    connection
                        .send(Packet::UnsubAck(UnsubAck {
                            pkid: unsubscribe.pkid,
                        }))
                        .await;
                }
                packet => panic!("Expected PUBLISH, received {packet:?}"),
            }
        };
        assert_eq!(state.topic, STATE);
        assert_eq!(state.payload, "installed");
        assert_eq!(state.qos, QoS::AtLeastOnce);
        connection
            .send(Packet::PubAck(PubAck::new(state.pkid)))
            .await;
        assert!(matches!(connection.read().await, Packet::Disconnect));
    });

    let directory = tempfile::tempdir().unwrap();
    let settings = SettingsHandle::new(mqtt_settings(port, "first"));
    let logger = Logger::new(directory.path().join("log.ndjson"), settings.clone(), false);
    let mqtt = PepeunitMqttClient::new(MqttOptions::default());
    mqtt.set_subscriptions(BTreeMap::from([(ORIGINAL.into(), QoS::AtLeastOnce)]))
        .await
        .unwrap();
    let (sender, mut received) = mpsc::channel(4);
    mqtt.connect(
        settings.clone(),
        logger,
        Arc::new(move |message| {
            let sender = sender.clone();
            Box::pin(async move {
                sender.send(message).await.unwrap();
            })
        }),
    )
    .await
    .unwrap();
    assert_eq!(received.recv().await.unwrap().payload, "first");
    assert_eq!(received.recv().await.unwrap().payload, "second");
    mqtt.set_subscriptions(BTreeMap::from([(REPLACEMENT.into(), QoS::AtMostOnce)]))
        .await
        .unwrap();
    settings.replace(mqtt_settings(port, "next"));
    let message = received.recv().await.unwrap();
    assert_eq!(message.topic, REPLACEMENT);
    assert_eq!(message.payload, "third");

    mqtt.publish(STATE, Bytes::from_static(b"installed"), QoS::AtLeastOnce)
        .await
        .unwrap();
    mqtt.disconnect().await.unwrap();
    broker.await.unwrap();
}

#[tokio::test]
async fn unit_refreshes_topics_and_replays_logs_on_reconnect_before_env_update() {
    timeout(Duration::from_secs(10), run_unit(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn unit_recovers_when_rest_is_unavailable_and_the_broker_rejects_cached_topics() {
    timeout(Duration::from_secs(10), run_unit(true))
        .await
        .unwrap();
}

async fn run_unit(temporarily_unavailable: bool) {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replacement = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_port = primary.local_addr().unwrap().port();
    let replacement_port = replacement.local_addr().unwrap().port();
    let rest = DeviceRest {
        refreshes: AtomicUsize::new(0),
        replacement_port,
        temporarily_unavailable,
    };
    let directory = tempfile::tempdir().unwrap();
    let env_file = directory.path().join(".env");
    let mut initial = environment(primary_port, "first", "installed", 10);
    if !temporarily_unavailable {
        initial.push_str("PU_MIN_LOG_LEVEL=Debug\n");
    }
    std::fs::write(&env_file, initial).unwrap();
    let unit = PepeunitClient::builder(&env_file, directory.path().join("test.ndjson"))
        .rest_transport(rest)
        .enable_mqtt(MqttOptions::default())
        .console_log(false)
        .build()
        .unwrap();
    let (applied, mut settings_updates) = mpsc::channel(1);
    unit.set_settings_update_handler(move |_, settings| {
        let applied = applied.clone();
        async move {
            applied.send(settings.pu_state_send_interval).await.unwrap();
            Ok(())
        }
    });
    let (interrupt, connected) = oneshot::channel();
    let broker = tokio::spawn(async move {
        let mut first = Broker::accept(&primary, "first").await;
        first.expect_subscribe(ORIGINAL, QoS::AtLeastOnce).await;
        if !temporarily_unavailable {
            assert_eq!(first.read_log().await[0]["level"], "Info");
        }
        connected.await.unwrap();
        drop(first);

        let mut resumed = Broker::accept(&primary, "first").await;
        if temporarily_unavailable {
            resumed
                .reply_to_subscription(ORIGINAL, QoS::AtLeastOnce, SubscribeReasonCode::Failure)
                .await;
        }
        resumed
            .expect_subscribe(REPLACEMENT, QoS::AtLeastOnce)
            .await;
        if temporarily_unavailable {
            let Packet::Unsubscribe(unsubscribe) = resumed.read().await else {
                panic!("Expected old address to be removed after recovery")
            };
            assert_eq!(unsubscribe.topics, [ORIGINAL]);
            resumed
                .send(Packet::UnsubAck(UnsubAck {
                    pkid: unsubscribe.pkid,
                }))
                .await;
        } else {
            let entries = resumed.read_log().await;
            assert_eq!(entries.len(), 2);
            assert!(entries.iter().any(|entry| entry["level"] == "Error"
                && entry["text"] == "mqtt: Broker connection lost"));
            assert!(entries.iter().any(|entry| entry["level"] == "Warning"
                && entry["text"] == "mqtt: Broker connection and subscriptions restored"));
        }
        resumed
            .send(Packet::Publish(Publish::new(
                REPLACEMENT,
                QoS::AtMostOnce,
                br#"{"command":"EnvUpdate"}"#,
            )))
            .await;
        if !temporarily_unavailable {
            let arrival = resumed.read_log().await;
            assert_eq!(arrival[0]["level"], "Debug");
            assert_eq!(arrival[0]["text"], "mqtt: Received env_update (23 bytes)");
            let started = resumed.read_log().await;
            assert_eq!(started[0]["level"], "Info");
            assert_eq!(started[0]["text"], "command: EnvUpdate started");
        }

        let mut migrated = Broker::accept(&replacement, "next").await;
        migrated.expect_subscribe(STATE, QoS::AtLeastOnce).await;
        let Packet::Publish(report) = migrated.read().await else {
            panic!("Expected state report")
        };
        assert_eq!(report.topic, STATE);
        let report: serde_json::Value = serde_json::from_slice(&report.payload).unwrap();
        assert_eq!(report["pu_tag_version"], "installed");
        assert!(matches!(migrated.read().await, Packet::Disconnect));
    });

    unit.connect().await.unwrap();
    interrupt.send(()).unwrap();
    assert_eq!(settings_updates.recv().await.unwrap(), 23);
    assert_eq!(unit.io_topics().input["env_update"].topic(), STATE);
    assert_eq!(
        Settings::load_from_file(env_file).unwrap().pu_mqtt_port,
        replacement_port
    );
    unit.publish_state().await.unwrap();
    unit.disconnect().await.unwrap();
    broker.await.unwrap();
}

fn environment(port: u16, token_suffix: &str, tag: &str, interval: u64) -> String {
    format!(
        "PU_AUTH_TOKEN=header.{TOKEN_PAYLOAD}.{token_suffix}\nPU_DOMAIN=unit.example\nPU_MQTT_HOST=127.0.0.1\nPU_MQTT_PORT={port}\nPU_TAG_VERSION={tag}\nPU_STATE_SEND_INTERVAL={interval}\n"
    )
}

struct DeviceRest {
    refreshes: AtomicUsize,
    replacement_port: u16,
    temporarily_unavailable: bool,
}

#[async_trait]
impl RestTransport for DeviceRest {
    async fn get_io_topics(&self, settings: &Settings) -> pepeunit_client::Result<IoTopics> {
        let attempt = self.refreshes.fetch_add(1, Ordering::SeqCst);
        if self.temporarily_unavailable && attempt == 1 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "test REST outage",
            )
            .into());
        }
        let turn = attempt - usize::from(self.temporarily_unavailable && attempt != 0);
        let topic = match turn {
            0 => ORIGINAL,
            1 => REPLACEMENT,
            2 => {
                assert_eq!(settings.pu_mqtt_port, self.replacement_port);
                STATE
            }
            _ => panic!("Unexpected topic map refresh"),
        };
        let mut map = format!(
            "version: 1\ninput:\n  env_update:\n    topic: {topic}\n    qos: 1\noutput:\n  state:\n    topic: {STATE}\n"
        );
        if !self.temporarily_unavailable && turn < 2 {
            map.push_str(&format!("  log:\n    topic: {LOG}\n"));
        }
        IoTopics::from_yaml(map)
    }

    async fn download_env(&self, settings: &Settings, path: &Path) -> pepeunit_client::Result<()> {
        assert!(settings.pu_auth_token.ends_with(".first"));
        Ok(tokio::fs::write(
            path,
            environment(self.replacement_port, "next", "server-tag", 23),
        )
        .await?)
    }

    async fn download_update(
        &self,
        _: &Settings,
        _: &str,
        _: &Path,
    ) -> pepeunit_client::Result<()> {
        unreachable!()
    }
    async fn set_state_storage(&self, _: &Settings, _: &str) -> pepeunit_client::Result<()> {
        unreachable!()
    }
    async fn get_state_storage(&self, _: &Settings) -> pepeunit_client::Result<String> {
        unreachable!()
    }
    async fn get_input_by_output(
        &self,
        _: &Settings,
        _: &str,
        _: PageRequest,
    ) -> pepeunit_client::Result<UnitIoPage> {
        unreachable!()
    }
    async fn get_units_by_ios(
        &self,
        _: &Settings,
        _: &[uuid::Uuid],
        _: PageRequest,
    ) -> pepeunit_client::Result<UnitPage> {
        unreachable!()
    }
}

fn mqtt_settings(port: u16, signature: &str) -> Settings {
    Settings {
        pu_mqtt_host: "127.0.0.1".into(),
        pu_mqtt_port: port,
        pu_auth_token: format!("header.{TOKEN_PAYLOAD}.{signature}"),
        ..Settings::default()
    }
}

struct Broker {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Broker {
    const PACKET_BYTES: usize = 4096;

    async fn accept(listener: &TcpListener, signature: &str) -> Self {
        let mut broker = Self {
            stream: listener.accept().await.unwrap().0,
            buffer: BytesMut::new(),
        };
        let Packet::Connect(connect) = broker.read().await else {
            panic!("Expected CONNECT");
        };
        assert_eq!(connect.client_id, "12345678-9abc-4def-8123-456789abcdef");
        assert!(
            connect
                .auth
                .validate(&format!("header.{TOKEN_PAYLOAD}.{signature}"), b"")
        );
        broker
            .send(Packet::ConnAck(ConnAck::new(
                ConnectReturnCode::Success,
                false,
            )))
            .await;
        broker
    }

    async fn expect_subscribe(&mut self, topic: &str, qos: QoS) {
        self.reply_to_subscription(topic, qos, SubscribeReasonCode::Success(qos))
            .await;
    }

    async fn reply_to_subscription(&mut self, topic: &str, qos: QoS, result: SubscribeReasonCode) {
        let Packet::Subscribe(subscribe) = self.read().await else {
            panic!("Expected SUBSCRIBE");
        };
        let [filter] = subscribe.filters.as_slice() else {
            panic!("Expected one subscription");
        };
        assert_eq!(filter.path, topic);
        assert_eq!(filter.qos, qos);
        self.send(Packet::SubAck(SubAck {
            pkid: subscribe.pkid,
            return_codes: vec![result],
        }))
        .await;
    }

    async fn read(&mut self) -> Packet {
        loop {
            match Packet::read(&mut self.buffer, Self::PACKET_BYTES) {
                Ok(packet) => return packet,
                Err(rumqttc::mqttbytes::Error::InsufficientBytes(_)) => {}
                Err(error) => panic!("Decode MQTT packet: {error}"),
            }
            assert!(self.stream.read_buf(&mut self.buffer).await.unwrap() > 0);
        }
    }

    async fn read_log(&mut self) -> Vec<serde_json::Value> {
        let Packet::Publish(log) = self.read().await else {
            panic!("Expected a log batch");
        };
        assert_eq!(log.topic, LOG);
        serde_json::from_slice(&log.payload).unwrap()
    }

    async fn send(&mut self, packet: Packet) {
        let mut buffer = BytesMut::new();
        packet.write(&mut buffer, Self::PACKET_BYTES).unwrap();
        self.stream.write_all(&buffer).await.unwrap();
    }
}
