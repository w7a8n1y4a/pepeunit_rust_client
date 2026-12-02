use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::{Bytes, BytesMut};
use pepeunit_client::{
    Logger, MqttOptions, MqttTransport, PepeunitMqttClient, QoS, Settings, SettingsHandle,
};
use rumqttc::{
    ConnAck, ConnectReturnCode, Packet, PubAck, Publish, SubAck, SubscribeReasonCode, UnsubAck,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};

const ORIGINAL: &str = "domain/12345678-9abc-4def-8123-456789abcdef";
const REPLACEMENT: &str = "domain/12345678-9abc-4def-8123-456789abcdee";
const STATE: &str = "domain/12345678-9abc-4def-8123-456789abcded";
const TOKEN_PAYLOAD: &str = "eyJ1dWlkIjoiMTIzNDU2NzgtOWFiYy00ZGVmLTgxMjMtNDU2Nzg5YWJjZGVmIn0";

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
    settings.replace(mqtt_settings(port, "next"));
    mqtt.set_subscriptions(BTreeMap::from([(REPLACEMENT.into(), QoS::AtMostOnce)]))
        .await
        .unwrap();
    let message = received.recv().await.unwrap();
    assert_eq!(message.topic, REPLACEMENT);
    assert_eq!(message.payload, "third");

    mqtt.publish(STATE, Bytes::from_static(b"installed"), QoS::AtLeastOnce)
        .await
        .unwrap();
    mqtt.disconnect().await.unwrap();
    broker.await.unwrap();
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
            return_codes: vec![SubscribeReasonCode::Success(qos)],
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

    async fn send(&mut self, packet: Packet) {
        let mut buffer = BytesMut::new();
        packet.write(&mut buffer, Self::PACKET_BYTES).unwrap();
        self.stream.write_all(&buffer).await.unwrap();
    }
}
