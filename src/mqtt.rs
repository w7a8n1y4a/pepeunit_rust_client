use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    future::Future,
    pin::Pin,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use rumqttc::{
    AsyncClient, Broker, Event, EventLoop, Incoming, MqttOptions as BrokerOptions, NetworkOptions,
    Outgoing, PublishOptions, SubscribeFilter, SubscribeReasonCode, Transport,
};
use tokio::{
    sync::{RwLock, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{Error, LogLevel, Logger, Result, SettingsHandle};

pub use rumqttc::QoS;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MqttTls {
    #[default]
    Auto,
    Disabled,
    Required,
}

#[derive(Clone, Debug)]
pub struct MqttOptions {
    pub tls: MqttTls,
    pub timeout: Duration,
}

impl Default for MqttOptions {
    fn default() -> Self {
        Self {
            tls: MqttTls::Auto,
            timeout: Duration::from_secs(12),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MqttMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retained: bool,
    pub duplicate: bool,
}

pub type MqttInputHandler =
    std::sync::Arc<dyn Fn(MqttMessage) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

type Subscriptions = BTreeMap<String, QoS>;

#[async_trait]
pub trait MqttTransport: Send + Sync {
    async fn connect(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
    ) -> Result<()>;

    async fn disconnect(&self) -> Result<()>;

    async fn set_subscriptions(&self, topics: Subscriptions) -> Result<()>;

    async fn publish(&self, topic: &str, payload: Bytes, qos: QoS) -> Result<()>;
}

pub struct PepeunitMqttClient {
    options: MqttOptions,
    subscriptions: watch::Sender<Subscriptions>,
    session: RwLock<Option<Session>>,
}

impl PepeunitMqttClient {
    const CAPACITY: usize = 256;
    const RECONNECT_DELAY: Duration = Duration::from_secs(1);
    const TLS_PORT: u16 = 8883;

    pub fn new(options: MqttOptions) -> Self {
        Self {
            options,
            subscriptions: watch::Sender::new(BTreeMap::new()),
            session: RwLock::new(None),
        }
    }

    async fn start_session(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
    ) -> Result<Session> {
        let config = settings.current();
        let host = &config.pu_mqtt_host;
        let port = config.pu_mqtt_port;
        let mut options =
            BrokerOptions::new(config.unit_uuid()?.to_string(), Broker::tcp(host, port));
        options
            .set_credentials(config.pu_auth_token.clone(), Bytes::new())
            .set_keep_alive(config.pu_mqtt_keepalive)
            .set_clean_session(true);
        if self.options.tls == MqttTls::Required
            || (self.options.tls == MqttTls::Auto && port == Self::TLS_PORT)
        {
            options.set_transport(Transport::try_tls_with_default_config().map_err(mqtt_error)?);
        }
        let mut network = NetworkOptions::new();
        network.set_tcp_nodelay(true);
        network.set_connection_timeout(self.options.timeout.as_secs().max(1));
        let (client, mut events) = AsyncClient::builder(options)
            .capacity(Self::CAPACITY)
            .try_build()
            .map_err(mqtt_error)?;
        events.set_network_options(network);
        let (inbox, mut messages) = mpsc::channel(Self::CAPACITY);
        let (ready, mut readiness) = oneshot::channel();
        let (online, connection) = watch::channel(None);
        let subscriptions = self.subscriptions.subscribe();
        let subscription_client = client.clone();
        let operation_timeout = self.options.timeout;
        let input = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                handler(message).await;
            }
        });
        let driver = tokio::spawn(async move {
            let result = tokio::select! {
                result = Self::drive(events, settings, &logger, inbox, online) => result,
                result = reconcile_subscriptions(subscription_client, subscriptions, connection, ready, operation_timeout) => result,
            };
            if let Err(error) = &result {
                let _ = logger.log(LogLevel::Error, error.to_string(), true).await;
            }
            result
        });
        let mut session = Session {
            client,
            driver,
            input,
        };
        timeout(self.options.timeout, async {
            tokio::select! {
                result = &mut session.driver => {
                    result??;
                    Err(Error::MqttDisconnected)
                }
                ready = &mut readiness => {
                    if ready.is_err() {
                        (&mut session.driver).await??;
                        return Err(Error::MqttDisconnected);
                    }
                    Ok(())
                }
            }
        })
        .await
        .map_err(|_| Error::MqttTimeout("connection"))??;
        Ok(session)
    }

    async fn drive(
        mut events: EventLoop,
        settings: SettingsHandle,
        logger: &Logger,
        inbox: mpsc::Sender<MqttMessage>,
        online: watch::Sender<Option<u64>>,
    ) -> Result<()> {
        let mut generation = 0;
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    generation += 1;
                    online.send_replace(Some(generation));
                    let _ = logger
                        .log(LogLevel::Info, "Connected to MQTT broker", true)
                        .await;
                }
                Ok(Event::Incoming(Incoming::Publish(packet))) => {
                    let message = MqttMessage {
                        topic: std::str::from_utf8(&packet.topic)?.into(),
                        payload: packet.payload,
                        qos: packet.qos,
                        retained: packet.retain,
                        duplicate: packet.dup,
                    };
                    inbox.try_send(message).map_err(|error| match error {
                        mpsc::error::TrySendError::Full(_) => {
                            Error::Mqtt("Input queue is full".into())
                        }
                        mpsc::error::TrySendError::Closed(_) => Error::MqttDisconnected,
                    })?;
                }
                Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                    let _ = logger
                        .log(LogLevel::Info, "Disconnected from MQTT broker", true)
                        .await;
                    return Ok(());
                }
                Ok(_) => {}
                Err(error) if generation == 0 => return Err(mqtt_error(error)),
                Err(error) => {
                    online.send_replace(None);
                    let _ = logger
                        .log(
                            LogLevel::Warning,
                            format!("MQTT connection lost: {error}"),
                            true,
                        )
                        .await;
                    sleep(Self::RECONNECT_DELAY).await;
                    events
                        .mqtt_options
                        .set_credentials(settings.current().pu_auth_token.clone(), Bytes::new());
                }
            }
        }
    }
}

#[async_trait]
impl MqttTransport for PepeunitMqttClient {
    async fn connect(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
    ) -> Result<()> {
        let mut session = self.session.write().await;
        if session
            .as_ref()
            .is_some_and(|session| !session.driver.is_finished())
        {
            return Ok(());
        }
        *session = Some(self.start_session(settings, logger, handler).await?);
        Ok(())
    }

    async fn disconnect(&self) -> Result<()> {
        let mut current = self.session.write().await;
        let Some(mut session) = current.take() else {
            return Ok(());
        };
        timeout(self.options.timeout, async {
            if !session.driver.is_finished() {
                session
                    .client
                    .disconnect_with_timeout(self.options.timeout)
                    .await
                    .map_err(mqtt_error)?;
            }
            (&mut session.driver).await?
        })
        .await
        .map_err(|_| Error::MqttTimeout("disconnect"))?
    }

    async fn set_subscriptions(&self, topics: Subscriptions) -> Result<()> {
        self.subscriptions.send_replace(topics);
        Ok(())
    }

    async fn publish(&self, topic: &str, payload: Bytes, qos: QoS) -> Result<()> {
        let current = self.session.read().await;
        let session = current
            .as_ref()
            .filter(|session| !session.driver.is_finished())
            .ok_or(Error::MqttDisconnected)?;
        timeout(self.options.timeout, async {
            session
                .client
                .publish_tracked(topic, payload, PublishOptions::new(qos))
                .await
                .map_err(mqtt_error)?
                .wait_completion_async()
                .await
                .map_err(mqtt_error)
        })
        .await
        .map_err(|_| Error::MqttTimeout("publish"))?
    }
}

struct Session {
    client: AsyncClient,
    driver: JoinHandle<Result<()>>,
    input: JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
        self.input.abort();
    }
}

async fn reconcile_subscriptions(
    client: AsyncClient,
    mut desired: watch::Receiver<Subscriptions>,
    mut connection: watch::Receiver<Option<u64>>,
    readiness: oneshot::Sender<()>,
    operation_timeout: Duration,
) -> Result<()> {
    let mut readiness = Some(readiness);
    let mut last_generation = None;
    let mut applied = Subscriptions::new();
    let mut requested = BTreeSet::new();
    loop {
        let generation = *connection.borrow_and_update();
        if let Some(generation) = generation {
            if last_generation != Some(generation) {
                applied.clear();
                last_generation = Some(generation);
            }
            let target = desired.borrow_and_update().clone();
            requested.extend(target.keys().cloned());
            let update = apply_subscriptions(&client, &applied, &target, &requested);
            tokio::select! {
                biased;
                changed = connection.changed() => {
                    changed.map_err(|_| Error::MqttDisconnected)?;
                    continue;
                }
                result = timeout(operation_timeout, update) => {
                    result.map_err(|_| Error::MqttTimeout("subscription update"))??;
                }
            }
            requested.retain(|topic| target.contains_key(topic));
            applied = target;
            if let Some(ready) = readiness.take() {
                let _ = ready.send(());
            }
        }
        tokio::select! {
            changed = connection.changed() => changed.map_err(|_| Error::MqttDisconnected)?,
            changed = desired.changed(), if generation.is_some() => changed.map_err(|_| Error::MqttDisconnected)?,
        }
    }
}

async fn apply_subscriptions(
    client: &AsyncClient,
    applied: &Subscriptions,
    target: &Subscriptions,
    requested: &BTreeSet<String>,
) -> Result<()> {
    let additions: Vec<_> = target
        .iter()
        .filter(|(topic, qos)| applied.get(*topic) != Some(*qos))
        .map(|(topic, qos)| SubscribeFilter::new(topic.clone(), *qos))
        .collect();
    if !additions.is_empty() {
        let count = additions.len();
        let ack = client
            .subscribe_many_tracked(additions)
            .await
            .map_err(mqtt_error)?
            .wait_async()
            .await
            .map_err(mqtt_error)?;
        if ack.return_codes.len() != count
            || !ack
                .return_codes
                .iter()
                .all(|code| matches!(code, SubscribeReasonCode::Success(_)))
        {
            return Err(Error::Mqtt("Broker rejected a subscription".into()));
        }
    }
    let removals: Vec<_> = requested
        .iter()
        .filter(|topic| !target.contains_key(*topic))
        .cloned()
        .collect();
    if !removals.is_empty() {
        client
            .unsubscribe_many_tracked(removals)
            .await
            .map_err(mqtt_error)?
            .wait_completion_async()
            .await
            .map_err(mqtt_error)?;
    }
    Ok(())
}

fn mqtt_error(error: impl Display) -> Error {
    Error::Mqtt(error.to_string())
}
