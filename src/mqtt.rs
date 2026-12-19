use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use rumqttc::{
    AsyncClient, Broker, Event, EventLoop, Incoming, MqttOptions as BrokerOptions, NetworkOptions,
    Outgoing, PublishOptions, SubscribeFilter, SubscribeReasonCode, Transport,
};
use tokio::{
    sync::{Mutex, RwLock, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{Error, IoTopics, LogLevel, Logger, Result, Settings, SettingsHandle};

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
type Connection = Option<(u64, Arc<Settings>)>;
type FetchTopics = Arc<
    dyn Fn(Arc<Settings>) -> Pin<Box<dyn Future<Output = Result<IoTopics>> + Send>> + Send + Sync,
>;

/// Refreshes the device's MQTT map when a new broker session is established.
#[derive(Clone)]
pub struct MqttTopicRecovery {
    pub(crate) fetch: FetchTopics,
    pub(crate) apply: Arc<dyn Fn(IoTopics) + Send + Sync>,
}

impl MqttTopicRecovery {
    /// Fetches the map before reconciling subscriptions in a new session.
    pub async fn fetch(&self, settings: Arc<Settings>) -> Result<IoTopics> {
        (self.fetch)(settings).await
    }

    /// Makes the fetched map visible to the application after broker acknowledgement.
    pub fn apply(&self, topics: IoTopics) {
        (self.apply)(topics);
    }
}

#[derive(Clone, Default)]
enum SessionStatus {
    #[default]
    Offline,
    Ready(u64, Arc<Settings>, Subscriptions),
    Rejected(u64, Subscriptions, String),
}

struct SessionWatch {
    connection: watch::Sender<Connection>,
    status: watch::Sender<SessionStatus>,
}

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

    async fn connect_with_recovery(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
        _recovery: MqttTopicRecovery,
    ) -> Result<()> {
        self.connect(settings, logger, handler).await
    }

    async fn wait_for_settings(&self, _settings: &Settings) -> Result<()> {
        Ok(())
    }
}

pub struct PepeunitMqttClient {
    options: MqttOptions,
    subscriptions: watch::Sender<Subscriptions>,
    subscription_update: Mutex<()>,
    session: RwLock<Option<Session>>,
}

impl PepeunitMqttClient {
    const CAPACITY: usize = 256;
    const PACKET_BYTES: usize = 1024 * 1024;
    const RECONNECT_DELAY: Duration = Duration::from_secs(1);
    const TLS_PORT: u16 = 8883;

    pub fn new(options: MqttOptions) -> Self {
        Self {
            options,
            subscriptions: watch::Sender::new(BTreeMap::new()),
            subscription_update: Mutex::new(()),
            session: RwLock::new(None),
        }
    }

    fn broker_options(config: &Settings, tls: MqttTls) -> Result<BrokerOptions> {
        let host = &config.pu_mqtt_host;
        let port = config.pu_mqtt_port;
        if host.is_empty() || port == 0 {
            return Err(Error::Mqtt("Invalid broker address".into()));
        }
        let mut options =
            BrokerOptions::new(config.unit_uuid()?.to_string(), Broker::tcp(host, port));
        options
            .set_credentials(config.pu_auth_token.clone(), Bytes::new())
            .set_keep_alive(config.pu_mqtt_keepalive.min(config.pu_mqtt_ping_interval))
            .set_max_packet_size(Self::PACKET_BYTES, Self::PACKET_BYTES)
            .set_clean_session(true);
        if tls == MqttTls::Required || (tls == MqttTls::Auto && port == Self::TLS_PORT) {
            options.set_transport(Transport::try_tls_with_default_config().map_err(mqtt_error)?);
        }
        Ok(options)
    }

    async fn start_session(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
        recovery: Option<MqttTopicRecovery>,
    ) -> Result<Session> {
        let mut settings_changes = settings.subscribe();
        let config = settings_changes.borrow_and_update().clone();
        let tls = self.options.tls;
        let options = Self::broker_options(&config, tls)?;
        let mut network = NetworkOptions::new();
        network.set_tcp_nodelay(true);
        network.set_connection_timeout(self.options.timeout.as_secs().max(1));
        let (client, mut events) = AsyncClient::builder(options)
            .capacity(Self::CAPACITY)
            .try_build()
            .map_err(mqtt_error)?;
        events.set_network_options(network);
        let (inbox, mut messages) = mpsc::channel(Self::CAPACITY);
        let (ready, mut readiness) = oneshot::channel::<Result<()>>();
        let session_watch = SessionWatch {
            connection: watch::Sender::new(None),
            status: watch::Sender::new(SessionStatus::Offline),
        };
        let status_rx = session_watch.status.subscribe();
        let subscriptions = self.subscriptions.clone();
        let subscription_client = client.clone();
        let operation_timeout = self.options.timeout;
        let mut input_status = status_rx.clone();
        let input = tokio::spawn(async move {
            while let Some((generation, message)) = messages.recv().await {
                let ready = input_status
                    .wait_for(|status| matches!(status, SessionStatus::Ready(..)))
                    .await
                    .map(|status| matches!(&*status, SessionStatus::Ready(active, _, _) if *active == generation));
                match ready {
                    Ok(true) => handler(message).await,
                    Ok(false) => {}
                    Err(_) => break,
                }
            }
        });
        let driver = tokio::spawn(async move {
            let _settings = settings;
            let result = tokio::select! {
                result = Self::drive(events, settings_changes, config, tls, &logger, inbox, &session_watch) => result,
                result = reconcile_subscriptions(subscription_client, subscriptions, &session_watch, ready, operation_timeout, recovery, &logger) => result,
            };
            if result.is_err() {
                let _ = logger
                    .log_component(LogLevel::Error, "mqtt", "Broker session failed", true)
                    .await;
            }
            result
        });
        let mut session = Session {
            client,
            driver,
            input,
            status: status_rx,
        };
        timeout(self.options.timeout, async {
            tokio::select! {
                result = &mut session.driver => {
                    result??;
                    Err(Error::MqttDisconnected)
                }
                ready = &mut readiness => {
                    match ready {
                        Ok(result) => result,
                        Err(_) => {
                            (&mut session.driver).await??;
                            Err(Error::MqttDisconnected)
                        }
                    }
                }
            }
        })
        .await
        .map_err(|_| Error::MqttTimeout("connection"))??;
        Ok(session)
    }

    async fn drive(
        mut events: EventLoop,
        mut settings: watch::Receiver<Arc<Settings>>,
        mut current: Arc<Settings>,
        tls: MqttTls,
        logger: &Logger,
        inbox: mpsc::Sender<(u64, MqttMessage)>,
        session: &SessionWatch,
    ) -> Result<()> {
        let mut generation = 0;
        loop {
            let result = tokio::select! {
                biased;
                change = settings.changed() => {
                    change.map_err(|_| Error::MqttDisconnected)?;
                    let next = settings.borrow_and_update().clone();
                    if !current.same_connection(&next) {
                        match Self::broker_options(&next, tls) {
                            Ok(options) => {
                                session.status.send_replace(SessionStatus::Offline);
                                session.connection.send_replace(None);
                                events.clean();
                                events.reset_session_state();
                                events.mqtt_options = options;
                                current = next;
                            }
                            Err(_) => {
                                let _ = logger.log_component(LogLevel::Error, "mqtt", "Invalid broker settings", true).await;
                            }
                        }
                    }
                    continue;
                }
                result = events.poll() => result,
            };
            match result {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    generation += 1;
                    session
                        .connection
                        .send_replace(Some((generation, current.clone())));
                }
                Ok(Event::Incoming(Incoming::Publish(packet))) => {
                    let message = MqttMessage {
                        topic: std::str::from_utf8(&packet.topic)?.into(),
                        payload: packet.payload,
                        qos: packet.qos,
                        retained: packet.retain,
                        duplicate: packet.dup,
                    };
                    inbox
                        .try_send((generation, message))
                        .map_err(|error| match error {
                            mpsc::error::TrySendError::Full(_) => {
                                Error::Mqtt("Input queue is full".into())
                            }
                            mpsc::error::TrySendError::Closed(_) => Error::MqttDisconnected,
                        })?;
                }
                Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                    let _ = logger
                        .log_component(LogLevel::Info, "mqtt", "Broker session closed", true)
                        .await;
                    return Ok(());
                }
                Ok(_) => {}
                Err(error) if generation == 0 => return Err(mqtt_error(error)),
                Err(_) => {
                    session.status.send_replace(SessionStatus::Offline);
                    if session.connection.send_replace(None).is_some() {
                        let _ = logger
                            .log_component(LogLevel::Error, "mqtt", "Broker connection lost", true)
                            .await;
                    }
                    sleep(Self::RECONNECT_DELAY).await;
                }
            }
        }
    }

    async fn connect_session(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
        recovery: Option<MqttTopicRecovery>,
    ) -> Result<()> {
        let mut session = self.session.write().await;
        if session
            .as_ref()
            .is_some_and(|session| !session.driver.is_finished())
        {
            return Ok(());
        }
        *session = Some(
            self.start_session(settings, logger, handler, recovery)
                .await?,
        );
        Ok(())
    }

    async fn status(&self) -> Option<watch::Receiver<SessionStatus>> {
        self.session
            .read()
            .await
            .as_ref()
            .filter(|session| !session.driver.is_finished())
            .map(|session| session.status.clone())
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
        self.connect_session(settings, logger, handler, None).await
    }

    async fn connect_with_recovery(
        &self,
        settings: SettingsHandle,
        logger: Logger,
        handler: MqttInputHandler,
        recovery: MqttTopicRecovery,
    ) -> Result<()> {
        self.connect_session(settings, logger, handler, Some(recovery))
            .await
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
        let _update = self.subscription_update.lock().await;
        let Some(mut status) = self.status().await else {
            self.subscriptions.send_replace(topics);
            return Ok(());
        };
        let generation = match &*status.borrow() {
            SessionStatus::Ready(generation, _, _) => Some(*generation),
            _ => None,
        };
        let previous = self.subscriptions.send_replace(topics.clone());
        let Some(generation) = generation else {
            return Ok(());
        };
        let result = timeout(self.options.timeout, async {
            let result = status
                .wait_for(|value| match value {
                    SessionStatus::Offline => true,
                    SessionStatus::Ready(current, _, applied) => {
                        *current != generation || *applied == topics
                    }
                    SessionStatus::Rejected(current, failed, _) => {
                        *current == generation && *failed == topics
                    }
                })
                .await
                .map_err(|_| Error::MqttDisconnected)?;
            match &*result {
                SessionStatus::Rejected(_, _, reason) => Err(Error::Mqtt(reason.clone())),
                _ => Ok(()),
            }
        })
        .await
        .unwrap_or(Err(Error::MqttTimeout("subscription update")));
        if result.is_err() {
            self.subscriptions.send_replace(previous);
        }
        result
    }

    async fn wait_for_settings(&self, settings: &Settings) -> Result<()> {
        let Some(mut status) = self.status().await else {
            return Ok(());
        };
        timeout(self.options.timeout, async {
            status.wait_for(|value| {
                matches!(value, SessionStatus::Ready(_, current, _) if current.same_connection(settings))
            }).await.map_err(|_| Error::MqttDisconnected)?;
            Ok(())
        })
        .await
        .map_err(|_| Error::MqttTimeout("configuration update"))?
    }

    async fn publish(&self, topic: &str, payload: Bytes, qos: QoS) -> Result<()> {
        let current = self.session.read().await;
        let session = current
            .as_ref()
            .filter(|session| !session.driver.is_finished())
            .ok_or(Error::MqttDisconnected)?;
        if !matches!(&*session.status.borrow(), SessionStatus::Ready(..)) {
            return Err(Error::MqttDisconnected);
        }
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
    status: watch::Receiver<SessionStatus>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
        self.input.abort();
    }
}

async fn reconcile_subscriptions(
    client: AsyncClient,
    subscriptions: watch::Sender<Subscriptions>,
    session: &SessionWatch,
    readiness: oneshot::Sender<Result<()>>,
    operation_timeout: Duration,
    recovery: Option<MqttTopicRecovery>,
    logger: &Logger,
) -> Result<()> {
    let mut desired = subscriptions.subscribe();
    let mut connection = session.connection.subscribe();
    let mut readiness = Some(readiness);
    let mut last_generation = None;
    let mut ready_generation = None;
    let mut applied = Subscriptions::new();
    let mut requested = BTreeSet::new();
    let mut refresh = false;
    let mut retry = false;
    loop {
        let active = connection.borrow_and_update().clone();
        if let Some((generation, config)) = &active {
            let generation = *generation;
            if last_generation != Some(generation) {
                applied.clear();
                requested.clear();
                last_generation = Some(generation);
                refresh = generation > 1;
                retry = false;
            }
            let recovered = if std::mem::take(&mut refresh)
                && let Some(recovery) = &recovery
            {
                let fetch = recovery.fetch(config.clone());
                let result = tokio::select! {
                    biased;
                    changed = connection.changed() => {
                        changed.map_err(|_| Error::MqttDisconnected)?;
                        continue;
                    }
                    result = timeout(operation_timeout, fetch) => {
                        result.unwrap_or(Err(Error::MqttTimeout("topic map refresh")))
                    }
                };
                match result {
                    Ok(topics) => {
                        retry = false;
                        Some(topics)
                    }
                    Err(_) => {
                        let _ = logger
                            .log_component(
                                LogLevel::Warning,
                                "mqtt",
                                "Cannot refresh MQTT topics. Using the cached map.",
                                true,
                            )
                            .await;
                        retry = true;
                        None
                    }
                }
            } else {
                None
            };
            let current = desired.borrow_and_update().clone();
            let target = recovered.as_ref().map_or(current, IoTopics::subscriptions);
            requested.extend(target.keys().cloned());
            let update = apply_subscriptions(&client, &applied, &target, &requested);
            let result = tokio::select! {
                biased;
                changed = connection.changed() => {
                    changed.map_err(|_| Error::MqttDisconnected)?;
                    continue;
                }
                result = timeout(operation_timeout, update) => {
                    result.unwrap_or(Err(Error::MqttTimeout("subscription update")))
                }
            };
            if let Err(error) = result {
                if let Some(ready) = readiness.take() {
                    let _ = ready.send(Err(error));
                    return Ok(());
                }
                let _ = logger
                    .log_component(
                        LogLevel::Warning,
                        "mqtt",
                        "Subscription update failed",
                        true,
                    )
                    .await;
                applied.clear();
                if recovered.is_some() {
                    retry = true;
                    continue;
                }
                session.status.send_replace(SessionStatus::Rejected(
                    generation,
                    target,
                    error.to_string(),
                ));
            } else {
                if let Some(topics) = recovered
                    && let Some(recovery) = &recovery
                {
                    subscriptions.send_replace(target.clone());
                    desired.mark_unchanged();
                    recovery.apply(topics);
                }
                requested.retain(|topic| target.contains_key(topic));
                applied = target;
                let resumed = ready_generation != Some(generation);
                if resumed {
                    let (level, message) = if ready_generation.is_none() {
                        (LogLevel::Info, "Broker connected and subscriptions ready")
                    } else {
                        (
                            LogLevel::Warning,
                            "Broker connection and subscriptions restored",
                        )
                    };
                    let _ = logger.log_component(level, "mqtt", message, true).await;
                    ready_generation = Some(generation);
                }
                session.status.send_replace(SessionStatus::Ready(
                    generation,
                    config.clone(),
                    applied.clone(),
                ));
                if let Some(ready) = readiness.take() {
                    let _ = ready.send(Ok(()));
                }
                if resumed {
                    tokio::select! {
                        biased;
                        changed = connection.changed() => {
                            changed.map_err(|_| Error::MqttDisconnected)?;
                            continue;
                        }
                        _ = logger.publish_pending() => {}
                    }
                }
            }
        }
        tokio::select! {
            changed = connection.changed() => changed.map_err(|_| Error::MqttDisconnected)?,
            changed = desired.changed(), if active.is_some() => changed.map_err(|_| Error::MqttDisconnected)?,
            _ = sleep(PepeunitMqttClient::RECONNECT_DELAY), if active.is_some() && retry => refresh = true,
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
        let expected: Vec<_> = additions
            .iter()
            .map(|filter| SubscribeReasonCode::Success(filter.qos))
            .collect();
        let ack = client
            .subscribe_many_tracked(additions)
            .await
            .map_err(mqtt_error)?
            .wait_async()
            .await
            .map_err(mqtt_error)?;
        if ack.return_codes != expected {
            return Err(Error::Mqtt(
                "Broker rejected a subscription or its requested QoS".into(),
            ));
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
