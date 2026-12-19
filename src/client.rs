use std::{
    fs,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    process::Command,
    sync::{Arc, Mutex as StateMutex, RwLock, Weak},
    time::Duration,
};

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::{
    sync::{Mutex, watch},
    time::{Instant, MissedTickBehavior, interval, sleep},
};
use uuid::Uuid;

use crate::{
    BaseInputTopic, BaseOutputTopic, Error, IoTopics, LogLevel, Logger, MqttInputHandler,
    MqttMessage, MqttOptions, MqttTopicRecovery, MqttTransport, PageRequest, PepeunitMqttClient,
    PepeunitRestClient, RestTransport, Result, SelectedFirmware, Settings, SettingsHandle,
    SystemState, UnitIoPage, UnitPage, UpdateCommand, command::BackendCommand, file_manager,
    logger::LogPublisher,
};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RestartMode {
    #[default]
    Exec,
    EnvTopicsOnly,
    NoRestart,
}

pub struct ClientBuilder {
    env_path: PathBuf,
    log_path: PathBuf,
    rest_enabled: bool,
    rest: Option<Arc<dyn RestTransport>>,
    mqtt: Option<Arc<dyn MqttTransport>>,
    cycle_interval: Duration,
    restart_mode: RestartMode,
    console_log: bool,
}

impl ClientBuilder {
    pub fn enable_rest(mut self) -> Self {
        self.rest_enabled = true;
        self
    }

    pub fn enable_mqtt(mut self, options: MqttOptions) -> Self {
        self.mqtt = Some(Arc::new(PepeunitMqttClient::new(options)));
        self
    }

    pub fn rest_transport(mut self, transport: impl RestTransport + 'static) -> Self {
        self.rest = Some(Arc::new(transport));
        self
    }

    pub fn mqtt_transport(mut self, transport: impl MqttTransport + 'static) -> Self {
        self.mqtt = Some(Arc::new(transport));
        self
    }

    pub fn cycle_interval(mut self, interval: Duration) -> Self {
        self.cycle_interval = interval;
        self
    }

    pub fn restart_mode(mut self, mode: RestartMode) -> Self {
        self.restart_mode = mode;
        self
    }

    pub fn console_log(mut self, enabled: bool) -> Self {
        self.console_log = enabled;
        self
    }

    pub fn build(self) -> Result<PepeunitClient> {
        let started_at = Instant::now();
        if self.cycle_interval.is_zero() {
            return Err(Error::CycleInterval);
        }
        let env_path = std::path::absolute(self.env_path)?;
        let log_path = std::path::absolute(self.log_path)?;
        let settings = SettingsHandle::new(Settings::load_from_file(&env_path)?);
        let rest = match self.rest {
            None if self.rest_enabled || self.mqtt.is_some() => {
                Some(Arc::new(PepeunitRestClient::new()?) as Arc<dyn RestTransport>)
            }
            transport => transport,
        };
        let inner = Arc::new_cyclic(|client: &Weak<Inner>| {
            let publish = self.mqtt.as_ref().map(|_| log_publisher(client.clone()));
            Inner {
                env_path,
                started_at,
                rest,
                mqtt: self.mqtt,
                logger: Logger::with_publisher(
                    log_path,
                    settings.clone(),
                    self.console_log,
                    started_at,
                    publish,
                ),
                settings,
                topics: ArcSwap::from_pointee(IoTopics::default()),
                handlers: RwLock::new(Handlers::default()),
                env_write: Arc::new(Mutex::new(())),
                firmware_update: Mutex::new(None),
                topics_refresh: Mutex::new(()),
                main_cycle: Mutex::new(()),
                stop: watch::Sender::new(()),
                last_state: StateMutex::new(None),
                cycle_interval: self.cycle_interval,
                restart_mode: self.restart_mode,
            }
        });
        Ok(PepeunitClient(inner))
    }
}

#[derive(Clone)]
pub struct PepeunitClient(Arc<Inner>);

struct Inner {
    env_path: PathBuf,
    started_at: Instant,
    settings: SettingsHandle,
    topics: ArcSwap<IoTopics>,
    logger: Logger,
    rest: Option<Arc<dyn RestTransport>>,
    mqtt: Option<Arc<dyn MqttTransport>>,
    handlers: RwLock<Handlers>,
    env_write: Arc<Mutex<()>>,
    firmware_update: Mutex<Option<UpdateCommand>>,
    topics_refresh: Mutex<()>,
    main_cycle: Mutex<()>,
    stop: watch::Sender<()>,
    last_state: StateMutex<Option<Instant>>,
    cycle_interval: Duration,
    restart_mode: RestartMode,
}

type HandlerFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
type InputHandler = Arc<dyn Fn(PepeunitClient, MqttMessage) -> HandlerFuture + Send + Sync>;
type OutputHandler = Arc<dyn Fn(PepeunitClient) -> HandlerFuture + Send + Sync>;
type UpdateHandler = Arc<dyn Fn(PepeunitClient, UpdateCommand) -> HandlerFuture + Send + Sync>;
type SettingsHandler = Arc<dyn Fn(PepeunitClient, Arc<Settings>) -> HandlerFuture + Send + Sync>;

#[derive(Default)]
struct Handlers {
    input: Option<InputHandler>,
    output: Option<OutputHandler>,
    update: Option<UpdateHandler>,
    settings: Option<SettingsHandler>,
}

impl PepeunitClient {
    pub fn builder(env_path: impl Into<PathBuf>, log_path: impl Into<PathBuf>) -> ClientBuilder {
        ClientBuilder {
            env_path: env_path.into(),
            log_path: log_path.into(),
            rest_enabled: false,
            rest: None,
            mqtt: None,
            cycle_interval: Duration::from_millis(100),
            restart_mode: RestartMode::Exec,
            console_log: true,
        }
    }

    pub fn settings(&self) -> Arc<Settings> {
        self.0.settings.current()
    }

    pub async fn reload_settings(&self) -> Result<()> {
        let guard = self.0.env_write.lock().await;
        let source = match tokio::fs::read_to_string(&self.0.env_path).await {
            Ok(source) => source,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        self.apply_settings(Settings::from_env(&source)?, None)
            .await?;
        drop(guard);
        self.notify_settings_update().await
    }

    pub fn io_topics(&self) -> Arc<IoTopics> {
        self.0.topics.load_full()
    }

    pub fn logger(&self) -> &Logger {
        &self.0.logger
    }

    pub async fn get_system_state(&self) -> Result<SystemState> {
        SystemState::collect(self.settings(), self.0.started_at, self.0.env_path.clone()).await
    }

    pub async fn connect(&self) -> Result<()> {
        let mqtt = self.mqtt()?;
        self.refresh_io_topics().await?;
        let client = Arc::downgrade(&self.0);
        let handler: MqttInputHandler = Arc::new(move |message| {
            let client = client.clone();
            Box::pin(async move {
                if let Some(client) = client.upgrade() {
                    PepeunitClient(client).dispatch_mqtt_input(message).await;
                }
            })
        });
        let client = Arc::downgrade(&self.0);
        let topic_owner = client.clone();
        let recovery = MqttTopicRecovery {
            fetch: Arc::new(move |settings| {
                let client = client.clone();
                Box::pin(async move {
                    let client = PepeunitClient(client.upgrade().ok_or(Error::MqttDisconnected)?);
                    client.rest()?.get_io_topics(&settings).await
                })
            }),
            apply: Arc::new(move |topics| {
                if let Some(client) = topic_owner.upgrade() {
                    client.topics.store(Arc::new(topics));
                    *client.last_state.lock().expect("State lock poisoned") = None;
                }
            }),
        };
        mqtt.connect_with_recovery(
            self.0.settings.clone(),
            self.0.logger.clone(),
            handler,
            recovery,
        )
        .await
    }

    pub async fn disconnect(&self) -> Result<()> {
        self.mqtt()?.disconnect().await
    }

    pub fn set_mqtt_input_handler<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(PepeunitClient, MqttMessage) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.mqtt()?;
        self.0
            .handlers
            .write()
            .expect("Handlers lock poisoned")
            .input = Some(Arc::new(move |client, message| {
            Box::pin(handler(client, message))
        }));
        Ok(())
    }

    pub fn set_output_handler<F, Fut>(&self, handler: F)
    where
        F: Fn(PepeunitClient) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.0
            .handlers
            .write()
            .expect("Handlers lock poisoned")
            .output = Some(Arc::new(move |client| Box::pin(handler(client))));
    }

    pub fn set_custom_update_handler<F, Fut>(&self, handler: F)
    where
        F: Fn(PepeunitClient, UpdateCommand) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.0
            .handlers
            .write()
            .expect("Handlers lock poisoned")
            .update = Some(Arc::new(move |client, command| {
            Box::pin(handler(client, command))
        }));
    }

    pub fn set_settings_update_handler<F, Fut>(&self, handler: F)
    where
        F: Fn(PepeunitClient, Arc<Settings>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.0
            .handlers
            .write()
            .expect("Handlers lock poisoned")
            .settings = Some(Arc::new(move |client, settings| {
            Box::pin(handler(client, settings))
        }));
    }

    pub async fn download_env(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let rest = self.rest()?;
        if same_path(path, &self.0.env_path).await? {
            let guard = self.0.env_write.lock().await;
            let directory = tempfile::tempdir()?;
            let downloaded = directory.path().join(".env");
            rest.download_env(&self.settings(), &downloaded).await?;
            let mut content = tokio::fs::read_to_string(downloaded).await?;
            let mut values = file_manager::parse_env(&content)?;
            let current = self.settings();
            let version = &current.pu_tag_version;
            if values
                .get("PU_TAG_VERSION")
                .and_then(serde_json::Value::as_str)
                != Some(version)
            {
                let installed = format!("PU_TAG_VERSION={}\n", serde_json::to_string(version)?);
                let remaining: Vec<_> = content
                    .split('\n')
                    .filter(|line| !line.starts_with("PU_TAG_VERSION="))
                    .collect();
                content = installed + &remaining.join("\n");
                values.insert(
                    "PU_TAG_VERSION".into(),
                    serde_json::Value::String(version.clone()),
                );
            }
            let next = Settings::from_values(values)?;
            if current.unit_uuid()? != next.unit_uuid()? {
                return Err(Error::UnitToken);
            }
            self.apply_settings(next, Some(content)).await?;
            drop(guard);
            self.notify_settings_update().await?;
        } else {
            rest.download_env(&self.settings(), path).await?;
        }
        Ok(())
    }

    pub async fn refresh_io_topics(&self) -> Result<()> {
        let _refresh = self.0.topics_refresh.lock().await;
        let topics = self.rest()?.get_io_topics(&self.settings()).await?;
        if let Some(mqtt) = &self.0.mqtt {
            mqtt.set_subscriptions(topics.subscriptions()).await?;
        }
        self.0.topics.store(Arc::new(topics));
        Ok(())
    }

    pub async fn download_update(&self, asset_url: &str, path: impl AsRef<Path>) -> Result<()> {
        self.rest()?
            .download_update(&self.settings(), asset_url, path.as_ref())
            .await
    }

    pub async fn get_env_max_size(&self) -> Result<usize> {
        self.rest()?.get_env_max_size(&self.settings()).await
    }

    pub async fn get_selected_firmware(&self) -> Result<SelectedFirmware> {
        self.rest()?.get_selected_firmware(&self.settings()).await
    }

    pub async fn set_state_storage(&self, state: &str) -> Result<()> {
        self.rest()?
            .set_state_storage(&self.settings(), state)
            .await
    }

    pub async fn get_state_storage(&self) -> Result<String> {
        self.rest()?.get_state_storage(&self.settings()).await
    }

    pub async fn get_input_by_output(&self, topic: &str, page: PageRequest) -> Result<UnitIoPage> {
        self.rest()?
            .get_input_by_output(&self.settings(), topic, page)
            .await
    }

    pub async fn get_units_by_ios(
        &self,
        unit_io_uuids: &[Uuid],
        page: PageRequest,
    ) -> Result<UnitPage> {
        self.rest()?
            .get_units_by_ios(&self.settings(), unit_io_uuids, page)
            .await
    }

    pub async fn update_device_program(
        &self,
        asset_path: impl AsRef<Path>,
        tag_name: &str,
    ) -> Result<()> {
        let asset_path = asset_path.as_ref().to_owned();
        let executable = std::env::current_exe()?;
        let destination_executable = executable.clone();
        let guard = self.0.env_write.clone().lock_owned().await;
        let staging = tempfile::tempdir()?;
        let environment = staging.path().join(".env");
        self.rest()?
            .download_env(&self.settings(), &environment)
            .await?;
        let env_path = self.0.env_path.clone();
        let tag_name = tag_name.to_owned();
        let ((installed, native_binary), guard) = tokio::task::spawn_blocking(move || {
            let _staging = staging;
            let installed = install_firmware(
                &asset_path,
                &environment,
                &env_path,
                &tag_name,
                &destination_executable,
            )?;
            Ok::<_, Error>((installed, guard))
        })
        .await??;
        match self.0.restart_mode {
            RestartMode::Exec => {
                drop(guard);
                self.restart_from(&executable).await?;
            }
            RestartMode::EnvTopicsOnly if !native_binary => {
                self.0.settings.replace(installed.clone());
                if let Some(mqtt) = &self.0.mqtt {
                    mqtt.wait_for_settings(&installed).await?;
                }
                self.refresh_io_topics().await?;
                *self.0.last_state.lock().expect("State lock poisoned") = None;
                drop(guard);
                self.notify_settings_update().await?;
            }
            RestartMode::EnvTopicsOnly | RestartMode::NoRestart => {}
        }
        Ok(())
    }

    pub async fn publish_to_topics(&self, name: &str, payload: impl Into<Bytes>) -> Result<bool> {
        let mqtt = self.mqtt()?;
        let topics = self.io_topics();
        let Some(topic) = topics.output.get(name) else {
            return Ok(false);
        };
        mqtt.publish(topic.topic(), payload.into(), topic.qos())
            .await?;
        Ok(true)
    }

    pub async fn publish_state(&self) -> Result<bool> {
        if !self
            .io_topics()
            .output
            .contains_key(BaseOutputTopic::State.as_str())
        {
            self.mqtt()?;
            return Ok(false);
        }
        let state = self.get_system_state().await?;
        if state.pu_tag_version.is_empty() {
            return Err(Error::Firmware("The installed tag is missing"));
        }
        self.publish_to_topics(BaseOutputTopic::State.as_str(), serde_json::to_vec(&state)?)
            .await
    }

    pub async fn run_main_cycle(&self) -> Result<()> {
        let _cycle = self
            .0
            .main_cycle
            .try_lock()
            .map_err(|_| Error::MainCycleRunning)?;
        let mut stop = self.0.stop.subscribe();
        let mut ticks = interval(self.0.cycle_interval);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let _ = self.logger().info("Unit cycle started").await;
        let result = loop {
            tokio::select! {
                biased;
                _ = stop.changed() => break Ok(()),
                _ = ticks.tick() => {
                    self.send_periodic_state().await;
                    let handler = self.0.handlers.read().expect("Handlers lock poisoned").output.clone();
                    if let Some(handler) = handler && let Err(error) = handler(self.clone()).await {
                        break Err(error);
                    }
                }
            }
        };
        match &result {
            Ok(()) => {
                let _ = self.logger().info("Main cycle stopped").await;
            }
            Err(_) => {
                let _ = self.logger().error("Unit cycle failed").await;
            }
        }
        result
    }

    pub fn stop_main_cycle(&self) {
        self.0.stop.send_replace(());
    }

    async fn send_periodic_state(&self) {
        if self.0.mqtt.is_none()
            || !self
                .io_topics()
                .output
                .contains_key(BaseOutputTopic::State.as_str())
        {
            return;
        }
        let settings = self.settings();
        {
            let mut previous = self.0.last_state.lock().expect("State lock poisoned");
            if previous.is_some_and(|last| {
                last.elapsed() < Duration::from_secs(settings.pu_state_send_interval)
            }) {
                return;
            }
            *previous = Some(Instant::now());
        }
        if let Err(error) = self.publish_state().await
            && !matches!(error, Error::MqttDisconnected)
        {
            let _ = self
                .logger()
                .log_component(LogLevel::Error, "state", "State report failed", true)
                .await;
        }
    }

    async fn dispatch_mqtt_input(&self, message: MqttMessage) {
        let topics = self.io_topics();
        let input = topics.input_name(&message.topic);
        let logger = self.logger();
        if logger.enabled(LogLevel::Debug) {
            let name = input.unwrap_or("unmapped");
            let size = message.payload.len();
            let _ = logger
                .log_component(
                    LogLevel::Debug,
                    "mqtt",
                    format!("Received {name} ({size} bytes)"),
                    false,
                )
                .await;
        }
        if let Some(topic) = input.and_then(BaseInputTopic::from_name) {
            let command = topic.command_name();
            let _ = logger
                .log_component(
                    LogLevel::Info,
                    "command",
                    format!("{command} started"),
                    topic == BaseInputTopic::LogSync,
                )
                .await;
            let (level, result) = match self.handle_command(topic, &message.payload).await {
                Ok(()) => (LogLevel::Info, "completed"),
                Err(_) => (LogLevel::Error, "failed"),
            };
            let _ = logger
                .log_component(level, "command", format!("{command} {result}"), false)
                .await;
        }
        let handler = self
            .0
            .handlers
            .read()
            .expect("Handlers lock poisoned")
            .input
            .clone();
        if let Some(handler) = handler
            && handler(self.clone(), message).await.is_err()
        {
            let _ = logger
                .log_component(
                    LogLevel::Error,
                    "mqtt",
                    "Application input handler failed",
                    false,
                )
                .await;
        }
    }

    async fn handle_command(&self, topic: BaseInputTopic, data: &[u8]) -> Result<()> {
        let command: BackendCommand = serde_json::from_slice(data)?;
        if command.topic() != topic {
            return Err(Error::Command("Command does not match the input topic"));
        }
        match command {
            BackendCommand::Update(update) => self.handle_update(update).await?,
            BackendCommand::EnvUpdate {} => self.download_env(&self.0.env_path).await?,
            BackendCommand::IoTopicsUpdate {} => {
                if self.refresh_io_topics().await.is_err() {
                    let _ = self
                        .logger()
                        .log_component(
                            LogLevel::Warning,
                            "command",
                            "IOTopicsUpdate retrying",
                            true,
                        )
                        .await;
                    sleep(Duration::from_secs(1)).await;
                    self.refresh_io_topics().await?;
                }
            }
            BackendCommand::LogSync {} => self.logger().publish_history().await?,
            BackendCommand::Reset {} => self.restart_program().await?,
        }
        Ok(())
    }

    async fn handle_update(&self, update: UpdateCommand) -> Result<()> {
        self.rest()?;
        if update.pu_tag_version.is_empty()
            || update.asset_name.is_empty()
            || update.asset_url.is_empty()
        {
            return Err(Error::Command(
                "Update requires pu_tag_version, asset_name, and asset_url",
            ));
        }
        let mut last_update = self.0.firmware_update.lock().await;
        if last_update.as_ref() == Some(&update) {
            return Ok(());
        }
        let handler = self
            .0
            .handlers
            .read()
            .expect("Handlers lock poisoned")
            .update
            .clone();
        if let Some(handler) = handler {
            handler(self.clone(), update.clone()).await?;
        } else {
            if self.settings().pu_tag_version == update.pu_tag_version {
                return Ok(());
            }
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("firmware");
            self.download_update(&update.asset_url, &path).await?;
            self.update_device_program(&path, &update.pu_tag_version)
                .await?;
        }
        *last_update = Some(update);
        Ok(())
    }

    async fn apply_settings(&self, next: Settings, content: Option<String>) -> Result<()> {
        let previous = self.settings();
        if let Some(mqtt) = &self.0.mqtt
            && !previous.same_connection(&next)
        {
            self.0.settings.replace(next.clone());
            if let Err(error) = mqtt.wait_for_settings(&next).await {
                self.0.settings.replace((*previous).clone());
                return Err(error);
            }
        }
        if let Some(content) = content {
            let path = self.0.env_path.clone();
            let result = tokio::task::spawn_blocking(move || {
                file_manager::write_atomic(&path, content.as_bytes())
            })
            .await;
            if let Err(error) = result.map_err(Error::from).and_then(|result| result) {
                self.0.settings.replace((*previous).clone());
                return Err(error);
            }
        }
        self.0.settings.replace(next);
        Ok(())
    }

    async fn notify_settings_update(&self) -> Result<()> {
        let handler = self
            .0
            .handlers
            .read()
            .expect("Handlers lock poisoned")
            .settings
            .clone();
        if let Some(handler) = handler {
            handler(self.clone(), self.settings()).await?;
        }
        Ok(())
    }

    async fn restart_program(&self) -> Result<()> {
        self.restart_from(&std::env::current_exe()?).await
    }

    async fn restart_from(&self, executable: &Path) -> Result<()> {
        self.stop_main_cycle();
        let _ = self.logger().critical("Restarting the Unit process").await;
        replace_process(executable)
    }

    fn rest(&self) -> Result<&dyn RestTransport> {
        self.0.rest.as_deref().ok_or(Error::RestDisabled)
    }

    fn mqtt(&self) -> Result<&dyn MqttTransport> {
        self.0.mqtt.as_deref().ok_or(Error::MqttDisabled)
    }
}

async fn same_path(left: &Path, right: &Path) -> Result<bool> {
    let left = std::path::absolute(left)?;
    let right = std::path::absolute(right)?;
    if left == right {
        return Ok(true);
    }
    Ok(tokio::fs::canonicalize(&left).await.unwrap_or(left)
        == tokio::fs::canonicalize(&right).await.unwrap_or(right))
}

fn install_firmware(
    asset: &Path,
    environment: &Path,
    env_path: &Path,
    tag_name: &str,
    executable: &Path,
) -> Result<(Settings, bool)> {
    let content = fs::read_to_string(environment)?;
    let settings = Settings::from_env(&content)?;
    if settings.pu_tag_version != tag_name {
        return Err(Error::Firmware(
            "The selected tag changed during the update",
        ));
    }
    let native_binary = file_manager::is_executable(asset)?;
    let mut installation = file_manager::Installation::default();
    if native_binary {
        installation.replace_executable(asset, executable)?;
    } else {
        let directory = tempfile::tempdir()?;
        file_manager::extract_pepeunit_archive(asset, directory.path())?;
        let env_name = env_path
            .file_name()
            .ok_or(Error::Firmware("Installation .env requires a filename"))?;
        for name in [
            std::ffi::OsStr::new(".env"),
            env_name,
            std::ffi::OsStr::new("io_topics.yml"),
        ] {
            match fs::remove_file(directory.path().join(name)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        if fs::read_dir(directory.path())?
            .next()
            .transpose()?
            .is_none()
        {
            return Err(Error::Firmware("Firmware archive is empty"));
        }
        installation.copy_directory(directory.path(), file_manager::parent_directory(env_path))?;
    }
    installation.write(env_path, content.as_bytes())?;
    installation.commit();
    Ok((settings, native_binary))
}

fn log_publisher(client: Weak<Inner>) -> LogPublisher {
    Arc::new(move |data| {
        let client = client.clone();
        Box::pin(async move {
            let Some(client) = client.upgrade() else {
                return Ok(false);
            };
            PepeunitClient(client)
                .publish_to_topics(BaseOutputTopic::Log.as_str(), data)
                .await
        })
    })
}

fn replace_process(executable: &Path) -> Result<()> {
    let mut command = Command::new(executable);
    command.args(std::env::args_os().skip(1));
    exec(command)
}

#[cfg(unix)]
fn exec(mut command: Command) -> Result<()> {
    use std::os::unix::process::CommandExt;

    Err(command.exec().into())
}

#[cfg(not(unix))]
fn exec(mut command: Command) -> Result<()> {
    command.spawn()?;
    std::process::exit(0);
}
