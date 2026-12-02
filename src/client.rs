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
    time::{Instant, MissedTickBehavior, interval},
};
use uuid::Uuid;

use crate::{
    BaseInputTopic, BaseOutputTopic, Error, IoTopics, LogLevel, Logger, MqttInputHandler,
    MqttMessage, MqttOptions, MqttTransport, PageRequest, PepeunitMqttClient, PepeunitRestClient,
    RestTransport, Result, Settings, SettingsHandle, SystemState, UnitIoPage, UnitPage,
    UpdateCommand, command::BackendCommand, file_manager, logger::LogPublisher,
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
    check_firmware_version: bool,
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

    pub fn check_firmware_version(mut self, enabled: bool) -> Self {
        self.check_firmware_version = enabled;
        self
    }

    pub fn console_log(mut self, enabled: bool) -> Self {
        self.console_log = enabled;
        self
    }

    pub fn build(self) -> Result<PepeunitClient> {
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
                rest,
                mqtt: self.mqtt,
                logger: Logger::with_publisher(
                    log_path,
                    settings.clone(),
                    self.console_log,
                    publish,
                ),
                settings,
                topics: ArcSwap::from_pointee(IoTopics::default()),
                handlers: RwLock::new(Handlers::default()),
                env_write: Arc::new(Mutex::new(())),
                topics_refresh: Mutex::new(()),
                main_cycle: Mutex::new(()),
                stop: watch::Sender::new(()),
                last_state: StateMutex::new(None),
                cycle_interval: self.cycle_interval,
                restart_mode: self.restart_mode,
                check_firmware_version: self.check_firmware_version,
            }
        });
        Ok(PepeunitClient(inner))
    }
}

#[derive(Clone)]
pub struct PepeunitClient(Arc<Inner>);

struct Inner {
    env_path: PathBuf,
    settings: SettingsHandle,
    topics: ArcSwap<IoTopics>,
    logger: Logger,
    rest: Option<Arc<dyn RestTransport>>,
    mqtt: Option<Arc<dyn MqttTransport>>,
    handlers: RwLock<Handlers>,
    env_write: Arc<Mutex<()>>,
    topics_refresh: Mutex<()>,
    main_cycle: Mutex<()>,
    stop: watch::Sender<()>,
    last_state: StateMutex<Option<Instant>>,
    cycle_interval: Duration,
    restart_mode: RestartMode,
    check_firmware_version: bool,
}

type HandlerFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
type InputHandler = Arc<dyn Fn(PepeunitClient, MqttMessage) -> HandlerFuture + Send + Sync>;
type OutputHandler = Arc<dyn Fn(PepeunitClient) -> HandlerFuture + Send + Sync>;
type UpdateHandler = Arc<dyn Fn(PepeunitClient, UpdateCommand) -> HandlerFuture + Send + Sync>;

#[derive(Default)]
struct Handlers {
    input: Option<InputHandler>,
    output: Option<OutputHandler>,
    update: Option<UpdateHandler>,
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
            check_firmware_version: true,
            console_log: true,
        }
    }

    pub fn settings(&self) -> Arc<Settings> {
        self.0.settings.current()
    }

    pub async fn reload_settings(&self) -> Result<()> {
        let guard = self.0.env_write.clone().lock_owned().await;
        let client = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let values = match file_manager::read_env(&client.0.env_path) {
                Ok(values) => values,
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            client.0.settings.replace(Settings::from_values(values)?);
            Ok(())
        })
        .await?
    }

    pub fn io_topics(&self) -> Arc<IoTopics> {
        self.0.topics.load_full()
    }

    pub fn logger(&self) -> &Logger {
        &self.0.logger
    }

    pub async fn get_system_state(&self) -> Result<SystemState> {
        SystemState::collect(self.settings()).await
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
        mqtt.connect(self.0.settings.clone(), self.0.logger.clone(), handler)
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

    pub async fn download_env(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let rest = self.rest()?;
        if same_path(path, &self.0.env_path).await? {
            let guard = self.0.env_write.clone().lock_owned().await;
            let directory = tempfile::tempdir()?;
            let downloaded = directory.path().join(".env");
            rest.download_env(&self.settings(), &downloaded).await?;
            let client = self.clone();
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let _directory = directory;
                client.apply_env_update(&downloaded)
            })
            .await??;
        } else {
            rest.download_env(&self.settings(), path).await?;
        }
        let _ = self.logger().info("Updated environment settings").await;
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

    pub async fn download_update(&self, path: impl AsRef<Path>) -> Result<()> {
        self.rest()?
            .download_update(&self.settings(), path.as_ref())
            .await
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

    pub async fn update_device_program(&self, archive_path: impl AsRef<Path>) -> Result<()> {
        self.install_archive(archive_path.as_ref().to_owned(), None)
            .await
    }

    async fn install_archive(
        &self,
        archive_path: PathBuf,
        directory: Option<tempfile::TempDir>,
    ) -> Result<()> {
        let guard = self.0.env_write.clone().lock_owned().await;
        let client = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _directory = directory;
            let installed = install_firmware(&archive_path, &client.0.env_path)?;
            if client.0.restart_mode == RestartMode::EnvTopicsOnly {
                client.0.settings.replace(installed);
                *client.0.last_state.lock().expect("State lock poisoned") = None;
            }
            Ok::<_, Error>(())
        })
        .await??;
        match self.0.restart_mode {
            RestartMode::Exec => self.restart_program().await?,
            RestartMode::EnvTopicsOnly if self.0.rest.is_some() => self.refresh_io_topics().await?,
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
            Err(error) => {
                let _ = self
                    .logger()
                    .error(format!("Error in main cycle: {error}"))
                    .await;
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
        let due = self
            .0
            .last_state
            .lock()
            .expect("State lock poisoned")
            .is_none_or(|last| {
                last.elapsed() >= Duration::from_secs(settings.pu_state_send_interval)
            });
        if due {
            match self.publish_state().await {
                Ok(true) if Arc::ptr_eq(&settings, &self.settings()) => {
                    *self.0.last_state.lock().expect("State lock poisoned") = Some(Instant::now());
                }
                Ok(_) => {}
                Err(error) => {
                    let _ = self
                        .logger()
                        .log(LogLevel::Error, error.to_string(), true)
                        .await;
                }
            }
        }
    }

    async fn dispatch_mqtt_input(&self, message: MqttMessage) {
        let topic = self
            .io_topics()
            .input_name(&message.topic)
            .and_then(BaseInputTopic::from_name);
        if let Some(topic) = topic
            && let Err(error) = self.handle_command(topic, &message.payload).await
        {
            let _ = self
                .logger()
                .error(format!("Error in standard MQTT input handler: {error}"))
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
            && let Err(error) = handler(self.clone(), message).await
        {
            let _ = self
                .logger()
                .error(format!("Error processing MQTT message: {error}"))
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
            BackendCommand::IoTopicsUpdate {} => self.refresh_io_topics().await?,
            BackendCommand::LogSync {} => {
                let entries = self.logger().get_full_log().await?;
                if !entries.is_empty() {
                    self.publish_to_topics(
                        BaseOutputTopic::Log.as_str(),
                        serde_json::to_vec(&entries)?,
                    )
                    .await?;
                }
            }
            BackendCommand::Reset {} => self.restart_program().await?,
        }
        Ok(())
    }

    async fn handle_update(&self, update: UpdateCommand) -> Result<()> {
        self.rest()?;
        if update.pu_commit_version.is_empty() {
            return Err(Error::Command(
                "Update requires a non-empty pu_commit_version",
            ));
        }
        if self.0.check_firmware_version
            && update.pu_commit_version == self.settings().pu_commit_version
        {
            let _ = self
                .logger()
                .info("No update needed: current version equals target version")
                .await;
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
            return handler(self.clone(), update).await;
        }
        if update.compiled_firmware_link.is_some() {
            return Err(Error::Firmware(
                "Compiled firmware requires a custom update handler",
            ));
        }
        let directory = tempfile::tempdir()?;
        let archive = directory.path().join("firmware.tgz");
        self.download_update(&archive).await?;
        self.install_archive(archive, Some(directory)).await?;
        let _ = self.logger().info("Firmware update completed").await;
        Ok(())
    }

    fn apply_env_update(&self, downloaded: &Path) -> Result<()> {
        let mut content = fs::read_to_string(downloaded)?;
        let mut values = file_manager::parse_env(&content)?;
        let installed_version = match file_manager::read_env(&self.0.env_path) {
            Ok(values) => values
                .get("PU_COMMIT_VERSION")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            Err(_) => Some(self.settings().pu_commit_version.clone()),
        };
        if let Some(version) = installed_version.filter(|version| !version.is_empty())
            && values
                .get("PU_COMMIT_VERSION")
                .and_then(serde_json::Value::as_str)
                != Some(&version)
        {
            let installed = format!("PU_COMMIT_VERSION={}\n", serde_json::to_string(&version)?);
            let remaining: Vec<_> = content
                .split('\n')
                .filter(|line| !line.starts_with("PU_COMMIT_VERSION="))
                .collect();
            content = installed + &remaining.join("\n");
            values.insert(
                "PU_COMMIT_VERSION".into(),
                serde_json::Value::String(version),
            );
        }
        let settings = Settings::from_values(values)?;
        file_manager::write_atomic(&self.0.env_path, content.as_bytes())?;
        self.0.settings.replace(settings);
        Ok(())
    }

    async fn restart_program(&self) -> Result<()> {
        self.stop_main_cycle();
        let _ = self.logger().info("Replacing current process").await;
        replace_process()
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

fn install_firmware(archive_path: &Path, env_path: &Path) -> Result<Settings> {
    let directory = tempfile::tempdir()?;
    file_manager::extract_pepeunit_archive(archive_path, directory.path())?;
    let archive_env = directory.path().join(".env");
    if !fs::symlink_metadata(&archive_env)?.is_file() {
        return Err(Error::Firmware("Firmware .env must be a regular file"));
    }
    let content = fs::read_to_string(&archive_env)?;
    let settings = Settings::from_env(&content)?;
    fs::remove_file(archive_env)?;
    let env_name = env_path
        .file_name()
        .ok_or(Error::Firmware("Installation .env requires a filename"))?;
    match fs::remove_file(directory.path().join(env_name)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    file_manager::copy_directory_contents(
        directory.path(),
        file_manager::parent_directory(env_path),
    )?;
    file_manager::write_atomic(env_path, content.as_bytes())?;
    fs::remove_file(archive_path)?;
    Ok(settings)
}

fn log_publisher(client: Weak<Inner>) -> LogPublisher {
    Arc::new(move |data| {
        let client = client.clone();
        Box::pin(async move {
            if let Some(client) = client.upgrade() {
                let _ = PepeunitClient(client)
                    .publish_to_topics(BaseOutputTopic::Log.as_str(), data)
                    .await;
            }
        })
    })
}

fn replace_process() -> Result<()> {
    let mut command = Command::new(std::env::current_exe()?);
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
