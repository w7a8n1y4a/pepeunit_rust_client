use std::{path::Path, time::Duration};

use async_trait::async_trait;
use reqwest::{
    Client, Method, RequestBuilder, Response, Url,
    header::{ACCEPT, HeaderValue, LOCATION},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::{Error, IoTopic, IoTopics, Result, Settings, file_manager};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct PageRequest {
    pub limit: usize,
    pub offset: usize,
}

impl Default for PageRequest {
    fn default() -> Self {
        Self {
            limit: 100,
            offset: 0,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UnitIoPage {
    pub count: u64,
    pub unit_ios: Vec<UnitIo>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct UnitPage {
    pub count: u64,
    pub units: Vec<Unit>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UnitIo {
    pub uuid: Uuid,
    pub topic_name: String,
    pub unit_uuid: Uuid,
    #[serde(flatten)]
    pub attributes: Map<String, Value>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Unit {
    pub uuid: Uuid,
    pub name: String,
    #[serde(default)]
    pub unit_ios: Vec<UnitIo>,
    #[serde(flatten)]
    pub attributes: Map<String, Value>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct SelectedFirmware {
    pub uuid: Uuid,
    pub tag_name: String,
}

#[async_trait]
pub trait RestTransport: Send + Sync {
    async fn download_update(
        &self,
        settings: &Settings,
        asset_url: &str,
        path: &Path,
    ) -> Result<()>;

    async fn download_env(&self, settings: &Settings, path: &Path) -> Result<()>;

    async fn get_io_topics(&self, settings: &Settings) -> Result<IoTopics>;

    async fn get_env_max_size(&self, _settings: &Settings) -> Result<usize> {
        Err(Error::RestUnsupported("the environment size endpoint"))
    }

    async fn get_selected_firmware(&self, _settings: &Settings) -> Result<SelectedFirmware> {
        Err(Error::RestUnsupported("the selected firmware endpoint"))
    }

    async fn set_state_storage(&self, settings: &Settings, state: &str) -> Result<()>;

    async fn get_state_storage(&self, settings: &Settings) -> Result<String>;

    async fn get_input_by_output(
        &self,
        settings: &Settings,
        topic: &str,
        page: PageRequest,
    ) -> Result<UnitIoPage>;

    async fn get_units_by_ios(
        &self,
        settings: &Settings,
        unit_io_uuids: &[Uuid],
        page: PageRequest,
    ) -> Result<UnitPage>;
}

#[derive(Clone)]
pub struct PepeunitRestClient {
    http: Client,
}

impl PepeunitRestClient {
    const DEVICE_FILE_BYTES: usize = 4 * 1024 * 1024;
    const ERROR_BYTES: usize = 16 * 1024;

    pub fn new() -> Result<Self> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self::with_http_client(http))
    }

    /// The supplied client must disable automatic redirects for authenticated requests.
    pub fn with_http_client(http: Client) -> Self {
        Self { http }
    }

    fn request(
        &self,
        settings: &Settings,
        method: Method,
        path: &str,
        accept: &'static str,
    ) -> Result<RequestBuilder> {
        let mut token =
            HeaderValue::from_str(&settings.pu_auth_token).map_err(|_| Error::UnitToken)?;
        token.set_sensitive(true);
        Ok(self
            .http
            .request(method, format!("{}{path}", settings.base_url()))
            .header("x-auth-token", token)
            .header(ACCEPT, accept))
    }

    async fn send(request: RequestBuilder) -> Result<Response> {
        let response = request.send().await?;
        Self::require_success(response).await
    }

    async fn require_success(response: Response) -> Result<Response> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        #[derive(Deserialize)]
        struct ApiFailure {
            error_code: Option<u32>,
            detail: Value,
        }
        if let Ok(content) = read_limited(response, Self::ERROR_BYTES).await
            && let Ok(error) = serde_json::from_slice::<ApiFailure>(&content)
        {
            return Err(Error::HttpApi {
                status,
                error_code: error.error_code,
                detail: match error.detail {
                    Value::String(value) => value,
                    value => value.to_string(),
                },
            });
        }
        Err(Error::HttpStatus(status))
    }

    fn unit_request(
        &self,
        settings: &Settings,
        method: Method,
        endpoint: &str,
        accept: &'static str,
    ) -> Result<RequestBuilder> {
        self.request(
            settings,
            method,
            &format!("/units/{}/{endpoint}", settings.unit_uuid()?),
            accept,
        )
    }
}

#[async_trait]
impl RestTransport for PepeunitRestClient {
    async fn download_update(
        &self,
        settings: &Settings,
        asset_url: &str,
        path: &Path,
    ) -> Result<()> {
        let url =
            Url::parse(asset_url).map_err(|_| Error::Firmware("Firmware asset URL is invalid"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(Error::Firmware("Firmware asset URL is invalid"));
        }
        let api = Url::parse(&settings.base_url())
            .map_err(|_| Error::Firmware("Instance REST URL is invalid"))?;
        let mut authenticated = api.origin() == url.origin();
        let request = |url, authenticated| {
            let request = self
                .http
                .get(url)
                .header(ACCEPT, "application/octet-stream");
            if authenticated {
                request.bearer_auth(&settings.pu_auth_token)
            } else {
                request
            }
        };
        let mut response = request(url, authenticated).send().await?;
        for _ in 0..10 {
            if !response.status().is_redirection() {
                break;
            }
            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or(Error::Firmware("Firmware redirect has no location"))?;
            let url: Url = response
                .url()
                .join(location)
                .map_err(|_| Error::Firmware("Firmware redirect URL is invalid"))?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(Error::Firmware("Firmware redirect URL is invalid"));
            }
            authenticated &= url.origin() == api.origin();
            response = request(url, authenticated).send().await?;
        }
        let mut response = Self::require_success(response).await?;
        let parent = file_manager::parent_directory(path);
        tokio::fs::create_dir_all(parent).await?;
        let temporary = tempfile::NamedTempFile::new_in(parent)?;
        let (file, pending) = temporary.into_parts();
        let mut file = tokio::fs::File::from_std(file);
        while let Some(chunk) = response.chunk().await? {
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        drop(file);
        pending.persist(path).map_err(|error| error.error)?;
        Ok(())
    }

    async fn download_env(&self, settings: &Settings, path: &Path) -> Result<()> {
        let response =
            Self::send(self.unit_request(settings, Method::GET, "env", "text/plain")?).await?;
        let content = read_limited(response, Self::DEVICE_FILE_BYTES).await?;
        file_manager::parse_env(std::str::from_utf8(&content)?)?;
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || file_manager::write_atomic(&path, &content)).await?
    }

    async fn get_io_topics(&self, settings: &Settings) -> Result<IoTopics> {
        let response =
            Self::send(self.unit_request(settings, Method::GET, "topics", "application/yaml")?)
                .await?;
        let content = read_limited(response, Self::DEVICE_FILE_BYTES).await?;
        IoTopics::from_yaml(content)
    }

    async fn get_env_max_size(&self, settings: &Settings) -> Result<usize> {
        #[derive(Deserialize)]
        struct EnvSize {
            max_chars: usize,
        }
        let request =
            self.unit_request(settings, Method::GET, "env/max-size", "application/json")?;
        let result: EnvSize = Self::send(request).await?.json().await?;
        Ok(result.max_chars)
    }

    async fn get_selected_firmware(&self, settings: &Settings) -> Result<SelectedFirmware> {
        let request = self.unit_request(settings, Method::GET, "firmware", "application/json")?;
        Ok(Self::send(request).await?.json().await?)
    }

    async fn set_state_storage(&self, settings: &Settings, state: &str) -> Result<()> {
        #[derive(Serialize)]
        struct UnitStorage<'a> {
            state: &'a str,
        }

        let request = self
            .unit_request(settings, Method::PUT, "storage", "application/json")?
            .json(&UnitStorage { state });
        Self::send(request).await?;
        Ok(())
    }

    async fn get_state_storage(&self, settings: &Settings) -> Result<String> {
        Ok(
            Self::send(self.unit_request(settings, Method::GET, "storage", "application/json")?)
                .await?
                .json()
                .await?,
        )
    }

    async fn get_input_by_output(
        &self,
        settings: &Settings,
        topic: &str,
        page: PageRequest,
    ) -> Result<UnitIoPage> {
        let output_uuid = IoTopic::uuid_from_topic(topic)?;
        let request = self
            .request(settings, Method::GET, "/unit-io", "application/json")?
            .query(&[
                ("order_by_create_date", "desc"),
                ("output_uuid", &output_uuid.to_string()),
            ])
            .query(&page);
        Ok(Self::send(request).await?.json().await?)
    }

    async fn get_units_by_ios(
        &self,
        settings: &Settings,
        unit_io_uuids: &[Uuid],
        page: PageRequest,
    ) -> Result<UnitPage> {
        if unit_io_uuids.is_empty() {
            return Ok(UnitPage::default());
        }
        let uuids: Vec<_> = unit_io_uuids
            .iter()
            .map(|uuid| ("unit_io_uuids", uuid))
            .collect();
        let request = self
            .request(settings, Method::GET, "/units", "application/json")?
            .query(&[
                ("is_include_output_unit_ios", "true"),
                ("order_by_unit_name", "asc"),
                ("order_by_create_date", "desc"),
                ("order_by_last_update", "desc"),
            ])
            .query(&page)
            .query(&uuids);
        Ok(Self::send(request).await?.json().await?)
    }
}

async fn read_limited(mut response: Response, limit: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(Error::HttpBodyLimit(limit));
    }
    let mut content = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit - content.len() {
            return Err(Error::HttpBodyLimit(limit));
        }
        content.extend_from_slice(&chunk);
    }
    Ok(content)
}
