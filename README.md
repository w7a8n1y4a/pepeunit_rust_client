# Pepeunit Rust client

An asynchronous REST and MQTT client for Pepeunit 1.6.0 Units using contract version V1. It runs on Tokio and uses the system TLS trust store. The crate provides typed device settings, firmware updates, logging, telemetry, and the AES-GCM wire format used by Pepeunit.

## Installation

Add the Git repository as a Cargo dependency. Use a release tag or commit hash to select the source revision.

```toml
[dependencies]
pepeunit-client = { git = "https://git.pepemoss.com/pepe/pepeunit/libs/pepeunit_rust_client.git" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Use a Tokio runtime with I/O and time enabled. On Linux, building with native TLS requires OpenSSL development headers and pkg-config.

## Connect a Unit

Save the Unit's `.env` from **Control → Unit files**. Build the client, register handlers, and connect before running the periodic cycle.

REST requests use `/api/v1` at the instance selected by `PU_HTTP_TYPE` and `PU_DOMAIN`. The built-in transport caps `.env` and `io_topics.yml` responses at 4 MiB each and accepts MQTT packets up to 1 MiB. The built-in MQTT transport uses the shorter of `PU_MQTT_PING_INTERVAL` and `PU_MQTT_KEEPALIVE` as its MQTT keepalive.

```rust,no_run
use pepeunit_client::{MqttOptions, PepeunitClient, RestartMode};

#[tokio::main]
async fn main() -> pepeunit_client::Result<()> {
    let unit = PepeunitClient::builder(".env", "log.ndjson")
        .enable_mqtt(MqttOptions::default())
        .restart_mode(RestartMode::EnvTopicsOnly)
        .build()?;

    unit.set_mqtt_input_handler(|unit, message| async move {
        if let Some(name) = unit.io_topics().input_name(&message.topic) {
            unit.logger().debug(format!("Handled {name}")).await?;
        }
        Ok(())
    })?;

    unit.connect().await?;
    unit.run_main_cycle().await?;
    unit.disconnect().await
}
```

With the [universal test Unit](https://git.pepemoss.com/pepe/pepeunit/units/universal_test_unit) environment, `cargo run --example basic` demonstrates MQTT counters, Unit Storage, linked UnitIO queries, logs, and AES-GCM. It uses `.env` from the working directory. Call `stop_main_cycle()` to stop the periodic cycle.

## API

| API | Behavior |
| --- | --- |
| `PepeunitClient::builder` | Enables REST and MQTT independently. MQTT also enables REST for fetching the topic map and firmware. |
| `Settings`, `file_manager` | Decode the typed environment. Use `reload_settings()` to apply edits to the active file. Read custom values with `settings().get("NAME")`. |
| `set_settings_update_handler` | Apply application settings after an environment update or local settings reload. |
| `IoTopics`, `IoTopic` | Decode the versioned topic map and resolve named inputs and outputs. |
| `publish_to_topics` | Publishes bytes with the advertised QoS and reports whether the output exists. |
| `get_system_state`, `publish_state` | Collect and publish `pu_tag_version` and the available `time`, `memory`, `network`, and `cpu` metrics. |
| `Logger` | Records NDJSON entries, applies the level and line limits, caps text at 4096 UTF-8 bytes, and publishes JSON batches on the `log` output. A zero `PU_MAX_LOG_LENGTH` disables local recording. |
| `set_state_storage`, `get_state_storage` | Save and read a string in Unit Storage. |
| `get_input_by_output`, `get_units_by_ios` | Query linked inputs and Units with pagination. |
| `get_env_max_size`, `get_selected_firmware` | Read the environment limit in Unicode code points and the firmware tag selected on the instance. |
| `RestTransport`, `MqttTransport` | Allow custom transports. The built-in MQTT transport uses MQTT 3.1.1 and enables TLS on port 8883 by default. |
| `AesGcmCipher::encode`, `AesGcmCipher::decode` | Encrypt and decrypt UTF-8 data with a 16-, 24-, or 32-byte Base64 key. The wire format is `base64(nonce).base64(ciphertext_and_tag)`. |

`PU_MIN_LOG_LEVEL` defaults to `Info`. Console lines use monotonic uptime and the format `1234 ms INFO mqtt: message`. MQTT log entries use title-case levels and include the component in `text`. `Debug` records received input names and message sizes. Pending records from the current process are sent after broker subscriptions are ready. `LogSync` sends the full retained journal.

The client processes `Update`, `EnvUpdate`, `IOTopicsUpdate`, `LogSync`, and `Reset` before calling the input handler. `EnvUpdate` validates the environment and preserves the installed tag. When connection settings change, the client reconnects with the new values and saves the file after MQTT is ready. A failed connection update restores the previous settings. `IOTopicsUpdate` applies additions, removals, and QoS changes and waits for broker acknowledgements. On reconnect the client fetches the current map before subscribing. If REST is temporarily unavailable, it uses the cached map and retries the fetch.

State reports `uptime` in milliseconds since the client was created and `current_datetime` in milliseconds since the Unix epoch (UTC). It reports available and total RAM in bytes. Flash metrics describe the filesystem containing the Unit's `.env`, including container filesystems on Unix. CPU metrics include the average reported frequency in hertz and the number of logical cores. On Linux, macOS, BSD and Windows, network metrics use the system's IPv4 default route when available and fall back to IPv6. The client reads the gateway from that route and uses the matching interface for the IP and netmask. Where the route is unavailable, it can report the local IP and netmask using interface information or the source address for a numeric broker. The client omits unavailable metrics.

An `UpdateCommand` carries `pu_tag_version`, `asset_url`, and `asset_name`. The default updater downloads the selected asset and fetches `.env` separately, checks the selected tag, and stages the installation. It extracts ZIP, TAR, and TAR.GZ, or replaces the current executable with a native binary. It rolls back replaced files if installation fails. `RestartMode::Exec` starts the installed program. `EnvTopicsOnly` reloads configuration while the process stays up after an archive update. For native binaries in `EnvTopicsOnly` and for `NoRestart`, the new files take effect at the next start. Set a custom update handler for other installation layouts.

## License

AGPL-3.0-or-later.
