# Pepeunit Rust client

An asynchronous client for Pepeunit Units over REST and MQTT. It runs on Tokio and uses the system TLS trust store. The crate provides the device settings, firmware updates, logging, telemetry, and AES-GCM wire format used by Pepeunit.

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

REST requests use the fixed `/api/v1` path at the instance selected by `PU_HTTP_TYPE` and `PU_DOMAIN`.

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
            unit.logger().info(format!("Received {name}")).await?;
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
| `IoTopics`, `IoTopic` | Decode the versioned topic map and resolve named inputs and outputs. |
| `publish_to_topics` | Publishes bytes with the advertised QoS and reports whether the output exists. |
| `get_system_state`, `publish_state` | Collect and publish `pu_tag_version` and the available `time`, `memory`, `network`, and `cpu` metrics. |
| `Logger` | Records NDJSON entries, applies the level and line limits, and publishes JSON batches on the `log` output. |
| `set_state_storage`, `get_state_storage` | Save and read a string in Unit Storage. |
| `get_input_by_output`, `get_units_by_ios` | Query linked inputs and Units with pagination. |
| `RestTransport`, `MqttTransport` | Allow custom transports. The built-in MQTT transport uses MQTT 3.1.1 and enables TLS on port 8883 by default. |
| `AesGcmCipher::encode`, `AesGcmCipher::decode` | Encrypt and decrypt UTF-8 data with a 16-, 24-, or 32-byte Base64 key. The wire format is `base64(nonce).base64(ciphertext_and_tag)`. |

The client processes `Update`, `EnvUpdate`, `IOTopicsUpdate`, `LogSync`, and `Reset` commands before calling the input handler. `EnvUpdate` reloads the settings while preserving the installed commit. The REST client uses the updated settings on each call, and MQTT uses the current token on reconnect. `IOTopicsUpdate` replaces input subscriptions and output addresses. The latest subscriptions are reapplied on reconnect.

State reports `uptime` in milliseconds since the client was created and `current_datetime` in milliseconds since the Unix epoch (UTC). It reports available and total RAM in bytes. Flash metrics describe the filesystem containing the Unit's `.env`. CPU metrics include the average reported frequency in hertz and the number of logical cores. On Linux, network metrics describe the interface used by the lowest-metric active IPv4 default route. The client omits unavailable metrics.

An `UpdateCommand` carries `pu_tag_version`, `asset_url`, and `asset_name`. The default updater downloads the selected asset and fetches `.env` separately. It extracts ZIP, TAR, and TAR.GZ, or replaces the current executable with a native binary. `RestartMode::Exec` starts the installed program, `EnvTopicsOnly` reloads configuration while the process stays up, and `NoRestart` prepares the files for the next start. Set a custom update handler for other installation layouts.

## License

AGPL-3.0-or-later.
