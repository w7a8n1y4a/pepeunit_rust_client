use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use pepeunit_client::{AesGcmCipher, LogLevel, MqttOptions, PageRequest, PepeunitClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = PepeunitClient::builder(".env", "log.ndjson")
        .enable_mqtt(MqttOptions::default())
        .cycle_interval(Duration::from_secs(1))
        .build()?;
    client.set_mqtt_input_handler(|client, message| async move {
        if client.io_topics().input_name(&message.topic) == Some("input_counter") {
            match std::str::from_utf8(&message.payload)?.parse::<i64>() {
                Ok(value) => {
                    client
                        .logger()
                        .log(
                            LogLevel::Debug,
                            format!("Received input_counter: {value}"),
                            true,
                        )
                        .await?
                }
                Err(error) => {
                    client
                        .logger()
                        .error(format!("Expected an integer: {error}"))
                        .await?
                }
            }
        }
        Ok(())
    })?;
    let counter = Arc::new(Mutex::new((None::<Instant>, 0_u64)));
    client.set_output_handler(move |client| {
        let counter = counter.clone();
        async move {
            let settings = client.settings();
            let interval = settings
                .get("DELAY_PUB_MSG")
                .and_then(serde_json::Value::as_f64)
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                .unwrap_or(Duration::from_secs(1));
            let value = {
                let mut counter = counter.lock().expect("Counter lock poisoned");
                if counter.0.is_some_and(|sent| sent.elapsed() < interval) {
                    return Ok(());
                }
                let value = counter.1;
                *counter = (Some(Instant::now()), value + 1);
                value
            };
            client
                .publish_to_topics("output_counter", value.to_string())
                .await?;
            client
                .logger()
                .log(
                    LogLevel::Debug,
                    format!("Sent output_counter: {value}"),
                    true,
                )
                .await
        }
    });
    client.connect().await?;

    client.set_state_storage("Pepeunit client example").await?;
    client
        .logger()
        .info(format!(
            "Stored state: {}",
            client.get_state_storage().await?
        ))
        .await?;
    if let Some(output) = client.io_topics().output.get("output_counter") {
        let inputs = client
            .get_input_by_output(output.topic(), PageRequest::default())
            .await?;
        let uuids: Vec<_> = inputs.unit_ios.iter().map(|input| input.uuid).collect();
        let units = client
            .get_units_by_ios(&uuids, PageRequest::default())
            .await?;
        for unit in units.units {
            client
                .logger()
                .info(format!("Linked Unit {} ({})", unit.name, unit.uuid))
                .await?;
        }
    }
    let settings = client.settings();
    if !settings.pu_encrypt_key.is_empty() {
        let encrypted = AesGcmCipher::encode("Pepeunit cipher example", &settings.pu_encrypt_key)?;
        let decoded = AesGcmCipher::decode(&encrypted, &settings.pu_encrypt_key)?;
        client
            .logger()
            .info(format!("Decoded message: {decoded}"))
            .await?;
    }

    let cycle = client.run_main_cycle();
    tokio::pin!(cycle);
    let result = tokio::select! {
        result = &mut cycle => result,
        signal = tokio::signal::ctrl_c() => {
            signal?;
            client.stop_main_cycle();
            cycle.await
        }
    };
    client.disconnect().await?;
    result?;
    Ok(())
}
