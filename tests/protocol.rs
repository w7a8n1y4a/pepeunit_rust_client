use std::{
    fs,
    io::{Cursor, Write},
    time::Instant,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, write::GzEncoder};
use pepeunit_client::{
    AesGcmCipher, IoTopics, LogLevel, Logger, PepeunitClient, QoS, RestartMode, Settings,
    SettingsHandle, SystemState, file_manager,
};
use serde_json::json;

#[test]
fn reads_typed_environment_and_requires_versioned_topics() {
    let source = r#"
PU_MQTT_PORT=1884
PU_TAG_VERSION="00123"
ENABLED=true
RAW=device-01
OBJECT='{"label":"Bob\'s device","value":3}'
ARRAY='[null,1,false]'
TEXT="first\nsecond"
"#;
    let settings = Settings::from_env(source).unwrap();
    assert_eq!(settings.pu_mqtt_port, 1884);
    assert_eq!(settings.pu_state_send_interval, 60);
    assert_eq!(settings.pu_tag_version, "00123");
    assert_eq!(settings.get("ENABLED"), Some(&json!(true)));
    assert_eq!(settings.get("RAW"), Some(&json!("device-01")));
    assert_eq!(
        settings.get("OBJECT"),
        Some(&json!({"label":"Bob's device","value":3}))
    );
    assert_eq!(settings.get("ARRAY"), Some(&json!([null, 1, false])));
    assert_eq!(settings.get("TEXT"), Some(&json!("first\nsecond")));
    assert!(Settings::from_env("VALUE=1\nVALUE=2").is_err());
    assert!(Settings::from_env("VALUE='true'").is_err());
    assert!(Settings::from_env("PU_STATE_SEND_INTERVAL=0").is_err());
    assert!(Settings::from_env("PU_HTTP_TYPE=ftp").is_err());

    let topics = "version: 1\ninput:\n  update:\n    topic: unit.example/12345678-9abc-4def-8123-456789abcdef\n    qos: 1\noutput: {}\n";
    let decoded = IoTopics::from_yaml(topics).unwrap();
    let update = &decoded.input["update"];
    assert_eq!(update.qos(), QoS::AtLeastOnce);
    assert_eq!(decoded.input_name(update.topic()), Some("update"));
    assert!(IoTopics::from_yaml(topics.replace("version: 1", "version: true")).is_err());
    assert!(IoTopics::from_yaml(topics.replace("qos: 1", "qos: 2")).is_err());
    assert!(IoTopics::from_yaml(topics.replace("unit.example/", "unit+#/")).is_err());
}

#[tokio::test]
async fn state_reports_nested_metrics_and_elapsed_time() {
    let directory = tempfile::tempdir().unwrap();
    let env = directory.path().join(".env");
    fs::write(&env, "PU_TAG_VERSION=v1.6.1\n").unwrap();
    let started = Instant::now();
    let client = PepeunitClient::builder(env, directory.path().join("log.ndjson"))
        .build()
        .unwrap();

    let before = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap();
    let state = serde_json::to_value(client.get_system_state().await.unwrap()).unwrap();
    let after = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap();
    assert_eq!(state["pu_tag_version"], "v1.6.1");
    assert!(u128::from(state["time"]["uptime"].as_u64().unwrap()) <= started.elapsed().as_millis());
    let datetime = state["time"]["current_datetime"].as_u64().unwrap();
    assert!((before..=after).contains(&datetime));
    assert!(state.as_object().unwrap().keys().all(|key| {
        matches!(
            key.as_str(),
            "pu_tag_version" | "time" | "memory" | "network" | "cpu"
        )
    }));

    let minimal = json!({"pu_tag_version": "v1.6.1"});
    let decoded: SystemState = serde_json::from_value(minimal.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), minimal);
    assert!(serde_json::from_value::<SystemState>(json!({"time": {"uptime": 0}})).is_err());
}

#[test]
fn aes_gcm_accepts_the_wire_format_and_all_supported_key_sizes() {
    let key = STANDARD.encode([0; 16]);
    let encoded = "AAAAAAAAAAAAAAAA.WOL8zvp+MGE2fx1XpOdFWg==";
    assert_eq!(AesGcmCipher::decode(encoded, &key).unwrap(), "");
    for size in [16, 24, 32] {
        let key = STANDARD.encode(vec![22; size]);
        let encoded = AesGcmCipher::encode("Pepeunit 🐸", &key).unwrap();
        assert_eq!(AesGcmCipher::decode(&encoded, &key).unwrap(), "Pepeunit 🐸");
        assert!(AesGcmCipher::decode(&encoded, &STANDARD.encode(vec![21; size])).is_err());
    }
}

#[tokio::test]
async fn logger_filters_and_keeps_the_latest_entries() {
    let directory = tempfile::tempdir().unwrap();
    let settings = SettingsHandle::new(Settings::from_env("PU_MAX_LOG_LENGTH=2\n").unwrap());
    assert_eq!(settings.current().pu_min_log_level, "Info");
    let logger = Logger::new(directory.path().join("log.ndjson"), settings.clone(), false);
    logger.debug("ignored").await.unwrap();
    logger.info("first").await.unwrap();
    logger.warning("second").await.unwrap();
    logger.critical("third").await.unwrap();
    let entries = logger.get_full_log().await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].level, LogLevel::Warning);
    assert_eq!(entries[1].text, "unit: third");
    let long = "x".repeat(4089);
    logger.info(long.clone() + "🐸").await.unwrap();
    assert_eq!(
        logger.get_full_log().await.unwrap()[1].text,
        format!("unit: {long}")
    );
    logger.reset_log().await.unwrap();
    settings.replace(Settings::from_env("PU_MAX_LOG_LENGTH=0").unwrap());
    logger.info("discarded").await.unwrap();
    assert_eq!(logger.iter_log().unwrap().count(), 0);
}

#[tokio::test]
async fn firmware_reload_uses_the_server_environment_after_validating_the_release_archive() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let directory = tempfile::tempdir().unwrap();
    let env = directory.path().join("device.env");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let domain = listener.local_addr().unwrap();
    let unit = "12345678-9abc-4def-8123-456789abcdef";
    let token = "header.eyJ0eXBlIjoiVW5pdCIsInV1aWQiOiIxMjM0NTY3OC05YWJjLTRkZWYtODEyMy00NTY3ODlhYmNkZWYifQ.signature";
    let base = format!("PU_DOMAIN={domain}\nPU_HTTP_TYPE=http\nPU_AUTH_TOKEN={token}\n");
    fs::write(&env, format!("{base}PU_TAG_VERSION=old\n")).unwrap();
    let server = tokio::spawn(async move {
        for (endpoint, body) in [
            ("env", format!("{base}PU_TAG_VERSION=new\nINTERVAL=17\n")),
            ("env", format!("{base}PU_TAG_VERSION=new\nINTERVAL=17\n")),
            ("topics", "version: 1\ninput: {}\noutput: {}\n".into()),
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(
                line.trim_end(),
                format!("GET /api/v1/units/{unit}/{endpoint} HTTP/1.1")
            );
            loop {
                line.clear();
                assert!(socket.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            socket
                .into_inner()
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    let client = PepeunitClient::builder(&env, directory.path().join("log.ndjson"))
        .enable_rest()
        .restart_mode(RestartMode::EnvTopicsOnly)
        .build()
        .unwrap();

    let mut archive = tar::Builder::new(Vec::new());
    for (name, data) in [
        (".env", &b"PU_TAG_VERSION=from-archive\n"[..]),
        ("program/main.rs", &b"fn main() {}\n"[..]),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        archive
            .append_data(&mut header, name, Cursor::new(data))
            .unwrap();
    }
    let mut gzip = GzEncoder::new(Vec::new(), Compression::best());
    gzip.write_all(&archive.into_inner().unwrap()).unwrap();
    let compressed = gzip.finish().unwrap();

    let path = directory.path().join("firmware.tar.gz");
    fs::write(&path, &compressed[..compressed.len() - 3]).unwrap();
    assert!(client.update_device_program(&path, "new").await.is_err());
    assert_eq!(client.settings().pu_tag_version, "old");
    assert!(!directory.path().join("program/main.rs").exists());

    fs::write(&path, &compressed).unwrap();
    client.update_device_program(&path, "new").await.unwrap();
    assert_eq!(client.settings().pu_tag_version, "new");
    assert_eq!(file_manager::read_env(&env).unwrap()["INTERVAL"], 17);
    assert!(directory.path().join("program/main.rs").is_file());
    assert!(path.exists());
    server.await.unwrap();
}
