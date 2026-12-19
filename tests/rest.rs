use std::time::Duration;

use pepeunit_client::{PageRequest, PepeunitClient};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};
use uuid::Uuid;

const UNIT: &str = "12345678-9abc-4def-8123-456789abcdef";
const INPUT: &str = "12345678-9abc-4def-8123-456789abcdee";
const OUTPUT: &str = "12345678-9abc-4def-8123-456789abcded";
const TOKEN: &str = "header.eyJ0eXBlIjoiVW5pdCIsInV1aWQiOiIxMjM0NTY3OC05YWJjLTRkZWYtODEyMy00NTY3ODlhYmNkZWYifQ.signature";

#[tokio::test]
async fn rest_uses_the_unit_contract_and_updates_its_settings() {
    timeout(Duration::from_secs(10), run_requests())
        .await
        .unwrap();
}

async fn run_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let domain = listener.local_addr().unwrap();
    let env = format!(
        "PU_DOMAIN={domain}\nPU_HTTP_TYPE=http\nPU_AUTH_TOKEN={TOKEN}\nPU_TAG_VERSION=installed\nINTERVAL=1\n",
    );
    let asset_path = format!(
        "/api/v1/units/{UNIT}/firmware/asset?repository_tag_uuid={OUTPUT}&asset_name=linux.zip"
    );
    let requests = [
        (
            format!("GET /api/v1/units/{UNIT}/env"),
            "text/plain",
            env.replace("installed", "target")
                .replace("INTERVAL=1", "INTERVAL=37"),
            "",
        ),
        (
            format!("GET /api/v1/units/{UNIT}/topics"),
            "application/yaml",
            format!("version: 1\ninput: {{}}\noutput:\n  state:\n    topic: domain/{OUTPUT}\n"),
            "",
        ),
        (
            format!("GET /api/v1/units/{UNIT}/env/max-size"),
            "application/json",
            r#"{"max_chars":820}"#.into(),
            "",
        ),
        (
            format!("GET /api/v1/units/{UNIT}/firmware"),
            "application/json",
            format!(r#"{{"uuid":"{OUTPUT}","tag_name":"target"}}"#),
            "",
        ),
        (
            format!("GET {asset_path}"),
            "application/octet-stream",
            "firmware".into(),
            "",
        ),
        (
            format!("PUT /api/v1/units/{UNIT}/storage"),
            "application/json",
            "".into(),
            r#"{"state":"ready"}"#,
        ),
        (
            format!("GET /api/v1/units/{UNIT}/storage"),
            "application/json",
            r#""ready""#.into(),
            "",
        ),
        (
            format!(
                "GET /api/v1/unit-io?order_by_create_date=desc&output_uuid={OUTPUT}&limit=10&offset=2"
            ),
            "application/json",
            format!(
                r#"{{"count":7,"unit_ios":[{{"uuid":"{INPUT}","topic_name":"counter","unit_uuid":"{UNIT}"}}]}}"#
            ),
            "",
        ),
        (
            format!(
                "GET /api/v1/units?is_include_output_unit_ios=true&order_by_unit_name=asc&order_by_create_date=desc&order_by_last_update=desc&limit=10&offset=2&unit_io_uuids={INPUT}&unit_io_uuids={OUTPUT}"
            ),
            "application/json",
            format!(
                r#"{{"count":1,"units":[{{"uuid":"{UNIT}","name":"Device","unit_ios":[],"selected_tag_name":"target"}}]}}"#
            ),
            "",
        ),
    ];
    let server = tokio::spawn(async move {
        for (request, accept, body, expected_body) in requests {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line.trim_end(), format!("{request} HTTP/1.1"));
            let mut headers = Vec::new();
            loop {
                line.clear();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                headers.push(line.trim_end().to_owned());
            }
            if accept == "application/octet-stream" {
                assert!(headers.contains(&format!("authorization: Bearer {TOKEN}")));
            } else {
                assert!(headers.contains(&format!("x-auth-token: {TOKEN}")));
            }

            assert!(headers.contains(&format!("accept: {accept}")));
            if !expected_body.is_empty() {
                assert!(headers.contains(&"content-type: application/json".to_owned()));
                let mut payload = vec![0; expected_body.len()];
                reader.read_exact(&mut payload).await.unwrap();
                assert_eq!(payload, expected_body.as_bytes());
            }
            let response = if request.starts_with("PUT ") {
                "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_owned()
            } else {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {accept}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len(),
                )
            };
            reader
                .into_inner()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });

    let directory = tempfile::tempdir().unwrap();
    let env_path = directory.path().join(".env");
    std::fs::write(&env_path, env).unwrap();
    let client = PepeunitClient::builder(&env_path, directory.path().join("log.ndjson"))
        .enable_rest()
        .console_log(false)
        .build()
        .unwrap();
    client.download_env(&env_path).await.unwrap();
    assert_eq!(client.settings().pu_tag_version, "installed");
    assert_eq!(client.settings().get("INTERVAL").unwrap(), 37);
    assert_eq!(
        pepeunit_client::Settings::load_from_file(&env_path)
            .unwrap()
            .pu_tag_version,
        "installed"
    );
    client.refresh_io_topics().await.unwrap();
    assert_eq!(
        client.io_topics().output["state"].topic(),
        format!("domain/{OUTPUT}")
    );
    assert_eq!(client.get_env_max_size().await.unwrap(), 820);
    let selected = client.get_selected_firmware().await.unwrap();
    assert_eq!(selected.uuid.to_string(), OUTPUT);
    assert_eq!(selected.tag_name, "target");

    let archive = directory.path().join("firmware.tgz");
    client
        .download_update(&format!("http://{domain}{asset_path}"), &archive)
        .await
        .unwrap();
    assert_eq!(std::fs::read(archive).unwrap(), b"firmware");
    client.set_state_storage("ready").await.unwrap();
    assert_eq!(client.get_state_storage().await.unwrap(), "ready");
    let page = PageRequest {
        limit: 10,
        offset: 2,
    };
    let linked = client
        .get_input_by_output(&format!("domain/{OUTPUT}"), page)
        .await
        .unwrap();
    assert_eq!(linked.count, 7);
    assert_eq!(linked.unit_ios[0].uuid.to_string(), INPUT);
    let units = client
        .get_units_by_ios(
            &[linked.unit_ios[0].uuid, Uuid::parse_str(OUTPUT).unwrap()],
            page,
        )
        .await
        .unwrap();
    assert_eq!(units.units[0].name, "Device");
    assert_eq!(units.units[0].attributes["selected_tag_name"], "target");
    assert_eq!(client.get_units_by_ios(&[], page).await.unwrap().count, 0);
    server.await.unwrap();
}
