//! Config validation for TLS, status topics and read-only sources.

use modbus_mqtt_bridge::config::{AppConfig, KeyExchange};

fn parse(yaml: &str) -> AppConfig {
    serde_yaml::from_str(yaml).expect("parse config")
}

fn error(config: &AppConfig) -> String {
    format!(
        "{:#}",
        config.validate().expect_err("validation should fail")
    )
}

const POINT: &str = "      - { name: p, topic: p, address: 0, kind: holding, data_type: u16 }";

#[test]
fn port_defaults_to_8883_with_tls_and_1883_without() {
    let plain = parse(&format!(
        "mqtt: {{ host: b }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert_eq!(plain.mqtt.port(), 1883);
    assert!(plain.mqtt.tls.is_none());

    let tls = parse(&format!(
        "mqtt: {{ host: b, tls: {{ ca_file: /c.pem }} }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert_eq!(tls.mqtt.port(), 8883);
    let settings = tls.mqtt.tls.as_ref().unwrap();
    assert_eq!(
        settings.key_exchange,
        KeyExchange::Hybrid,
        "hybrid is the default"
    );

    let explicit = parse(&format!(
        "mqtt: {{ host: b, port: 9000, tls: {{ ca_file: /c.pem, key_exchange: post_quantum_only }} }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert_eq!(explicit.mqtt.port(), 9000);
    assert_eq!(
        explicit.mqtt.tls.unwrap().key_exchange,
        KeyExchange::PostQuantumOnly
    );
}

#[test]
fn validate_requires_client_cert_and_key_together() {
    let config = parse(&format!(
        "mqtt: {{ host: b, tls: {{ ca_file: /c.pem, client_cert_file: /cert.pem }} }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert!(error(&config).contains("must be set together"));
}

#[test]
fn validate_rejects_point_topic_that_collides_with_source_status() {
    let config = parse(
        "mqtt: { host: b }\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n      - { name: p, topic: status, address: 0, kind: holding, data_type: u16 }\n",
    );
    assert!(error(&config).contains("reserved for the source status"));
}

#[test]
fn validate_rejects_write_only_point_on_read_only_source() {
    let config = parse(
        "mqtt: { host: b }\nsources:\n  - id: esd\n    host: 127.0.0.1\n    unit_id: 1\n    read_only: true\n    points:\n      - { name: trip, topic: trip, address: 0, kind: coil, data_type: bool, access: write_only }\n",
    );
    assert!(error(&config).contains("read_only but point 'trip' is write_only"));
}

#[test]
fn read_only_source_overrides_read_write_points() {
    let config = parse(
        "mqtt: { host: b }\nsources:\n  - id: esd\n    host: 127.0.0.1\n    unit_id: 1\n    read_only: true\n    points:\n      - { name: trip, topic: trip, address: 0, kind: coil, data_type: bool, access: read_write }\n",
    );
    config
        .validate()
        .expect("read_write points are allowed and read-only");
    let source = &config.sources[0];
    assert!(!source.can_write(&source.points[0]));
}

#[test]
fn status_topics() {
    let config = parse(&format!(
        "mqtt: {{ host: b, base_topic: rig/ }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert_eq!(config.mqtt.bridge_status_topic(), "rig/status");
    assert_eq!(config.mqtt.source_status_topic("fgs"), "rig/fgs/status");
}

#[test]
fn retain_defaults_to_off() {
    let config = parse(&format!(
        "mqtt: {{ host: b }}\nsources:\n  - id: s\n    host: 127.0.0.1\n    unit_id: 1\n    points:\n{POINT}\n"
    ));
    assert!(!config.sources[0].points[0].retain());
}
