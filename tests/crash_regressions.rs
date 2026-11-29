//! Regression tests for inputs that used to panic or stop the bridge.

use modbus_mqtt_bridge::{
    config::{Access, AppConfig, DataType, Encoding, PointConfig, RegisterKind},
    modbus_codec::decode_point,
};

fn config_with_point(source_id: &str, point_yaml: &str) -> AppConfig {
    let raw = format!(
        r#"
mqtt:
  host: localhost
sources:
  - id: "{source_id}"
    host: 127.0.0.1
    unit_id: 1
    points:
      - name: p1
        topic: t1
{point_yaml}
"#
    );
    serde_yaml::from_str(&raw).expect("parse config")
}

fn validation_error(config: &AppConfig) -> String {
    // `{:#}` includes the whole anyhow context chain.
    format!(
        "{:#}",
        config.validate().expect_err("validation should fail")
    )
}

fn point(data_type: DataType, count: Option<u16>) -> PointConfig {
    PointConfig {
        name: "p".into(),
        topic: "t".into(),
        address: 0,
        kind: RegisterKind::Holding,
        data_type,
        access: Access::ReadWrite,
        count,
        encoding: Encoding::default(),
        scale: None,
        offset: None,
        retain: None,
    }
}

#[test]
fn decode_32bit_type_with_one_register_errors_instead_of_panicking() {
    for data_type in [DataType::U32, DataType::I32, DataType::F32] {
        let result = decode_point(&point(data_type, Some(1)), None, Some(&[1]));
        assert!(
            result.is_err(),
            "{data_type:?} with count 1 must be an error"
        );
    }
}

#[test]
fn decode_with_zero_count_errors_instead_of_panicking() {
    for data_type in [
        DataType::Bool,
        DataType::U16,
        DataType::I16,
        DataType::U32,
        DataType::String,
        DataType::RawU16,
    ] {
        let result = decode_point(&point(data_type, Some(0)), None, Some(&[]));
        assert!(
            result.is_err(),
            "{data_type:?} with count 0 must be an error"
        );
    }
}

#[test]
fn validate_rejects_zero_count() {
    let config = config_with_point(
        "s",
        "        address: 0\n        kind: holding\n        data_type: raw_u16\n        count: 0",
    );
    assert!(validation_error(&config).contains("count must be greater than 0"));
}

#[test]
fn validate_rejects_count_that_does_not_match_fixed_width_type() {
    for (data_type, count) in [("u32", 1), ("f32", 3), ("u16", 2)] {
        let config = config_with_point(
            "s",
            &format!(
                "        address: 0\n        kind: holding\n        data_type: {data_type}\n        count: {count}"
            ),
        );
        assert!(
            validation_error(&config).contains("needs exactly"),
            "{data_type} with count {count} should be rejected"
        );
    }
}

#[test]
fn validate_rejects_counts_over_modbus_limits() {
    let read = config_with_point(
        "s",
        "        address: 0\n        kind: input\n        data_type: raw_u16\n        count: 126",
    );
    assert!(validation_error(&read).contains("registers per read"));

    let write = config_with_point(
        "s",
        "        address: 0\n        kind: holding\n        data_type: string\n        count: 124",
    );
    assert!(validation_error(&write).contains("registers per write"));

    let bits = config_with_point(
        "s",
        "        address: 0\n        kind: coil\n        data_type: bool\n        count: 2001",
    );
    assert!(validation_error(&bits).contains("bits per read"));
}

#[test]
fn validate_rejects_point_past_end_of_address_space() {
    let config = config_with_point(
        "s",
        "        address: 65535\n        kind: holding\n        data_type: u32",
    );
    assert!(validation_error(&config).contains("address space"));
}

#[test]
fn validate_accepts_point_ending_at_last_address() {
    let config = config_with_point(
        "s",
        "        address: 65534\n        kind: holding\n        data_type: u32",
    );
    config
        .validate()
        .expect("last two registers are addressable");
}

#[test]
fn validate_rejects_topic_separators_and_wildcards_in_source_id() {
    // A '/' in the source id used to mis-split `/set` topics into an unknown
    // source, which made the bridge exit.
    for id in ["plant/a", "plant+", "plant#"] {
        let config = config_with_point(
            id,
            "        address: 0\n        kind: holding\n        data_type: u16",
        );
        assert!(
            validation_error(&config).contains("must not contain"),
            "source id '{id}' should be rejected"
        );
    }
}

#[test]
fn validate_still_accepts_example_config() {
    let raw = include_str!("../config/config.example.yml");
    let config: AppConfig = serde_yaml::from_str(raw).expect("parse example config");
    config.validate().expect("example config stays valid");
}
