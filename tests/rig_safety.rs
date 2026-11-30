//! End-to-end tests for TLS, stale-data marking, bridge/source status and read-only
//! sources. Modbus devices are simulated with rmodbus; the broker is mosquitto.
//! Install `mosquitto` and run with `cargo test -- --ignored`.

mod common;

use std::{sync::atomic::Ordering::SeqCst, time::Duration};

use common::{BridgeProcess, Broker, RmodbusDevice, TestCerts, Watcher};
use modbus_mqtt_bridge::config::AppConfig;
use rumqttc::QoS;
use serde_json::Value;

const WAIT: Duration = Duration::from_secs(5);

fn json(payload: &str) -> Value {
    serde_json::from_str(payload).unwrap_or(Value::Null)
}

fn load(yaml: &str) -> AppConfig {
    let config: AppConfig = serde_yaml::from_str(yaml).expect("parse config");
    config.validate().expect("valid config");
    config
}

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn publishes_envelope_marks_stale_and_announces_offline() {
    let broker = Broker::start("stale", None).await;
    let device = RmodbusDevice::start(1);
    device.set_holding(0, 123);

    let config = load(&format!(
        r"
mqtt: {{ host: 127.0.0.1, port: {}, client_id: stale-bridge, base_topic: rig }}
sources:
  - id: fgs
    host: 127.0.0.1
    port: {}
    unit_id: 1
    poll_interval_ms: 100
    request_timeout_ms: 300
    read_only: true
    points:
      - {{ name: lel, topic: gas/lel, address: 0, kind: holding, data_type: u16, retain: true }}
",
        broker.port, device.port
    ));

    let mut watch = Watcher::start("stale-watch", broker.port, "rig/#").await;
    let mut bridge = BridgeProcess::start(config);

    // Bridge and source come online; the reading is wrapped with ts and quality.
    watch.wait_for("rig/status", WAIT, |p| p == "online").await;
    watch
        .wait_for("rig/fgs/status", WAIT, |p| p == "online")
        .await;
    let (good, _) = watch
        .wait_for("rig/fgs/gas/lel", WAIT, |p| json(p)["quality"] == "good")
        .await;
    let good = json(&good);
    assert_eq!(good["value"], 123);
    let good_ts = good["ts"].as_u64().expect("ts is unix ms");
    assert!(good_ts > 1_600_000_000_000);

    // The panel dies: the reading is re-published as stale with its original
    // timestamp, and the source is marked stale.
    device.down.store(true, SeqCst);
    let (stale, _) = watch
        .wait_for("rig/fgs/gas/lel", WAIT, |p| json(p)["quality"] == "stale")
        .await;
    let stale = json(&stale);
    assert_eq!(stale["value"], 123, "stale keeps the last value");
    assert!(
        stale["ts"].as_u64().unwrap() <= good_ts + 1_000,
        "ts is the last good read"
    );
    watch
        .wait_for("rig/fgs/status", WAIT, |p| p == "stale")
        .await;

    // A late subscriber gets the stale marker, not the last good reading.
    let mut late = Watcher::start("stale-late", broker.port, "rig/fgs/gas/lel").await;
    let (retained, retain_flag) = late.wait_for("rig/fgs/gas/lel", WAIT, |_| true).await;
    assert!(retain_flag);
    assert_eq!(json(&retained)["quality"], "stale");

    // The panel recovers.
    device.down.store(false, SeqCst);
    device.set_holding(0, 7);
    let (recovered, _) = watch
        .wait_for("rig/fgs/gas/lel", WAIT, |p| json(p)["quality"] == "good")
        .await;
    assert_eq!(json(&recovered)["value"], 7);
    watch
        .wait_for("rig/fgs/status", WAIT, |p| p == "online")
        .await;

    // The bridge dies without a clean disconnect: the broker publishes its last will.
    bridge.kill();
    watch
        .wait_for("rig/status", Duration::from_secs(10), |p| p == "offline")
        .await;
    // Retained, so anything that subscribes later also sees the bridge is down.
    let mut late = Watcher::start("offline-late", broker.port, "rig/status").await;
    let (status, retain_flag) = late.wait_for("rig/status", WAIT, |_| true).await;
    assert_eq!(status, "offline");
    assert!(retain_flag);
}

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn point_state_is_not_retained_by_default() {
    let broker = Broker::start("noretain", None).await;
    let device = RmodbusDevice::start(1);
    device.set_holding(0, 55);
    let config = load(&format!(
        r"
mqtt: {{ host: 127.0.0.1, port: {}, client_id: noretain-bridge }}
sources:
  - id: s
    host: 127.0.0.1
    port: {}
    unit_id: 1
    poll_interval_ms: 100
    points:
      - {{ name: p, topic: p, address: 0, kind: holding, data_type: u16 }}
",
        broker.port, device.port
    ));
    let mut watch = Watcher::start("noretain-watch", broker.port, "modbus/#").await;
    let mut bridge = BridgeProcess::start(config);
    let (_, retain_flag) = watch
        .wait_for("modbus/s/p", WAIT, |p| json(p)["value"] == 55)
        .await;
    assert!(!retain_flag);
    bridge.kill();
}

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn read_only_source_never_writes() {
    let broker = Broker::start("readonly", None).await;
    let esd = RmodbusDevice::start(1);
    let plc = RmodbusDevice::start(1);

    // The ESD point says read_write, but the source switch must win.
    let config = load(&format!(
        r"
mqtt: {{ host: 127.0.0.1, port: {}, client_id: readonly-bridge }}
sources:
  - id: esd
    host: 127.0.0.1
    port: {}
    unit_id: 1
    read_only: true
    points:
      - {{ name: trip, topic: trip, address: 3, kind: coil, data_type: bool, access: read_write }}
  - id: plc
    host: 127.0.0.1
    port: {}
    unit_id: 1
    points:
      - {{ name: pump, topic: pump, address: 3, kind: coil, data_type: bool, access: read_write }}
",
        broker.port, esd.port, plc.port
    ));
    let mut watch = Watcher::start("readonly-watch", broker.port, "modbus/#").await;
    let mut bridge = BridgeProcess::start(config);
    watch
        .wait_for("modbus/status", WAIT, |p| p == "online")
        .await;
    watch.wait_for("modbus/plc/pump", WAIT, |_| true).await;

    for topic in ["modbus/esd/trip/set", "modbus/plc/pump/set"] {
        watch
            .client
            .publish(topic, QoS::AtLeastOnce, false, "true")
            .await
            .unwrap();
    }

    // The writable PLC gets its write, which proves commands are flowing...
    watch
        .wait_for("modbus/plc/pump", WAIT, |p| json(p)["value"] == true)
        .await;
    assert!(plc.coil(3));
    assert_eq!(plc.writes.load(SeqCst), 1);
    // ...and the read-only ESD panel received none.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        esd.writes.load(SeqCst),
        0,
        "no write may reach a read_only source"
    );
    assert!(!esd.coil(3));
    bridge.kill();
}

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn connects_to_broker_over_tls() {
    let certs = TestCerts::generate("broker");
    let broker = Broker::start("tls", Some(&certs)).await;
    let device = RmodbusDevice::start(1);
    device.set_holding(0, 9);

    // The bridge uses only the TLS listener; the watcher reads on the plain one.
    let config = load(&format!(
        r"
mqtt:
  host: localhost
  port: {}
  client_id: tls-bridge
  tls: {{ ca_file: {} }}
sources:
  - id: s
    host: 127.0.0.1
    port: {}
    unit_id: 1
    poll_interval_ms: 100
    points:
      - {{ name: p, topic: p, address: 0, kind: holding, data_type: u16 }}
",
        broker.tls_port.unwrap(),
        certs.ca.display(),
        device.port
    ));
    let mut watch = Watcher::start("tls-watch", broker.port, "modbus/#").await;
    let mut bridge = BridgeProcess::start(config);
    watch
        .wait_for("modbus/status", WAIT, |p| p == "online")
        .await;
    watch
        .wait_for("modbus/s/p", WAIT, |p| json(p)["value"] == 9)
        .await;
    bridge.kill();
}

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn retained_set_commands_are_not_replayed_on_connect() {
    let broker = Broker::start("retained-set", None).await;
    let plc = RmodbusDevice::start(1);
    let yaml = format!(
        r"
mqtt: {{ host: 127.0.0.1, port: {}, client_id: retained-set-bridge }}
sources:
  - id: plc
    host: 127.0.0.1
    port: {}
    unit_id: 1
    poll_interval_ms: 100
    points:
      - {{ name: setpoint, topic: setpoint, address: 0, kind: holding, data_type: u16, access: read_write }}
",
        broker.port, plc.port
    );
    let mut watch = Watcher::start("retained-set-watch", broker.port, "modbus/#").await;

    // A command left retained on the broker before the bridge starts.
    watch
        .client
        .publish("modbus/plc/setpoint/set", QoS::AtLeastOnce, true, "11")
        .await
        .unwrap();
    watch
        .wait_for("modbus/plc/setpoint/set", WAIT, |p| p == "11")
        .await;

    let mut bridge = BridgeProcess::start(load(&yaml));
    watch
        .wait_for("modbus/status", WAIT, |p| p == "online")
        .await;
    watch
        .wait_for("modbus/plc/setpoint", WAIT, |p| json(p)["value"] == 0)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        plc.writes.load(SeqCst),
        0,
        "retained command must not run on connect"
    );

    // A live command still runs, even when its publisher sets retain.
    watch
        .client
        .publish("modbus/plc/setpoint/set", QoS::AtLeastOnce, true, "22")
        .await
        .unwrap();
    watch
        .wait_for("modbus/plc/setpoint", WAIT, |p| json(p)["value"] == 22)
        .await;
    assert_eq!(plc.writes.load(SeqCst), 1);

    // After a restart, the broker replays `22`; it must not be written again.
    bridge.kill();
    watch
        .wait_for("modbus/status", WAIT, |p| p == "offline")
        .await;
    plc.set_holding(0, 5);
    let mut bridge = BridgeProcess::start(load(&yaml));
    watch
        .wait_for("modbus/status", WAIT, |p| p == "online")
        .await;
    watch
        .wait_for("modbus/plc/setpoint", WAIT, |p| json(p)["value"] == 5)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        plc.writes.load(SeqCst),
        1,
        "reconnect must not replay the last write"
    );
    bridge.kill();
}
