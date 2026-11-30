//! Write commands must reach the device in the order they were published.
//! Needs mosquitto; run with `cargo test -- --ignored`.

mod common;

use std::time::Duration;

use common::{BridgeProcess, Broker, RmodbusDevice, Watcher};
use modbus_mqtt_bridge::config::AppConfig;
use rumqttc::QoS;

#[tokio::test]
#[ignore = "requires a local mosquitto executable"]
async fn writes_reach_the_device_in_publish_order() {
    const COMMANDS: u16 = 60;

    let broker = Broker::start("ordering", None).await;
    let plc = RmodbusDevice::start(1);
    let config: AppConfig = serde_yaml::from_str(&format!(
        r"
mqtt: {{ host: 127.0.0.1, port: {}, client_id: ordering-bridge }}
sources:
  - id: plc
    host: 127.0.0.1
    port: {}
    unit_id: 1
    points:
      - {{ name: setpoint, topic: setpoint, address: 0, kind: holding, data_type: u16, access: write_only }}
",
        broker.port, plc.port
    ))
    .unwrap();
    config.validate().unwrap();

    // Subscribe to the bridge status first so the wait below cannot miss it.
    let mut watch = Watcher::start("ordering-watch", broker.port, "modbus/status").await;
    let mut bridge = BridgeProcess::start(config);
    watch
        .wait_for("modbus/status", Duration::from_secs(5), |p| p == "online")
        .await;
    // `online` is sent right after connecting; give the bridge a moment to finish
    // subscribing to `/set`.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // A quick burst of commands, as from an operator toggling a value.
    for value in 1..=COMMANDS {
        watch
            .client
            .publish(
                "modbus/plc/setpoint/set",
                QoS::AtLeastOnce,
                false,
                value.to_string(),
            )
            .await
            .unwrap();
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        while plc.write_log.lock().unwrap().len() < usize::from(COMMANDS) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("all writes should arrive");
    bridge.kill();

    let log = plc.write_log.lock().unwrap().clone();
    let expected: Vec<u16> = (1..=COMMANDS).collect();
    assert_eq!(log, expected, "writes were reordered");
    assert_eq!(
        plc.storage.read().unwrap().holdings[0],
        COMMANDS,
        "last command wins"
    );
}
