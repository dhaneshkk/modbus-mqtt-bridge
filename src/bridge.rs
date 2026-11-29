use std::{
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use rumqttc::{
    AsyncClient, ClientError, Event, EventLoop, Incoming, MqttOptions, Publish, QoS,
    SubscribeReasonCode,
};
use serde_json::Value;
use tokio::{net::TcpStream, sync::mpsc, time};
use tokio_modbus::{client::tcp, prelude::*};
use tracing::{debug, error, info, warn};

use crate::{
    config::{AppConfig, PointConfig, RegisterKind, SourceConfig},
    modbus_codec::{EncodedWrite, decode_point, encode_write_payload, register_count},
    readiness,
};

/// Internal command payload for MQTT `/set` messages.
///
/// The event loop decodes incoming MQTT publishes into this structure and forwards
/// them to the write handler via channel.
#[derive(Debug, Clone)]
pub struct RpcCommand {
    pub source_id: String,
    pub point_topic: String,
    pub payload: Value,
}

/// Starts the bridge runtime.
///
/// This sets up:
/// - one shared MQTT client and event loop
/// - one polling task per configured Modbus source
/// - one command-processing loop for incoming `/set` writes
pub async fn run(config: AppConfig) -> Result<()> {
    let ready = readiness::start().await?;
    // One MQTT client is shared by polling tasks and RPC write handling.
    let mqtt_options = mqtt_options(&config);
    let (mqtt_client, mut event_loop) = AsyncClient::new(mqtt_options, 100);
    let mqtt_client = Arc::new(mqtt_client);

    // MQTT message handling is decoupled via channel: event loop receives, worker handles writes.
    let (rpc_tx, mut rpc_rx) = mpsc::channel::<RpcCommand>(100);
    let event_config = config.clone();
    let event_client = Arc::clone(&mqtt_client);
    tokio::spawn(async move {
        // This task must run continuously; rumqttc drives reconnect behavior via poll().
        if let Err(error) =
            drive_mqtt_event_loop(event_client, &mut event_loop, rpc_tx, &event_config, &ready)
                .await
        {
            ready.store(false, Relaxed);
            error!(error = ?error, "mqtt event loop stopped");
        }
    });

    // Each source gets its own polling loop so slow/broken devices do not block others.
    for source in config.sources.iter().cloned() {
        let client = Arc::clone(&mqtt_client);
        let base_topic = config.mqtt.base_topic.clone();
        tokio::spawn(supervise_poll_source(client, base_topic, source));
    }

    while let Some(command) = rpc_rx.recv().await {
        // Source lookup happens at execution time to keep channel payload compact.
        // A command for an unknown source is a bad message, not a fatal condition:
        // log it and keep serving the other commands instead of exiting the bridge.
        let Some(source) = config
            .sources
            .iter()
            .find(|source| source.id == command.source_id)
            .cloned()
        else {
            warn!(
                source = command.source_id,
                point_topic = command.point_topic,
                "rejecting rpc command for unknown source"
            );
            continue;
        };

        if let Err(error) =
            handle_rpc_command(&mqtt_client, &config.mqtt.base_topic, &source, command).await
        {
            error!(source = source.id, error = ?error, "rpc command failed");
        }
    }

    bail!("mqtt command channel closed")
}

fn mqtt_options(config: &AppConfig) -> MqttOptions {
    let mut options = MqttOptions::new(
        config.mqtt.client_id.clone(),
        config.mqtt.host.clone(),
        config.mqtt.port,
    );
    options.set_keep_alive(Duration::from_secs(config.mqtt.keep_alive_secs));

    if let Some(username) = &config.mqtt.username {
        // Empty password is allowed when broker only requires username.
        options.set_credentials(username, config.mqtt.password.clone().unwrap_or_default());
    }

    options
}

#[derive(Debug, Clone)]
struct RpcSubscription {
    source_id: String,
    point_name: String,
    topic: String,
}

fn rpc_subscriptions(config: &AppConfig) -> Vec<RpcSubscription> {
    let mut subscriptions = Vec::new();
    for source in &config.sources {
        for point in &source.points {
            if !point.access.can_write() {
                continue;
            }
            subscriptions.push(RpcSubscription {
                source_id: source.id.clone(),
                point_name: point.name.clone(),
                topic: set_topic(&config.mqtt.base_topic, &source.id, &point.topic),
            });
        }
    }
    subscriptions
}

fn enqueue_rpc_subscriptions(
    client: &AsyncClient,
    subscriptions: &[RpcSubscription],
    next_index: &mut usize,
) -> Result<bool> {
    while *next_index < subscriptions.len() {
        let subscription = &subscriptions[*next_index];
        match client.try_subscribe(subscription.topic.clone(), QoS::AtLeastOnce) {
            Ok(()) => {
                info!(
                    source = subscription.source_id,
                    point = subscription.point_name,
                    topic = subscription.topic,
                    "subscribed to set topic"
                );
                *next_index += 1;
            }
            Err(ClientError::TryRequest(_)) => {
                // Request queue is currently busy/full; keep polling and retry later.
                return Ok(false);
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!(
                        "failed to enqueue set topic '{}' for source '{}' point '{}'",
                        subscription.topic, subscription.source_id, subscription.point_name
                    )
                });
            }
        }
    }
    Ok(true)
}

async fn drive_mqtt_event_loop(
    client: Arc<AsyncClient>,
    event_loop: &mut EventLoop,
    rpc_tx: mpsc::Sender<RpcCommand>,
    config: &AppConfig,
    ready: &AtomicBool,
) -> Result<()> {
    let subscriptions = rpc_subscriptions(config);
    let mut subscriptions_pending = false;
    let mut next_subscription_index = 0usize;
    let mut subscription_acks = 0;

    loop {
        if subscriptions_pending {
            match enqueue_rpc_subscriptions(&client, &subscriptions, &mut next_subscription_index) {
                Ok(true) => {
                    subscriptions_pending = false;
                    next_subscription_index = 0;
                }
                Ok(false) => {}
                Err(error) => {
                    warn!(error = ?error, "failed to enqueue rpc subscriptions");
                }
            }
        }

        match event_loop.poll().await {
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                // Forward valid `/set` payloads to the write worker.
                match decode_rpc_publish(config, publish) {
                    Ok(Some(command)) => {
                        let rpc_tx = rpc_tx.clone();
                        tokio::spawn(async move {
                            if rpc_tx.send(command).await.is_err() {
                                warn!("dropping rpc command because write queue is closed");
                            }
                        });
                    }
                    Ok(None) => {}
                    Err(error) => warn!(%error, "rejecting invalid rpc command"),
                }
            }
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                info!("connected to mqtt broker");
                subscriptions_pending = !subscriptions.is_empty();
                next_subscription_index = 0;
                subscription_acks = 0;
                ready.store(subscriptions.is_empty(), Relaxed);
            }
            Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                if matches!(
                    ack.return_codes.as_slice(),
                    [SubscribeReasonCode::Success(_)]
                ) {
                    subscription_acks += 1;
                    ready.store(subscription_acks == subscriptions.len(), Relaxed);
                } else {
                    warn!("broker rejected a write command subscription");
                }
            }
            Ok(Event::Outgoing(_)) | Ok(Event::Incoming(_)) => {}
            Err(error) => {
                ready.store(false, Relaxed);
                // Small delay avoids a tight reconnect loop if broker is unavailable.
                warn!(error = ?error, delay_secs = config.mqtt.reconnect_delay_secs, "mqtt loop error");
                time::sleep(Duration::from_secs(config.mqtt.reconnect_delay_secs)).await;
            }
        }
    }
}

fn decode_rpc_publish(config: &AppConfig, publish: Publish) -> Result<Option<RpcCommand>> {
    let prefix = format!("{}/", config.mqtt.base_topic.trim_end_matches('/'));
    if !publish.topic.starts_with(&prefix) || !publish.topic.ends_with("/set") {
        // Ignore unrelated topics from the same broker connection.
        return Ok(None);
    }

    // Topics are shaped like `<base>/<source>/<point>/set`, so split only once after the source id.
    let trimmed = publish
        .topic
        .trim_start_matches(&prefix)
        .trim_end_matches("/set");
    let mut parts = trimmed.splitn(2, '/');
    let source_id = parts
        .next()
        .ok_or_else(|| anyhow!("rpc topic '{}' missing source id", publish.topic))?;
    let point_topic = parts
        .next()
        .ok_or_else(|| anyhow!("rpc topic '{}' missing point topic", publish.topic))?;

    let payload = parse_rpc_payload(&publish.payload)
        .with_context(|| format!("invalid rpc payload on topic '{}'", publish.topic))?;

    Ok(Some(RpcCommand {
        source_id: source_id.to_string(),
        point_topic: point_topic.to_string(),
        payload,
    }))
}

fn parse_rpc_payload(bytes: &[u8]) -> Result<Value> {
    let payload: Value = serde_json::from_slice(bytes)
        .with_context(|| "rpc payload must be valid JSON".to_string())?;

    // Accept either a raw JSON value or `{ "value": ... }` for easier MQTT publisher integration.
    if let Some(value) = payload.get("value") {
        Ok(value.clone())
    } else {
        Ok(payload)
    }
}

/// Delay before restarting a polling task that panicked.
const POLL_RESTART_DELAY: Duration = Duration::from_secs(5);

/// Runs a source's polling loop and restarts it if it panics.
///
/// Without this, a panic anywhere in one source's poll path silently stopped that
/// source for the life of the process while the rest of the bridge kept reporting ready.
async fn supervise_poll_source(client: Arc<AsyncClient>, base_topic: String, source: SourceConfig) {
    loop {
        let task = tokio::spawn({
            let client = Arc::clone(&client);
            let base_topic = base_topic.clone();
            let source = source.clone();
            async move { poll_source_loop(client, &base_topic, source).await }
        });
        match task.await {
            // `poll_source_loop` never returns normally.
            Ok(()) => return,
            Err(error) => {
                error!(
                    source = source.id,
                    error = %error,
                    delay_secs = POLL_RESTART_DELAY.as_secs(),
                    "polling task panicked; restarting"
                );
                time::sleep(POLL_RESTART_DELAY).await;
            }
        }
    }
}

async fn poll_source_loop(client: Arc<AsyncClient>, base_topic: &str, source: SourceConfig) {
    let interval = Duration::from_millis(source.poll_interval_ms);
    loop {
        let started = time::Instant::now();
        if let Err(error) = poll_source_once(&client, base_topic, &source).await {
            warn!(source = source.id, error = ?error, "poll cycle failed");
        }

        let elapsed = started.elapsed();
        if elapsed < interval {
            // Keep a stable period by sleeping only the remaining time of the target interval.
            time::sleep(interval - elapsed).await;
        }
    }
}

async fn poll_source_once(
    client: &AsyncClient,
    base_topic: &str,
    source: &SourceConfig,
) -> Result<()> {
    for point in &source.points {
        if !point.access.can_read() {
            continue;
        }

        if let Err(error) = poll_point(client, base_topic, source, point).await {
            warn!(
                source = source.id,
                point = point.name,
                error = ?error,
                "point poll failed"
            );
        }
    }

    Ok(())
}

async fn poll_point(
    client: &AsyncClient,
    base_topic: &str,
    source: &SourceConfig,
    point: &PointConfig,
) -> Result<()> {
    // Read current value from Modbus and publish the raw JSON value to MQTT.
    let value = read_point(source, point).await?;
    let topic = state_topic(base_topic, &source.id, &point.topic);

    client
        .publish(
            topic.clone(),
            QoS::AtLeastOnce,
            point.retain.unwrap_or(true),
            serde_json::to_vec(&value)?,
        )
        .await
        .with_context(|| {
            format!(
                "failed to publish state topic '{}' for source '{}' point '{}'",
                topic, source.id, point.name
            )
        })?;
    debug!(
        source = source.id,
        point = point.name,
        topic,
        "published point state"
    );
    Ok(())
}

async fn handle_rpc_command(
    client: &AsyncClient,
    base_topic: &str,
    source: &SourceConfig,
    command: RpcCommand,
) -> Result<()> {
    let point = source
        .points
        .iter()
        .find(|point| point.topic == command.point_topic)
        .ok_or_else(|| anyhow!("unknown point topic '{}'", command.point_topic))?;

    if !point.access.can_write() {
        bail!("point '{}' is not writable", point.name);
    }

    // Write requested value first...
    write_point(source, point, &command.payload).await?;
    info!(source = source.id, point = point.name, "write completed");

    if point.access.can_read() {
        // ...then publish a fresh state sample so subscribers get immediate feedback.
        let value = read_point(source, point).await?;
        let topic = state_topic(base_topic, &source.id, &point.topic);

        client
            .publish(
                topic.clone(),
                QoS::AtLeastOnce,
                point.retain.unwrap_or(true),
                serde_json::to_vec(&value)?,
            )
            .await
            .with_context(|| {
                format!(
                    "failed to publish refreshed state topic '{}' for source '{}' point '{}'",
                    topic, source.id, point.name
                )
            })?;
    }

    Ok(())
}

async fn read_point(source: &SourceConfig, point: &PointConfig) -> Result<Value> {
    let socket_addr: SocketAddr = format!("{}:{}", source.host, source.port).parse()?;
    let timeout = Duration::from_millis(source.request_timeout_ms);

    retry_modbus_operation(source, point, "read", || async {
        // Modbus connections are short-lived per request, which keeps reconnect logic simple for containers.
        let result = time::timeout(timeout, async {
            let stream = TcpStream::connect(socket_addr).await.with_context(|| {
                format!(
                    "failed to connect to modbus source '{}' at {}",
                    source.id, socket_addr
                )
            })?;
            let slave = Slave(source.unit_id);
            // attach_slave binds the unit id to all subsequent requests on this context.
            let mut ctx = tcp::attach_slave(stream, slave);

            match point.kind {
                RegisterKind::Coil => {
                    let response = ctx
                        .read_coils(point.address, register_count(point))
                        .await??;
                    Ok::<_, anyhow::Error>(decode_point(point, Some(&response), None)?)
                }
                RegisterKind::DiscreteInput => {
                    let response = ctx
                        .read_discrete_inputs(point.address, register_count(point))
                        .await??;
                    Ok(decode_point(point, Some(&response), None)?)
                }
                RegisterKind::Holding => {
                    let response = ctx
                        .read_holding_registers(point.address, register_count(point))
                        .await??;
                    Ok(decode_point(point, None, Some(&response))?)
                }
                RegisterKind::Input => {
                    let response = ctx
                        .read_input_registers(point.address, register_count(point))
                        .await??;
                    Ok(decode_point(point, None, Some(&response))?)
                }
            }
        })
        .await;

        match result {
            Ok(value) => value,
            Err(_) => bail!(
                "modbus read timed out after {} ms",
                source.request_timeout_ms
            ),
        }
    })
    .await
}

async fn write_point(source: &SourceConfig, point: &PointConfig, payload: &Value) -> Result<()> {
    let encoded = encode_write_payload(point, payload)?;
    let socket_addr: SocketAddr = format!("{}:{}", source.host, source.port).parse()?;
    let timeout = Duration::from_millis(source.request_timeout_ms);

    retry_modbus_operation(source, point, "write", || async {
        // Reuse the same one-shot connection strategy for writes to avoid stale sockets.
        let result = time::timeout(timeout, async {
            let stream = TcpStream::connect(socket_addr).await.with_context(|| {
                format!(
                    "failed to connect to modbus source '{}' at {}",
                    source.id, socket_addr
                )
            })?;
            let slave = Slave(source.unit_id);
            let mut ctx = tcp::attach_slave(stream, slave);

            match &encoded {
                EncodedWrite::Coil(value) => {
                    ctx.write_single_coil(point.address, *value).await??;
                }
                EncodedWrite::Registers(registers) => {
                    // Use single-register write where possible; fall back to multi-register write otherwise.
                    if registers.len() == 1 {
                        ctx.write_single_register(point.address, registers[0])
                            .await??;
                    } else {
                        ctx.write_multiple_registers(point.address, registers)
                            .await??;
                    }
                }
            }

            Ok::<_, anyhow::Error>(())
        })
        .await;

        match result {
            Ok(value) => value,
            Err(_) => bail!(
                "modbus write timed out after {} ms",
                source.request_timeout_ms
            ),
        }
    })
    .await
}

async fn retry_modbus_operation<T, F, Fut>(
    source: &SourceConfig,
    point: &PointConfig,
    action: &str,
    mut operation: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let attempts = source.modbus_retries.saturating_add(1);

    for attempt in 0..attempts {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                let error = error.context(format!(
                    "modbus {} attempt {}/{} failed for {}",
                    action,
                    attempt + 1,
                    attempts,
                    point_context(source, point)
                ));

                if attempt + 1 == attempts {
                    return Err(error);
                }

                warn!(
                    source = source.id,
                    point = point.name,
                    action,
                    attempt = attempt + 1,
                    retries = source.modbus_retries,
                    error = ?error,
                    "modbus request failed, retrying"
                );
                time::sleep(modbus_retry_delay(source, attempt)).await;
            }
        }
    }

    unreachable!("retry loop must return on success or final error");
}

fn modbus_retry_delay(source: &SourceConfig, retry_index: u32) -> Duration {
    let backoff = source.modbus_retry_backoff_ms;
    let multiplier = 1u64 << retry_index.min(10);
    Duration::from_millis(backoff.saturating_mul(multiplier))
}

fn point_context(source: &SourceConfig, point: &PointConfig) -> String {
    format!(
        "source '{}' point '{}' ({:?} {:?} @ {})",
        source.id, point.name, point.kind, point.data_type, point.address
    )
}

fn state_topic(base_topic: &str, source_id: &str, point_topic: &str) -> String {
    format!(
        "{}/{}/{}",
        base_topic.trim_end_matches('/'),
        source_id,
        point_topic.trim_start_matches('/')
    )
}

fn set_topic(base_topic: &str, source_id: &str, point_topic: &str) -> String {
    format!(
        "{}/{}/{}/set",
        base_topic.trim_end_matches('/'),
        source_id,
        point_topic.trim_start_matches('/')
    )
}
