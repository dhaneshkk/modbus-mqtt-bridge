use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use rumqttc::{
    AsyncClient, ClientError, Event, EventLoop, Incoming, LastWill, MqttOptions, Publish, QoS,
    SubscribeReasonCode, TlsConfiguration, Transport,
};
use serde_json::Value;
use tokio::{
    net::TcpStream,
    sync::mpsc::{self, error::TrySendError},
    time,
};
use tokio_modbus::{client::tcp, prelude::*};
use tracing::{debug, error, info, warn};

use crate::{
    config::{AppConfig, PointConfig, RegisterKind, SourceConfig},
    modbus_codec::{EncodedWrite, decode_point, encode_write_payload, register_count},
    payload::{PointState, Quality, status},
    readiness, tls,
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
    let mqtt_options = mqtt_options(&config)?;
    let (mqtt_client, mut event_loop) = AsyncClient::new(mqtt_options, 100);
    let mqtt_client = Arc::new(mqtt_client);
    // Bumped on every broker ConnAck so polling tasks re-publish their retained source
    // status after a reconnect (the broker may have lost it).
    let connections = Arc::new(AtomicU64::new(0));

    // MQTT message handling is decoupled via channel: event loop receives, worker handles writes.
    let (rpc_tx, mut rpc_rx) = mpsc::channel::<RpcCommand>(WRITE_QUEUE_CAPACITY);
    let event_config = config.clone();
    let event_client = Arc::clone(&mqtt_client);
    let event_connections = Arc::clone(&connections);
    tokio::spawn(async move {
        // This task must run continuously; rumqttc drives reconnect behavior via poll().
        if let Err(error) = drive_mqtt_event_loop(
            event_client,
            &mut event_loop,
            rpc_tx,
            &event_config,
            &ready,
            &event_connections,
        )
        .await
        {
            ready.store(false, Relaxed);
            error!(error = ?error, "mqtt event loop stopped");
        }
    });

    // Each source gets its own polling loop so slow/broken devices do not block others.
    for source in config.sources.iter().cloned() {
        if source.read_only {
            let ignored = source
                .points
                .iter()
                .filter(|point| point.access.can_write())
                .count();
            if ignored > 0 {
                info!(
                    source = source.id,
                    points = ignored,
                    "source is read_only; ignoring write access on its points"
                );
            }
        }
        let client = Arc::clone(&mqtt_client);
        let config = config.clone();
        let connections = Arc::clone(&connections);
        tokio::spawn(supervise_poll_source(client, config, source, connections));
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

/// Write commands waiting for the write worker. Commands beyond this are dropped
/// (and logged) rather than blocking the MQTT event loop.
const WRITE_QUEUE_CAPACITY: usize = 100;

fn mqtt_options(config: &AppConfig) -> Result<MqttOptions> {
    let mut options = MqttOptions::new(
        config.mqtt.client_id.clone(),
        config.mqtt.host.clone(),
        config.mqtt.port(),
    );
    options.set_keep_alive(Duration::from_secs(config.mqtt.keep_alive_secs));
    // If the bridge dies or loses its connection, the broker publishes `offline` on the
    // retained bridge status topic, so subscribers can tell data is no longer live.
    options.set_last_will(LastWill::new(
        config.mqtt.bridge_status_topic(),
        status::OFFLINE,
        QoS::AtLeastOnce,
        true,
    ));

    if let Some(tls) = &config.mqtt.tls {
        let client_config = tls::client_config(tls)?;
        options.set_transport(Transport::tls_with_config(TlsConfiguration::Rustls(
            client_config,
        )));
    }

    if let Some(username) = &config.mqtt.username {
        // Empty password is allowed when broker only requires username.
        options.set_credentials(username, config.mqtt.password.clone().unwrap_or_default());
    }

    Ok(options)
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
            // Read-only sources never get a `/set` subscription, whatever `access` says.
            if !source.can_write(point) {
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
    connections: &AtomicU64,
) -> Result<()> {
    let subscriptions = rpc_subscriptions(config);
    let bridge_status_topic = config.mqtt.bridge_status_topic();
    let mut online_pending = false;
    let mut subscriptions_pending = false;
    let mut next_subscription_index = 0usize;
    let mut subscription_acks = 0;

    loop {
        if online_pending {
            match client.try_publish(
                bridge_status_topic.clone(),
                QoS::AtLeastOnce,
                true,
                status::ONLINE,
            ) {
                Ok(()) => online_pending = false,
                // Request queue is full; retry on the next loop iteration.
                Err(ClientError::TryRequest(_)) => {}
                Err(error) => warn!(error = ?error, "failed to enqueue bridge online status"),
            }
        }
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
                    // Queue in arrival order. A task per command (the old approach) let
                    // the runtime reorder them, so "on, then off" could reach the
                    // device as "off, then on". `try_send` keeps the event loop from
                    // blocking: a stalled loop would miss keep-alives and drop the
                    // connection, losing every queued command anyway.
                    Ok(Some(command)) => match rpc_tx.try_send(command) {
                        Ok(()) => {}
                        Err(TrySendError::Full(command)) => error!(
                            source = command.source_id,
                            point_topic = command.point_topic,
                            capacity = WRITE_QUEUE_CAPACITY,
                            "dropping rpc command because the write queue is full"
                        ),
                        Err(TrySendError::Closed(_)) => {
                            warn!("dropping rpc command because write queue is closed")
                        }
                    },
                    Ok(None) => {}
                    Err(error) => warn!(%error, "rejecting invalid rpc command"),
                }
            }
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                info!("connected to mqtt broker");
                connections.fetch_add(1, Relaxed);
                online_pending = true;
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

    // The broker sets the retain flag only when it replays a stored message to a new
    // subscription, i.e. on every (re)connect. A live command arrives without it, even
    // if its publisher asked for it to be retained. Executing replays would repeat the
    // last write each time the bridge reconnects, so a write is only ever run live.
    if publish.retain {
        warn!(
            topic = publish.topic,
            "ignoring retained rpc command; publish /set commands without the retain flag \
             and clear the retained message on the broker"
        );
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
async fn supervise_poll_source(
    client: Arc<AsyncClient>,
    config: AppConfig,
    source: SourceConfig,
    connections: Arc<AtomicU64>,
) {
    loop {
        let task = tokio::spawn({
            let client = Arc::clone(&client);
            let config = config.clone();
            let source = source.clone();
            let connections = Arc::clone(&connections);
            async move { poll_source_loop(client, config, source, connections).await }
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

/// Per-source polling state kept across cycles.
#[derive(Default)]
struct PollState {
    /// Last state published per point topic, used to build `stale` markers and to
    /// publish a stale marker only once per outage.
    points: HashMap<String, PointState>,
    /// Last source status published, and the broker connection it was published on.
    status: Option<(&'static str, u64)>,
}

async fn poll_source_loop(
    client: Arc<AsyncClient>,
    config: AppConfig,
    source: SourceConfig,
    connections: Arc<AtomicU64>,
) {
    let interval = Duration::from_millis(source.poll_interval_ms);
    let mut state = PollState::default();
    loop {
        let started = time::Instant::now();
        let all_good =
            poll_source_once(&client, &config.mqtt.base_topic, &source, &mut state).await;

        let source_status = if all_good {
            status::ONLINE
        } else {
            status::STALE
        };
        let connection = connections.load(Relaxed);
        // Publish on change, and again after each reconnect in case the broker lost it.
        if state.status != Some((source_status, connection)) {
            let topic = config.mqtt.source_status_topic(&source.id);
            match client
                .publish(topic.clone(), QoS::AtLeastOnce, true, source_status)
                .await
            {
                Ok(()) => {
                    if source_status == status::STALE {
                        warn!(source = source.id, topic, "source marked stale");
                    } else {
                        debug!(source = source.id, topic, "source online");
                    }
                    state.status = Some((source_status, connection));
                }
                Err(error) => {
                    warn!(source = source.id, error = ?error, "failed to publish source status")
                }
            }
        }

        let elapsed = started.elapsed();
        if elapsed < interval {
            // Keep a stable period by sleeping only the remaining time of the target interval.
            time::sleep(interval - elapsed).await;
        }
    }
}

/// Polls every readable point once. Returns `true` if every read succeeded.
async fn poll_source_once(
    client: &AsyncClient,
    base_topic: &str,
    source: &SourceConfig,
    state: &mut PollState,
) -> bool {
    let mut all_good = true;
    for point in &source.points {
        if !point.access.can_read() {
            continue;
        }

        let topic = state_topic(base_topic, &source.id, &point.topic);
        let next = match read_point(source, point).await {
            Ok(value) => PointState::good(value),
            Err(error) => {
                all_good = false;
                warn!(
                    source = source.id,
                    point = point.name,
                    error = ?error,
                    "point poll failed"
                );
                let last = state.points.get(&topic);
                if last.is_some_and(|last| last.quality == Quality::Stale) {
                    // Already marked stale for this outage; don't repeat it every cycle.
                    continue;
                }
                PointState::stale(last)
            }
        };

        match client
            .publish(
                topic.clone(),
                QoS::AtLeastOnce,
                point.retain(),
                next.to_json(),
            )
            .await
        {
            Ok(()) => {
                debug!(source = source.id, point = point.name, topic, quality = ?next.quality, "published point state");
                state.points.insert(topic, next);
            }
            Err(error) => warn!(
                source = source.id,
                point = point.name,
                topic,
                error = ?error,
                "failed to publish point state"
            ),
        }
    }
    all_good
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

    if source.read_only {
        bail!("source '{}' is read_only; refusing write", source.id);
    }
    if !source.can_write(point) {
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
                point.retain(),
                PointState::good(value).to_json(),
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
