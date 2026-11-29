use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// Top-level runtime configuration loaded from YAML or JSON.
#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub mqtt: MqttConfig,
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub logging: LoggingConfig,
}

impl AppConfig {
    /// Loads the configuration file from disk.
    ///
    /// Supported file extensions:
    /// - `.yml` / `.yaml`
    /// - `.json`
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;

        // The extension determines which parser to use so we can support both YAML and JSON.
        let ext = path
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();

        let config = match ext.as_str() {
            "yaml" | "yml" => serde_yaml::from_str(&raw)
                .with_context(|| format!("failed to parse config file {}", path.display()))?,
            "json" => serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse config file {}", path.display()))?,
            _ => bail!("unsupported config extension for {}", path.display()),
        };

        Ok(config)
    }

    /// Validates cross-field constraints that cannot be expressed via serde alone.
    pub fn validate(&self) -> Result<()> {
        if self.mqtt.host.trim().is_empty() {
            bail!("mqtt.host must not be empty");
        }
        if self.mqtt.port == Some(0) {
            bail!("mqtt.port must be greater than 0");
        }
        if let Some(tls) = &self.mqtt.tls
            && tls.client_cert_file.is_some() != tls.client_key_file.is_some()
        {
            bail!("mqtt.tls.client_cert_file and mqtt.tls.client_key_file must be set together");
        }
        if self.mqtt.client_id.trim().is_empty() {
            bail!("mqtt.client_id must not be empty");
        }
        if self.mqtt.base_topic.trim().is_empty() {
            bail!("mqtt.base_topic must not be empty");
        }
        if topic_has_wildcards(&self.mqtt.base_topic) {
            bail!("mqtt.base_topic must not contain MQTT wildcards '+' or '#'");
        }
        if self.mqtt.keep_alive_secs == 0 {
            bail!("mqtt.keep_alive_secs must be greater than 0");
        }

        if self.sources.is_empty() {
            bail!("config must contain at least one source");
        }

        let mut source_ids = HashSet::new();
        for source in &self.sources {
            if source.id.trim().is_empty() {
                bail!("source id must not be empty");
            }
            // The source id is a single MQTT topic level: `<base>/<source_id>/<point>/set`.
            // A '/' would shift the level split when decoding `/set` topics, and wildcards
            // would turn the subscription into a pattern.
            if source.id.contains(['/', '+', '#']) {
                bail!("source id '{}' must not contain '/', '+' or '#'", source.id);
            }
            if !source_ids.insert(source.id.as_str()) {
                bail!("duplicate source id '{}'", source.id);
            }
            if source.host.trim().is_empty() {
                bail!("source '{}' host must not be empty", source.id);
            }
            if source.port == 0 {
                bail!("source '{}' port must be greater than 0", source.id);
            }
            if source.poll_interval_ms == 0 {
                bail!(
                    "source '{}' poll_interval_ms must be greater than 0",
                    source.id
                );
            }
            if source.request_timeout_ms == 0 {
                bail!(
                    "source '{}' request_timeout_ms must be greater than 0",
                    source.id
                );
            }
            if source.modbus_retries > 0 && source.modbus_retry_backoff_ms == 0 {
                bail!(
                    "source '{}' modbus_retry_backoff_ms must be greater than 0 when modbus_retries > 0",
                    source.id
                );
            }

            // A source without points is almost always a configuration mistake.
            if source.points.is_empty() {
                bail!("source '{}' must define at least one point", source.id);
            }

            let mut point_topics = HashSet::new();
            for point in &source.points {
                if point.name.trim().is_empty() {
                    bail!("source '{}' has a point with empty name", source.id);
                }
                if point.topic.trim().is_empty() {
                    bail!(
                        "source '{}' point '{}' has an empty topic",
                        source.id,
                        point.name
                    );
                }
                if topic_has_wildcards(&point.topic) {
                    bail!(
                        "source '{}' point '{}' topic must not contain MQTT wildcards '+' or '#'",
                        source.id,
                        point.name
                    );
                }
                if point.topic.trim_matches('/').ends_with("/set") {
                    bail!(
                        "source '{}' point '{}' topic must not end with '/set'",
                        source.id,
                        point.name
                    );
                }
                // `<base>/<source>/status` carries the source's online/stale state.
                if point.topic.trim_matches('/') == SOURCE_STATUS_TOPIC {
                    bail!(
                        "source '{}' point '{}' topic '{}' is reserved for the source status",
                        source.id,
                        point.name,
                        SOURCE_STATUS_TOPIC
                    );
                }
                // A write-only point on a read-only source could never do anything; this is
                // almost certainly a config mistake, so refuse it rather than ignore it.
                if source.read_only && point.access == Access::WriteOnly {
                    bail!(
                        "source '{}' is read_only but point '{}' is write_only",
                        source.id,
                        point.name
                    );
                }
                point
                    .validate_width()
                    .with_context(|| format!("source '{}' point '{}'", source.id, point.name))?;
                if !point_topics.insert(point.topic.as_str()) {
                    bail!(
                        "source '{}' has duplicate point topic '{}'",
                        source.id,
                        point.topic
                    );
                }
            }
        }

        Ok(())
    }
}

fn topic_has_wildcards(topic: &str) -> bool {
    topic.contains('+') || topic.contains('#')
}

/// MQTT connection and topic settings.
#[derive(Debug, Clone, Deserialize)]
pub struct MqttConfig {
    pub host: String,
    /// Broker port. Defaults to 1883, or 8883 when `tls` is set.
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default = "default_client_id")]
    pub client_id: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default = "default_base_topic")]
    pub base_topic: String,
    #[serde(default = "default_keep_alive_secs")]
    pub keep_alive_secs: u64,
    #[serde(default = "default_reconnect_delay_secs")]
    pub reconnect_delay_secs: u64,
    /// TLS for the broker connection. Plain TCP when absent.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

impl MqttConfig {
    /// Effective broker port.
    pub fn port(&self) -> u16 {
        self.port
            .unwrap_or(if self.tls.is_some() { 8883 } else { 1883 })
    }

    /// Retained `online` / `offline` topic for the bridge itself; `offline` is the
    /// MQTT last will, so the broker publishes it when the bridge disconnects uncleanly.
    pub fn bridge_status_topic(&self) -> String {
        format!(
            "{}/{}",
            self.base_topic.trim_end_matches('/'),
            BRIDGE_STATUS_TOPIC
        )
    }

    /// Retained `online` / `stale` topic for one source.
    pub fn source_status_topic(&self, source_id: &str) -> String {
        format!(
            "{}/{}/{}",
            self.base_topic.trim_end_matches('/'),
            source_id,
            SOURCE_STATUS_TOPIC
        )
    }
}

/// Last topic level of the bridge status topic, `<base_topic>/status`.
pub const BRIDGE_STATUS_TOPIC: &str = "status";
/// Last topic level of each source status topic, `<base_topic>/<source_id>/status`.
pub const SOURCE_STATUS_TOPIC: &str = "status";

/// TLS settings for the MQTT connection.
#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    /// PEM file with the CA certificate(s) that signed the broker's certificate.
    pub ca_file: PathBuf,
    /// PEM client certificate chain, for brokers that require mutual TLS.
    #[serde(default)]
    pub client_cert_file: Option<PathBuf>,
    /// PEM private key for `client_cert_file`.
    #[serde(default)]
    pub client_key_file: Option<PathBuf>,
    #[serde(default)]
    pub key_exchange: KeyExchange,
}

/// Which TLS key exchange groups to offer the broker.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum KeyExchange {
    /// X25519MLKEM768 first, classical groups as fallback (TLS 1.3 or 1.2).
    #[default]
    Hybrid,
    /// X25519MLKEM768 only, TLS 1.3 only. Fails against brokers without ML-KEM.
    PostQuantumOnly,
}

/// One Modbus TCP endpoint with its polling schedule and points.
#[derive(Debug, Clone, Deserialize)]
pub struct SourceConfig {
    // Unique source identifier used in MQTT topic paths.
    pub id: String,
    pub host: String,
    #[serde(default = "default_modbus_port")]
    pub port: u16,
    pub unit_id: u8,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(default = "default_modbus_retries")]
    pub modbus_retries: u32,
    #[serde(default = "default_modbus_retry_backoff_ms")]
    pub modbus_retry_backoff_ms: u64,
    /// Refuse all writes to this source, whatever its points' `access` says. The bridge
    /// never subscribes to its `/set` topics. Use for Fire & Gas, ESD and other safety
    /// systems, so one wrong `access` line cannot make a point writable.
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub points: Vec<PointConfig>,
}

impl SourceConfig {
    /// Whether the bridge may write `point` on this source.
    pub fn can_write(&self, point: &PointConfig) -> bool {
        !self.read_only && point.access.can_write()
    }
}

/// Mapping definition for one telemetry/control point.
#[derive(Debug, Clone, Deserialize)]
pub struct PointConfig {
    // Human-readable display name (used for logs and diagnostics).
    pub name: String,
    // Relative MQTT path segment under <base_topic>/<source_id>/...
    pub topic: String,
    // Modbus start address for the point.
    pub address: u16,
    pub kind: RegisterKind,
    pub data_type: DataType,
    #[serde(default)]
    pub access: Access,
    #[serde(default)]
    pub count: Option<u16>,
    #[serde(default)]
    pub encoding: Encoding,
    #[serde(default)]
    pub scale: Option<f64>,
    #[serde(default)]
    pub offset: Option<f64>,
    /// Publish state with the MQTT retain flag. Defaults to `false`: a retained reading
    /// outlives the bridge, so a late subscriber could take a dead panel's last value
    /// for a live one. When enabled, failed polls overwrite the retained message with a
    /// `stale` one.
    #[serde(default)]
    pub retain: Option<bool>,
}

impl PointConfig {
    /// Effective retain flag for this point's state topic.
    pub fn retain(&self) -> bool {
        self.retain.unwrap_or(false)
    }
}

/// Modbus protocol limit for one coil / discrete-input read (FC 0x01 / 0x02).
pub const MAX_BITS_PER_READ: u16 = 2000;
/// Modbus protocol limit for one register read (FC 0x03 / 0x04).
pub const MAX_REGISTERS_PER_READ: u16 = 125;
/// Modbus protocol limit for one multi-register write (FC 0x10).
pub const MAX_REGISTERS_PER_WRITE: u16 = 123;

impl PointConfig {
    /// Natural register width of fixed-size data types, or `None` for
    /// variable-width types (`string`, `raw_u16`) that take their width from `count`.
    pub fn fixed_width(&self) -> Option<u16> {
        match self.data_type {
            DataType::Bool | DataType::U16 | DataType::I16 => Some(1),
            DataType::U32 | DataType::I32 | DataType::F32 => Some(2),
            DataType::String | DataType::RawU16 => None,
        }
    }

    /// Checks that `count` and `address` describe a request the codec can decode
    /// and the Modbus protocol can carry.
    pub fn validate_width(&self) -> Result<()> {
        let is_bits = matches!(self.kind, RegisterKind::Coil | RegisterKind::DiscreteInput);
        let count = self.count.unwrap_or(self.fixed_width().unwrap_or(1));

        if count == 0 {
            bail!("count must be greater than 0");
        }
        if is_bits {
            if count > MAX_BITS_PER_READ {
                bail!(
                    "count {count} exceeds the Modbus limit of {MAX_BITS_PER_READ} bits per read"
                );
            }
        } else {
            // Fixed-size numeric types decode exactly their natural width; any other
            // count would read too few words (previously a panic) or decode the wrong ones.
            if let Some(width) = self.fixed_width()
                && count != width
            {
                bail!(
                    "count {count} does not match data_type {:?}, which needs exactly {width} register(s)",
                    self.data_type
                );
            }
            if count > MAX_REGISTERS_PER_READ {
                bail!(
                    "count {count} exceeds the Modbus limit of {MAX_REGISTERS_PER_READ} registers per read"
                );
            }
            if self.access.can_write()
                && self.kind == RegisterKind::Holding
                && count > MAX_REGISTERS_PER_WRITE
            {
                bail!(
                    "count {count} exceeds the Modbus limit of {MAX_REGISTERS_PER_WRITE} registers per write"
                );
            }
        }
        if u32::from(self.address) + u32::from(count) > 0x1_0000 {
            bail!(
                "address {} + count {count} runs past the end of the Modbus address space",
                self.address
            );
        }
        Ok(())
    }
}

/// Supported Modbus function groups for read/write operations.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RegisterKind {
    Coil,
    DiscreteInput,
    Holding,
    Input,
}

/// Logical data representation used for decode/encode.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Bool,
    U16,
    I16,
    U32,
    I32,
    F32,
    String,
    RawU16,
}

/// Byte order inside a 16-bit Modbus register.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ByteOrder {
    #[default]
    Big,
    Little,
}

/// Word order across multiple 16-bit registers.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WordOrder {
    #[default]
    Big,
    Little,
}

/// Combined byte/word ordering for multi-register values.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
pub struct Encoding {
    #[serde(default)]
    pub byte_order: ByteOrder,
    #[serde(default)]
    pub word_order: WordOrder,
}

impl Default for Encoding {
    fn default() -> Self {
        // Industry-default layout for most PLC/energy devices.
        Self {
            byte_order: ByteOrder::Big,
            word_order: WordOrder::Big,
        }
    }
}

/// Read/write access policy for a point.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    ReadOnly,
    WriteOnly,
    #[default]
    ReadWrite,
}

impl Access {
    /// Returns `true` when this access mode permits reading.
    pub fn can_read(self) -> bool {
        matches!(self, Self::ReadOnly | Self::ReadWrite)
    }

    /// Returns `true` when this access mode permits writing.
    pub fn can_write(self) -> bool {
        matches!(self, Self::WriteOnly | Self::ReadWrite)
    }
}

/// Logging output configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default)]
    pub json: bool,
}

fn default_client_id() -> String {
    "modbus-mqtt-bridge".to_string()
}

fn default_base_topic() -> String {
    "modbus".to_string()
}

fn default_keep_alive_secs() -> u64 {
    30
}

fn default_reconnect_delay_secs() -> u64 {
    5
}

fn default_modbus_port() -> u16 {
    502
}

fn default_poll_interval_ms() -> u64 {
    1_000
}

fn default_request_timeout_ms() -> u64 {
    3_000
}

fn default_modbus_retries() -> u32 {
    0
}

fn default_modbus_retry_backoff_ms() -> u64 {
    250
}

fn default_log_level() -> String {
    "info".to_string()
}
