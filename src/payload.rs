//! State payloads published on point topics and status topics.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::Value;

/// Quality of a published point value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    /// `value` was read from the device at `ts`.
    Good,
    /// The latest read failed. `value` and `ts` are the last good reading, or
    /// `null` if there has never been one. Do not treat `value` as live.
    Stale,
}

/// Payload published on `<base_topic>/<source_id>/<point_topic>`:
/// `{"value": ..., "ts": <unix ms>, "quality": "good" | "stale"}`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PointState {
    pub value: Value,
    /// Unix time in milliseconds when `value` was read, or `null`.
    pub ts: Option<u64>,
    pub quality: Quality,
}

impl PointState {
    /// A fresh reading taken now.
    pub fn good(value: Value) -> Self {
        Self {
            value,
            ts: Some(now_ms()),
            quality: Quality::Good,
        }
    }

    /// The stale marker that follows `last`, the most recent reading (if any).
    pub fn stale(last: Option<&PointState>) -> Self {
        match last {
            Some(last) => Self {
                value: last.value.clone(),
                ts: last.ts,
                quality: Quality::Stale,
            },
            None => Self {
                value: Value::Null,
                ts: None,
                quality: Quality::Stale,
            },
        }
    }

    pub fn to_json(&self) -> Vec<u8> {
        // Serializing a struct of plain JSON values cannot fail.
        serde_json::to_vec(self).expect("point state serializes")
    }
}

/// Retained payloads on the bridge and source status topics.
pub mod status {
    /// Bridge connected (`<base>/status`) or source polling fine (`<base>/<source>/status`).
    pub const ONLINE: &str = "online";
    /// Bridge disconnected; published by the broker as the bridge's last will.
    pub const OFFLINE: &str = "offline";
    /// At least one point of the source failed in the latest poll cycle.
    pub const STALE: &str = "stale";
}

/// Current Unix time in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn good_payload_shape() {
        let state = PointState {
            value: json!(12.5),
            ts: Some(1_700_000_000_000),
            quality: Quality::Good,
        };
        let parsed: Value = serde_json::from_slice(&state.to_json()).unwrap();
        assert_eq!(
            parsed,
            json!({"value": 12.5, "ts": 1_700_000_000_000u64, "quality": "good"})
        );
    }

    #[test]
    fn stale_keeps_last_value_and_its_timestamp() {
        let last = PointState {
            value: json!(7),
            ts: Some(42),
            quality: Quality::Good,
        };
        let stale = PointState::stale(Some(&last));
        assert_eq!(stale.value, json!(7));
        assert_eq!(stale.ts, Some(42));
        assert_eq!(stale.quality, Quality::Stale);
    }

    #[test]
    fn stale_without_history_is_null() {
        let stale = PointState::stale(None);
        assert_eq!(
            serde_json::from_slice::<Value>(&stale.to_json()).unwrap(),
            json!({"value": null, "ts": null, "quality": "stale"})
        );
    }
}
