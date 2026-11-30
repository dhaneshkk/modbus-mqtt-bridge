# Modbus MQTT Bridge

Polls Modbus TCP devices and publishes register values to MQTT. Writable points accept updates on matching `/set` topics.

[Bridge guide](https://github.com/open-mqtt-bridges/open-mqtt-bridges.github.io/blob/main/docs/bridges/modbus/index.md) · [Published documentation](https://open-mqtt-bridges.github.io/modbus/)

[Monorepo README](https://github.com/open-mqtt-bridges/open-mqtt-bridges.github.io/blob/main/README.md) · [Changelog](https://github.com/open-mqtt-bridges/open-mqtt-bridges.github.io/blob/main/bridges/modbus/CHANGELOG.md) · [License](LICENSE)

## Topics and payloads

| Topic | Retained | Payload |
| --- | --- | --- |
| `<base>/status` | yes | `online` once connected. `offline` is the MQTT last will, published by the broker if the bridge disconnects without a clean shutdown. |
| `<base>/<source>/status` | yes | `online`, or `stale` when any point of the source failed in the latest poll. |
| `<base>/<source>/<point>` | per point, default no | `{"value": …, "ts": <unix ms>, "quality": "good" \| "stale"}` |
| `<base>/<source>/<point>/set` | must not be | Write command. Retained commands are ignored, so they never replay on reconnect. Not subscribed for `read_only` sources. |

A `stale` point payload carries the last good value and the `ts` of that reading (both `null` if there was never one). It is published once per outage. Treat a value as live only when the bridge is `online`, the source is `online` and the point quality is `good`.

## TLS

Set `mqtt.tls` to connect over TLS (rustls, aws-lc-rs). The default `key_exchange: hybrid` offers the X25519MLKEM768 post-quantum hybrid first and falls back to classical groups for brokers without ML-KEM. `post_quantum_only` offers X25519MLKEM768 over TLS 1.3 only, and fails against brokers that don't support it. `--healthcheck` completes a TLS handshake when TLS is configured.

## Safety systems

Set `read_only: true` on a source for Fire & Gas, ESD and similar panels. The bridge never subscribes to that source's `/set` topics and refuses writes to it, whatever its points' `access` says.
