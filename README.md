# PLC Collector Service (Go)

A lightweight, configurable industrial PLC data collector written in Go and built on [Apache PLC4Go](https://plc4x.apache.org/). It polls PLC tags, publishes changed values, and emits periodic collector heartbeats to an HTTP ingestion gateway such as [Vector](https://vector.dev/).

> **Status:** Working prototype / reference implementation, tested with a Siemens S7 simulator and a Kubernetes-based Vector → Kafka → Quarkus pipeline. Not a production-certified industrial monitoring or safety system.

## Features

- One PLC connection per collector instance; connection reuse and reconnection after failures.
- Configurable tag addresses, polling interval, request timeout, and bounded in-memory queue.
- **Change detection (report by exception):** initial valid readings and subsequent changes of value, native PLC type, or quality.
- Optional deadband for `REAL`/`LREAL` values.
- Independent, configurable **heartbeat** (default interval: 5 seconds when enabled), including connection status, instance ID, sequence, and last successful poll.
- Non-blocking polling relative to the HTTP publisher, retries with backoff, optional fallback endpoint, and resynchronization following queue overflow.
- HTTP health, readiness, PLC connection status and Prometheus metrics endpoints.
- Container build and unit tests.

## Architecture

```text
PLC ──(PLC4Go)──> Go collector ──(HTTP / NDJSON)──> Vector ──> Kafka
                                                               ├─ plc.raw.readings
                                                               └─ plc.collector.heartbeat
```

The collector does **not** connect to Kafka directly: it sends newline-delimited JSON over HTTP. An ingestion gateway is responsible for routing readings and heartbeats to separate topics. Kafka, Vector, and Quarkus are external components; they are not required to run the collector's unit tests.

## Requirements

- Go **1.27**, as declared in [`go.mod`](go.mod).
- A reachable PLC or simulator for integration testing.
- An HTTP receiver accepting newline-delimited JSON (for example Vector).

The current [`go.mod`](go.mod) pins the PLC4Go dependency through a public fork containing a Siemens S7 COTP Class 0 compatibility fix. See [the upstream PLC4X pull request](https://github.com/apache/plc4x/pull/2902). The build uses the `replace` directive until an appropriate upstream version is available.

## Quick start

```bash
git clone https://github.com/haraldhiergeist-cyber/plc-collector-service-go.git
cd plc-collector-service-go
cp configs/collector.example.json collector.local.json
# Edit collector.local.json: PLC connection, tags, and HTTP gateway URL.
go test ./...
go run ./cmd/plc-collector -config collector.local.json
```

The example address `192.0.2.10` is a documentation address. It will not connect to a real PLC. **Do not commit site-specific credentials or PLC connection details.**

### Example configuration

```json
{
  "source": "plc-simulator-1",
  "connectionString": "s7://192.0.2.10?controller-type=S7_300&cotp.remote-rack=0&cotp.remote-slot=2",
  "pollInterval": "100ms",
  "readTimeout": "2s",
  "pendingCycles": 256,
  "vectorURL": "http://localhost:8080/",
  "httpListen": ":8081",
  "changeDetection": {
    "enabled": true,
    "deadband": 0
  },
  "heartbeat": {
    "enabled": true,
    "interval": "5s"
  },
  "tags": [
    {"name": "demo-int",  "address": "%DB90.DBW0:INT"},
    {"name": "demo-bool", "address": "%DB90.DBX2.0:BOOL"},
    {"name": "demo-real", "address": "%DB90.DBD4:REAL"}
  ]
}
```

This is an illustrative configuration, **not** a ready-to-run PLC connection. The checked-in [`configs/collector.example.json`](configs/collector.example.json) currently has heartbeats disabled by default; enable them only after configuring the gateway to route the two message types separately.

### Configuration options

| Field | Default if omitted | Description |
| --- | --- | --- |
| `source` | required | Logical collector name included in events. |
| `connectionString` | required | PLC4Go connection URI. |
| `tags` | required | List of tag names and PLC addresses; optional `javaDataType` override for compatibility. |
| `vectorURL` | required | Primary HTTP receiver endpoint. |
| `vectorFallbackURL` | none | Optional fallback HTTP receiver. |
| `pollInterval` | `1s` | Time between polling cycles; minimum `50ms`. |
| `readTimeout` | `5s` | Timeout for a PLC read attempt. |
| `pendingCycles` | `256` | Maximum number of waiting **poll batches**, not individual tag events. |
| `httpListen` | `:8081` | Address of the HTTP status server. |
| `changeDetection.enabled` | `true` | Send changed readings; set `false` to send valid readings every poll. |
| `changeDetection.deadband` | `0` | Optional absolute deadband for `REAL`/`LREAL`; disabled with value `0`. |
| `heartbeat.enabled` | `false` | Enable independent heartbeat messages. |
| `heartbeat.interval` | `5s` | Heartbeat period when enabled. |

The loader rejects unknown fields. See [`internal/config/config.go`](internal/config/config.go) for exact validation rules.

## Events and Kafka topics

### PLC reading (`plc.raw.readings`)

```json
{
  "source": "plc-simulator-1",
  "tagName": "demo-int",
  "address": "%DB90.DBW0:INT",
  "dataType": "Short",
  "valueAsString": "100",
  "timestamp": "2026-12-02T12:00:00Z",
  "quality": "GOOD"
}
```

The reading contract intentionally retains the seven original fields and has **no `eventType`**. `valueAsString` can be `null` on a quality transition to `BAD`.

### Collector heartbeat (`plc.collector.heartbeat`)

```json
{
  "eventType": "heartbeat",
  "source": "plc-simulator-1",
  "instanceId": "example-instance-id",
  "sequence": 42,
  "timestamp": "2026-12-02T12:00:05Z",
  "plcConnected": true,
  "lastSuccessfulPoll": "2026-12-02T12:00:04.900Z"
}
```

`instanceId` changes on process restart; `sequence` increases within one instance. A heartbeat can continue even when the PLC is unreachable, allowing a downstream monitor to distinguish a broken PLC connection from a missing collector/transport heartbeat. A received heartbeat by itself does not prove complete end-to-end persistence or correct process data.

### Vector routing

The bundled [`deploy/vector/vector.yaml`](deploy/vector/vector.yaml) accepts newline-delimited JSON and sends the two event types to separate Kafka topics:

- `plc.raw.readings`: legacy-compatible seven-field PLC reading objects with no `eventType`.
- `plc.collector.heartbeat`: objects with `eventType: "heartbeat"`.
- Unmatched events: printed to the diagnostic console sink instead of the readings topic.

Both Kafka sink encoders explicitly select the contract fields to prevent Vector-added source metadata from changing the Kafka message shape. The sample readings sink preserves the disk buffer and acknowledgements from the earlier example. Provide writable persistent storage for `/var/lib/vector` if you deploy it as-is, set `KAFKA_BOOTSTRAP_SERVERS`, and validate the file with your installed Vector version:

```bash
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
vector validate deploy/vector/vector.yaml
```

This is a reference configuration, not an automatic change to an existing Kubernetes deployment. Routing changes do not remove previously misrouted records from Kafka.


## Buffering and failure behavior

Polling is isolated from HTTP publishing by a bounded in-memory queue. `pendingCycles` counts waiting **poll batches**; a batch can contain several tag changes. The publisher retries failed batches with backoff. On queue overflow, incoming batches may be dropped and affected tags will be resynchronized from fresh PLC readings when space becomes available.

**Limitations:** The queue is RAM-only; a restart can lose pending data. Long outages can lose intermediate changes. An ambiguous HTTP response can cause duplicates. The heartbeat is sent on a separate loop with a single pending slot; old pending heartbeats can be replaced to prioritize current status. This project does not guarantee durable, exactly-once delivery.

## Health endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | Process liveness: HTTP 200 while the server is running. |
| `GET /readyz` | Initialization readiness: HTTP 200 once worker setup is complete. |
| `GET /status` | JSON snapshot with PLC connection state (`CONNECTING`, `CONNECTED`, `DISCONNECTED`, `DISABLED`) and most recent error. |
| `GET /metrics` | Prometheus metrics for the PLC connection and polling. |

Readiness and liveness are **not** equivalent to a successful PLC poll or a Kafka write. Use `/status` and downstream heartbeat checks for those concerns.

## Prometheus monitoring

Scrape `http://localhost:8081/metrics` on the existing HTTP server (configured by `httpListen`). Scrapes read in-memory data and remain available while the PLC is unreachable or disabled. They never initiate a PLC connection.

| Metric | Type | Meaning |
| --- | --- | --- |
| `plc_collector_connection_state{state="…"}` | Gauge | Exactly one of `CONNECTING`, `CONNECTED`, `DISCONNECTED` and `DISABLED` is 1. The other three are 0. Uses the same snapshot as `/status`. |
| `plc_collector_desired_active` | Gauge | 1 when the accepted configuration enables polling, 0 when disabled. |
| `plc_collector_last_successful_poll_timestamp_seconds` | Gauge | Unix time in seconds of the latest successful read in this session. Zero before the first success, after session replacement and while disabled. |
| `plc_collector_poll_errors_total` | Counter | Failed reads since process start, including connection failures and read timeouts. |
| `plc_collector_poll_duration_seconds` | Histogram | Time spent polling in seconds, including connection setup and failed reads. Excludes publishing. |

During a hot reload, the connection can briefly report `DISABLED` while the old session closes. The desired activity gauge already reflects the accepted configuration.

A successful poll means the reader returned no error, even if individual tags have bad quality. A failed poll leaves the last success timestamp unchanged. The counter and histogram survive hot reloads. Reads interrupted by session cancellation are excluded. Labels contain only the fixed connection states and histogram bucket boundaries.

## Testing and building

```bash
go test ./...
go build -o plc-collector ./cmd/plc-collector
docker build -t plc-collector:local .
```

The repository also contains a GitLab CI configuration for building the collector and publishing an image to a private Harbor registry. That pipeline is infrastructure-specific; local builds do not require GitLab or Harbor.

## Supported PLC drivers and validation scope

The current source registers the PLC4Go `s7`, `modbus-tcp`, `eip`, and `logix` drivers. The demonstrated integration path is **Siemens S7**. Other drivers and data types should be validated against their target devices before being described as production-ready. PLC reads only; this collector does not issue PLC writes.

## Security and project status

This is a non-production prototype. The HTTP transport is not authenticated by default; keep the ingest endpoint on a trusted network and apply appropriate network policies, authentication, and TLS for sensitive deployments. Do not expose PLCs or the Vector HTTP endpoint to the public Internet.

The next planned component is a Kubernetes operator for declarative management of collector instances. The operator is **not part of this repository yet**.

## License

Copyright © 2026 Harald Hiergeist.

Licensed under the [Apache License, Version 2.0](LICENSE). See the `LICENSE` file for the full terms. Apache PLC4Go and other dependencies retain their own licenses and notices. Individual upstream contributors do not need to be listed as authors of this collector.
