# plc-collector-go (sharvester) — initial prototype

One PLC connection per container, Go + Apache PLC4Go, with Vector as the Kafka gateway.

**No existing Quarkus project is changed.** The Java collector remains the reference producer.
This is a prototype delivered for import into the *private* GitLab; it has not been pushed to GitHub or GitLab.

## Existing Kafka contract — DO NOT CHANGE

Taken from `industrial-data-quarkus-platform/industrial-data-platform-contracts` on branch `main`:

```java
public record PlcReadingEvent(
    String source,
    String tagName,
    String address,
    String dataType,
    String valueAsString,
    Instant timestamp,
    Quality quality
) {}
```

`Quality`: `GOOD`, `BAD`, `UNCERTAIN`. Topic: **`plc.raw.readings`**. Existing Java service
publishes *one event per tag* via Jackson `ObjectMapperSerializer` and `plc-readings-out`.
The new Go collector creates the same seven JSON keys and one event per tag.
One HTTP POST can carry multiple newline-delimited JSON objects; Vector turns each line into
**one Kafka message** with `raw_message`. No array wrapping, no extra Vector fields.

### Compatibility checks still required

1. Capture actual Kafka messages from the Java collector and compare JSON types and timestamps;
   `Instant` serialization configuration must be measured, not inferred from the Java record.
2. Verify `dataType` (`rawValue.getClass().getSimpleName()` in Java) per PLC4X tag type.
   Optional `javaDataType` in each tag allows matching the old mapping after measurement.
   The existing Java unit test verifies `Integer` for its **synthetic** Java integer value 23; this is not proof of how a real PLC4J S7 `INT` is returned.
3. Verify Kafka record key and headers on the live Java producer. This initial Vector
   configuration emits an unset key; change only after inspecting the current producer.
4. Verify S7 tag syntax and connection settings on a test PLC, including S7-300/400 PDU limits.
5. Run an end-to-end test against Kafka + Quarkus persistence/query consumers; do not
   change the consumers to compensate for differences in the new producer.

## Run

Requires **Go 1.27+** and access to download the PLC4Go source corresponding to Apache PLC4X **v1.0.0**.
Because PLC4Go is a submodule in a monorepo, `go.mod` pins the **v1.0.0 source commit** as a Go pseudo-version (`v0.0.0-20260903214111-ea229918f5d0`) rather than the root `v1.0.0` tag. This must still be verified with `go mod tidy` in a networked Go 1.27 environment.
The development container used to prepare this archive had Go 1.23 and no network access;
**the full PLC4Go build was not runnable there**. Core protocol-independent tests were tested separately.

```bash
go mod tidy    # generates go.sum (commit it to GitLab)
go test ./...
go run ./cmd/plc-collector -config configs/collector.example.json
```

Adjust the example PLC IP, controller rack/slot, and Vector endpoints before running.
The example `192.0.2.10` is documentation-only, not a real PLC.

For Vector (after setting Kafka broker env and a persistent data_dir):

```bash
export KAFKA_BOOTSTRAP_SERVERS='kafka:9092'
vector validate deploy/vector/vector.yaml
vector --config deploy/vector/vector.yaml
```

The Vector source accepts HTTP POST to `/` (port 8080). Each line of a POST body is a
complete JSON event. The Kafka sink publishes **each raw line** to `plc.raw.readings`.
The sink uses a disk buffer and downstream acknowledgements. In Kubernetes, mount
`/var/lib/vector` on persistent node-local storage or an appropriate persistent volume.

## Architecture

```
PLC ──PLC4Go──> collector pod ──HTTP NDJSON batch──> Vector node agent
                                                     │
                                                     └─ Kafka (one record per tag)
                                                       ├─ plc-persist-service → PostgreSQL
                                                       └─ plc-query-service → Redis/REST/WebSocket/UI
```

### Change detection and buffering

The collector keeps polling at the configured `pollInterval` (100 ms in the example).
The first valid reading of each tag is published. Later samples trigger an event when the
native PLC4Go type, value, or quality changes. A tag read failure after initialization emits
`BAD` with `valueAsString: null`. A failed PLC request applies this transition to all
initialized tags. A valid reading on recovery emits another event, even if its value matches
the last good reading.

`pendingCycles` is the number of waiting poll batches (default 256). Each batch contains all
events selected in one poll, and one more batch can be in flight. The sender retries that
batch with backoff using primary and fallback Vector endpoints. Polling continues while HTTP
is blocked. If the queue fills, the collector drops the incoming batch and logs cumulative
`queue_overflows_total` and `dropped_events_total` counts when new events are lost. Later polls
resynchronize affected tags from fresh readings once capacity returns. An unchanged retry
of a resynchronization does not count as another lost change.

The queue lives in RAM. Prolonged outages can lose intermediate changes, and a process or node
restart can lose queued and in-flight events. An ambiguous HTTP outcome can result in duplicates.

### Configuration

| Option | Default | Behavior |
| --- | --- | --- |
| `changeDetection.enabled` | `true` | Set to `false` to send valid readings every poll. Repeated `BAD` samples still emit only on a quality transition or during resynchronization. |
| `changeDetection.deadband` | `0` | A positive value suppresses finite `REAL` and `LREAL` differences up to and including that threshold, in the tag's native units. The reference is the latest queued or acknowledged state, so small steps can accumulate. Type and quality changes still emit. Consecutive NaNs compare equal. Deadband is inactive when change detection is disabled. |
| `heartbeat.enabled` | `false` | Set to `true` where Vector routing supports heartbeat events. The bundled Vector configuration sends every line to the readings topic. |
| `heartbeat.interval` | `5s` | Positive Go duration. Controls heartbeat generation while enabled. |

Heartbeats start after one interval, carry a new instance ID on each start, and have increasing
sequence numbers beginning at 1. `plcConnected` reflects the last completed PLC request. A
request that returns per-tag errors still confirms connectivity. `lastSuccessfulPoll` is the
time of the last request that returned a response, or JSON `null` before the first response.

The heartbeat uses the same Vector endpoint through a separate HTTP send loop with one pending
slot. A newer heartbeat replaces an older pending heartbeat during a slow send. HTTP failures
are logged, and the next tick provides a fresh heartbeat. Receivers can observe sequence gaps.

### Health endpoints

| Endpoint | Response |
| --- | --- |
| `GET /healthz` | Kubernetes liveness. Returns HTTP 200 while the process serves requests. |
| `GET /readyz` | Kubernetes readiness. Returns HTTP 503 during initialization and HTTP 200 after configuration validation and worker setup, before the first PLC poll. |
| `GET /status` | PLC connection status. Always returns HTTP 200 with JSON fields `state`, `connected`, and `lastError` when an error is available. |

`state` is `CONNECTING` before the first connection or during a retry, `CONNECTED`
after a successful connection, and `DISCONNECTED` after a failed attempt, a detected
connection loss, or closure. The last error remains visible during retries and is cleared
on successful connection. PLC, Vector, and Kafka availability do not affect either probe.
The process never performs write requests to the PLC.

## Next development milestones

- Golden-file tests using real Java-produced Kafka payloads and exact Message key behavior.
- Integration tests against a Siemens S7 simulator/real test controller.
- Characterization of PLC4Go float/array value formatting and PLC4J compatibility.
- Vector DaemonSet with local and fallback Services + restricted NetworkPolicies.
- Go Kubernetes operator and `PLCConnection` CRD once the standalone collector is verified.

## Security

This prototype uses HTTP on the cluster network (no TLS/auth). Do not expose Vector's port via
Ingress, LoadBalancer or public networks. Add NetworkPolicies, mTLS or token-based authentication
before carrying sensitive plant data. Treat connection strings as credentials if they contain secrets.
