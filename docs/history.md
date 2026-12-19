# History

The history service keeps an organization's telemetry, events and twin values for months. It writes them to the organization's own VictoriaMetrics and VictoriaLogs, answers queries on them over NATS, and serves the organization's inventory for VictoriaMetrics to scrape, so a dashboard can group readings by location.

The design and the alternatives it rejected are in [ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md).

---

## 1. How It Works

```
 streams in STREAMS ──┐                 ┌──► VictoriaMetrics ◄── scrapes /inventory
                      ├──► history ─────┤
 KV_twin ─────────────┘     ▲    │      └──► VictoriaLogs
                            │    │
history.{code}.cmd queries ─┘    └──► GET /api/me/inventory (the platform)
```

1. **It reads streams.** One durable consumer, named `history`, on each stream in `STREAMS` and on `KV_twin`, the twin bucket's stream. It creates no stream: what no stream holds has no history.
2. **The channel picks the store.** Token 2 of the subject is the channel ([ADR 0008](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0008-application-namespace.md) rule 2). `telemetry` goes to VictoriaMetrics and `evt` to VictoriaLogs. A twin value goes to VictoriaMetrics if it is a number or a boolean, and to VictoriaLogs if not. Nothing else is stored. [§3](#3-what-is-stored) has the details.
3. **It acknowledges a message once its store has accepted it.** While a store is down, nothing for that store is acknowledged, and the server delivers it again later. The stream holds everything meanwhile.
4. **It answers queries** on `history.{code}.cmd.metrics.query`, `.metrics.query_range` and `.events.query`, and returns the store's answer unchanged.
5. **Each minute it reads the inventory** from the platform, as its own Thing, and serves it at `GET /inventory` as `stone_thing_info` and `stone_location_info`.

There is one instance per organization account, with its own VictoriaMetrics and VictoriaLogs. It runs the kit's `credskeeper` in its own process. That keeps its creds file current, and the inventory call uses the same platform session.

---

## 2. Run It

### Before you start

- **The two databases.** One VictoriaMetrics and one VictoriaLogs for the organization. Run VictoriaMetrics with `-dedup.minScrapeInterval=1ms` ([§5](#5-restarts-outages-and-repeats)). Use no larger value: VictoriaMetrics keeps one sample in each interval, so a larger value drops real readings. ADR 0010 suggests 13 months of retention for metrics (`-retentionPeriod=13M`) and 90 days for events (`-retentionPeriod=90d`).
- **The streams.** The organization's streams must exist and hold the subjects to keep, such as `temp-probe.*.telemetry.>` and `acc.*.evt.>`. Never let a stream hold `cmd`: it answers each request with its own ack, ahead of the responder. A stream's `max_age` is how long a store can be down before the history has a gap, so make it a week or more.
- **The platform.** Apply the [contract](../contract/), then create the service's Thing with the `history` type and the `history` NATS role, as [creds-keeper §2](creds-keeper.md#2-set-up-the-platform) describes. An owner or admin then ticks **Can read the inventory** on the Thing's edit page. Without it, the platform refuses the inventory call.

### Container

```bash
docker run -d --name history \
  -v history-creds:/creds \
  -e NATS_URL=nats://hub:4222 \
  -e NATS_CREDS=/creds/user.creds \
  -e THING_CODE=HIST-7KQ-2MX \
  -e PLATFORM_URL=https://platform.example.com \
  -e PLATFORM_IDENTITY=history-01@things.example.com \
  -e PLATFORM_PASSWORD=... \
  -e ORG_CODE=northwind \
  -e METRICS_URL=http://victoriametrics:8428 \
  -e EVENTS_URL=http://victorialogs:9428 \
  -e STREAMS=TELEMETRY,EVENTS \
  -e METRICS_TOKEN=... \
  -p 8080:8080 \
  ghcr.io/stone-age-io/history:latest
```

Images are published for `linux/amd64` and `linux/arm64`. The example uses `:latest` to stay short; pin a version tag, such as `:v1.2.3`, in production.

Set `METRICS_TOKEN` whenever the port is published beyond the host. Without it, `/inventory` answers anyone who reaches the port with every Thing and Location name in the organization. VictoriaMetrics then sends the token when it scrapes ([Scrape the inventory](#scrape-the-inventory)).

The volume is writable and persistent: the service writes the creds file and the platform session beside it. Remove `PLATFORM_PASSWORD` after the first start, as [creds-keeper §4](creds-keeper.md#4-remove-the-password-after-the-first-start) explains. A first start waits for its first credential before it connects to NATS.

### Binary

Download an archive from the [releases page](https://github.com/stone-age-io/services/releases), or build from source:

```bash
go build -o bin/history ./cmd/history
```

Run it under a restart policy, such as systemd's `Restart=always` or a container's `--restart unless-stopped`.

### Configuration

The service is configured by environment variables only.

| Variable | Default | |
|---|---|---|
| `NATS_URL` | `nats://localhost:4222` | |
| `NATS_CREDS` | **required** | The creds file the keeper writes. The service makes its directory, and the session file's, `0700` if they do not exist. |
| `THING_CODE` | **required** | This instance's Thing code. It goes into the discovery metadata as `code`, which is how the console links the process to its Thing. |
| `PLATFORM_URL` | **required** | The platform. The service reads its inventory from there as its Thing. |
| `PLATFORM_IDENTITY`, `PLATFORM_PASSWORD`, `PLATFORM_ALLOW_INSECURE`, `SESSION_FILE`, `SYNC_INTERVAL` | | As in [creds-keeper's configuration](creds-keeper.md#configuration). |
| `ORG_CODE` | **required** | The organization's code. It is the `org` label on everything stored, and the service refuses an inventory for any other organization. |
| `METRICS_URL` | **required** | The organization's VictoriaMetrics, such as `http://victoriametrics:8428`. |
| `EVENTS_URL` | **required** | The organization's VictoriaLogs, such as `http://victorialogs:9428`. |
| `STREAMS` | none | The streams to read, comma-separated, in addition to `KV_twin`, which is always read. |
| `DROP_FIELDS` | `cred` | Field names removed from every record before it is written, at any depth ([§3](#dropped-fields)). Set it empty to drop nothing. |
| `BATCH_SIZE` | `500` | Messages per fetch, and so per write. |
| `BATCH_WAIT` | `1s` | How long a fetch waits to fill a batch. |
| `MAX_RANGE` | `2160h` | The longest time range a query may cover (90 days). |
| `MAX_POINTS` | `11000` | The most points per series a range query may return: the range divided by the step. |
| `MAX_EVENTS` | `1000` | The largest `limit` an events query may ask for. |
| `QUERY_TIMEOUT` | `30s` | How long a query may run. It is also sent to VictoriaMetrics as `timeout`. |
| `MAX_CONCURRENT` | `4` | Queries running at once. One more is refused at once with a `503`. |
| `HTTP_ADDR` | `:8080` | Serves `/api/ready`, `/metrics` and `/inventory`. |
| `METRICS_TOKEN` | none | When set, `/metrics` and `/inventory` require it as a Bearer token or a Basic password. `/api/ready` never asks for one. |

### Scrape the inventory

VictoriaMetrics scrapes `/inventory`. With `-promscrape.config=scrape.yaml`:

```yaml
scrape_configs:
  - job_name: history-inventory
    scrape_interval: 30s
    metrics_path: /inventory
    static_configs:
      - targets: ["history:8080"]
    # When METRICS_TOKEN is set:
    # authorization:
    #   credentials_file: /etc/victoriametrics/metrics-token
```

- **Scrape exactly one instance.** Two targets that serve the same inventory give each Thing two info series, and every join then fails with a duplicate-series error.
- **Alert on the scrape's `up` series.** While the scrape fails, location panels are empty. The readings are not affected.

A dashboard joins the readings to the inventory as it is now, over a window
of at least two scrape intervals:

```
avg by (location) (
  thing_celsius
    * on(org, thing) group_left(name, location, location_path)
      default_rollup(stone_thing_info[2m] @ now())
)
```

Keep the window. `[2m]` covers the 30-second scrape above with room to spare.
Without a window, a chart looks back one step from now, and at a step shorter
than the scrape interval it finds no inventory and draws nothing.
`default_rollup` stops at the staleness marker that ends a moved Thing's old
series, so the Thing counts once. `last_over_time` would count it in both
places.

### Permissions

The `history` role in the [contract](../contract/nats_roles/history.yaml) is the least the service needs. An integration test (`TestTheContractRoleIsEnough`) reads that file and runs the service under exactly those subjects:

```
publish:
  - "_INBOX.>"
  - "$JS.API.CONSUMER.CREATE.*.history"
  - "$JS.API.CONSUMER.MSG.NEXT.*.history"
  - "$JS.ACK.*.history.>"
subscribe:
  - "history.*.cmd.>"
  - "_INBOX.>"
  - "$SRV.>"
```

The role lets the service read any stream of the account through a consumer named `history`, so `STREAMS` changes with no role change. It cannot create a stream, or a consumer under any other name.

**Who can ask** is the asker's NATS role (ADR 0010 rule 6). Publish on `history.*.cmd.metrics.>` reads numbers about things: give it to anything that draws a chart. Publish on `history.*.cmd.events.>` reads events, which often say who did what: give it only to roles you trust with that. The service itself checks nothing.

---

## 3. What Is Stored

### Telemetry

A message on `{kind}.{code}.telemetry` or `{kind}.{code}.telemetry.…` must be a JSON object. Each top-level number is a sample, and each boolean is a sample of `1` or `0`. Text, arrays and nested objects are skipped. Flatten a nested object at the source if it must be stored.

```
temp-probe.TP-003.telemetry   {"ts": "2026-12-18T10:00:00Z", "celsius": 4.2, "door_open": false, "label": "chiller"}
```

```
thing_celsius{org="northwind", kind="temp-probe", thing="TP-003"}    4.2
thing_door_open{org="northwind", kind="temp-probe", thing="TP-003"}  0
```

The series is `thing_<field>`. A text field never becomes a label, because nothing bounds it. The time is `ts`, an RFC 3339 string, or the time JetStream stored the message when there is no usable `ts`.

### Twin values

A write to the twin bucket, `$KV.twin.thing.{code}.{prop}` or `$KV.twin.location.{code}.{prop}`:

- **A number or a boolean** is a sample of `twin_<prop>`, with `org` and a `thing` or `location` label.
- **Any other value** is an event record with `kind` `twin`, `code`, `thing` or `location`, `prop` and `value`. So a status or a firmware version keeps a list of its changes.

The time is when the bucket stored the write. A delete or a purge stores nothing, and neither does a key that starts with anything other than `thing.` or `location.`.

In a metric name, each character outside `A-Z a-z 0-9 _` becomes `_`: a field `door.open` is the series `thing_door_open`.

### Events

A message on `{kind}.{code}.evt.…` is stored whole in VictoriaLogs, minus the [dropped fields](#dropped-fields), plus these fields:

| Field | |
|---|---|
| `kind`, `code` | Tokens 0 and 1. They are VictoriaLogs' stream fields. `code` is a Thing or a location: access control's events are scoped to their site. |
| `org` | `ORG_CODE`. |
| `subject` | The whole subject. `_msg` is the subject too. |
| `msg_id` | The `Nats-Msg-Id` header, when the message has one. |
| `_time` | `ts`, or the stored time. |

A payload field with one of these names is kept as `payload.<name>`, so it is neither lost nor mistaken for the service's own. VictoriaLogs flattens a nested object, so `{"card": {"format": "h10301"}}` is the field `card.format`. A body that is not a JSON object is kept whole as `raw`.

```bash
nats req history.HIST-7KQ-2MX.cmd.events.query '{"query": "kind:acc result:denied", "start": "2026-12-01T00:00:00Z", "limit": 100}'
```

### Dropped fields

`DROP_FIELDS` removes the named fields from every event and every twin record before it is written, at any depth, inside arrays too. A twin property with a dropped name is not stored at all. The default is `cred`.

This is the backstop. An event should never hold a secret, and should name a person only by a code ([ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md) rule 7). The producer is what enforces that, by leaving the field out.

### What is not stored

A message whose token 2 is neither `telemetry` nor `evt`, such as a heartbeat or a command, is acknowledged and counted in `history_messages_total` as `skipped_channel`. So is telemetry with no number or boolean in it (`skipped_no_numbers`), or that is not a JSON object (`skipped_not_object`).

---

## 4. Endpoints

The service is a NATS micro service named `history`, so `nats micro ls` lists it, and `$SRV.PING`, `$SRV.INFO` and `$SRV.STATS` work. The endpoints sit under the instance's Thing code, `history.{code}.cmd`, the shape of ADR 0008 rule 1, as the watchdog's and the Agent's do. An account still runs one history service: a client either knows its code or finds it with `$SRV.INFO.history`, whose metadata carries `code`. A second instance with the same code joins the same queue group. Up to v0.6.0 the subjects had no code (`history.cmd.metrics.query`).

| Subject | Request | Reply |
|---|---|---|
| `history.{code}.cmd.metrics.query` | `query`, and optional `time` | VictoriaMetrics' `/api/v1/query` answer, unchanged |
| `history.{code}.cmd.metrics.query_range` | `query`, `start`, `end` and `step` | VictoriaMetrics' `/api/v1/query_range` answer, unchanged |
| `history.{code}.cmd.events.query` | `query` (LogsQL), `start`, `limit`, and optional `end` | VictoriaLogs' `/select/logsql/query` answer, unchanged: one JSON object per line |

The fields are the backend's own parameters, as JSON. A value may be a string or a number. A time is RFC 3339 or Unix seconds. A step is a duration such as `60s`, `5m`, `1d` or `1w`, or a number of seconds.

```bash
nats req history.HIST-7KQ-2MX.cmd.metrics.query_range '{"query": "thing_celsius{thing=\"TP-003\"}", "start": "2026-12-17T00:00:00Z", "end": "2026-12-18T00:00:00Z", "step": "5m"}'
```

### Errors

An error is a standard micro error: the code in `Nats-Service-Error-Code` and a sentence in `Nats-Service-Error`. When the backend refused the query, its own error body is the reply's data.

| Code | When |
|---|---|
| `400` | The request is malformed, or the backend refused the query, such as a MetricsQL syntax error. |
| `413` | The answer is larger than the NATS payload limit. It is refused whole, never cut short, because a cut-off answer looks like real data. Narrow the query, raise the step or lower the limit. |
| `422` | The query is over a limit: `MAX_RANGE`, `MAX_POINTS` or `MAX_EVENTS`. |
| `503` | `MAX_CONCURRENT` queries are already running, or the backend is down. |
| `504` | The query ran longer than `QUERY_TIMEOUT`. |

---

## 5. Restarts, Outages and Repeats

- **A store is down.** Nothing for that store is acknowledged, and the other store's messages are written as usual. The server delivers each waiting message again after 30 seconds, then 1, 2 and 5 minutes, and every 5 minutes after that, for as long as the stream keeps it. `/api/ready` fails its check for that store meanwhile. A store that is down for longer than a stream's `max_age` leaves a gap.
- **A batch can be written twice.** A crash between a write and its acknowledgement writes that batch again. VictoriaMetrics with `-dedup.minScrapeInterval=1ms` keeps one copy of each sample. VictoriaLogs keeps both copies of an event, so a query that counts events should drop repeats by `msg_id`.
- **A new consumer starts at the stream's first message.** A first start writes all the history the stream already holds. So does a start after someone deletes a `history` consumer. Samples are kept once. Events already written are written again.
- **A stream that does not exist** shows in the `streams` check, and the service tries again every few seconds. It is read as soon as someone creates it.
- **The platform is unreachable.** The service keeps serving the last inventory, and `history_inventory_age_seconds` says how old it is. Readings and queries are not affected.
- **Restarts** lose nothing. Each consumer is durable, and an unacknowledged message is delivered again.

---

## 6. Health and Metrics

### `GET /api/ready`

This follows the same contract as every Stone-Age.io binary: `200` when ready, `503` when not, with a JSON report.

| Check | |
|---|---|
| `nats` | **Fails** when not connected. |
| `metrics_store` | **Fails** when VictoriaMetrics does not answer the query `1` within 2 seconds. Run on each request, with no cache. |
| `events_store` | **Fails** when VictoriaLogs' `/health` does not answer within 2 seconds. |
| `streams` | **Warns** when a stream is not being read, and says why. |
| `inventory` | **Warns** before the first inventory, and when the last read failed and the inventory is more than 3 minutes old. |
| `credentials`, `platform` | The keeper's checks, as [creds-keeper §5](creds-keeper.md#5-health-and-metrics) describes. |

### `GET /metrics`

| Metric | Type | Labels |
|---|---|---|
| `history_messages_total` | counter | `outcome`: `written_metrics`, `written_events`, or why a message was stored nowhere (`skipped_channel`, `skipped_not_object`, `skipped_no_numbers`, `skipped_twin_key`, `skipped_twin_delete`, `skipped_dropped`) |
| `history_samples_written_total` | counter | |
| `history_write_errors_total` | counter | `store` (`metrics`, `events`) |
| `history_requests_total` | counter | `endpoint`, `outcome` (`ok`, `bad_request`, `over_limit`, `too_large`, `busy`, `unavailable`, `timeout`) |
| `history_request_duration_seconds` | histogram | `endpoint` |
| `history_inventory_age_seconds` | gauge | |
| `history_inventory_errors_total` | counter | |

No metric has a Thing, a subject or a query as a label. The keeper adds the `creds_keeper_*` metrics.

### Watching the service

```yaml
- alert: HistoryStoreRefusing
  expr: increase(history_write_errors_total[10m]) > 0
  for: 10m
- alert: HistoryInventoryStale
  expr: history_inventory_age_seconds > 300
- alert: HistoryInventoryScrapeDown
  expr: up{job="history-inventory"} == 0
  for: 2m
```

---

## 7. Troubleshooting

| Symptom | Likely cause |
|---|---|
| Nothing is stored | The subjects are in no stream in `STREAMS`, or their token 2 is not `telemetry` or `evt`. `history_messages_total{outcome="skipped_channel"}` counts the second case. |
| A reading sent seconds ago is not in an instant query | VictoriaMetrics hides points newer than `-search.latencyOffset`, 30 seconds by default. Queries `@ now()` see them. |
| A telemetry field is missing | It is text, an array or a nested object. Only top-level numbers and booleans are samples. |
| Location panels are empty | The inventory scrape is failing (`up` is `0`), or the service has no inventory: see the `inventory` check. The Thing needs **Can read the inventory**, and `ORG_CODE` must be its organization's code. |
| Every join fails with a duplicate-series error | VictoriaMetrics scrapes two history instances. Scrape one. |
| Event counts are high | Redelivered batches. Count distinct `msg_id`. |
| `Permissions Violation` in the log | The service's user is missing a subject from [Permissions](#permissions). |
