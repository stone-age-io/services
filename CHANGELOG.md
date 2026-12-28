# Changelog

All notable changes to the services are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). One tag releases
every service in the repository, so one version covers them all.

The services are **before 1.0**, so a minor version can change any surface,
and each entry says when one did. The surfaces worth pinning against: the
environment variables, the KV bucket formats and the micro endpoints in
[`docs/watchdog.md`](docs/watchdog.md),
[`docs/creds-keeper.md`](docs/creds-keeper.md) and
[`docs/history.md`](docs/history.md), and the NATS roles in
[`contract/`](contract/).

> [!NOTE]
> **Keep `## [Unreleased]` empty until it has real entries.**
> `scripts/release-notes.sh` builds the GitHub release body from the section
> matching the tag, and a prerelease tag reads `## [Unreleased]`. It refuses an
> empty section, which is what stops a release shipping with no notes, so a
> placeholder line turns that guard off.

## [Unreleased]

## [0.8.0] — 2026-12-27

### Added

- **The watchdog makes its buckets on Synadia Cloud**, and on any account that
  refuses a stream without a maximum size. There, a new one gets 64 MiB, and
  one that exists keeps the size it has. Everywhere else nothing changes.

## [0.7.1] — 2026-12-22

### Fixed

- **history and the watchdog make their creds and session directories.** The
  kit's keeper writes only into a directory that exists, so with `NATS_CREDS`
  in a directory nobody had made, the service retried every 30 seconds with
  `no such file or directory` and never connected. Each now makes the
  directories of `NATS_CREDS` and `SESSION_FILE`, `0700`, before it starts the
  keeper, as accessd does. A directory that exists, such as a mounted volume,
  is left as it is. creds-keeper still makes none: it writes credentials for
  another program, and a directory it made could have the wrong owner.

## [0.7.0] — 2026-12-19

**Breaking:** the history service's endpoints move under its Thing code, so
an organization that runs history updates its roles and clients, as below.
The watchdog and creds-keeper are unchanged.

### Changed

- **The endpoints are `history.{code}.cmd.metrics.query`,
  `.metrics.query_range` and `.events.query`**, under the instance's
  `THING_CODE`, as the watchdog's moved in 0.6.0 (ADR 0008 rule 1). The
  unscoped `history.cmd.*` subjects have no responder. To upgrade:
  - In the `history` role, change subscribe `history.cmd.>` to
    `history.*.cmd.>`, and the Thing Type's prefix from `history` to
    `history.{thing}` (`contract/`).
  - In every role that asks it, change publish `history.cmd.metrics.>` and
    `history.cmd.events.>` to `history.*.cmd.metrics.>` and
    `history.*.cmd.events.>`.
  - Point each client at `history.<code>.cmd.…`, or have it find the code
    with `$SRV.INFO.history`.

### Fixed

- **The history quick start sets `METRICS_TOKEN`.** It published port 8080
  with none, so `/inventory` answered anyone who could reach it with every
  Thing and Location name in the organization.
- **ADR 0005 matches the repository:** shared code is in the kit, not
  `internal/`, and `/metrics` takes an optional `METRICS_TOKEN`. The README
  names the platform's ADRs as 0001 to 0004 and 0008 onwards. The quick starts
  say their `:latest` tag is for brevity.

## [0.6.0] — 2026-12-18

**Breaking:** the watchdog's endpoints move under its Thing code, and the
`watchdog` Thing Type's prefix changes, so an organization that runs a
watchdog follows the steps under Contract. New: the history service
([ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md)),
which needs platform v0.27.0.

### history

- **New service: history** ([ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md)).
  It reads the streams in `STREAMS` and the twin bucket with a durable
  consumer named `history`, and writes telemetry and numeric twin values to
  the organization's VictoriaMetrics, and events and other twin values to its
  VictoriaLogs. It acknowledges a message only once its store has accepted
  it. It answers `history.cmd.metrics.query`, `.metrics.query_range` and
  `.events.query` with the store's answer unchanged, within the limits of
  ADR 0006. Each minute it reads the organization's inventory from the
  platform's `GET /api/me/inventory` and serves it at `/inventory` for
  VictoriaMetrics to scrape. It needs platform v0.27.0 or later,
  for `reads_inventory`. See [`docs/history.md`](docs/history.md).

### watchdog

- **Breaking: the endpoints move under the Thing code.** `watchdog.status`,
  `watchdog.checks` and `watchdog.validate` are now
  `watchdog.{THING_CODE}.cmd.status`, `.checks` and `.validate`, the subject
  shape of [ADR 0008](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0008-application-namespace.md)
  rule 1 (ADR 0005, As implemented, item 4). Update any script, rule or
  console request that calls them. `$SRV.PING`, `INFO` and `STATS` are
  unchanged.
- **Breaking: `THING_CODE` is required.** Unset or not a valid code, the
  watchdog refuses to start, because it names the subjects.
- **The docs' example check watches the Agent's heartbeats,**
  `agents.*.heartbeat`. It watched `site.*.heartbeat`, which nothing publishes.

### Contract

- **The `history` Thing Type and NATS role.**
- **Breaking: the `watchdog` role subscribes to `watchdog.*.cmd.>`,** not
  `watchdog.>`.
- **Breaking: the `watchdog` Thing Type's prefix is `watchdog.{thing}`,** not
  `app.watchdog.{thing}`. The platform refuses to change a Thing Type's prefix
  while any Thing uses the type, so in an organization that already runs a
  watchdog:
  1. Note the watchdog Thing's code, and delete the Thing.
  2. Apply the contract: `stone apply --template contract/`.
  3. Create the Thing again with the `watchdog` type and the `watchdog` role
     ([creds-keeper §2](docs/creds-keeper.md#2-set-up-the-platform)), and give
     the watchdog its new password or creds file.
  4. Start the new watchdog with `THING_CODE` set to the Thing's code.

## [0.5.0] — 2026-11-22

The keeper's package moved to the kit, and the watchdog runs it in its own
process ([ADR 0009](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0009-thing-credentials-in-kit.md)).

### watchdog

- **It can keep its own creds file current.** Set `PLATFORM_URL`,
  `PLATFORM_IDENTITY` and, for the first start, `PLATFORM_PASSWORD`, and the
  watchdog signs in as its Thing and writes `NATS_CREDS` itself. A first start
  waits for the first credential before it connects. `/api/ready` gains the
  `credentials` and `platform` checks, and `/metrics` the `creds_keeper_*`
  metrics. Unset, nothing changes. The creds-keeper sidecar still works, but
  the watchdog no longer needs it.

### creds-keeper

- **It serves a NATS identity made with a device-held key.** The keeper makes
  the key pair, keeps the seed beside the creds file as `.nk`, enrolls the
  public key, and builds the creds file from the platform's JWT. A key this
  host did not make stops it, and the `platform` check says to revoke it.
- **Its package is now `github.com/stone-age-io/kit/credskeeper`.** The
  `services/credskeeper` package is gone. The binary's configuration, image
  and metrics do not change.
- **The `platform` check's `fix` text for a lapsed session** says "the
  platform password" rather than `PLATFORM_PASSWORD`, since programs that run
  the package in process name it in their own configuration.

## [0.4.0] — 2026-11-21

### watchdog

- **Its discovery entry carries its Thing code.** Set `THING_CODE` to the code
  of the watchdog's Thing and `$SRV.INFO` reports it as `metadata.code`, the
  key the console uses to link a running process to its Thing (ADR 0008 rule
  4). The metadata also gains `version`. Unset, the watchdog still runs, and
  logs a warning at startup.

### Repository

- **Release notes come from this file.** The GitHub release body is the
  section for the tag, built by `scripts/release-notes.sh`, instead of
  goreleaser's list of commit subjects.

## [0.3.0] — 2026-11-21

### Both services

- **Health, metrics and the NATS connection come from
  [stone-age-io/kit](https://github.com/stone-age-io/kit) v0.1.0.** The
  repository's own `internal/health` and `internal/natsconn` are gone. What
  changes on the wire:
  - Each check result in `GET /api/ready`, and the report, carry a `took`
    duration.
  - `checked` keeps sub-second precision.
  - `METRICS_TOKEN`, when set, protects `GET /metrics` with a Bearer token or a
    Basic password. Unset, `/metrics` stays open as before.

  Each command has a test that runs the kit's `healthtest.Conform` against its
  real handler.

### Repository

- **`contract/`** is a `stone` template: the `watchdog` Thing Type and NATS
  role. Onboarding an organization is `stone apply --template contract/`.

## [0.2.0] — 2026-11-12

### creds-keeper (new)

- A small companion program (ADR 0007). It signs in to the platform as the
  service's Thing, renews the session, and rewrites the service's creds file
  when the credential changes. The service that reads the file is not changed.
  Released as a binary archive and as `ghcr.io/stone-age-io/creds-keeper`.
- The image's service user has a fixed uid and gid (10001), and `/creds` and
  `/session` belong to it, so a keeper and its service can share a volume.

### watchdog

- **A stalled JetStream no longer blocks the watchdog.** A tick stops writing
  state at the first failed write. The unwritten targets stay dirty and are
  retried on the next tick, so `/api/ready` and the KV watchers no longer wait
  minutes behind it.
- **The client keeps reconnecting after a revoke** until a new creds file is
  in place, rather than giving up on the first authorization error.

### Repository

- ADRs 0005–0007 live in `docs/decisions/`, beside the code they decide.

## [0.1.0] — 2026-11-07

### watchdog (new)

- Reports when targets stop sending messages (ADR 0005). Checks live in the
  `watchdog_checks` KV bucket, and state changes are written to
  `watchdog_state`. It serves `GET /api/ready` and `GET /metrics`, and is a
  NATS micro service with read-only `status`, `checks` and `validate`
  endpoints.
- A NATS outage longer than a check's timeout marks nothing down.
- Released as a binary archive per platform and as
  `ghcr.io/stone-age-io/watchdog`.
