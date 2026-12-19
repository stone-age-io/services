# Services

Small, account-scoped NATS services for the [Stone-Age.io](https://stone-age.io) platform.

| Service | What it does |
|---|---|
| [Watchdog](docs/watchdog.md) | Reports when targets stop sending messages. |
| [creds-keeper](docs/creds-keeper.md) | Keeps a creds file current from the platform for a program that is not ours, such as Telegraf or rule-router, so Regenerate and Revoke reach it. |
| [History](docs/history.md) | Keeps an organization's telemetry, events and twin values in its VictoriaMetrics and VictoriaLogs, answers queries on them, and serves the inventory for dashboards to join on. |

---

## What every service here has in common

creds-keeper is the one exception to this list. It talks only HTTPS to the platform, with a Thing's login, and never NATS ([ADR 0007](docs/decisions/0007-creds-keeper.md) §7). It shares the health contract, the configuration rule and the image.

- **Account-scoped.** It connects with one account user's **creds file**. Given a platform URL, it signs in as its own Thing and keeps that file current itself, with the kit's `credskeeper` ([ADR 0009](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0009-thing-credentials-in-kit.md)).
- **Environment variables only.** There are no config files.
- **The platform's health contract.** `GET /api/ready` returns `200` or `503` with a JSON report, and `GET /metrics` serves Prometheus metrics. `/api/ready` never needs a login, and `/metrics` asks for a token only when `METRICS_TOKEN` is set.
- **A NATS micro service.** `nats micro ls` finds it, and `$SRV.PING`, `$SRV.INFO` and `$SRV.STATS` work.
- **One container image** per service, built from the shared `Dockerfile`.

Shared code comes from [`stone-age-io/kit`](https://github.com/stone-age-io/kit): `natsx` (connect, creds, reconnect hooks), `health` (`/api/ready` and `/metrics`) and `credskeeper` (the creds file from the platform). A service never keeps its own copy of any of them.

## What belongs here

Simple and easy to maintain beats clever. A service belongs here only if:

1. it needs state over time, arithmetic, or the absence of a message, which rule-router's stateless rules can't express;
2. rule-router, Benthos or NATS itself doesn't already do the job;
3. it's useful to any tenant, not one project;
4. it runs inside a tenant's account with a user creds file.

creds-keeper is admitted on different grounds: it lets a program that cannot link the kit, such as Telegraf, rule-router or eKuiper, get its creds file from the platform. Our own services run the same package in their own process.

history meets rules 2 to 4, and for rule 1 it needs state over time: it keeps months of it. It replaces a hand-written Telegraf config per organization, which drops an event's text unless the config lists every field ([ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md)).

## Onboarding an organization

[`contract/`](contract/) holds the Thing Types and NATS roles of watchdog and
history. As an owner or admin of the organization, run
`stone apply --template contract/`. creds-keeper needs nothing from it: it
never connects to NATS.

## Decisions

- [ADR 0005: A Watchdog Service for Message Absence](docs/decisions/0005-watchdog-service.md)
- [ADR 0006: History Services for Metrics and Logs](docs/decisions/0006-history-services.md) (superseded by [ADR 0010](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0010-history-service.md): one history service per organization, built as [history](docs/history.md))
- [ADR 0007: creds-keeper, Platform-Managed Credentials for Account Services](docs/decisions/0007-creds-keeper.md) (amended by [ADR 0009](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions/0009-thing-credentials-in-kit.md): our own programs run the keeper in process)

The platform's own decisions (0001 to 0004, and 0008 onwards) are in [platform-docs](https://github.com/stone-age-io/platform-docs/blob/main/docs/decisions.md). The numbers are shared, so a new one here takes the next free number across both.

## Releases

One tag releases every service. Pushing `v1.2.3` publishes:

- a Linux `amd64` and `arm64` binary archive per service on the [releases page](https://github.com/stone-age-io/services/releases);
- a container image per service, such as `ghcr.io/stone-age-io/watchdog:v1.2.3`.

`:latest` moves only for a tag without a prerelease suffix, so `v1.3.0-rc1` never becomes `:latest`.

## Develop

```bash
go test -race ./...
docker build --build-arg SERVICE=watchdog -t watchdog .
```

The integration tests run an embedded `nats-server`, so you don't need a server.
history's tests against real stores need a VictoriaMetrics and a VictoriaLogs,
and are skipped without them:

```bash
docker run -d -p 8428:8428 victoriametrics/victoria-metrics:v1.151.0 -dedup.minScrapeInterval=1ms
docker run -d -p 9428:9428 victoriametrics/victoria-logs:v1.56.0
HISTORY_TEST_METRICS_URL=http://127.0.0.1:8428 HISTORY_TEST_EVENTS_URL=http://127.0.0.1:9428 go test ./history/
```

In CI they fail rather than skip, and the workflow starts both.

To add a service:

1. Add `cmd/<service>/main.go` and a `<service>/` package.
2. Add a build and an archive to `.goreleaser.yaml`.
3. Add the service to the image matrices in `.github/workflows/release.yml`
   and `.github/workflows/ci.yml`.
4. Write `docs/<service>.md` and list it in the table above.
