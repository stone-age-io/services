# The services contract

What an organization needs on the platform to run watchdog and history: their
Thing Types and NATS roles. It is a `stone` template, so onboarding an organization is one
command, run as an owner or admin of it:

```sh
stone org switch <org>
stone apply --template contract/ --dry-run
stone apply --template contract/
```

Applying it again updates an organization to this version and changes
nothing that already matches. See `stone apply --help` (TEMPLATES).

| Thing Type | Process | NATS role |
|---|---|---|
| `watchdog` | watchdog | `watchdog` |
| `history` | history | `history` |

The `watchdog` Thing Type's prefix is `watchdog.{thing}`, the subjects the
watchdog serves its endpoints on (`watchdog.{code}.cmd.*`). Up to 0.5.0 it was
`app.watchdog.{thing}`. The platform refuses to change a Thing Type's prefix
while any Thing uses the type, so in an organization that already has a
watchdog Thing, applying this contract fails with a `400` until you follow the
upgrade steps in the [CHANGELOG](../CHANGELOG.md).

creds-keeper has no row: it never connects to NATS, and it signs in as the
Thing of the process it serves.

The `watchdog` role subscribes to every heartbeat channel (`*.*.heartbeat`
and `*.*.heartbeat.>`). A check on any other subject needs that subject added
to the role. If you change `CHECKS_BUCKET` or `STATE_BUCKET`, change the
bucket names here too.

The `history` Thing Type's prefix is `history.{thing}`, the subjects the
service answers on (`history.{code}.cmd.*`), as the watchdog's. The `history`
role subscribes to `history.*.cmd.>`, because a role is shared. The `history` role reads any stream of the account
through a consumer named `history`, so changing `STREAMS` needs no change
here. A history Thing also needs **Can read the inventory**, which only an
owner or admin can tick on its edit page, and which this template does not
set: it is a setting of the Thing, not of its type.
