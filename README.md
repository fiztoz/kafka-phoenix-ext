# kafka-phoenix-ext

Custom Uptime Phoenix extension: Kafka per-topic **storage usage** dashboard /
wallboard. Phoenix core stays health-only; Kafka metering lives here, in its
own image. Mirrors the [`ecs-phoenix-ext`](https://github.com/fiztoz/ecs-phoenix-ext)
architecture (poller + MariaDB/SQLite store + iframe dashboard + monitor health
endpoints).

- Go 1.27.5+, `CGO_ENABLED=0`, stdlib `net/http`, server-rendered templates.
- **Polls several Kafka clusters from one process** (`KAFKA_CLUSTERS`), each
  with its own brokers, credentials, topic filter, thresholds, hysteresis and
  growth window. See [Multiple clusters](#multiple-clusters).
- Polls the Kafka admin protocol **only** (read-only):
  - `DescribeLogDirs` (per-broker log sizes) via `franz-go` `kadm` — no JMX
    exporter, Jolokia or SSH access to brokers required. Kafka ≥ 1.0.
  - `Metadata` for partition leaders / replicas / ISR and topic internals.
- Required ACLs for the service principal: **Describe** on `CLUSTER` (brokers)
  and **Describe** on `TOPIC` (topics). Nothing else is used.

## What it shows

- Per topic: size in bytes of **all replica copies** (`storage_bytes`, the
  cluster-wide disk footprint), leader-only logical size (`leader_bytes`),
  partitions, average replication factor, growth per hour, under-replicated
  / offline partitions.
- Per broker: total bytes and hosted replica-copy count (disk balancing).
- Per partition drill-down (`/topic/{name}`): leader, replicas, ISR, size,
  offset lag, under-replicated/offline flags.
- Per broker drill-down (`/broker/{id}`): share of cluster bytes, hosted
  topics and largest partitions led on that broker.
- Operator-set **size thresholds** with 2-sample hysteresis → `/health/thresholds`
  goes 503 so a Phoenix HTTP monitor can alert; warn level below the limit.
- Optional **growth thresholds** (bytes/hour over a rolling window) with
  time-to-limit forecasts → `/health/growth`.
- **Replica health** monitor: `/health/replicas` 503 when under-replicated or
  offline partitions persist across polls.
- **Broker skew** monitor: `/health/brokers` 503 when one broker holds more
  than `KAFKA_BROKER_SKEW_PCT` of cluster bytes (or `KAFKA_BROKER_MAX_BYTES`).
- Partition skew (max/avg leader partition size) per topic, sortable on the
  dashboard; failed polls are classified (auth vs timeout vs network) with
  the required ACLs shown next to auth errors.

## Local run (SQLite, no MariaDB needed)

```bash
export KAFKA_BROKERS=kafka-0.example.com:9092,kafka-1.example.com:9092
export KAFKA_SASL_MECHANISM=none            # none | plain | scram-sha-256 | scram-sha-512
export DATABASE_DSN="file:./kafka-phoenix-ext.db"
export BASE_PATH=/                          # serve at / for go run
export LISTEN_ADDR=127.0.0.1:8080
export UI_UNSAFE_ALLOW_NO_AUTH=true          # loopback development only
make run
# dashboard: http://127.0.0.1:8080/
# wallboard: http://127.0.0.1:8080/wallboard
```

Aggregate health probes (always open, no UI token):

```bash
curl -s localhost:8080/health/live
curl -s localhost:8080/health/ready        # 503 while Kafka unreachable
curl -s localhost:8080/health/thresholds   # 503 when any topic confirmed over
curl -s localhost:8080/health/replicas     # 503 on confirmed under-rep/offline
curl -s localhost:8080/health/growth       # 503 on confirmed growth over limit
curl -s localhost:8080/health/brokers      # 503 on confirmed broker skew
```

Aggregate probe bodies are a small, stable vocabulary — `ok`, `poll_failed`,
`alerting` — and never name topics, brokers, or backend errors; those details
stay in the authenticated dashboard and JSON APIs. The per-topic size monitor
`/health/thresholds/{topic}` follows the UI authentication policy even when
no token is configured, because its status reveals topic membership.

With more than one cluster the same five monitors are also served per cluster,
which is what a Phoenix monitor should usually point at:

```bash
curl -s localhost:8080/health/clusters            # 503 while ANY cluster is unpollable
curl -s localhost:8080/health/c/harbor/ready       # 503 while harbor is unpollable
curl -s localhost:8080/health/c/harbor/thresholds  # 503 when a harbor topic is over
curl -s localhost:8080/health/c/harbor/replicas
curl -s localhost:8080/health/c/harbor/growth
curl -s localhost:8080/health/c/harbor/brokers
```

The unprefixed paths above stay bound to one *legacy* cluster so existing
monitors keep working after a multi-cluster migration (see
`KAFKA_LEGACY_CLUSTER`).

## Tests / lint

```bash
make test    # fixture aggregation tests; no live Kafka needed
make vet
```

## Environment

Cluster ids are declared in `KAFKA_CLUSTERS`; every cluster-scoped variable is
then addressed as `KAFKA_<ID>_<NAME>`. Any per-cluster variable left unset
falls back to the shared `KAFKA_<NAME>` value below, so clusters sharing one
service principal only need their own broker list.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `KAFKA_CLUSTERS` | no | — | comma-separated cluster ids, e.g. `harbor,summit`; unset keeps the single-cluster layout |
| `KAFKA_LEGACY_CLUSTER` | no | `default` if present, else first cluster | which cluster serves the unprefixed `/health/ready`, `/topic/*`, `/api/*` routes |
| `KAFKA_BROKERS` | yes* | — | comma-separated seed brokers, no scheme (*per-cluster `KAFKA_<ID>_BROKERS` when `KAFKA_CLUSTERS` is set) |
| `KAFKA_SASL_MECHANISM` | no | `none` | `none`, `plain`, `scram-sha-256`, `scram-sha-512` |
| `KAFKA_SASL_USERNAME` | when SASL | — | service principal |
| `KAFKA_SASL_PASSWORD` | when SASL | — | from Secret (`sasl-password`); never logged |
| `KAFKA_TLS_ENABLED` | no | `false` | dial brokers with TLS; strongly recommended with SASL |
| `KAFKA_TLS_CA_FILE` | no | — | CA PEM file (takes precedence over inline) |
| `KAFKA_TLS_CA` | no | — | inline CA PEM; no volume support |
| `KAFKA_INCLUDE_INTERNAL` | no | `false` | show `__consumer_offsets` etc. |
| `KAFKA_TOPIC_FILTER` | no | `.*` | regexp; non-matching topics are hidden |
| `KAFKA_POLL_INTERVAL` | no | `15m` | poll cadence; min `1m` |
| `KAFKA_TIMEOUT` | no | `45s` | per-describe deadline; max `10m` |
| `KAFKA_BROKER_SKEW_PCT` | no | `60` | one broker over this % of cluster bytes is skew (needs ≥2 brokers) |
| `KAFKA_BROKER_MAX_BYTES` | no | `0` | absolute per-broker byte limit; `0` disables |
| `DATABASE_DSN` | yes | — | MariaDB DSN or `file:` SQLite path |
| `DATABASE_ENGINE` | no | inferred | `mariadb` \| `sqlite` |
| `BASE_PATH` | no | `/kafka` | must equal the chart `path` value |
| `LISTEN_ADDR` | no | `:8080` | non-root ports only in the container |
| `UI_TOKEN` | no | — | bearer credential for dashboard, legacy API, and per-topic probes; required for legacy write and per-topic probe access outside loopback development mode |
| `UI_UNSAFE_ALLOW_NO_AUTH` | no | `false` | with no UI token, allows anonymous UI/legacy access only on a literal loopback `LISTEN_ADDR` (e.g. `127.0.0.1:8080`); with neither credential configured, also enables read-only `/api/v1` and `/mcp` |
| `PHOENIX_LAUNCH_MODE` | no | ingress | Leave empty or set `ingress` for the existing flow. Set `ticket-v1` for [Phoenix dashboard tickets](#phoenix-dashboard-tickets). |
| `PHOENIX_LAUNCH_EXTENSION_ID` | ticket mode | — | Exact catalog ID registered in Phoenix |
| `PHOENIX_LAUNCH_ORIGIN` | ticket mode | — | Public HTTPS origin, e.g. `https://phoenix.example` |
| `PHOENIX_LAUNCH_REDEEM_URL` | ticket mode | — | Private HTTPS Phoenix URL ending in `/api/internal/extension-launch/v1/redeem` |
| `PHOENIX_LAUNCH_SECRET_FILE` | ticket mode | — | Path to this registration's receiver credential |
| `PHOENIX_LAUNCH_SESSION_KEY_FILE` | ticket mode | — | Path to the dashboard cookie signing key shared by this registration's Kafka replicas |
| `PHOENIX_IDENTITY_SECRET` | no | empty | HS256 secret (≥ 32 bytes) shared with the Phoenix extension gateway; verifies `X-Phoenix-Identity` on `/api/v1` and `/mcp`. Empty refuses that header. See [API & MCP](#api--mcp) |
| `PHOENIX_EXTENSION_ID` | no | `kafka-phoenix-ext` | the `aud` the gateway must sign for: this extension's id in Phoenix's catalog |
| `LOG_LEVEL` | no | `info` | slog level |

When the UI token is set, a successful dashboard hand-off sets a signed,
expiring session cookie. The cookie is marked secure, is script-inaccessible,
is lax same-site, is path-scoped to `BASE_PATH`, and carries no reusable
credential; it is never accepted as a bearer token. Because the cookie is
always marked secure, serve the extension over HTTPS: TLS terminates at the
Ingress (see [`deploy/manifests/ingress.yaml`](deploy/manifests/ingress.yaml))
and the application never infers the request scheme from proxy headers. The
session is process-local: restarts invalidate it, and requests must reach the
same replica that issued it.

`KAFKA_SASL_*`, `KAFKA_TLS_*`, `KAFKA_TOPIC_FILTER` and
`KAFKA_INCLUDE_INTERNAL` are shared defaults; prefix any of them with a
cluster id to override it for that cluster (`KAFKA_SUMMIT_SASL_USERNAME`,
`KAFKA_SUMMIT_TLS_ENABLED=false`, ...). `KAFKA_POLL_INTERVAL`, `KAFKA_TIMEOUT`
and the broker-skew policy are global.

Secrets arrive via K8s `secretKeyRef` / chart `envFromSecret`; there is no
inline credential support. See the chart wiring section below.

## Multiple clusters

One extension process, one database, and one HTTP endpoint can monitor several
Kafka clusters. `harbor` and `summit` throughout this guide are **fictional
names**; replace their broker addresses, Secret names, and cluster ids with
your own. Cluster ids are durable storage keys, not Kafka's reported cluster
UUIDs, so choose stable names.

**Existing installation?** Follow [Upgrading an existing single-cluster
installation](#upgrading-an-existing-single-cluster-installation) first. The
fresh-install examples below must not be used to rename an existing cluster,
otherwise its stored thresholds would no longer be selected.

### 1. Prepare connectivity and access

For each Kafka cluster:

- Collect its bootstrap brokers, listener port, SASL mechanism, service
  principal, and TLS CA certificate (if not trusted by the system CA pool).
- Grant the monitoring principal **Describe on CLUSTER** and **Describe on
  TOPIC** for the topics you want to monitor. No write ACLs, JMX, or broker
  SSH access are needed.
- Allow the extension to resolve and reach **every advertised broker
  address**, not just the bootstrap address. Remote Kubernetes Service DNS
  names are not automatically resolvable from another Kubernetes cluster;
  use a listener whose advertised hostnames and ports are reachable from
  where the extension runs.
- Allow DNS, Kafka listener ports, and database access in NetworkPolicies
  and firewalls. See [chart wiring](docs/chart-wiring.md) for the additional
  Kafka egress policy needed by the Phoenix chart.

Use a binary or image built from a revision containing multi-cluster support
and the fail-closed authentication policy described here. For Kubernetes,
build and publish that image to a registry the cluster can pull from, then
set the image reference in the Deployment or Helm values. The old `v0.3.0`
image example (`:0.3.0`) does not include this policy. These instructions do
not indicate that a new release image has been published.
Use one extension replica with its dedicated database; see [Database](#database)
for MariaDB provisioning. SQLite is suitable for the local example below.

### 2. Try a fresh local installation

This example is only for test Kafka listeners deliberately configured
**without SASL or TLS**. For authenticated listeners, use the settings in
step 3 instead; do not disable broker security just to run this example.
Start with a new SQLite database path.

```bash
unset KAFKA_BROKERS
export KAFKA_CLUSTERS=harbor,summit
export KAFKA_HARBOR_BROKERS=harbor-kafka-0.example.com:9092,harbor-kafka-1.example.com:9092
export KAFKA_SUMMIT_BROKERS=summit-kafka-0.example.com:9092
export KAFKA_SASL_MECHANISM=none
export KAFKA_TLS_ENABLED=false
export DATABASE_DSN="file:./kafka-multicluster.db"
export DATABASE_ENGINE=sqlite
export KAFKA_POLL_INTERVAL=1m
export BASE_PATH=/kafka
export LISTEN_ADDR=127.0.0.1:8080
export UI_UNSAFE_ALLOW_NO_AUTH=true
make run
```

Open `http://localhost:8080/kafka/` for the overview, then select a cluster.
The two dashboards are `/kafka/c/harbor` and `/kafka/c/summit`. On a fresh
process, readiness remains 503 until each cluster has a successful poll. The
unsafe UI opt-in is limited to this loopback-only development example; use a
Secret-backed `UI_TOKEN` for every network-reachable deployment.

### 3. Configure SASL/TLS for Kubernetes

Set the variables below in the extension container's `env` list (or the
Phoenix chart extension's `env` list). This example uses SCRAM-SHA-512 and
TLS for both clusters, with separate credentials and CA certificates. Broker
names and Secret names are illustrative.

Before starting the pod, provision these Secrets in its namespace using your
normal secret-management workflow; do **not** commit credential values:

| Secret | Required keys | Purpose |
|---|---|---|
| `kafka-harbor-client` | `username`, `password`, `ca.pem` | harbor SASL principal and PEM CA bundle |
| `kafka-summit-client` | `username`, `password`, `ca.pem` | summit SASL principal and PEM CA bundle |
| `kafka-phoenix-ext-db` | `dsn` | dedicated MariaDB schema DSN |
| `kafka-phoenix-ext` | `ui-token`, `phoenix-identity-secret` (optional) | Kafka dashboard/API bearer token and optional gateway identity signing secret |

```yaml
env:
  - name: KAFKA_CLUSTERS
    value: "harbor,summit"
  - name: KAFKA_HARBOR_BROKERS
    value: "harbor-kafka-0.example.com:9094,harbor-kafka-1.example.com:9094"
  - name: KAFKA_SUMMIT_BROKERS
    value: "summit-kafka-0.example.com:9094"
  # Shared defaults inherited by both clusters.
  - name: KAFKA_SASL_MECHANISM
    value: "scram-sha-512"
  - name: KAFKA_TLS_ENABLED
    value: "true"
  - name: KAFKA_HARBOR_SASL_USERNAME
    valueFrom:
      secretKeyRef:
        name: kafka-harbor-client
        key: username
  - name: KAFKA_HARBOR_SASL_PASSWORD
    valueFrom:
      secretKeyRef:
        name: kafka-harbor-client
        key: password
  - name: KAFKA_HARBOR_TLS_CA
    valueFrom:
      secretKeyRef:
        name: kafka-harbor-client
        key: ca.pem
  - name: KAFKA_SUMMIT_SASL_USERNAME
    valueFrom:
      secretKeyRef:
        name: kafka-summit-client
        key: username
  - name: KAFKA_SUMMIT_SASL_PASSWORD
    valueFrom:
      secretKeyRef:
        name: kafka-summit-client
        key: password
  - name: KAFKA_SUMMIT_TLS_CA
    valueFrom:
      secretKeyRef:
        name: kafka-summit-client
        key: ca.pem
  - name: DATABASE_DSN
    valueFrom:
      secretKeyRef:
        name: kafka-phoenix-ext-db
        key: dsn
  - name: UI_TOKEN
    valueFrom:
      secretKeyRef:
        name: kafka-phoenix-ext
        key: ui-token
  - name: DATABASE_ENGINE
    value: "mariadb"
  - name: BASE_PATH
    value: "/kafka"
  - name: LISTEN_ADDR
    value: ":8080"
```

Remove any old `KAFKA_BROKERS` entry, including one injected through `envFrom`;
it cannot coexist with `KAFKA_CLUSTERS`. Keep pod liveness/readiness probes on
`/kafka/health/live` (Phoenix chart: `readinessPath: /health/live`) so one
Kafka outage does not remove the cached dashboard from the Service.
For the existing Ingress-authenticated launch, set `UI_TOKEN` through a Secret reference on the extension. This Phoenix
chart rejects the retired `extensions[].uiToken` field and redirects the browser
to the dashboard without credentials. An iframe needs an existing Kafka session
or an ingress that authenticates the browser and forwards `Authorization: Bearer …`
from a server-side Secret. Never expose that header value to the browser. Bookmarks
or old Phoenix instances that append `ui_token` must migrate to a clean URL and
independent ingress authentication, or upgrade both sides and enable `ticket-v1`.
Reusable credentials in URLs or form bodies are not supported; a credential in
the query receives `400` without a redirect or session. Rotate any reusable
credential that was previously put in a URL.

Without `UI_TOKEN`, dashboards, legacy APIs, threshold forms,
and per-topic probes return `503` unless loopback development mode is explicitly
enabled. Aggregate probes remain unauthenticated and return only coarse status;
restrict their exposure with your Ingress/firewall policy as needed.
`PHOENIX_IDENTITY_SECRET` is a separate, optional credential that only affects
`/api/v1` and `/mcp`; see [API & MCP](#api--mcp).

If both clusters really share a principal, use shared
`KAFKA_SASL_USERNAME`/`KAFKA_SASL_PASSWORD` Secret references instead of
repeating per-cluster credentials. Otherwise keep the separate references
above. A cluster can override the mechanism too, for example
`KAFKA_SUMMIT_SASL_MECHANISM=plain` for a TLS listener that uses SASL/PLAIN.

Per-cluster values override shared defaults. For example,
`KAFKA_SUMMIT_TOPIC_FILTER=^orders[.]` restricts summit's visible topics,
while `KAFKA_HARBOR_INCLUDE_INTERNAL=true` includes harbor's internal topics.
Poll cadence, Kafka timeout, and broker-skew policy remain global.
String overrides must be non-empty; an empty value falls back to the shared
setting. Boolean overrides can explicitly set `false`. A configured
`TLS_CA_FILE` takes precedence over inline `TLS_CA`; when using the inline
CA example above, remove any inherited CA-file setting, or provide the
correct CA file separately for each cluster. Omit custom CA settings when
the brokers are already trusted by the system CA pool.

### 4. Verify each cluster and create monitors

With the local example running, or after forwarding the extension Service
to localhost, check:

```bash
curl -i http://localhost:8080/kafka/health/live
curl -i http://localhost:8080/kafka/health/clusters
curl -i http://localhost:8080/kafka/health/c/harbor/ready
curl -i http://localhost:8080/kafka/health/c/summit/ready
```

`live` checks the process only. `ready` checks the selected cluster's polling
status; `clusters` is 503 if any configured cluster's latest poll failed or
has not succeeded yet. These aggregate health endpoints stay open in every mode
and return only coarse status. Per-topic health requests follow the same
fail-closed authentication policy as the dashboard.

Create separate Phoenix HTTP monitors for each cluster rather than relying
on the legacy unprefixed routes:

| Monitor | harbor path | summit path |
|---|---|---|
| Kafka polling | `/kafka/health/c/harbor/ready` | `/kafka/health/c/summit/ready` |
| Topic size | `/kafka/health/c/harbor/thresholds` | `/kafka/health/c/summit/thresholds` |
| Replica health | `/kafka/health/c/harbor/replicas` | `/kafka/health/c/summit/replicas` |
| Topic growth | `/kafka/health/c/harbor/growth` | `/kafka/health/c/summit/growth` |
| Broker skew | `/kafka/health/c/harbor/brokers` | `/kafka/health/c/summit/brokers` |

On each cluster's topic page, set size/warn/growth thresholds as needed. The
same topic name in two clusters has independent limits and history. Capacity
and growth alerts use consecutive-poll confirmation; setting a limit alone
does not manufacture a new observation. Alert endpoints retain their last
observed state during failed polls, so monitor each cluster's `ready` path
as well. Add `/kafka/health/clusters` if you also want one aggregate polling
monitor. Replace `/kafka` with your configured `BASE_PATH` throughout.

### Configuration rules and limits

- Cluster ids match `[a-z][a-z0-9_-]*` (max 32 chars) and appear in URLs;
  `prod-eu` is addressed as `KAFKA_PROD_EU_*`. IDs that map to the same
  environment prefix (such as `prod-eu` and `prod_eu`) cannot coexist.
- Each cluster needs its own `KAFKA_<ID>_BROKERS`; a shared `KAFKA_BROKERS` is
  **not** reused for brokers and is rejected alongside `KAFKA_CLUSTERS`.
- At most 20 clusters, one poller goroutine each.
- A failed poll in one cluster does not stop the other pollers. Its snapshot
  keeps the last good sample; its readiness endpoint and `/health/clusters`
  report the polling failure. Alert endpoints retain their last observed state.

### URLs

| Route | Page |
|---|---|
| `/kafka/` | cluster overview (single cluster: its dashboard) |
| `/kafka/c/{cluster}` | that cluster's dashboard |
| `/kafka/c/{cluster}/wallboard` | wallboard for one cluster |
| `/kafka/c/{cluster}/topic/{name}` | topic drill-down |
| `/kafka/c/{cluster}/broker/{id}` | broker drill-down |
| `/kafka/c/{cluster}/api/topics`, `/kafka/c/{cluster}/api/brokers` | JSON for that cluster (carries `cluster`) |

A **single-cluster** install keeps the original flat URLs (`/kafka/topic/x`,
`/kafka/wallboard`); nothing has to change on upgrade. The `/c/{cluster}/`
routes still resolve there, and they become the canonical links as soon as a
second cluster is configured.

### Storage

Both tables are keyed by `(cluster, topic)`, so two clusters with a topic of
the same name never share a size row or a threshold. Migration 004 (MariaDB)
and 005 (SQLite table rebuild) add the column and swap the primary key;
existing rows are labelled `default`, which is the id the single-cluster
layout uses, so thresholds and hysteresis survive the upgrade **when the
original cluster keeps the id `default`**. SQLite applies its rebuild and the
version record in one transaction. MariaDB's cluster migration can resume
from a partially applied DDL attempt or a missing version record.

### Upgrading an existing single-cluster installation

1. Stop the extension and back up its dedicated database before upgrading.
2. Keep the original Kafka cluster's id as `default`. Replace `KAFKA_BROKERS`
   with `KAFKA_DEFAULT_BROKERS`, keeping the **exact same broker list**. Do not
   leave `KAFKA_BROKERS` set alongside `KAFKA_CLUSTERS`.
3. Add the new cluster with a fictional example such as:

   ```bash
   export KAFKA_CLUSTERS=default,summit
   export KAFKA_DEFAULT_BROKERS="$KAFKA_BROKERS"
   unset KAFKA_BROKERS
   export KAFKA_SUMMIT_BROKERS=summit-kafka.example.com:9092
   export KAFKA_LEGACY_CLUSTER=default
   ```

   Keep the original cluster's SASL/TLS/filter settings; give the new cluster
   its own overrides where they differ. Never point `default` at the new
   cluster: this id owns the existing thresholds and observation history.
4. Start the upgraded extension. With the default `BASE_PATH=/kafka`, check
   `/kafka/health/c/default/ready`, the old unprefixed-cluster monitors such
   as `/kafka/health/ready`, and the original topic thresholds before adding
   new monitors under `/kafka/health/c/summit/*`. Substitute your own
   `BASE_PATH` if different.

Changing `KAFKA_LEGACY_CLUSTER` selects HTTP routes only; it **does not move
stored rows**. Startup refuses a configuration that omits `default` while
that scope still has state or thresholds, rather than silently disabling
those settings. Fresh databases may use arbitrary valid cluster ids. Renaming
a populated cluster is not an automatic operation; retain its existing id.

## Phoenix dashboard tickets

Deploy a receiver with ticket support before enabling `ticket-v1` for its registration in Phoenix. The registration needs a compatible Phoenix issuer and a TLS endpoint reachable from Kafka. Configure the six `PHOENIX_LAUNCH_*` settings above. Set `BASE_PATH` to the exact registered path, such as `/kafka`. The HTTPS ingress must preserve the public Host header. The receiver verifies the Phoenix service certificate using the system trust store. Mount a CA bundle and set `SSL_CERT_FILE` when using a private CA.

Generate two independent 32-byte random keys, encode each using unpadded base64url, and mount them as Secret files. Register the receiver credential with Phoenix. Use the other key on every Kafka replica serving this registration. During a receiver credential rotation, register both verifiers in Phoenix until Kafka has rolled to the new secret. Rotating the dashboard signing key requires another launch for sessions signed with the old key.

Phoenix submits a 60-second, single-use ticket to `POST <BASE_PATH>/session` from its top-level page. Kafka exchanges the ticket with Phoenix and redirects the iframe to the dashboard root. The five-minute, nonrenewable `kafka_dashboard_session` cookie authorizes the dashboard, cluster overview, wallboard, topic and broker pages. Threshold edits, JSON APIs, MCP and detailed health checks continue using their existing credentials. The receiver rejects legacy URL token handoffs in ticket mode. When a session expires or an exchange fails, reopen the dashboard from Phoenix.

To roll back, configure working independent Ingress access and select `ingress` in both Phoenix and Kafka. No fallback occurs on a failed ticket exchange. For the wire format and rollout stages see [the shared launch-ticket contract](https://github.com/fiztoz/uptime-phoenix/issues/332).

## API & MCP

A versioned API plus MCP tools, mostly read-only, all served from the poller
snapshot and its store: no caller request reaches Kafka. The legacy
`/api/topics`, `/api/topics/{topic}` and `/api/brokers` JSON routes follow the
UI authentication policy; `/api/v1` and `/mcp` are the stable surface the Phoenix
extension gateway will call. Aggregate health endpoints stay open in every mode.

### Who may call

| Mode | Configured by | Caller sends | Scopes |
|---|---|---|---|
| Gateway identity | `PHOENIX_IDENTITY_SECRET` (≥ 32 bytes) | `X-Phoenix-Identity: <HS256 JWT>` minted by the gateway | whatever the token's `scope` claim grants — `read`, `write`, or both |
| UI token | `UI_TOKEN` | `Authorization: Bearer <UI_TOKEN>`, or the `kafka_ui_session` cookie | `read` and `write` (this token is the instance's admin credential) |
| Open (loopback development only) | `UI_UNSAFE_ALLOW_NO_AUTH=true` with a loopback `LISTEN_ADDR`; neither credential set | nothing | `read` (writes are refused) |

Resolved per request, in that order:

1. `X-Phoenix-Identity` present → it must verify against
   `PHOENIX_IDENTITY_SECRET`, and its `scope` claim becomes the caller's
   scopes. A bad header, or one arriving while no secret is set, is `401`
   with `WWW-Authenticate: Bearer realm="kafka-phoenix-ext"`.
2. `UI_TOKEN` set → `Authorization: Bearer` or the `kafka_ui_session` cookie.
3. Neither configured → `503` unless the loopback development opt-in
   `UI_UNSAFE_ALLOW_NO_AUTH=true` is enabled (config load rejects that opt-in on
   a non-loopback `LISTEN_ADDR`), which grants open `read` like `/api/topics`;
   `/api/v1` and MCP writes are still forbidden. The loopback opt-in opens
   legacy dashboard/API writes too, so never proxy that mode to remote callers.

A missing or insufficient scope is `403` `missing scope: <scope>`. Query
parameters (`?ui_token=…`) remain accepted on UI-authenticated routes for
compatibility with older Phoenix installations. The `/api/v1` and `/mcp`
endpoints reject query authentication. If only `PHOENIX_IDENTITY_SECRET` is set, direct
calls that do not come through the gateway are refused.

The identity token is a compact HS256 JWT that the gateway signs per request:
`iss=uptime-phoenix`, `aud=PHOENIX_EXTENSION_ID`, `sub` (Phoenix user id),
optional `name`/`kind`, `scope` (space-separated, extension-local), `iat` and
`exp`. `exp − iat` must be at most 5 minutes and 30 s of clock skew is
tolerated; only HS256 is accepted. The gateway itself — with per-user and
per-extension grants that only admins can give — is a proposal, not shipped
Phoenix code: [uptime-phoenix#188](https://github.com/fiztoz/uptime-phoenix/issues/188).

### Endpoints

`{base}` is your `BASE_PATH` (`/kafka` by default) and `{cluster}` is a
configured id from `KAFKA_CLUSTERS`, not Kafka's reported `cluster_id`.

| Route | Scope | Returns |
|---|---|---|
| `GET {base}/api/v1/whoami` | read | the resolved caller: `subject`, `name`, `kind`, `scopes` |
| `GET {base}/api/v1/clusters` | read | every configured cluster: poll health, total bytes, topic counts, confirmed alarm roll-ups, `stale_after_seconds` |
| `GET {base}/api/v1/c/{cluster}` | read | that cluster's report — the same shape as `{base}/api/topics` |
| `GET {base}/api/v1/c/{cluster}/topics` | read | topic list; query `sort` (`name`·`size`·`growth`·`skew`·`hours_to_limit`, default `size`), `prefix`, `confirmed_over=true`, `growth_confirmed=true`, `replica_issue=true`, `stale=true`, `limit` (1–1000, default 50). `total`/`truncated` tell a short page from a cut one |
| `GET {base}/api/v1/c/{cluster}/topics/{topic}` | read | one topic with its thresholds, alarm state and per-partition sizes, leaders and ISR (`404` when unknown) |
| `GET {base}/api/v1/c/{cluster}/brokers` | read | per-broker bytes, leader partitions, share of cluster bytes, confirmed disk skew |
| `POST {base}/api/v1/c/{cluster}/thresholds` | write | set/replace a topic's threshold bundle: `{topic, threshold_bytes, warn_bytes?, growth_bytes_per_hour?}`; echoes the saved bundle |
| `DELETE {base}/api/v1/c/{cluster}/thresholds/{topic}` | write | remove that bundle (`204`; a missing row is not an error) |
| `GET/POST/DELETE {base}/mcp` | read, write per tool | MCP over Streamable HTTP |

An unknown cluster is `404` on every cluster-scoped route. On the threshold
routes a failed validation is `400` and a store failure is `500 store error`.
`warn_bytes` must be below `threshold_bytes`; the growth threshold is optional.

### MCP

Built on the official Go SDK (`github.com/modelcontextprotocol/go-sdk`). It
runs stateless over Streamable HTTP with JSON responses: one POST per message
and no `Mcp-Session-Id`, so any replica answers and the gateway needs no
affinity. `GET`/`DELETE` answer `405`, cross-site browser POSTs `403`, and
request bodies are capped at 1 MiB. Each request gets its own server holding
only the tools the caller's scopes allow, so `tools/list` and `tools/call`
cannot disagree, and arguments are validated against the input schema (enums,
bounds, no unknown fields) before a handler runs. Every `tools/call` is logged
with the caller's subject and duration — never a credential.

| Tool | Scope | Arguments |
|---|---|---|
| `kafka_clusters_summary` | read | — |
| `kafka_list_topics` | read | `cluster` (required), `sort`, `prefix`, `confirmed_over_only`, `growth_confirmed_only`, `replica_issue_only`, `stale_only`, `limit` (default 50) |
| `kafka_get_topic` | read | `cluster`, `topic` |
| `kafka_broker_health` | read | `cluster` |
| `kafka_set_threshold` | write | `cluster`, `topic`, `threshold_bytes`, `warn_bytes`, `growth_bytes_per_hour` |
| `kafka_delete_threshold` | write | `cluster`, `topic` |

The `initialize` instructions carry the semantics that are easy to get wrong:
`storage_bytes` counts every replica copy; `growth_per_hour` is a short window
kept in memory that resets on restart and stays `0` until two samples exist;
`hours_to_limit` is a forecast and is `null` when not applicable;
`poll_ok=false` means the numbers are the last good poll; `confirmed_*` flags
need two consecutive polls; `cluster` is the configured id, not Kafka's
`cluster_id`.

### Client setup

`$UI_TOKEN` and `$PHOENIX_API_KEY` below are placeholders for values from your
own secret store; no credential is stored in this repository.

```bash
# Loopback development instance (UI_UNSAFE_ALLOW_NO_AUTH=true;
# no identity secret, no UI_TOKEN).
curl -s http://localhost:8080/kafka/api/v1/whoami
curl -s "http://localhost:8080/kafka/api/v1/c/harbor/topics?sort=hours_to_limit&limit=10"

# UI_TOKEN configured: the same token also drives the dashboard and legacy APIs.
curl -s -H "Authorization: Bearer $UI_TOKEN" \
  http://localhost:8080/kafka/api/v1/c/harbor/brokers

# Write scope: replace a threshold bundle.
curl -s -X POST -H "Authorization: Bearer $UI_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders","threshold_bytes":1000000000,"warn_bytes":800000000}' \
  http://localhost:8080/kafka/api/v1/c/harbor/thresholds
```

MCP, directly against the extension until the gateway ships:

```bash
claude mcp add --transport http kafka http://localhost:8080/kafka/mcp \
  --header "Authorization: Bearer $UI_TOKEN"
```

Once the gateway is part of Phoenix, point the same client at the extension
through it instead. The gateway injects the identity token, so the client
presents the Phoenix API key rather than the extension's UI token:

```bash
claude mcp add --transport http kafka \
  https://phoenix.example.com/api/extensions/kafka-phoenix-ext/call/mcp \
  --header "Authorization: ApiKey $PHOENIX_API_KEY"
```

`phoenix.example.com` is a placeholder, and that
`/api/extensions/<id>/call/mcp` route does not exist yet: it depends on the
open gateway proposal
[uptime-phoenix#188](https://github.com/fiztoz/uptime-phoenix/issues/188).

### Security notes

- A present but invalid identity header is always `401`; it never falls back
  to `UI_TOKEN`, to a session cookie or to anonymous access.
- With `PHOENIX_IDENTITY_SECRET` empty that header is refused. With only the
  identity secret configured, `/api/v1` and `/mcp` accept only verified gateway
  identities, and UI routes still require `UI_TOKEN` outside development mode.
- With neither `PHOENIX_IDENTITY_SECRET` nor `UI_TOKEN` configured, `/api/v1`,
  `/mcp` and the UI fail closed with `503`. Tokenless access exists only behind
  `UI_UNSAFE_ALLOW_NO_AUTH=true`, which config load accepts solely for a
  loopback `LISTEN_ADDR`.
- Write operations (the two threshold routes and `kafka_set_threshold` /
  `kafka_delete_threshold`) need scope `write`; a read-only identity token is
  refused with `403`.
- Aggregate health endpoints are unaffected by any of this and stay open,
  answering only with coarse status; the per-topic size monitor follows the
  fail-closed UI policy. Restrict probe exposure with Ingress/firewall policy
  where needed.
- No secret value is logged, returned to a client, rendered into a page or
  embedded in this repository.

## Database

Use a dedicated MariaDB schema `kafka_usage`, not Phoenix's application
schema. Apply `deploy/grants.sql` after substituting the user's password
from your vault, then point `DATABASE_DSN` at that schema. The extension
creates its own tables on startup (embedded migrations run before the first
poll), including `ext_kafka_usage_schema_migrations`. The schema-level grant
covers tables added by later migrations, so a new migration does not need a
GRANT edit. Do not grant `phoenix.*` and do not share Phoenix credentials.

Topic primary keys are case-sensitive (`utf8mb4_bin` on the dedicated
schema; SQLite's default BINARY collation). Migration 003 converts existing
MariaDB topic columns. If `Orders` and `orders` already collided under a
case-insensitive collation, only the stored spelling survives — the lost
row cannot be reconstructed.

If a dedicated schema is impossible, grant each current extension table
listed in `deploy/grants.sql` explicitly and repeat that GRANT before
deploying a migration that creates another table. A table-prefix pattern
such as `phoenix.ext_kafka_usage_%` is not valid MariaDB syntax.

The store auto-appends `parseTime=true&multiStatements=true` when missing.
Chart integration (values.yaml example, port override, NetworkPolicy gotcha)
is documented in [`docs/chart-wiring.md`](docs/chart-wiring.md).
Suggested next features (consumer lag, replica/broker health monitors, and
what is explicitly out of scope) live in
[`docs/feature-suggestions.md`](docs/feature-suggestions.md).
