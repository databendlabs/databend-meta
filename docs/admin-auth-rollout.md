# Admin API Authentication Rollout

The admin HTTP port (`admin_api_address`) serves health, config, status,
metrics and profiling, and three endpoints that change the cluster: one moves
leadership, one builds a snapshot, one sets a state machine feature. Every one
of them answers a plain `GET`. Without authentication, anything that can make
one HTTP request to the port can use them, including a workload tricked into
fetching a URL of an attacker's choosing.

An optional `[admin_auth]` table makes the server require a bearer token on
every path except `/v1/health`. Roll the check out in permissive mode first,
so that the callers that send no token yet keep working.

## What the token protects against

It stops a caller that can reach the admin port but holds no token: another
workload on the same network, or a server that can be made to fetch an
arbitrary URL. Query nodes never call the admin API, so they never need a
token, and a compromised query node has none to give away.

It does not stop an adversary who can read the wire. Plaintext HTTP carries the
token in every request. Where the network is not trusted, serve the admin port
over TLS (`admin_tls_server_cert`, `admin_tls_server_key`), and keep the port
on a management network either way.

## Prerequisite

The admin HTTP server and the config file mapping belong to the
`databend-meta` binary, which is built from the `databend` repository; this
repository provides the config types, the token check and the metrics.
Before starting phase 1, confirm that `databend-meta --cmd show-config` renders
an `auth` key in its `admin` section, and that the `databend-metactl` your
operators use accepts `--admin-token-file`.

## Configuration

```toml
[admin_auth]
strict = false

[[admin_auth.tokens]]
name = "rollout"
token = "<from the secret manager>"

[[admin_auth.tokens]]
name = "monitoring"
token = "<from the secret manager>"
```

Give each kind of caller a token of its own, under a name of its own: the name
is what metrics and logs show, and a caller that has its own name can be told
apart from the others and rotated on its own. Generate each token with
`openssl rand -hex 32`.

These settings are refused at startup, so that a node cannot come up half
configured:

- an empty token list;
- an empty or repeated name, or two names sharing one value;
- a token shorter than 32 characters, or holding anything but visible ASCII
  with no space: it travels verbatim as an HTTP header value;
- a token equal to a `grpc_auth` password, to `raft_secret`, or to one of
  `raft_accepted_secrets`. Query nodes hold the gRPC password, so an admin
  token equal to it would be one that query nodes already have.

The table is read from the config file only, so that a token never shows up in
a process listing. Config logs, `--cmd show-config` and `/v1/config` render
every token as `***`.

A caller sends `Authorization: Bearer <token>`. `databend-metactl` reads the
token from the file named by `--admin-token-file`. Prometheus reads it from
`authorization: { type: Bearer, credentials_file: <path> }`. Never put a token
in a URL: URLs end up in logs, and a server tricked into fetching a URL is
exactly the caller the token is meant to keep out.

## What is authenticated

Every path except `/v1/health` requires a token: `/v1/metrics` and the
`/debug/*` profiling endpoints too, as well as paths that do not exist, so that
a refused caller does not learn which ones do. Point readiness and liveness
probes at `/v1/health`, which needs no token: an HTTP probe cannot carry a
secret header.

## Phase 1: permissive server

Configure the table with `strict = false`, then restart the meta nodes one at a
time. Requests with an accepted token are counted by the token's name:

```text
metasrv_admin_authenticated_total{name="monitoring"} 1287
```

A request without an accepted token is still served. It is counted by reason:

```text
metasrv_admin_unauthenticated_passed_total{reason="missing"} 37
metasrv_admin_unauthenticated_passed_total{reason="unaccepted"} 2
```

`reason="missing"` means the request had no `Authorization` header.
`reason="unaccepted"` means it had one, but not a bearer credential, or a
token that is not configured. The caller's address and the path go to the log
at WARN, once per caller per 10 seconds, never the value presented:

```text
admin token is missing: from:10.0.0.7:41244 path:/v1/metrics: accepted because `admin_auth.strict` is off; ...
```

Configure every caller with its token. Scrape `/v1/metrics` from every meta
node twice, several minutes apart: phase 1 is complete only when the
`unauthenticated_passed` counters stop growing on every node. A counter that
never fired is absent from the scrape rather than reported as zero.

Two scrapes say nothing about a caller that calls the admin API only during a
deployment, such as a rolling restart that moves leadership away from a node
before restarting it. Run that caller's call once by hand, and check that
`metasrv_admin_authenticated_total` grows under its name on the node it called.

## Phase 2: strict server

The precondition is that the `unauthenticated_passed` counters have stopped
growing on every node, and that every caller that only acts during a
deployment has been checked by hand.

Set `strict = true`, then restart the meta nodes one at a time. A request
without an accepted token now receives `401 Unauthorized`, with
`WWW-Authenticate: Bearer realm="databend-meta-admin"`, and is counted:

```text
metasrv_admin_unauthenticated_refused_total{reason="missing"} 3
```

A caller that, during this restart, calls a node that has not restarted yet
still succeeds without a token: that node runs the old config. A rolling
restart that moves leadership off each node before restarting it is such a
caller. Its first token check is the next deployment, so confirm now that it
sent its token: its call succeeded, and the node it called logged no `missing`
warning for it. The counters cannot tell you, because the node restarts soon
after the call, possibly before it is scraped.

After the restart, check from a host that can reach the admin port: without a
token `/v1/cluster/status` answers `401`, with one it answers `200`, and
`/v1/health` answers `200` without one. Do not skip this check. The config
loader ignores keys it does not know, so a misspelled table, `[admin-auth]` for
instance, starts a node with no admin authentication at all.

Once `/v1/metrics` requires a token, a scraper that lost its token stops
collecting the meta metrics. Alerts computed from those metrics then have no
data and stay silent instead of firing, so make sure a failed scrape raises an
alert of its own.

## Token rotation

Rotation is the same shape as the rollout: make the new token acceptable
everywhere before anyone sends it. Steps 1 and 3 are each a rolling restart of
the cluster.

1. Add the new token under a new name on every node, keeping the old one.
2. Move the callers to the new token. Run the call of a caller that only acts
   during a deployment once by hand.
3. Remove the old token once its name's `metasrv_admin_authenticated_total`
   has stopped growing on every node, and every caller that only acts during a
   deployment has been checked in step 2.

## Rollback

From phase 1, roll back freely, to the previous binary or by removing the
table. Nothing requires a token yet.

From phase 2, set `strict = false` first and roll that out, which returns the
cluster to the phase 1 state. Only then remove the table or downgrade the
binary. A binary that predates the table ignores it without complaint, so a
downgrade turns admin authentication off silently.

## Handling the tokens

A token is a credential for the control endpoints. Generate tokens at deploy
time from the secret manager, and keep the config file holding them out of
version control and out of configuration stores that are not meant for
secrets. Hand a token only to a caller of the admin API, never to query nodes.

## Limitation

The tokens are shared bearer tokens, not per-caller identities, and every
accepted token grants every endpoint. Anyone who can read the configuration of
a token's holder can replay that token, and plaintext HTTP exposes it to anyone
who can read the wire.
