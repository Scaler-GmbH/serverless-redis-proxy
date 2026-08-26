# Migrating the HTTP proxy to Dragonfly Cluster

## Deployment

Run one proxy deployment per Dragonfly cluster, with multiple stateless proxy
replicas behind the HTTP load balancer. Give every replica:

- at least two reachable master seed addresses matching Dragonfly's announced
  network exposure;
- the cluster password as a deployment secret;
- a persistent writable topology-cache path;
- the same registered Lua script directory;
- private network reachability to every advertised data port.

The proprietary control plane is not a runtime dependency. Dragonfly's
`CLUSTER SLOTS` response and `MOVED` replies are routing truth.

## Client-visible changes

1. Real cluster mode has one keyspace. By default, database paths other than `/0/`
   are accepted but map to database 0 and return
   `X-Proxy-Database-Collapsed: true`. Callers that relied on logical database
   separation must prefix keys to prevent collisions, set
   `CLUSTER_COLLAPSE_DATABASES=false` to keep rejecting non-zero paths with HTTP 400,
   or set `CLUSTER_PREFIX_DATABASES=true` to have the proxy prefix keys automatically.
   While collapse or prefixing is enabled, explicit `SELECT <db>` commands succeed as
   no-ops.
2. With `CLUSTER_PREFIX_DATABASES=true`, a request to `/4/SET/mykey/v` writes backend
   key `db4:mykey` on database 0, restoring per-database logical separation. Database
   0 stays unprefixed, so existing data remains readable without migration. Prefixed
   requests return `X-Proxy-Database-Prefixed: true`. The prefix covers pipelines,
   transactions, `WATCH` keys, and `EVALSHA` key arguments, and is stripped from
   `SCAN`/`RANDOMKEY` results; database 0 scans hide other databases' prefixed keys.
   `DBSIZE` and `INFO` remain cluster-global across all namespaces, and same-slot
   atomicity still requires client hash tags (the prefix composes with them:
   `db4:{user}:a` hashes on `user`). Prefixing supersedes collapsing.
3. `PING` no longer bypasses authentication. Use `/healthz` and `/readyz` for probes.
4. Backend failover conditions now use HTTP 503/504 rather than HTTP 400.
5. `X-Proxy-Retries`, `X-Proxy-Slot`, and `X-Proxy-Outcome` expose routing outcomes.
6. Cross-slot `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS`, and `TOUCH` are transparently
   fanned out and are not atomic.
7. Atomic multi-key operations, transactions, and scripts still require shared
   Dragonfly hash tags.
8. Arbitrary Lua, global pub/sub, blocking commands, cluster-administration commands,
   and node-local durability commands are rejected.
9. `DBSIZE` is approximate while slots migrate.

## Write retry policy

The proxy automatically rides through `MOVED`, `READONLY`, `LOADING`, and
`ERR Cluster is not yet configured`. After an ambiguous connection loss:

- idempotent commands are retried;
- non-idempotent commands return 504 and `X-Proxy-Outcome: unknown`;
- callers that accept at-least-once behavior can add `?retry=at-least-once`.

This default avoids duplicate `INCR`, `LPUSH`, `XADD`, and similar writes.

## Dragonfly-specific operational constraints

- Keep `--locktag_delimiter`, `--locktag_prefix`, and
  `--locktag_skip_n_end_delimiters` at defaults. The proxy refuses startup when
  `CLUSTER KEYSLOT` disagrees with standard hashing.
- Keep `--lua_allow_undeclared_auto_correct=false`.
- Drain slot migrations before mixed-version rolling upgrades.
- Restrict `DFLY`, `DFLYCLUSTER`, and `DFLYMIGRATE` with Dragonfly ACLs and
  `--restricted_commands` as defense in depth; the proxy hard-denies them.
- Migration finalization pauses all commands on the source node. Keep proxy/server
  timeouts above Dragonfly's 30-second finalization timeout.

Dragonfly documents a short ACK overlap where source and target both accept a slot
and a write reaching the source can later be erased. The proxy cannot observe this.
The cluster manager's requirement to wait until both migration endpoints report
`FINISHED` is the controlling safety invariant.

## Rollout gates

1. Run `go test ./...` and `make cluster-up cluster-test`.
2. Run the control-plane `F4` planned-operation scenario through the proxy and require
   a zero client-error window.
3. Run `I2` and require its configured client RTO budget.
4. Run a reshard under continuous proxy traffic and verify the node-wide finalization
   pause produces latency but no HTTP errors.
5. Publish p50, p95, maximum, sample count, and date for each scenario.
