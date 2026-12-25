# 08 — Distributed Cache (consistent hashing + replication)

A cache cluster where keys are placed on nodes by a **consistent hash ring with
virtual nodes**, each key is **replicated** to the next distinct nodes, and every
node is an **LRU cache with per-entry TTL**.

> **Honest scope:** the "nodes" are simulated in-process objects in one Python
> process — there is no real networking between machines. What is real is the
> mechanism: ring placement, vnodes, replication, fallback reads with backfill
> (read-repair), LRU eviction, TTL expiry, and measured key movement when the
> cluster grows or shrinks.

## Architecture

```
                 hash ring (md5, 100 vnodes per node)
        ┌───────────────────────────────────────────────┐
        │   a#37        b#12        c#88        a#5      │
        │      \          |           /           /     │
        │       key "user:1" ──hash──► lands here       │
        └───────────────────────────────────────────────┘
   owners(key) = first distinct nodes clockwise from hash(key)
                 e.g. [node-c (primary), node-a (replica)]

   PUT ──► write to primary + replicas (all reachable owners)
   GET ──► primary; on miss/down, next replica, then backfill primary
   Node = LRU (OrderedDict) + TTL per entry, lazy expiry, own lock
```

- **Ring:** each physical node owns 100 virtual points `md5("node#i")` on a
  sorted ring. A key belongs to the first point clockwise from `md5(key)`.
- **Replication:** factor 2 by default — primary plus the next *distinct*
  physical node clockwise. Writes go to all reachable owners.
- **Read path:** primary first; if it is down or misses, a replica answers
  (counted as a *fallback*) and the value is copied back to the primary
  (*backfill* / read-repair), so the cluster heals itself on reads.
- **Node lifecycle:** nodes can be added, removed, killed, and revived at
  runtime. Add/remove reports how many existing keys changed primary.
- **Eviction/expiry:** capacity-bound LRU (a `GET` refreshes recency) and
  per-entry TTL with lazy eviction on access. The clock is injectable, which
  is how the tests check expiry without sleeping.
- **Concurrency:** a cluster lock guards ring/stats; each node has its own
  lock. The HTTP server is threaded.

## The system-design lesson

**Why modulo hashing fails.** `node = hash(key) % N` looks fine until `N`
changes: going from 3 to 4 nodes remaps roughly 3/4 of all keys, so almost the
whole cache goes cold at once and the backing store gets stampeded.
Consistent hashing fixes this: adding one node to `N` only moves about
`1/(N+1)` of keys — the ones that now land on the new node's arcs. A test
here proves it: adding a 4th node to 1,000 keys moves a minority, not ~all.

**Virtual nodes smooth the load.** With one point per node, arc sizes vary
wildly and one node can own half the ring. With 100 vnodes per node, each
node's share averages out close to `1/N`, and when a node dies its load
spreads across *all* survivors instead of dumping onto one neighbour.

**Replication trades memory for availability.** Storing each key twice means
one node can die and reads still succeed from the replica (demonstrated by
the kill/revive endpoints). The cost: double memory, and writes that land
while a node is down leave it stale — which is why the read path backfills
(read-repair). Real systems add versioning/vectors to resolve conflicts;
here last-write-wins on the reachable owners is enough to show the shape.

**TTL + LRU are the two eviction axes.** TTL bounds *staleness* (data is
wrong after X seconds), LRU bounds *memory* (keep what is actually hot).
Caches need both; choosing only one either serves stale data forever or
evicts fresh hot keys.

**Cache stampede.** When a hot key expires, many concurrent requests miss
together and all hit the backing store. Mitigations (not implemented here,
named honestly): request coalescing / single-flight, probabilistic early
refresh, or serving stale while one worker refreshes.

## API

| Method | Path | Body | Response |
|---|---|---|---|
| GET | `/health` | — | `{"status": "ok"}` |
| PUT | `/cache/{key}` | `{"value": "...", "ttl_seconds": 60}` (ttl optional) | `{"key", "written_to": [...]}` |
| GET | `/cache/{key}` | — | `{"key", "value", "served_by"}` or 404 |
| DELETE | `/cache/{key}` | — | `{"key", "deleted_from": [...]}` or 404 |
| GET | `/cluster` | — | nodes (up/items), ring size, replication, stats |
| POST | `/cluster/nodes` | `{"node_id": "node-d"}` | 201 + `keys_moved`/`keys_total` |
| DELETE | `/cluster/nodes/{node_id}` | — | `keys_moved`/`keys_total` or 404 |
| POST | `/cluster/nodes/{node_id}/kill` | — | `{"node_id", "up": false}` |
| POST | `/cluster/nodes/{node_id}/revive` | — | `{"node_id", "up": true}` |

Bad input (empty value, non-positive TTL, duplicate node) returns `400` with a
JSON `{"error": ...}`; missing keys/nodes return `404`. No stack traces leak.

## Run

```bash
python3 app.py            # listens on $PORT (default 8008)
```

## Try it

```bash
curl -X PUT localhost:8008/cache/user:1 -d '{"value":"alice","ttl_seconds":300}'
curl localhost:8008/cache/user:1
curl localhost:8008/cluster
curl -X POST localhost:8008/cluster/nodes/node-a/kill   # reads fall back to replicas
curl localhost:8008/cache/user:1
curl -X POST localhost:8008/cluster/nodes -d '{"node_id":"node-d"}'  # watch keys_moved
curl -X DELETE localhost:8008/cache/user:1
```

## Test

```bash
python3 -m unittest -v
```

Covers: hashing determinism, replicas on distinct nodes, minority key
movement on node add, LRU eviction order, TTL expiry with a fake clock,
replica fallback + backfill, write/read surviving a dead node, delete across
all replicas, an 8-thread concurrency smoke test, and an HTTP smoke test on
an ephemeral port.

## Scaling to production

- **Real distribution:** nodes become separate processes/machines talking over
  a network protocol; the ring logic here is the same code a client library
  (or a proxy like a Twemproxy-style layer) would run to pick a node.
- **Redis Cluster** uses a cousin of this idea: 16,384 fixed **hash slots**
  (`CRC16(key) % 16384`), each slot owned by one node, moved explicitly during
  resharding. Slots are simpler to reason about and migrate; consistent
  hashing with vnodes rebalances automatically but makes exact placement
  harder to audit. Neither is "used" here — this project implements the ring.
- **Membership:** real clusters need failure detection and agreement on who
  is in the ring — gossip protocols (as in Cassandra/Dynamo-style systems) or
  a coordinator. Here membership changes are direct API calls.
- **Hot keys:** one viral key still lands on one primary; production answers
  are client-side local caching, key splitting (`hotkey#0..9` with fan-in),
  or read replicas absorbing GETs.
- **Cache-aside vs write-through:** this API is the cache itself. In an app,
  cache-aside (app reads cache, on miss reads DB and fills cache) is the
  common pattern; write-through (write cache + DB together) keeps the cache
  warmer at the cost of write latency. TTL is the safety net either way.
- **Persistence:** a pure cache may lose everything on restart by design;
  where that hurts, snapshots/AOF-style logs (Redis) or treating the cache as
  a materialized view of a durable store are the usual answers.
