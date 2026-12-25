#!/usr/bin/env python3
"""Distributed cache: consistent hashing ring + replication, simulated in-process nodes."""
import bisect, hashlib, json, os, threading, time
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, unquote


def _hash(s):
    return int(hashlib.md5(s.encode()).hexdigest(), 16)


class CacheNode:
    """One simulated node: LRU cache with per-entry TTL."""
    def __init__(self, node_id, capacity=1000, clock=time.time):
        self.node_id, self.capacity, self.clock = node_id, capacity, clock
        self.up = True
        self.data = OrderedDict()  # key -> (value, expires_at|None)
        self.lock = threading.Lock()

    def _expired(self, entry):
        return entry[1] is not None and self.clock() >= entry[1]

    def put(self, key, value, ttl=None):
        with self.lock:
            if key in self.data:
                del self.data[key]
            self.data[key] = (value, self.clock() + ttl if ttl else None)
            while len(self.data) > self.capacity:
                self.data.popitem(last=False)  # evict LRU

    def get(self, key):
        with self.lock:
            entry = self.data.get(key)
            if entry is None:
                return None
            if self._expired(entry):
                del self.data[key]  # lazy eviction
                return None
            self.data.move_to_end(key)  # refresh recency
            return entry[0]

    def delete(self, key):
        with self.lock:
            return self.data.pop(key, None) is not None

    def count(self):
        with self.lock:
            for k in [k for k, v in self.data.items() if self._expired(v)]:
                del self.data[k]
            return len(self.data)

    def keys(self):
        with self.lock:
            return list(self.data)


class DistributedCache:
    def __init__(self, node_ids=("node-a", "node-b", "node-c"), vnodes=100,
                 replication=2, capacity=1000, clock=time.time):
        self.vnodes, self.replication, self.capacity, self.clock = vnodes, replication, capacity, clock
        self.lock = threading.RLock()
        self.nodes = {}
        self.ring = []  # sorted [(hash, node_id)]
        self.stats = {"puts": 0, "gets": 0, "hits": 0, "misses": 0,
                      "fallbacks": 0, "backfills": 0, "deletes": 0}
        for nid in node_ids:
            self._add(nid)

    # --- ring ---
    def _add(self, node_id):
        self.nodes[node_id] = CacheNode(node_id, self.capacity, self.clock)
        for i in range(self.vnodes):
            bisect.insort(self.ring, (_hash(f"{node_id}#{i}"), node_id))

    def add_node(self, node_id):
        with self.lock:
            if node_id in self.nodes:
                raise ValueError("node already exists")
            before = {k: self.primary(k) for k in self._all_keys()}
            self._add(node_id)
            moved = sum(1 for k, old in before.items() if self.primary(k) != old)
            return {"node_id": node_id, "keys_total": len(before), "keys_moved": moved}

    def remove_node(self, node_id):
        with self.lock:
            if node_id not in self.nodes:
                raise KeyError(node_id)
            before = {k: self.primary(k) for k in self._all_keys()}
            del self.nodes[node_id]
            self.ring = [e for e in self.ring if e[1] != node_id]
            moved = sum(1 for k, old in before.items()
                        if old == node_id or self.primary(k) != old)
            return {"node_id": node_id, "keys_total": len(before), "keys_moved": moved}

    def _all_keys(self):
        keys = set()
        for n in self.nodes.values():
            keys.update(n.keys())
        return keys

    def owners(self, key):
        """Primary + next distinct nodes clockwise, up to replication factor."""
        if not self.ring:
            return []
        idx = bisect.bisect_left(self.ring, (_hash(key), "")) % len(self.ring)
        out = []
        for step in range(len(self.ring)):
            nid = self.ring[(idx + step) % len(self.ring)][1]
            if nid not in out:
                out.append(nid)
                if len(out) >= min(self.replication, len(self.nodes)):
                    break
        return out

    def primary(self, key):
        o = self.owners(key)
        return o[0] if o else None

    # --- operations ---
    def put(self, key, value, ttl=None):
        with self.lock:
            written = []
            for nid in self.owners(key):
                node = self.nodes[nid]
                if node.up:
                    node.put(key, value, ttl)
                    written.append(nid)
            if not written:
                raise RuntimeError("no reachable node for key")
            self.stats["puts"] += 1
            return written

    def get(self, key):
        with self.lock:
            self.stats["gets"] += 1
            owners = self.owners(key)
            for i, nid in enumerate(owners):
                node = self.nodes[nid]
                if not node.up:
                    continue
                value = node.get(key)
                if value is not None:
                    self.stats["hits"] += 1
                    if i > 0:
                        self.stats["fallbacks"] += 1
                        primary = self.nodes[owners[0]]
                        if primary.up:  # read-repair / backfill
                            primary.put(key, value)
                            self.stats["backfills"] += 1
                    return value, nid
            self.stats["misses"] += 1
            return None, None

    def delete(self, key):
        with self.lock:
            removed = [nid for nid in self.owners(key)
                       if self.nodes[nid].up and self.nodes[nid].delete(key)]
            if removed:
                self.stats["deletes"] += 1
            return removed

    def set_up(self, node_id, up):
        with self.lock:
            if node_id not in self.nodes:
                raise KeyError(node_id)
            self.nodes[node_id].up = up
            return {"node_id": node_id, "up": up}

    def cluster(self):
        with self.lock:
            return {
                "nodes": [{"node_id": n.node_id, "up": n.up, "items": n.count()}
                          for n in self.nodes.values()],
                "ring_size": len(self.ring), "vnodes_per_node": self.vnodes,
                "replication": self.replication, "stats": dict(self.stats),
            }


def make_handler(cache):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _err(self, code, msg):
            self._send(code, {"error": msg})

        def _body(self):
            try:
                n = int(self.headers.get("Content-Length") or 0)
                return json.loads(self.rfile.read(n) or b"{}")
            except (ValueError, json.JSONDecodeError):
                return None

        def _parts(self):
            return [unquote(p) for p in urlparse(self.path).path.split("/") if p]

        def do_GET(self):
            p = self._parts()
            if p == ["health"]:
                return self._send(200, {"status": "ok"})
            if p == ["cluster"]:
                return self._send(200, cache.cluster())
            if len(p) == 2 and p[0] == "cache":
                value, node = cache.get(p[1])
                if value is None:
                    return self._err(404, "key not found")
                return self._send(200, {"key": p[1], "value": value, "served_by": node})
            return self._err(404, "not found")

        def do_PUT(self):
            p = self._parts()
            if len(p) != 2 or p[0] != "cache":
                return self._err(404, "not found")
            body = self._body()
            if not isinstance(body, dict) or not isinstance(body.get("value"), str) or not body["value"]:
                return self._err(400, "value must be a non-empty string")
            ttl = body.get("ttl_seconds")
            if ttl is not None and (not isinstance(ttl, (int, float)) or isinstance(ttl, bool) or ttl <= 0):
                return self._err(400, "ttl_seconds must be a positive number")
            try:
                written = cache.put(p[1], body["value"], ttl)
            except RuntimeError as e:
                return self._err(503, str(e))
            return self._send(200, {"key": p[1], "written_to": written})

        def do_DELETE(self):
            p = self._parts()
            if len(p) == 2 and p[0] == "cache":
                removed = cache.delete(p[1])
                if not removed:
                    return self._err(404, "key not found")
                return self._send(200, {"key": p[1], "deleted_from": removed})
            if len(p) == 3 and p[:2] == ["cluster", "nodes"]:
                try:
                    return self._send(200, cache.remove_node(p[2]))
                except KeyError:
                    return self._err(404, "node not found")
            return self._err(404, "not found")

        def do_POST(self):
            p = self._parts()
            if p == ["cluster", "nodes"]:
                body = self._body()
                if not isinstance(body, dict) or not isinstance(body.get("node_id"), str) or not body["node_id"].strip():
                    return self._err(400, "node_id must be a non-empty string")
                try:
                    return self._send(201, cache.add_node(body["node_id"].strip()))
                except ValueError as e:
                    return self._err(400, str(e))
            if len(p) == 4 and p[:2] == ["cluster", "nodes"] and p[3] in ("kill", "revive"):
                try:
                    return self._send(200, cache.set_up(p[2], p[3] == "revive"))
                except KeyError:
                    return self._err(404, "node not found")
            return self._err(404, "not found")
    return Handler


def main():
    port = int(os.environ.get("PORT", "8008"))
    server = ThreadingHTTPServer(("", port), make_handler(DistributedCache()))
    print(f"distributed-cache listening on :{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
