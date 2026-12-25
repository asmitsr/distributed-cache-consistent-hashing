import json, threading, unittest, urllib.request, urllib.error
from http.server import ThreadingHTTPServer
from app import DistributedCache, CacheNode, make_handler


class FakeClock:
    def __init__(self):
        self.now = 1000.0
    def __call__(self):
        return self.now


class TestCache(unittest.TestCase):
    def test_hashing_deterministic(self):
        a, b = DistributedCache(), DistributedCache()
        for i in range(100):
            self.assertEqual(a.owners(f"key-{i}"), b.owners(f"key-{i}"))
            self.assertEqual(a.primary(f"key-{i}"), a.primary(f"key-{i}"))

    def test_replicas_distinct_nodes(self):
        c = DistributedCache(replication=3)
        for i in range(100):
            owners = c.owners(f"k{i}")
            self.assertEqual(len(owners), 3)
            self.assertEqual(len(set(owners)), 3)

    def test_adding_node_moves_minority(self):
        c = DistributedCache()
        keys = [f"key-{i}" for i in range(1000)]
        for k in keys:
            c.put(k, "v")
        result = c.add_node("node-d")
        # ~1/4 expected; must be a minority, far from modulo hashing's ~all
        self.assertGreater(result["keys_moved"], 0)
        self.assertLess(result["keys_moved"], len(keys) * 0.5)
        self.assertEqual(result["keys_total"], len(keys))

    def test_lru_eviction_order(self):
        n = CacheNode("n", capacity=3)
        for k in "abc":
            n.put(k, k.upper())
        self.assertEqual(n.get("a"), "A")  # refresh a -> b is now LRU
        n.put("d", "D")
        self.assertIsNone(n.get("b"))
        self.assertEqual([n.get(k) for k in "acd"], ["A", "C", "D"])

    def test_ttl_expiry_fake_clock(self):
        clock = FakeClock()
        c = DistributedCache(clock=clock)
        c.put("short", "v", ttl=10)
        c.put("forever", "v")
        clock.now += 11
        self.assertEqual(c.get("short"), (None, None))
        self.assertEqual(c.get("forever")[0], "v")
        # expired entry lazily evicted from nodes
        self.assertTrue(all("short" not in n.keys() for n in c.nodes.values()))

    def test_read_fallback_and_backfill(self):
        c = DistributedCache()
        c.put("user:1", "alice")
        primary, replica = c.owners("user:1")
        c.nodes[primary].delete("user:1")  # primary lost the entry
        value, served = c.get("user:1")
        self.assertEqual((value, served), ("alice", replica))
        self.assertEqual(c.stats["fallbacks"], 1)
        self.assertEqual(c.nodes[primary].get("user:1"), "alice")  # backfilled

    def test_write_and_read_survive_node_down(self):
        c = DistributedCache()
        c.put("k1", "v1")
        primary = c.primary("k1")
        c.set_up(primary, False)
        self.assertEqual(c.get("k1")[0], "v1")  # replica serves
        # writes still land on reachable owners while a node is down
        written = c.put("k1", "v2")
        self.assertNotIn(primary, written)
        self.assertEqual(c.get("k1")[0], "v2")
        c.set_up(primary, True)

    def test_delete_removes_all_replicas(self):
        c = DistributedCache(replication=3)
        c.put("gone", "v")
        self.assertEqual(len(c.delete("gone")), 3)
        self.assertEqual(c.get("gone"), (None, None))
        self.assertEqual(c.delete("gone"), [])

    def test_concurrency_smoke(self):
        c = DistributedCache(capacity=10000)
        def worker(tid):
            for i in range(200):
                c.put(f"t{tid}-{i}", "v")
                self.assertEqual(c.get(f"t{tid}-{i}")[0], "v")
        threads = [threading.Thread(target=worker, args=(t,)) for t in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(c.stats["puts"], 1600)
        self.assertEqual(c.stats["misses"], 0)

    def test_http_smoke(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(DistributedCache()))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        def req(method, path, body=None):
            r = urllib.request.Request(base + path, method=method,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(r) as resp:
                    return resp.status, json.loads(resp.read())
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read())
        try:
            self.assertEqual(req("GET", "/health")[1], {"status": "ok"})
            code, body = req("PUT", "/cache/hello", {"value": "world", "ttl_seconds": 60})
            self.assertEqual(code, 200)
            self.assertEqual(len(body["written_to"]), 2)
            self.assertEqual(req("GET", "/cache/hello")[1]["value"], "world")
            self.assertEqual(req("GET", "/cache/missing")[0], 404)
            self.assertEqual(req("PUT", "/cache/x", {"value": ""})[0], 400)
            self.assertEqual(req("PUT", "/cache/x", {"value": "v", "ttl_seconds": -1})[0], 400)
            self.assertEqual(req("POST", "/cluster/nodes", {"node_id": "node-a"})[0], 400)
            self.assertEqual(req("POST", "/cluster/nodes", {"node_id": "node-d"})[0], 201)
            self.assertEqual(req("GET", "/cluster")[1]["ring_size"], 400)
            self.assertEqual(req("POST", "/cluster/nodes/node-d/kill")[1]["up"], False)
            self.assertEqual(req("POST", "/cluster/nodes/node-d/revive")[1]["up"], True)
            self.assertEqual(req("DELETE", "/cluster/nodes/node-d")[0], 200)
            self.assertEqual(req("DELETE", "/cluster/nodes/node-d")[0], 404)
            self.assertEqual(req("DELETE", "/cache/hello")[0], 200)
            self.assertEqual(req("GET", "/cache/hello")[0], 404)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
