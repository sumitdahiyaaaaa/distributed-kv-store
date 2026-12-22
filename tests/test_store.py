import concurrent.futures
import json
import tempfile
import threading
import unittest
import urllib.request
import urllib.error
from pathlib import Path
from store import Store, make_server

class Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.servers = []
    def tearDown(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()
        self.temp.cleanup()
    def serve(self, store):
        server = make_server(store)
        self.servers.append(server)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{server.server_port}"
    def request(self, url, method="GET", data=None):
        request = urllib.request.Request(url, method=method, data=json.dumps(data).encode() if data is not None else None)
        try:
            with urllib.request.urlopen(request, timeout=5) as result:
                return result.status, json.load(result)
        except urllib.error.HTTPError as result:
            return result.code, json.load(result)
    def test_recovery(self):
        path = self.path / "log"
        store = Store(path)
        store.write("put", "x", 10)
        store.write("put", "y", 20)
        store.write("delete", "x")
        recovered = Store(path)
        self.assertEqual(recovered.data, {"y": 20})
        self.assertEqual(recovered.sequence, 3)
    def test_partial_tail(self):
        path = self.path / "log"
        Store(path).write("put", "x", 1)
        with path.open("ab") as file:
            file.write(b'{"seq":2')
        store = Store(path)
        store.write("put", "y", 2)
        self.assertEqual(Store(path).data, {"x": 1, "y": 2})
    def test_concurrency(self):
        store = Store(self.path / "log")
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda i: store.write("put", str(i), i), range(100)))
        self.assertEqual(store.sequence, 100)
        self.assertEqual(len(Store(store.wal).data), 100)
    def test_http(self):
        url = self.serve(Store(self.path / "log"))
        self.assertEqual(self.request(url+"/kv/hello", "PUT", {"value":"world"})[0], 200)
        self.assertEqual(self.request(url+"/kv/hello")[1]["value"], "world")
        self.assertEqual(self.request(url+"/kv/hello", "DELETE")[0], 200)
        self.assertEqual(self.request(url+"/kv/hello")[0], 404)
    def test_replication_and_catchup(self):
        follower = Store(self.path / "follower", "follower")
        url = self.serve(follower)
        primary = Store(self.path / "primary", follower=url)
        primary.write("put", "x", 1)
        primary.write("put", "y", 2)
        primary.replicate()
        primary.write("delete", "x")
        primary.replicate()
        self.assertEqual(follower.data, primary.data)
        self.assertEqual(Store(follower.wal, "follower").data, primary.data)
        self.assertEqual(self.request(url+"/kv/z", "PUT", {"value":0})[0], 403)
    def test_gap_and_conflict(self):
        store = Store(self.path / "log", "follower")
        event = {"seq":1,"op":"put","key":"x","value":1}
        store.apply_remote(event)
        store.apply_remote(event)
        self.assertEqual(store.sequence, 1)
        with self.assertRaises(ValueError):
            store.apply_remote({**event,"seq":3})
        with self.assertRaises(ValueError):
            store.apply_remote({**event,"value":2})

if __name__ == "__main__":
    unittest.main()
