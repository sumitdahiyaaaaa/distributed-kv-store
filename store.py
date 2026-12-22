"""Small durable primary/follower key-value store (educational prototype)."""
import argparse
import json
import os
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

class Store:
    def __init__(self, wal, role="primary", follower=None):
        self.wal = Path(wal)
        self.wal.parent.mkdir(parents=True, exist_ok=True)
        self.role, self.follower = role, follower
        self.lock = threading.RLock()
        self.data, self.sequence, self.history = {}, 0, []
        if self.wal.exists():
            with self.wal.open("rb+") as log:
                while True:
                    offset = log.tell()
                    line = log.readline()
                    if not line:
                        break
                    if not line.endswith(b"\n"):
                        # Discard incomplete final write, never ignore complete corruption.
                        log.truncate(offset)
                        break
                    self._apply(json.loads(line))

    def _apply(self, event):
        if event["seq"] != self.sequence + 1:
            raise ValueError("WAL sequence gap")
        if event["op"] == "put":
            self.data[event["key"]] = event["value"]
        elif event["op"] == "delete":
            self.data.pop(event["key"], None)
        else:
            raise ValueError("Invalid operation")
        self.sequence = event["seq"]
        self.history.append(event)

    def _append(self, event):
        with self.wal.open("a", encoding="utf-8") as file:
            file.write(json.dumps(event, ensure_ascii=True) + "\n")
            file.flush()
            os.fsync(file.fileno())
        self._apply(event)

    def read(self, key):
        with self.lock:
            return (key in self.data, self.data.get(key), self.sequence)

    def write(self, op, key, value=None):
        if self.role != "primary":
            raise PermissionError("Follower is read-only")
        with self.lock:
            event = {"seq": self.sequence + 1, "op": op, "key": key}
            if op == "put":
                event["value"] = value
            self._append(event)
            return {"sequence": self.sequence, "replication": "pending" if self.follower else "disabled"}

    def apply_remote(self, event):
        if self.role != "follower":
            raise PermissionError("Only followers accept replication")
        with self.lock:
            seq = event["seq"]
            if seq <= self.sequence:
                if seq < 1 or self.history[seq - 1] != event:
                    raise ValueError("Conflicting sequence")
                return
            if seq != self.sequence + 1:
                raise ValueError("Sequence gap")
            self._append(event)

    def replicate(self):
        """Replay missing events in order; durable primary writes are not quorum writes."""
        if not self.follower:
            return
        with urllib.request.urlopen(self.follower + "/status", timeout=2) as response:
            remote = json.load(response)["sequence"]
        with self.lock:
            events = self.history[remote:].copy()
        for event in events:
            request = urllib.request.Request(
                self.follower + "/replicate", data=json.dumps(event).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(request, timeout=2):
                pass

def make_server(store, port=0, host="127.0.0.1"):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass
        def reply(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        def body(self):
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024 * 1024:
                raise ValueError("Body must be between 1 byte and 1 MiB")
            return json.loads(self.rfile.read(size))
        def key(self):
            from urllib.parse import unquote
            key = unquote(self.path.removeprefix("/kv/"))
            if not self.path.startswith("/kv/") or not key or len(key) > 512:
                raise ValueError("Invalid key")
            return key
        def do_GET(self):
            if self.path == "/status":
                with store.lock:
                    self.reply(200, {"role": store.role, "sequence": store.sequence, "keys": len(store.data)})
                return
            try:
                found, value, seq = store.read(self.key())
                self.reply(200 if found else 404, {"value": value, "sequence": seq})
            except ValueError as exc:
                self.reply(400, {"error": str(exc)})
        def mutate(self, op):
            try:
                value = self.body()["value"] if op == "put" else None
                self.reply(200, store.write(op, self.key(), value))
            except PermissionError as exc:
                self.reply(403, {"error": str(exc)})
            except (ValueError, KeyError, TypeError) as exc:
                self.reply(400, {"error": str(exc)})
        def do_PUT(self):
            self.mutate("put")
        def do_DELETE(self):
            self.mutate("delete")
        def do_POST(self):
            if self.path != "/replicate":
                self.reply(404, {"error": "Unknown endpoint"})
                return
            try:
                event = self.body()
                if type(event["seq"]) is not int or event["op"] not in ("put", "delete") or not isinstance(event["key"], str) or (event["op"] == "put" and "value" not in event):
                    raise ValueError("Invalid event")
                store.apply_remote(event)
                self.reply(200, {"ok": True})
            except PermissionError as exc:
                self.reply(403, {"error": str(exc)})
            except (ValueError, KeyError, TypeError) as exc:
                self.reply(409, {"error": str(exc)})
    return ThreadingHTTPServer((host, port), Handler)

def replication_loop(store, stop):
    while not stop.is_set():
        try:
            store.replicate()
        except (OSError, ValueError) as exc:
            print("Replication delayed:", exc, flush=True)
        stop.wait(0.5)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--wal", default="data/primary.jsonl")
    parser.add_argument("--role", choices=["primary", "follower"], default="primary")
    parser.add_argument("--follower")
    args = parser.parse_args()
    if args.role == "follower" and args.follower:
        parser.error("Followers cannot replicate to another follower")
    store = Store(args.wal, args.role, args.follower)
    server = make_server(store, args.port)
    stop = threading.Event()
    if args.follower:
        threading.Thread(target=replication_loop, args=(store, stop), daemon=True).start()
    print(f"{args.role} listening at http://127.0.0.1:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()

if __name__ == "__main__":
    main()
