"""Manage only the three loopback processes started by the experiment."""

import concurrent.futures
import csv
import gzip
import http.client
import json
import os
import queue
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLOCK = time.monotonic_ns


def save_history(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.GzipFile(filename=str(path), mode="wb", mtime=0) as stream:
        for row in sorted(rows, key=lambda r: r["call"]):
            stream.write((json.dumps(row, separators=(",", ":")) + "\n").encode())


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True, allow_nan=False) + "\n")


def read_trace(number, window="early"):
    with (
        ROOT / "data" / f"cluster{number:03}{'-late' if window == 'late' else ''}.csv"
    ).open() as f:
        return list(csv.DictReader(f))


def check_history(path):
    p = subprocess.run(
        [ROOT / "bin/checkhistory", path],
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    if p.returncode:
        raise AssertionError(p.stderr or p.stdout)
    return p.stdout.strip()


class Cluster:
    def __init__(self, policy):
        self.policy = policy
        self.temp = tempfile.TemporaryDirectory(prefix="quorum-kv-")
        self.dir = Path(self.temp.name)
        held = []
        try:
            for _ in range(3):
                s = socket.socket()
                s.bind(("127.0.0.1", 0))
                held.append(s)
            self.ports = [s.getsockname()[1] for s in held]
        finally:
            for s in held:
                s.close()
        self.processes = {}
        self.logs = {}
        self.isolated = set()
        self.local = threading.local()
        self.fast_leader = 0
        self.origin = CLOCK()

    def __enter__(self):
        try:
            for i in range(3):
                self.start(i)
            self.fast_leader = self.find_leader()
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        for i in list(self.processes):
            self.kill(i)
        self.temp.cleanup()

    def start(self, node):
        if node in self.processes:
            raise ValueError("already running")
        peers = ",".join(f"http://127.0.0.1:{p}" for p in self.ports)
        log = (self.dir / f"node{node}.log").open("ab")
        try:
            binary = os.environ.get("KVNODE", str(ROOT / "bin/kvnode"))
            proc = subprocess.Popen(
                [
                    binary,
                    "-id",
                    str(node),
                    "-dir",
                    self.dir / str(node),
                    "-peers",
                    peers,
                    "-policy",
                    self.policy,
                    "-test-faults",
                ],
                stdout=log,
                stderr=log,
                env={**os.environ, "GOMAXPROCS": "2"},
            )
        except BaseException:
            log.close()
            raise
        self.processes[node] = proc
        self.logs[node] = log

    def kill(self, node):
        p = self.processes.pop(node)
        p.kill()
        p.wait(timeout=5)
        self.logs.pop(node).close()
        self.isolated.discard(node)

    def send(self, node, route, body=None):
        try:
            return self._send_once(node, route, body)
        except (OSError, http.client.HTTPException):
            # A status connection may have idled while a batch ran on other workers.
            # The client entry point retries mutations with their original request ID.
            if body is not None:
                raise
            return self._send_once(node, route, body)

    def _send_once(self, node, route, body):
        if not hasattr(self.local, "connections"):
            self.local.connections = {}
        pool = self.local.connections
        if node not in pool:
            pool[node] = http.client.HTTPConnection(
                "127.0.0.1", self.ports[node], timeout=2.5
            )
        conn = pool[node]
        try:
            conn.request(
                "GET" if body is None else "POST",
                route,
                body=None if body is None else json.dumps(body).encode(),
                headers={"Content-Type": "application/json"},
            )
            res = conn.getresponse()
            buf = res.read()
            if res.status != 200:
                raise RuntimeError(f"unexpected HTTP status {res.status}")
            return json.loads(buf)
        except (OSError, http.client.HTTPException):
            conn.close()
            pool.pop(node, None)
            raise

    def statuses(self):
        result = {}
        for i, p in list(self.processes.items()):
            if p.poll() is not None:
                log = (self.dir / f"node{i}.log").read_text(errors="replace")
                raise RuntimeError(f"member {i} exited early: {log[-600:]}")
            try:
                result[i] = self.send(i, "/status")
            except (OSError, http.client.HTTPException):
                pass
        return result

    def find_leader(self, timeout=5):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            candidates = [
                s
                for s in self.statuses().values()
                if s["role"] == "leader" and not s["isolated"]
            ]
            if candidates:
                return max(candidates, key=lambda s: s["term"])["id"]
            time.sleep(0.014)
        raise TimeoutError(f"no elected leader before deadline: {self.statuses()}")

    def isolate(self, i, on):
        s = self.send(i, "/test/isolate", {"isolate": on})
        if s["isolated"] != on:
            raise AssertionError("link switch failed")
        if on:
            self.isolated.add(i)
        else:
            self.isolated.discard(i)

    def invoke(self, cmd, client=0, call=None, phase="fault", timeout=8):
        start = CLOCK() - self.origin if call is None else call
        deadline = time.monotonic() + timeout
        attempts = 0
        while time.monotonic() < deadline:
            try:
                attempts += 1
                res = self.send(self.fast_leader, "/op", cmd)
                if res.get("ok"):
                    return {
                        **cmd,
                        "client": client,
                        "phase": phase,
                        "call": start,
                        "end": CLOCK() - self.origin,
                        "attempts": attempts,
                        "found": bool(res.get("found", False)),
                        "read_value": res.get("value", ""),
                    }
                if res.get("error") != "retry":
                    raise RuntimeError(f"command rejected: {res}")
            except (OSError, http.client.HTTPException):
                pass
            try:
                self.fast_leader = self.find_leader(timeout=0.35)
            except TimeoutError:
                time.sleep(0.01)
        raise TimeoutError(f"unresolved request {cmd['id']}")

    def dispatch(self, commands, clients, phase):
        tasks = queue.Queue()
        for c in commands:
            tasks.put(c)
        gate = threading.Barrier(clients + 1)

        def worker(worker_id):
            records = []
            gate.wait(timeout=8)
            while True:
                try:
                    cmd = tasks.get_nowait()
                except queue.Empty:
                    break
                records.append(self.invoke(cmd, worker_id, phase=phase))
            return records

        with concurrent.futures.ThreadPoolExecutor(clients) as pool:
            jobs = [pool.submit(worker, i) for i in range(clients)]
            gate.wait(timeout=8)
            return [r for job in jobs for r in job.result()]
