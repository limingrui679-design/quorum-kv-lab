"""Drop successful HTTP replies at a local relay, fail over, then reload every WAL."""

import argparse
import gzip
import http.client
import json
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from tools.cluster import CLOCK, Cluster

from .protocol import OFFSETS, POLICIES, command, ensure, plan


class DropSuccess(BaseHTTPRequestHandler):
    """Forward the request. Close the client socket without writing a status line."""

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        ensure(self.path == "/op", "wrong route")
        reply = self.server.cluster.send(self.server.leader, "/op", data)
        self.server.observed = (data, reply, CLOCK() - self.server.cluster.origin)
        self.close_connection = True


def disconnect(relay, cmd):
    relay.observed = None
    before = CLOCK() - relay.cluster.origin
    # One local request fits in the socket buffers. The blocking server and
    # client share this thread so the observed response precedes the EOF.
    client = http.client.HTTPConnection(*relay.server_address, timeout=4)
    try:
        client.request("POST", "/op", json.dumps(cmd).encode())
        relay.handle_request()
        try:
            client.getresponse()
        except http.client.RemoteDisconnected:
            end = CLOCK() - relay.cluster.origin
        else:
            raise ValueError("relay delivered an HTTP response")
    finally:
        client.close()
    seen, reply, ack = relay.observed
    ensure(seen == cmd and reply.get("ok"), "upstream did not confirm")
    return {
        "cmd": cmd,
        "reply": reply,
        "call": before,
        "confirmed": ack,
        "end": end,
        "eof": True,
    }


def barrier(c):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        s = c.statuses()
        leaders = [i for i, v in s.items() if v["role"] == "leader"]
        if len(s) == len(c.processes) and len(leaders) == 1:
            marks = {(v["term"], v["last"], v["commit"]) for v in s.values()}
            t = s[leaders[0]]
            if len(marks) == 1 and t["last"] == t["commit"] and t["commit"] > 0:
                return {
                    "leader": leaders[0],
                    "term": t["term"],
                    "commit": t["commit"],
                    "members": sorted(s),
                    "at": CLOCK() - c.origin,
                }
        time.sleep(0.015)
    raise TimeoutError(f"commit barrier timed out: {c.statuses()}")


def archive(c, folder, label):
    for i in range(3):
        wal = (c.dir / str(i) / "journal.wal").read_bytes()
        (folder / f"{label}-{i}.wal.gz").write_bytes(gzip.compress(wal, mtime=0))


def exercise(dest, policy, offset):
    folder = dest / f"{policy}-{offset}"
    folder.mkdir(parents=True, exist_ok=False)
    cases = plan(offset)
    events = {}
    with Cluster(policy) as c:

        def mark(name):
            events[name] = s = barrier(c)
            return s["leader"]

        def submit(step, row):
            cmd = command(row, step)
            call = CLOCK() - c.origin
            reply = c.send(leader, "/op", cmd)
            end = CLOCK() - c.origin
            if step == "conflict":
                ensure(
                    reply == {"ok": False, "error": "request id reused"}, "reused ID"
                )
            else:
                ensure(reply.get("ok"), (step, reply))
            return dict(cmd=cmd, call=call, end=end, reply=reply)

        def phase(step):
            events[step] = [
                submit(step, row) for row in cases if step != "seed" or row["seed"]
            ]

        def retry(step):
            before = mark(step + "_start")
            ensure(before == leader, "leader changed before wave")
            with ThreadPoolExecutor(max_workers=12) as pool:
                jobs = [
                    pool.submit(submit, kind, row)
                    for row in cases
                    for kind in ("lost", "conflict", "lost")
                ]
                events[step] = [job.result() for job in jobs]
            mark(step + "_end")
            phase("after_" + step)

        leader = mark("initial")
        phase("seed")
        with HTTPServer(("127.0.0.1", 0), DropSuccess) as relay:
            relay.cluster = c
            relay.leader = leader
            relay.timeout = 5
            events["lost"] = [disconnect(relay, command(row, "lost")) for row in cases]
        old = leader
        c.kill(old)
        events["killed"] = CLOCK() - c.origin
        leader = mark("election")
        phase("witness")
        phase("replace")
        retry("successor")
        c.start(old)
        mark("caught_up")
        for node in list(c.processes):
            c.kill(node)
        events["offline"] = CLOCK() - c.origin
        archive(c, folder, "cold")
        for node in range(3):
            c.start(node)
        leader = mark("restart")
        retry("reopened")
        phase("fresh")
        phase("final")
        mark("complete")
        for node in list(c.processes):
            c.kill(node)
        archive(c, folder, "final")
    blob = json.dumps(
        dict(policy=policy, offset=offset, events=events), separators=(",", ":")
    ).encode()
    (folder / "attempts.json.gz").write_bytes(gzip.compress(blob, mtime=0))
    print(folder.name, "captured", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="new output directory")
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        exercise(args.out, "adaptive", 0)
    else:
        for offset in OFFSETS:
            for policy in POLICIES:
                exercise(args.out, policy, offset)


if __name__ == "__main__":
    main()
