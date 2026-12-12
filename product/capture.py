"""Capture finite choices from unmodified Go replicas. All three processes use loopback only."""

import concurrent.futures
import hashlib
import io
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import zlib
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE / ".inputs" / "quorum-kv-lab"
BUILD = HERE / ".build"
OUT = HERE / "public"
CHECKS = HERE / "checks"
WAL = CHECKS / "wal"
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "tools"))
os.environ["KVNODE"] = str(BUILD / "kvnode")
(BUILD / "tmp").mkdir(parents=True, exist_ok=True)
tempfile.tempdir = str(BUILD / "tmp")
from cluster import Cluster, CLOCK, save_history
from journal_audit import inspect

CHOICES = [("cart:42", "1", "2", "3"), ("order:17", "queued", "paid", "shipped")]
SCENARIOS = ["leader_exit", "partition", "restart", "follower_exit"]


def operation(id, op, key, value=""):
    return dict(id=id, op=op, key=key, value=value)


def read_entries(blob, commit):
    stream = io.BytesIO(blob)
    journal = []
    while header := stream.read(8):
        size, checksum = struct.unpack("<II", header)
        payload = stream.read(size)
        assert zlib.crc32(payload) == checksum
        frame = json.loads(payload)
        if frame["kind"] == "entries":
            journal[frame["from"] - 1 :] = frame["entries"]
    return [
        dict(
            index=i + 1,
            term=e["term"],
            committed=i + 1 <= commit,
            commands=[dict(c, value=c.get("value", "")) for c in e.get("commands", [])],
        )
        for i, e in enumerate(journal)
    ]


def snap(c, key):
    # Measurements are made sequentially. Require every responding member's term,
    # watermark and tail to match an independently parsed complete journal.
    until = time.monotonic() + 4
    while time.monotonic() < until:
        members = c.statuses()
        if len(members) != len(c.processes):
            time.sleep(0.01)
            continue
        nodes = []
        for i in range(3):
            status = members.get(i, {})
            blob = (c.dir / str(i) / "journal.wal").read_bytes()
            digest = hashlib.sha256(blob).hexdigest()
            wal = WAL / (digest + ".wal")
            if not wal.exists():
                wal.write_bytes(blob)
            try:
                summary, values, terms = inspect(wal)
            except ValueError:
                break
            if status and any(summary[k] != status[k] for k in ["term", "commit", "last"]):
                break
            journal = read_entries(blob, summary["commit"])
            assert len(journal) == summary["last"]
            nodes.append(
                dict(
                    id=i,
                    role=status.get("role", "offline"),
                    up=i in members,
                    isolated=status.get("isolated", False),
                    term=summary["term"],
                    commit=summary["commit"],
                    last=summary["last"],
                    value=values.get(key),
                    journal=journal,
                    wal=digest,
                    prefix=summary["committed_sha256"],
                    state=summary["state_sha256"],
                )
            )
        if len(nodes) == 3:
            return nodes
        time.sleep(0.005)
    raise TimeoutError("journal and status failed to settle")


def settle(c):
    until = time.monotonic() + 6
    while time.monotonic() < until:
        members = c.statuses()
        if (
            len(members) == len(c.processes)
            and len(members) > 1
            and len({(s["term"], s["commit"], s["last"]) for s in members.values()}) == 1
            and all(s["last"] == s["commit"] and s["commit"] >= 1 for s in members.values())
            and sum(s["role"] == "leader" for s in members.values()) == 1
        ):
            c.fast_leader = c.find_leader()
            return
        time.sleep(0.012)
    raise TimeoutError("replicas did not converge")


def run(scenario, choice):
    key, initial, value, newer = choice
    ident = scenario + "-" + key.split(":")[0]
    events = []
    history = []
    ack = False
    request = operation("write-2", "put", key, value)
    with Cluster("adaptive") as c:

        def event(kind, label, cmd=None, reply=None):
            nodes = snap(c, key)
            leaders = [n for n in nodes if n["role"] == "leader" and not n["isolated"]]
            leader = max(leaders, key=lambda n: n["term"])["id"] if leaders else None
            ms = round((CLOCK() - c.origin) / 1e6, 3)
            events.append(
                dict(
                    kind=kind,
                    label=label,
                    ms=ms,
                    leader=leader,
                    acknowledged=ack,
                    request=cmd,
                    reply=reply,
                    nodes=nodes,
                )
            )
            return nodes

        def execute(cmd, expected=None, call=None):
            nonlocal ack
            if call is None:
                call = CLOCK() - c.origin
            reply = c.send(c.fast_leader, "/op", cmd)
            end = CLOCK() - c.origin
            assert reply.get("ok"), reply
            if cmd["op"] == "get":
                assert reply.get("found") and reply["value"] == expected, reply
            if cmd == request:
                ack = True
            history.append(
                dict(
                    **cmd,
                    client=1 if cmd["id"] == "during-split" else 0,
                    phase="browser",
                    call=call,
                    end=end,
                    attempts=3 if cmd == request and scenario == "partition" else 1,
                    found=reply.get("found", False),
                    read_value=reply.get("value", ""),
                )
            )
            return reply

        settle(c)
        first = c.fast_leader
        event("elected", "A leader wins the first election")
        seed = operation("write-1", "put", key, initial)
        response = execute(seed)
        settle(c)
        event("seed", "All three journals hold the starting value", seed, response)
        target = first
        if scenario == "follower_exit":
            target = (first + 1) % 3
            c.kill(target)
            event("offline", "One follower stops before the write")
        if scenario == "partition":
            c.isolate(first, True)
            event("isolated", "The leader loses both replication links")
        event("submitted", "The client submits the new value", request)
        if scenario == "partition":
            before = c.send(first, "/status")
            call = CLOCK() - c.origin
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                pending = pool.submit(c.send, first, "/op", request)
                end = time.monotonic() + 0.8
                while (
                    time.monotonic() < end and c.send(first, "/status")["last"] == before["last"]
                ):
                    time.sleep(0.005)
                nodes = event("pending", "A local append awaits a second replica", request)
                assert (
                    nodes[first]["last"] == before["last"] + 1
                    and nodes[first]["commit"] == before["commit"]
                )
                c.fast_leader = c.find_leader()
                assert c.fast_leader != first
                reply = pending.result(timeout=4)
                assert reply.get("error") == "retry"
                event(
                    "timeout",
                    "The isolated writer cannot acknowledge the request",
                    request,
                    reply,
                )
            direct = c.send(first, "/op", request)
            assert direct.get("error") == "retry"
            nodes = event(
                "pending_retry", "The same pending ID adds no second log entry", request, direct
            )
            assert (
                nodes[first]["last"] == before["last"] + 1
                and nodes[first]["commit"] == before["commit"]
            )
            probe = operation("during-split", "get", key)
            reply = execute(probe, initial)
            event("majority_read", "The majority still reads the starting value", probe, reply)
            c.isolate(first, False)
            settle(c)
            nodes = event("healed", "The old leader discards its uncommitted suffix")
            assert all(
                n["value"] == initial
                and all(
                    x["id"] != request["id"] for entry in n["journal"] for x in entry["commands"]
                )
                for n in nodes
            )
            response = execute(request, call=call)
            event("ack", "The majority commits a retry with the original ID", request, response)
        else:
            response = execute(request)
            nodes = event(
                "ack", "The client receives a successful write reply", request, response
            )
            assert (
                sum(
                    any(
                        cmd["id"] == request["id"]
                        for entry in n["journal"]
                        for cmd in entry["commands"]
                    )
                    for n in nodes
                )
                >= 2
            )
            if scenario == "leader_exit":
                c.kill(first)
                event("offline", "The acknowledged writer exits")
                c.fast_leader = c.find_leader()
                assert c.fast_leader != first
                event("successor", "The two surviving members elect a successor")
            elif scenario == "restart":
                for i in list(c.processes):
                    c.kill(i)
                event("offline", "All three processes stop with their journals intact")
                for i in range(3):
                    c.start(i)
                c.fast_leader = c.find_leader()
                settle(c)
                event("successor", "The restarted cluster elects a leader from disk")
        read = operation("recovery-read", "get", key)
        response = execute(read, value)
        event("read", "A fresh read returns the acknowledged value", read, response)
        if scenario in ("leader_exit", "follower_exit"):
            c.start(target)
            settle(c)
            event("rejoined", "The restarted replica catches up")
        update = operation("write-3", "put", key, newer)
        result = execute(update)
        settle(c)
        current = event("newer", "A later write advances the value", update, result)
        for cmd, kind, label in [
            (request, "duplicate", "Replaying the earlier write preserves the newer value"),
            (read, "duplicate_read", "A repeated read returns its original receipt"),
            (
                dict(request, value=initial),
                "conflict",
                "The same ID with another payload is rejected",
            ),
        ]:
            reply = c.send(c.fast_leader, "/op", cmd)
            if kind == "conflict":
                assert reply.get("error") == "request id reused"
            elif kind == "duplicate_read":
                assert reply == response
            else:
                assert reply.get("ok")
            nodes = event(kind, label, cmd, reply)
            assert all(
                n["value"] == newer and n["last"] == current[n["id"]]["last"] for n in nodes
            )
        final = operation("fresh-read", "get", key)
        reply = execute(final, newer)
        settle(c)
        nodes = event(
            "final", "A new read confirms the latest value on a converged cluster", final, reply
        )
        assert len({n["prefix"] for n in nodes}) == len({n["state"] for n in nodes}) == 1
        assert all(n["value"] == newer for n in nodes)
    path = CHECKS / (ident + ".jsonl.gz")
    save_history(path, history)
    result = subprocess.run(
        [BUILD / "checkhistory", path], capture_output=True, text=True, check=True
    )
    assert "Ok" in result.stdout
    bad = CHECKS / (ident + "-stale.jsonl.gz")
    stale = [dict(r, read_value=initial) if r["id"] == "fresh-read" else r for r in history]
    save_history(bad, stale)
    invalid = subprocess.run([BUILD / "checkhistory", bad], capture_output=True, text=True)
    assert invalid.returncode != 0 and "Illegal" in invalid.stderr
    print(ident, len(events), "snapshots", result.stdout.strip(), flush=True)
    return dict(
        id=ident,
        scenario=scenario,
        key=key,
        initial=initial,
        value=value,
        newer=newer,
        initialLeader=first,
        target=target,
        events=events,
        checks=dict(
            history=result.stdout.strip(),
            staleControl=invalid.stderr.strip(),
            journals=3,
            digest=nodes[0]["prefix"],
            state=nodes[0]["state"],
            duplicateSafe=True,
            conflictRejected=True,
            readBack=value,
            finalValue=newer,
        ),
    )


if __name__ == "__main__":
    WAL.mkdir(parents=True, exist_ok=True)
    captures = []
    for choice in CHOICES:
        for scenario in SCENARIOS:
            capture = run(scenario, choice)
            captures.append(capture)
            (CHECKS / (capture["id"] + ".json")).write_text(json.dumps(capture, indent=2) + "\n")
    (OUT / "quorum-traces.json").write_text(json.dumps(captures, separators=(",", ":")) + "\n")
