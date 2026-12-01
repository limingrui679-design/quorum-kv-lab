"""Read a node's durable log independently of the Go implementation."""

import gzip
import hashlib
import json
import struct
import zlib
from pathlib import Path


def inspect(path):
    term, vote, commit = 0, -1, 0
    log = [None]
    path = Path(path)
    with gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb") as stream:
        while header := stream.read(8):
            if len(header) != 8:
                raise ValueError("incomplete durable record")
            size, checksum = struct.unpack("<II", header)
            payload = stream.read(size)
            if len(payload) != size or zlib.crc32(payload) != checksum:
                raise ValueError("bad durable record")
            f = json.loads(payload)
            kind = f["kind"]
            if kind == "term":
                new, choose = f["term"], f.get("vote", 0)
                if new < term or (new == term and vote not in (-1, choose)):
                    raise ValueError("inconsistent durable vote")
                term, vote = new, choose
            elif kind == "entries":
                start = f["from"]
                if not commit < start <= len(log):
                    raise ValueError("committed suffix rewritten")
                log[start:] = f["entries"]
            elif kind == "commit":
                watermark = f["commit"]
                if not commit <= watermark < len(log):
                    raise ValueError("commit beyond log")
                commit = watermark
            else:
                raise ValueError("unexpected journal frame")
    prefix = log[1 : commit + 1]
    values = {}
    seen = set()
    commands = {}
    for item in prefix:
        for cmd in item.get("commands", []):
            commands.setdefault(cmd["id"], []).append(item["term"])
            if cmd["id"] in seen:
                continue
            seen.add(cmd["id"])
            op = cmd["op"]
            if op == "put":
                values[cmd["key"]] = cmd.get("value", "")
            elif op == "delete":
                values.pop(cmd["key"], None)
            elif op != "get":
                raise ValueError("unknown command")
    return (
        {
            "term": term,
            "vote": vote,
            "commit": commit,
            "last": len(log) - 1,
            "committed_sha256": hashlib.sha256(
                json.dumps(prefix, separators=(",", ":"), sort_keys=True).encode()
            ).hexdigest(),
            "state_sha256": hashlib.sha256(
                json.dumps(values, separators=(",", ":"), sort_keys=True).encode()
            ).hexdigest(),
        },
        values,
        commands,
    )
