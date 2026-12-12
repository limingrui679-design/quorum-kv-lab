import "./check-comparison.mjs";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { gunzipSync, crc32 } from "node:zlib";
import {
  loadQuorum,
  selectTrace,
  inspectStep,
  deadline,
  rates,
  SCENARIOS,
} from "./public/quorum.js";
const read = (path) => readFileSync(new URL(path, import.meta.url));
const sha = (data) => createHash("sha256").update(data).digest("hex");
const json = (p) => JSON.parse(read(p));
const canonical = (v) =>
  Array.isArray(v)
    ? v.map(canonical)
    : v && typeof v === "object"
      ? Object.fromEntries(
          Object.keys(v)
            .sort()
            .map((k) => [k, canonical(v[k])]),
        )
      : v;
const digest = (v) => sha(JSON.stringify(canonical(v)));
const data = await loadQuorum((part) => json("./public/quorum-" + part + ".json"));
assert.equal(sha(read("./public/quorum-traces.json")), data.source.traceSha256);
assert.equal(sha(read("./public/quorum-bench.json")), data.source.benchmarkSha256);
const walSet = new Set();
function inspect(n, key) {
  const buf = read("./checks/wal/" + n.wal + ".wal");
  assert.equal(sha(buf), n.wal);
  walSet.add(n.wal);
  const log = [];
  let commit = 0,
    term = 0,
    vote = -1;
  for (let offset = 0; offset < buf.length; ) {
    const size = buf.readUInt32LE(offset),
      checksum = buf.readUInt32LE(offset + 4);
    const payload = buf.subarray(offset + 8, offset + 8 + size);
    assert.equal(payload.length, size);
    assert.equal(crc32(payload), checksum);
    const f = JSON.parse(payload);
    if (f.kind === "term") {
      assert.ok(f.term > term || (f.term === term && (vote === -1 || vote === (f.vote ?? 0))));
      term = f.term;
      vote = f.vote ?? 0;
    } else if (f.kind === "entries") {
      assert.ok(f.from > commit && f.from <= log.length + 1);
      log.splice(f.from - 1, Infinity, ...f.entries);
    } else {
      assert.equal(f.kind, "commit");
      assert.ok(f.commit >= commit && f.commit <= log.length);
      commit = f.commit;
    }
    offset += size + 8;
  }
  assert.deepEqual([term, commit, log.length], [n.term, n.commit, n.last]);
  const entries = log.map((e, i) => ({
    index: i + 1,
    term: e.term,
    committed: i + 1 <= commit,
    commands: (e.commands || []).map((c) => ({ ...c, value: c.value || "" })),
  }));
  assert.deepEqual(entries, n.journal);
  assert.equal(digest(log.slice(0, commit)), n.prefix);
  const state = {},
    seen = new Set();
  for (const entry of log.slice(0, commit))
    for (const cmd of entry.commands || []) {
      assert.ok(!seen.has(cmd.id));
      seen.add(cmd.id);
      if (cmd.op === "put") state[cmd.key] = cmd.value;
      else assert.equal(cmd.op, "get");
    }
  assert.equal(digest(state), n.state);
  assert.equal(state[key] ?? null, n.value);
}
const history = (p) =>
  gunzipSync(read(p))
    .toString()
    .trim()
    .split("\n")
    .map((l) => JSON.parse(l));
// Independent exhaustive register checker for the tiny captured histories.
// Only consider an operation if all real-time predecessors were linearized first.
function linearizable(ops, state = null) {
  if (!ops.length) return true;
  return ops.some((op, i) => {
    if (ops.some((x) => x.end < op.call)) return false;
    if (op.op === "get" && (!op.found || op.read_value !== state)) return false;
    return linearizable(
      ops.filter((_, j) => j !== i),
      op.op === "put" ? op.value : state,
    );
  });
}
let snapshots = 0,
  logical = 0;
for (const key of ["cart:42", "order:17"])
  for (const scenario of SCENARIOS) {
    const t = selectTrace(data, scenario, key);
    assert.deepEqual(json("./checks/" + t.id + ".json"), t);
    const good = history("./checks/" + t.id + ".jsonl.gz"),
      bad = history("./checks/" + t.id + "-stale.jsonl.gz");
    assert.equal(new Set(good.map((o) => o.id)).size, good.length);
    assert.ok(good.every((o) => o.key === key && o.call <= o.end));
    assert.ok(linearizable(good));
    assert.equal(linearizable(bad), false);
    logical += good.length;
    let ack = false,
      last = -1;
    for (let i = 0; i < t.events.length; i++) {
      const e = inspectStep(t, i);
      assert.ok(e.ms >= last);
      last = e.ms;
      assert.deepEqual(
        e.nodes.map((n) => n.id),
        [0, 1, 2],
      );
      for (const n of e.nodes) {
        inspect(n, key);
        if (i) {
          const prev = t.events[i - 1].nodes[n.id];
          assert.ok(n.commit >= prev.commit);
          assert.deepEqual(n.journal.slice(0, prev.commit), prev.journal.slice(0, prev.commit));
        }
      }
      if (e.kind === "ack") {
        assert.ok(e.reply.ok && e.replicated >= 2 && e.committed >= 1);
        ack = true;
      }
      assert.equal(e.acknowledged, ack);
      snapshots++;
    }
    const event = (name) => t.events.find((x) => x.kind === name);
    assert.equal(event("read").reply.value, t.value);
    assert.equal(event("duplicate_read").reply.value, t.value);
    assert.equal(event("conflict").reply.error, "request id reused");
    assert.equal(event("final").reply.value, t.newer);
    assert.ok(
      event("final").nodes.every(
        (n) =>
          n.up && n.prefix === t.checks.digest && n.state === t.checks.state && n.value === t.newer,
      ),
    );
    for (const k of ["duplicate", "duplicate_read", "conflict"]) {
      assert.deepEqual(
        event(k).nodes.map((n) => n.journal),
        event("newer").nodes.map((n) => n.journal),
      );
    }
    if (scenario === "leader_exit") {
      assert.equal(event("offline").acknowledged, true);
      assert.notEqual(event("successor").leader, t.initialLeader);
    }
    if (scenario === "restart") assert.ok(event("offline").nodes.every((n) => !n.up));
    if (scenario === "follower_exit")
      assert.equal(event("ack").nodes.filter((n) => n.up).length, 2);
    if (scenario === "partition") {
      assert.equal(event("majority_read").reply.value, t.initial);
      const n = event("pending").nodes[t.target],
        dup = event("pending_retry").nodes[t.target];
      assert.equal(n.last, n.commit + 1);
      assert.deepEqual(n.journal, dup.journal);
      assert.equal(event("timeout").reply.error, "retry");
      assert.equal(event("pending_retry").reply.error, "retry");
      assert.ok(event("healed").nodes.every((n) => n.value === t.initial));
    }
  }
for (const c of data.deadlines) assert.deepEqual(deadline(data, c.cluster, c.deadline_ms), c);
let benchmarkCells = 0;
for (const [sample, rows] of Object.entries(data.bench.scenarios)) {
  const [cluster, window, count] = sample.split("/");
  const observed = rates(data, +cluster, window, +count, 60000);
  for (const r of rows) {
    assert.ok(Math.abs(observed[r.policy] - r.throughput) < 1e-9);
    benchmarkCells++;
  }
}
for (const cluster of [12, 17]) {
  let prev = deadline(data, cluster, 0);
  for (let ms = 1; ms <= 2000; ms++) {
    const now = deadline(data, cluster, ms);
    for (const win of ["early", "late"])
      for (const policy of Object.keys(prev[win])) assert.ok(now[win][policy] >= prev[win][policy]);
    prev = now;
  }
}
assert.throws(() => selectTrace(data, "unrecorded"));
assert.throws(() => inspectStep(data.traces[0], -1));
assert.throws(() => deadline(data, 17, -2));
assert.throws(() => rates(data, 12, "late", 8, 25));
console.log({
  branches: data.traces.length,
  snapshots,
  journals: snapshots * 3,
  uniqueJournalFiles: walSet.size,
  logicalOperations: logical,
  staleHistoriesRejected: 8,
  benchmarkCells,
  archivedDeadlines: data.deadlines.length,
  measuredRequests: data.source.measured,
  status: "PASS",
});
