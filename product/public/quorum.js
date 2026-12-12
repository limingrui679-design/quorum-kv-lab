// Finite validated loopback executions plus an exact integer-deadline query over archived timing runs.
export const SCENARIOS = Object.freeze(["leader_exit", "partition", "restart", "follower_exit"]);
export const POLICIES = Object.freeze(["single", "fixed", "adaptive"]);
const assert = (ok, message) => {
  if (!ok) throw new RangeError(message);
};
const read = async (name) => {
  const response = await fetch(new URL("./quorum-" + name + ".json", import.meta.url));
  if (!response.ok) throw new Error("Failed to load the " + name + " archive");
  return response.json();
};
export async function loadQuorum(loader = read) {
  const [traces, { bench, deadlines, runs }, source] = await Promise.all(
    ["traces", "bench", "source"].map(loader),
  );
  assert(
    traces.length === 8 && new Set(traces.map((t) => t.id)).size === 8 && runs.length === 72,
    "Incomplete replay archive",
  );
  return { traces, bench, deadlines, runs, source };
}
export function selectTrace(data, scenario = "leader_exit", key = "cart:42") {
  const trace = data.traces.find((t) => t.scenario === scenario && t.key === key);
  assert(trace, "No recorded run for this configuration");
  return trace;
}
export function inspectStep(trace, index) {
  assert(
    Number.isInteger(index) && index >= 0 && index < trace.events.length,
    "Invalid trace step",
  );
  const event = trace.events[index];
  const connected = event.nodes.filter((n) => n.up && !n.isolated);
  const matches = event.nodes.map((node) =>
    node.journal.find((e) => e.commands.some((c) => c.id === "write-2")),
  );
  return {
    ...event,
    online: event.nodes.filter((n) => n.up).length,
    connected: connected.length,
    quorum: connected.length >= 2,
    replicated: matches.filter(Boolean).length,
    committed: matches.filter((e) => e?.committed).length,
    converged: new Set(event.nodes.map((n) => n.prefix)).size === 1,
    changeMs: index ? event.ms - trace.events[index - 1].ms : event.ms,
  };
}

function checkParameters(cluster, ms) {
  assert([12, 17].includes(cluster), "Expected cluster 12 or 17");
  assert(
    Number.isInteger(ms) && ms >= 0 && ms <= 60000,
    "Use a whole millisecond deadline from 0 to 60000",
  );
}

// Histograms store the integer ceiling of each measured client latency in milliseconds.
// For any integer budget d, ceil(latency) <= d iff latency <= d.
export function rates(data, cluster, window, clients, ms) {
  checkParameters(cluster, ms);
  const selected = data.runs.filter(
    (r) => r.cluster === cluster && r.window === window && r.clients === clients,
  );
  assert(selected.length === 9, "No archived repetition for this workload and load");
  return Object.fromEntries(
    POLICIES.map((policy) => {
      const repeats = selected
        .filter((r) => r.policy === policy)
        .map((r) => {
          let count = 0;
          for (const [threshold, n] of r.histogram) {
            if (threshold > ms) break;
            count += n;
          }
          return (count * 1e9) / r.elapsed;
        })
        .sort((a, b) => a - b);
      assert(repeats.length === 3, "Missing timing repetition");
      return [policy, repeats[1]];
    }),
  );
}

export function deadline(data, cluster = 12, ms = 50) {
  const early = rates(data, cluster, "early", 32, ms);
  const late = rates(data, cluster, "late", 32, ms);
  const ranking = (scores) => [...POLICIES].sort().sort((a, b) => scores[b] - scores[a]);
  const selected = ranking(early)[0],
    late_best = ranking(late)[0];
  const early_ties = ranking(early).filter((k) => early[k] === early[selected]);
  return {
    cluster,
    deadline_ms: ms,
    selected,
    early_ties,
    late_best,
    early,
    late,
    regret: late[late_best] - late[selected],
  };
}
