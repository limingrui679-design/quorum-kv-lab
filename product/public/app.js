import {
  start,
  $,
  all,
  e,
  f,
  pct,
  delta,
  sum,
  clamp,
  valid,
  num,
  b,
  sel,
  inp,
  seg,
  stats,
  table,
  bar,
  svg,
  chart,
  intro,
  get,
  toast,
  download,
} from "./studio.js";

import { loadQuorum, selectTrace, inspectStep, rates, deadline } from "./quorum.js";
const data = await loadQuorum(),
  scenarios = {
    leader_exit: "Stop leader after ACK",
    partition: "Isolate leader before ACK",
    restart: "Restart all after ACK",
    follower_exit: "Stop follower before write",
  };
const trace = (s) => selectTrace(data, s.scenario, s.key),
  event = (s) => inspectStep(trace(s), s.idx);
const code = (x) =>
  "<pre>" + e(x ? JSON.stringify(x, null, 2) : "No client message at this step") + "</pre>";
function topology(x, s) {
  const coords = [
      [273, 58],
      [116, 247],
      [430, 247],
    ],
    lines = [
      [0, 1],
      [0, 2],
      [1, 2],
    ]
      .map(([i, j]) => {
        const a = x.nodes[i],
          b = x.nodes[j],
          ok = a.up && b.up && !a.isolated && !b.isolated;
        return `<line x1="${coords[i][0]}" y1="${coords[i][1]}" x2="${coords[j][0]}" y2="${coords[j][1]}" class="${ok ? "live" : "broken"}"/>`;
      })
      .join("");
  return svg(
    546,
    310,
    lines +
      x.nodes
        .map((a, i) => {
          let [u, v] = coords[i],
            tone = !a.up
              ? "#ff9f81"
              : a.isolated
                ? "#f7bb6b"
                : a.id === x.leader
                  ? "#7df2be"
                  : "#acc9e9";
          return `<g role="button" tabindex="0" data-a="node" data-v="${i}" aria-pressed="${s.node === i}" transform="translate(${u} ${v})"><rect x="-98" y="-48" width="196" height="96" rx="10" fill="#192c36" stroke="${tone}" stroke-width="${s.node === i ? 4 : 1.3}"/><text y="-20" style="fill:${tone}">N${i} · ${!a.up ? "offline" : a.isolated ? "isolated" : a.role}</text><text y="7">term ${a.term} · log ${a.last}</text><text y="31">commit ${a.commit} · ${e(a.value ?? "∅")}</text></g>`;
        })
        .join("") +
      `<text x="273" y="173" class="centre">${x.connected} connected</text>`,
    "Three replicas with recorded connectivity and commit indexes",
  );
}
function tape(s, t) {
  return `<div class="tape scroll">${t.events.map((x, i) => b(`<small>${f(x.ms)} ms</small>${x.kind.replaceAll("_", " ")}`, "idx", i, s.idx === i ? "chosen" : "", 'aria-pressed="' + (s.idx === i) + '" title="' + e(x.label) + '"')).join("")}</div>`;
}
function journal(s, t, x) {
  const n = x.nodes[s.node];
  return `<section class="panel stack"><div class="apart"><h2>Write-ahead log</h2>${seg(
    "Physical replica",
    "node",
    s.node,
    [
      [0, "N0"],
      [1, "N1"],
      [2, "N2"],
    ],
  )}</div>
 <p>${n.up ? (n.isolated ? "Isolated. This replica may still claim leadership in an older term." : "Replica online.") : "Process offline. Values below are reconstructed from its disk."} Commit index <b>${n.commit}</b>. Last index <b>${n.last}</b>.</p>
 ${table(
   ["Index", "Term", "Commands", "State"],
   n.journal.map((l) => [
     l.index,
     l.term,
     l.commands.map((c) => e([c.id, c.op, c.key, c.value].join(" "))).join("<br>") ||
       "No client command",
     l.committed ? "Committed" : "Pending",
   ]),
 )}
 <details><summary>Journal and state fingerprints</summary><p>Journal</p><code>${n.wal}</code><p>Committed prefix</p><code>${n.prefix}</code><p>State</p><code>${n.state}</code></details></section>`;
}
function lab(s) {
  let t = trace(s),
    x = event(s),
    last = t.events.length - 1,
    fault = t.events.findIndex((x) => ["offline", "isolated"].includes(x.kind));
  return {
    html:
      intro(
        "Go · three processes · recorded local runs",
        "Can a write survive a failure?",
        "Choose a stored operation and a fault. Step through a real execution to see which writes the client can rely on.",
      ) +
      `<div class="command">${sel("Operation · write-2", "key", s.key, [
        ["cart:42", "cart:42 · set to 2"],
        ["order:17", "order:17 · mark paid"],
      ])}${sel("Failure point", "scenario", s.scenario, Object.entries(scenarios))}${b(s.idx < fault ? "Trigger fault" : "Replay fault", "idx", fault, "primary")}${b(
        "Check recovery",
        "idx",
        t.events.findIndex((x) => x.kind === "read"),
      )}</div>
 <div class="rack"><div class="panel topology">${topology(x, s)}<small>Click a replica to inspect its journal. Animated links show connectivity. Dashed red links are down.</small></div>
 <section class="panel stack"><div class="apart"><span class="eyebrow">Event ${s.idx + 1} of ${last + 1}</span><code>+${f(x.ms, 1)} ms</code></div><h2>${e(x.label)}</h2>${stats(
   [
     ["Target ACK", x.acknowledged ? "Yes" : "No"],
     ["Log copies", x.replicated + " / 3"],
     ["Committed", x.committed + " / 3"],
     ["Leader", x.leader == null ? "None" : "N" + x.leader],
   ],
 )}
 <p>${x.acknowledged ? "The client received an acknowledgement. Follow a new read and an older request ID through recovery." : x.replicated && !x.committed ? "A local log entry exists. The client still needs a majority to agree before it can rely on that value." : "The target write is unacknowledged. Check the commit indexes before trusting a log copy."}</p>
 <div class="row">${b("Back", "idx", s.idx - 1, "", !s.idx ? "disabled" : "") + b(s.idx === last ? "Replay" : "Next event", "idx", s.idx === last ? 0 : s.idx + 1, "primary") + b(s.playing ? "Pause" : "Play trace", "play")}</div></section></div>
 ${tape(s, t)}<div class="two">${journal(s, t, x)}<section class="panel stack"><h2>Client exchange</h2><small>Request</small>${code(x.request)}<small>Receipt</small>${code(x.reply)}
 <p>Connected majority · ${x.quorum ? "Yes" : "No"}. A majority can exist during an election. Offline disk copies count toward the log totals.</p></section></div>
 <div class="panel apart bottom"><p>What if the client retries the same request after another write?</p>${
   b(
     "Inspect duplicate",
     "idx",
     t.events.findIndex((x) => x.kind === "duplicate"),
   ) + b("View history checks", "_tab", "proof")
 }</div>`,
    label: t.id + " · " + x.kind,
    metrics: {
      Key: t.key,
      Fault: t.scenario,
      Step: x.kind,
      "Target ACK": x.acknowledged ? "Yes" : "No",
      Committed: x.committed,
      "Log copies": x.replicated,
    },
    report: { trace: t.id, event: x, events: t.events, checks: t.checks },
  };
}
function proof(s) {
  const t = trace(s),
    c = t.checks;
  return {
    html:
      intro(
        "Consistency · Porcupine",
        "Can every read be explained?",
        "For each client history, the checker seeks a legal sequence of operations consistent with real time. A second control deliberately returns an old value after a completed write.",
      ) +
      `<div class="stack"><section class="panel stack"><span class="eyebrow">${t.id}</span>${stats([
        ["After retry", c.readBack],
        ["Latest value", c.finalValue],
        ["History", c.history],
        ["Stale control", c.staleControl],
      ])}
 ${table(
   ["Event", "Request ID", "Receipt", "ms"],
   t.events
     .filter((x) => x.request && x.reply)
     .map((x) => [
       x.kind,
       e(x.request.id),
       "<code>" + e(JSON.stringify(x.reply)) + "</code>",
       f(x.ms, 1),
     ]),
 )}
 <p>The repeated read uses its old receipt. A read with a fresh ID asks for the latest committed value. Compare the results after write-3.</p></section>
 <section class="panel stack"><h2>All eight histories</h2>${table(
   ["Trace", "History", "Stale read", "Duplicate safe", "Conflict rejected"],
   data.traces.map((x) => [
     b(x.id, "loadTrace", x.id, "quiet"),
     x.checks.history,
     x.checks.staleControl,
     x.checks.duplicateSafe ? "Yes" : "No",
     x.checks.conflictRejected ? "Yes" : "No",
   ]),
 )}</section></div>`,
    label: t.id,
    metrics: { Trace: t.id, History: c.history, Control: c.staleControl },
    report: c,
  };
}
const policies = { single: "Single", fixed: "Fixed batch", adaptive: "Queue drain" };
function performance(s) {
  let d = deadline(data, s.cluster, s.ms),
    early = rates(data, s.cluster, "early", s.clients, s.ms),
    top = Math.max(...Object.values(early), 1);
  return {
    html:
      intro(
        "Performance archive · 72 repetitions",
        "How tight is the deadline?",
        "Choose a batching rule using the early workload, then see how many requests finish within your deadline on the later workload. Rates are medians from a separate Apple M4 benchmark.",
      ) +
      `<div class="stack">
 <div class="command">${seg("Workload", "cluster", s.cluster, [
   [12, "012"],
   [17, "017"],
 ])}${seg("Deadline in ms", "ms", s.ms, [10, 25, 50, 100, 250])}${inp("Custom deadline (ms)", "deadline", s.ms, 'type="number" min="0" max="60000"')}</div>
 <div class="two"><div class="panel stack"><h2>Earlier traffic</h2>${seg("Concurrent clients", "clients", s.clients, [1, 8, 32])}${Object.entries(
   early,
 )
   .map(([k, v]) => bar(policies[k], v, top, f(v, 2)))
   .join("")}<small>Deadline-qualified requests per second at the selected load.</small></div>
 <div class="panel stack"><h2>Transfer at 32 clients</h2><p>${d.early_ties.length > 1 ? "Early tie among " + d.early_ties.map((k) => policies[k]).join(", ") + ". " : ""}The early rule selects <b>${policies[d.selected]}</b>. It gives up <b>${f(d.regret, 2)} qualifying requests per second</b> against the best later rule.</p>${table(
   ["Policy", "Early / s", "Later / s"],
   Object.keys(policies).map((k) => [policies[k], f(d.early[k], 2), f(d.late[k], 2)]),
 )}<small>This comparison fixes concurrency at 32 on both workloads.</small></div></div>
 <section class="panel stack"><h2>Deadline sensitivity</h2>${table(
   ["Budget (ms)", "Early pick", "Later best", "Later rate / s", "Loss / s"],
   [10, 25, 50, 100, 250].map((v) => {
     let z = deadline(data, s.cluster, v);
     return [
       v,
       policies[z.selected],
       policies[z.late_best],
       f(z.late[z.selected], 2),
       f(z.regret, 2),
     ];
   }),
 )}</section></div>`,
    label: s.cluster + " · " + s.ms + " ms",
    metrics: {
      Cluster: s.cluster,
      "Limit (ms)": s.ms,
      Selected: policies[d.selected],
      "Later rate": f(d.late[d.selected], 2),
      Loss: f(d.regret, 2),
    },
    report: { transfer: d, early, clients: s.clients },
  };
}
let timer;
// Validate the complete public scenario before restoring a link.
function canRestore(s, int, object) {
  const t = data.traces.find((r) => r.key === s.key && r.scenario === s.scenario);
  return (
    !!t &&
    int(s.idx, 0, t.events.length - 1) &&
    int(s.node, 0, 2) &&
    s.playing === false &&
    int(s.ms, 0, 60000) &&
    [12, 17].includes(s.cluster) &&
    [1, 8, 32].includes(s.clients)
  );
}
start({
  canRestore,
  brand: "Quorum KV Lab",
  icon: svg(
    34,
    34,
    '<path d="M6 26L17 6 28 26Z" stroke="#8feec7" stroke-width="2" fill="none"/>' +
      [
        [6, 26],
        [17, 6],
        [28, 26],
      ]
        .map(([x, y]) => '<circle fill="#8feec7" cx="' + x + '" cy="' + y + '" r="4"/>')
        .join(""),
    "Cluster",
  ),
  tabs: [
    ["lab", "Failure lab"],
    ["proof", "Consistency"],
    ["bench", "Batching"],
  ],
  defaults: {
    tab: "lab",
    key: "cart:42",
    scenario: "partition",
    node: 2,
    idx: 1,
    playing: false,
    ms: 50,
    cluster: 12,
    clients: 8,
  },
  sources:
    '<p>Eight finite recordings from a Go key-value store on loopback. Times include instrumentation. The performance archive covers 108,000 requests on an earlier build. Failure traces and throughput measurements are separate experiments.</p><div class="row"><a href="quorum-notice.txt">Credits</a><a href="quorum-source.json">Reproduction details</a><a href="quorum-traces.json">Execution logs</a><a href="quorum-bench.json">Benchmarks</a></div>',
  method:
    "Recorded Raft executions. Journal reconstruction includes offline disks. Deadlines use the count of requests finishing within the latency budget.",
  render(s) {
    clearTimeout(timer);
    if (s.tab !== "lab") s.playing = false;
    return s.tab === "lab" ? lab(s) : s.tab === "proof" ? proof(s) : performance(s);
  },
  ready(s, go) {
    const el = $(".tape .chosen");
    if (!el) return;
    requestAnimationFrame(() => {
      el.parentElement.scrollLeft =
        el.offsetLeft - el.parentElement.clientWidth / 2 + el.offsetWidth / 2;
    });
    if (s.playing) timer = setTimeout(() => go("tick"), 1450);
  },
  act(s, k, v) {
    if (k === "tick") {
      s.idx++;
      if (s.idx >= trace(s).events.length - 1) s.playing = false;
      return;
    }
    if (k === "play") {
      if (s.idx === trace(s).events.length - 1) s.idx = 0;
      s.playing = !s.playing;
      return;
    }
    s.playing = false;
    if (k === "loadTrace") {
      let t = data.traces.find((x) => x.id === v);
      s.scenario = t.scenario;
      s.key = t.key;
      s.idx = 1;
      s.node = t.target;
      s.tab = "lab";
      return "top";
    }
    if (k === "key" || k === "scenario") {
      s[k] = v;
      s.idx = 1;
      s.node = trace(s).target;
    } else if (k === "deadline") s.ms = num(v, 0, 60000);
    else {
      s[k] = +v;
      if (k === "idx" && $(".topology").getBoundingClientRect().bottom < 0) return "top";
    }
  },
});
