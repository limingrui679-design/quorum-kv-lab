"use strict";
const el = (k) => document.getElementById(k);
const field = (k) => el(k).value;
let run,
  offset = 0;

function load() {
  run = receiptEvents[field("policy") + "-" + field("start")];
  const start = 24 * Number(field("trace"));
  const rows = run.events.slice(start, start + 24);
  el("case").replaceChildren(
    ...rows.map(([id, op, seed], i) => {
      const label =
        op === "get"
          ? seed
            ? "read hit"
            : "read miss"
          : op === "put"
            ? "write"
            : seed
              ? "delete hit"
              : "delete miss";
      return new Option(id.split("-")[2] + " · " + label, String(i));
    }),
  );
  el("case").value = String(offset);
  paint();
}

function paint() {
  offset = Number(field("case"));
  const [id, op, seed, seen, after, end, ack, cut, killed, retry, reopen] =
    run.events[24 * Number(field("trace")) + offset];
  const [initial, s0, s1, r0, r1] = run.status;
  const value = (x) => ({ old: "the old value", new: "the newer value", absent: "no value" })[x] || x;
  const response =
    op === "get"
      ? "Read returned " + value(seen)
      : op === "put"
        ? "Write committed"
        : "Delete committed";
  el("pos").textContent = offset + 1 + " of 24";
  el("focus").textContent =
    op.toUpperCase() + " · " + id + " · " + (seed ? "Key initially present" : "Key initially absent");
  const lines = [
    [
      ack,
      "Relay received success",
      response + " on node " + initial[0] + " in term " + initial[1] + ".",
    ],
    [cut, "Connection closed", "The client received no HTTP response."],
    [
      killed,
      "Original leader stopped",
      "The successor read " + value(seen) + " before another writer replaced the key.",
    ],
    [
      retry,
      "First reply after failover",
      "Leader " +
        s0[0] +
        ", term " +
        s0[1] +
        ". Committed index " +
        s0[2] +
        " → " +
        s1[2] +
        " during the retry wave.",
    ],
    [
      reopen,
      "First reply after cold restart",
      "Leader " +
        r0[0] +
        ", term " +
        r0[1] +
        ". Committed index " +
        r0[2] +
        " → " +
        r1[2] +
        " during the retry wave.",
    ],
  ];
  el("line").replaceChildren(
    ...lines.map(([ms, name, desc]) => {
      const item = document.createElement("li"),
        when = document.createElement("time"),
        title = document.createElement("b"),
        sub = document.createElement("span");
      when.dateTime = "PT" + (ms / 1000).toFixed(6) + "S";
      when.textContent = ms.toFixed(3) + " ms";
      title.textContent = name;
      sub.textContent = desc;
      item.append(when, title, sub);
      return item;
    }),
  );
  el("reuse").textContent = "Original reply recovered";
  el("same").textContent =
    (op === "get"
      ? "The retried read still returned " + value(seen) + ". "
      : "The retries left the replacement untouched. ") +
    "A separate read found " +
    value(after) +
    ".";
  el("changed").textContent =
    op === "get"
      ? "Read returned a different result"
      : op === "put"
        ? "Earlier value written again"
        : "Replacement deleted";
  el("fresh").textContent =
    op === "get"
      ? "A fresh read returned " + value(end) + ". The earlier read returned " + value(seen) + "."
      : "The final read found " +
        value(end) +
        ". The key had held " +
        value(after) +
        " before this new operation.";
}
for (const k of ["policy", "trace", "start"]) el(k).onchange = load;
el("case").onchange = paint;
function move(step) {
  el("case").value = String((offset + step + 24) % 24);
  paint();
}
el("prev").onclick = () => move(-1);
el("next").onclick = () => move(1);
const initial = new URLSearchParams(location.search);
const request = Number(initial.get("record"));
if (
  Number.isInteger(request) &&
  request >= 0 &&
  request < 96 &&
  Object.hasOwn(receiptEvents, initial.get("policy") + "-" + initial.get("start"))
) {
  el("policy").value = initial.get("policy");
  el("start").value = initial.get("start");
  el("trace").value = String(Math.floor(request / 24));
  offset = request % 24;
}
load();

// Only carry numeric selections back to the study that opened this trace.
const home = document.querySelector('a[href="./#lab"]');
const selection = new URLSearchParams(new URLSearchParams(location.search).get("from") || "");
if (home && selection.get("view") === "lab") {
  const back = new URL("./#lab", location.href);
  back.searchParams.set("view", "lab");
  for (const field of "limit pick".split(" ")) {
    const value = selection.get(field);
    if (/^\d{1,3}$/.test(value)) back.searchParams.set(field, value);
  }
  home.href = back.href;
}
