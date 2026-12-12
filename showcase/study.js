const id = (s) => document.getElementById(s);
const names = {
  single: "One commit per command",
  fixed: "Fixed batching",
  adaptive: "Queue-draining batching",
};
function element(tag, text, cls) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (cls) node.className = cls;
  return node;
}
function update(data) {
  const scenario = id("scenario").value;
  const rows = data.scenarios[scenario];
  const max = Math.max(...rows.map((row) => row.throughput));
  id("bars").replaceChildren(
    ...rows.map((row) => {
      const wrap = element("div", "", "bar");
      const title = element("div", "", "barhead");
      title.append(
        element("b", names[row.policy]),
        element("span", Math.round(row.throughput) + " req/s"),
      );
      const track = element("div", "", "track");
      const fill = element("div", "", "fill " + row.policy);
      fill.style.width = (100 * row.throughput) / max + "%";
      track.append(fill);
      wrap.append(
        title,
        track,
        element(
          "small",
          "p95 " +
            row.p95.toFixed(1) +
            " ms · observed " +
            Math.round(row.low) +
            "–" +
            Math.round(row.high) +
            " req/s",
        ),
      );
      return wrap;
    }),
  );
  const transfer = data.transfer.find(
    (r) => r.cluster === Number(scenario.split("/")[0]),
  );
  id("policy").textContent = names[transfer.early_policy];
  id("transfer").textContent =
    "Selected on the early trace and carried into the later 32-client run, this policy served " +
    Math.round(transfer.late_requests_s) +
    " requests/s. The hindsight-best policy served " +
    Math.round(transfer.hindsight_requests_s) +
    " requests/s.";
}
function showEvent(data) {
  const event = data.events[Number(id("event").value)];
  id("moment").textContent =
    (event.time_ms / 1000).toFixed(2) + " seconds into the recorded trial.";
  id("replicas").replaceChildren(
    ...[0, 1, 2].map((node) => {
      const box = element("div", "", "node");
      const state = event.members[String(node)];
      box.append(
        element("span", "Replica " + node),
        element("b", state?.role || "Unavailable"),
      );
      if (state)
        box.append(
          element(
            "small",
            "Term " +
              state.term +
              " · commit " +
              state.commit +
              (state.isolated ? " · isolated" : ""),
          ),
        );
      return box;
    }),
  );
}
fetch("bench.json")
  .then((r) => {
    if (!r.ok) throw Error("data");
    return r.json();
  })
  .then((data) => {
    for (const name of Object.keys(data.scenarios)) {
      const [cluster, window, clients] = name.split("/");
      id("scenario").add(
        new Option(
          "Trace " +
            cluster +
            " · " +
            window +
            " · " +
            clients +
            (clients === "1" ? " client" : " clients"),
          name,
        ),
      );
    }
    id("scenario").value = "012/early/8";
    id("scenario").addEventListener("change", () => update(data));
    data.events.forEach((event, i) =>
      id("event").add(new Option(event.event, i)),
    );
    id("event").value = "2";
    id("event").addEventListener("change", () => showEvent(data));
    update(data);
    showEvent(data);
  })
  .catch(() => {
    id("bars").textContent =
      "Data unavailable. Open the original operating points below.";
  });
