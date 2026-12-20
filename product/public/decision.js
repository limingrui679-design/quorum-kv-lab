import { measurements } from "./decision-data.js";

const number = (n) => n.toLocaleString("en-US");
const percent = (n) => (100 * n).toFixed(1) + "%";
function make(tag, attrs = {}, content = "") {
  const item = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) item.setAttribute(k, v);
  item.textContent = content;
  return item;
}
function populate(box, spec, key) {
  const entry = new URLSearchParams(location.search);
  const linked = entry.get("view") === key;
  if (linked) box.parentElement.open = true;
  const controls = make("form", { "aria-label": spec.title });
  controls.addEventListener("submit", (e) => e.preventDefault());
  const plot = make("div", { class: "decision-plot" });
  const result = make("div", { class: "decision-result" });
  const text = make("div", { role: "status", "aria-atomic": "true" });
  const headline = make("strong");
  const interpretation = make("p");
  const toStudy = make("a", { target: "_blank", rel: "noopener" });
  const source = make("a", { href: spec.source, target: "_blank", rel: "noopener" }, "Study files");
  const links = make("div", { class: "decision-links" });
  links.append(toStudy, source);
  text.append(headline, interpretation);
  result.append(text, links);
  const fields = {};
  for (const [key, label, choices, initial] of spec.fields) {
    const wrap = make("label", {}, label);
    const select = make("select", { name: key });
    for (const [value, name] of choices) select.append(new Option(name, String(value)));
    select.value = String(initial);
    const saved = entry.get(key);
    if (linked && [...select.options].some((o) => o.value === saved)) select.value = saved;
    fields[key] = select;
    wrap.append(select);
    controls.append(wrap);
  }
  function draw() {
    const v = Object.fromEntries(
      Object.entries(fields).map(([key, select]) => [key, Number(select.value)]),
    );
    const view = spec.inspect(v, fields);
    const body = make("div", { class: "decision-bars" });
    for (const [name, value, extent, colour = ""] of view.bars) {
      const row = make("div", { class: "decision-row" });
      const track = make("span", { class: "decision-track", "aria-hidden": "true" });
      const bar = make("i", { class: colour });
      bar.style.width = extent * 100 + "%";
      track.append(bar);
      row.append(make("span", {}, name), track, make("b", {}, value));
      body.append(row);
    }
    plot.replaceChildren(make("strong", {}, view.legend), body, make("small", {}, view.caption));
    headline.textContent = view.headline;
    interpretation.textContent = view.note;
    toStudy.textContent = view.action + " ↗";
    toStudy.setAttribute("aria-label", view.action + " (new tab)");
    const link = new URL(view.href, location.href);
    link.searchParams.set(
      "from",
      new URLSearchParams({ view: key, ...Object.fromEntries(new FormData(controls)) }).toString(),
    );
    toStudy.href = link.href;
  }
  controls.addEventListener("change", draw);
  box.append(controls, plot, result);
  draw();
}
const stories = {
  lab: {
    title: "How long must a server remember a request?",
    cta: "Test a cache limit",
    icon: '<path d="M8 8H3l4-5M3 8h30a6 6 0 0 1 0 12H16"/><circle cx="9" cy="20" r="2"/>',
    source:
      "https://github.com/limingrui679-design/quorum-kv-lab/tree/808742d26567450053029ed74ba7b3858f915755/comparisons/receipts",
    fields: [
      [
        "limit",
        "Latest unique IDs retained",
        Array.from({ length: 193 }, (_, i) => [i + 192, i + 192]),
        320,
      ],
      [
        "pick",
        "Retry checkpoint",
        [
          [0, "After failover"],
          [1, "After restart"],
        ],
        1,
      ],
    ],
    inspect(v) {
      const groups = ["successor", "reopened"].map((id) =>
        measurements.lab.filter((r) => r.phase === id),
      );
      const stats = groups.map((g) => g.flatMap((r) => r.ages).filter((x) => x <= v.limit).length);
      const picked = groups[v.pick][0];
      const at = picked.ages.indexOf(Math.max(...picked.ages));
      const count = 864 - stats[v.pick];
      const needed = picked.ages[at];
      return {
        legend: "Original responses retained · FIFO simulation",
        bars: stats.map((x, i) => [i ? "Restart" : "Failover", x + " / 864", x / 864, i ? "alt" : ""]),
        caption:
          "The nine recorded runs reused 288 requests under three policies. A read also occupies one slot. Duplicate requests do not refresh the cache.",
        headline: count
          ? number(count) +
            " receipts would be missing " +
            (v.pick ? "after restart." : "after failover.")
          : "All original receipts fit at this checkpoint.",
        note:
          "The oldest request in the example needs " +
          needed +
          " slots. The actual cluster retained every response. This test changes only the memory limit at each recorded checkpoint.",
        action: "Inspect the oldest request",
        href: "receipts.html?policy=" + picked.policy + "&start=" + picked.offset + "&record=" + at,
      };
    },
  },
};
const routes = { lab: "lab", proof: "lab" };
export function showDecision(tab) {
  const host = document.getElementById("decision");
  const related = document.getElementById("follow-up");
  if (!host || !related) return;
  const key = routes[tab] || "";
  if (host.dataset.key === key) return;
  host.dataset.key = key;
  host.replaceChildren();
  const spec = stories[key];
  const position = spec || false ? document.getElementById("work") : host;
  if (related.previousElementSibling !== position) position.after(related);
  if (!spec) {
    if (false) {
      const cue = make("div", { class: "decision-cue" });
      const go = make("a", { href: "#campus" }, "Explore the feedback study");
      cue.append(make("span", {}, "How often do predictions hold across three campuses?"), go);
      host.append(cue);
    }
    return;
  }
  const card = make("details", { class: "decision-card" });
  const summary = make("summary");
  const mark = make("span", { class: "decision-glyph", "aria-hidden": "true" });
  // A small schematic identifies the experiment. Bars inside show the measurements.
  mark.innerHTML =
    '<svg viewBox="0 0 46 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round">' +
    spec.icon +
    "</svg>";
  summary.append(
    mark,
    make("span", { class: "decision-question" }, spec.title),
    make("span", { class: "decision-open" }, spec.cta),
    make("span", { class: "decision-close" }, "Close"),
  );
  const box = make("div", { class: "decision-body" });
  card.append(summary, box);
  host.append(card);
  populate(box, spec, key);
}
