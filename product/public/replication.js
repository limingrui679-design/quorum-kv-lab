import nextTest from "./extension.js";
// Read-only study. A link encodes only a slice and a reference row.
// Public study data is independent of any notes or live workspace inputs.
const spec = {
  title: "When should a replica audit spend its read budget?",
  answer:
    "With 32 keys, periodic probes caught 29.4% of single missing writes versus 26.0% for identical end probes. Native keys showed 15.5% versus 15.5%.",
  metric: "Single-write omissions detectable by replay (%)",
  unit: "%",
  digits: 2,
  method:
    "Thirty-six fresh three-process runs replayed six Twitter trace slices with native keys and a 32-key collision stress test. Each schedule added zero or 24 real reads. We checked each intact history, then removed each write individually offline to test for a contradiction.",
  boundary:
    "Detection measures audit sensitivity to an omitted log entry. The 32-key mapping is imposed, and these runs do not estimate replica failure rates.",
  source: "Twitter cache traces · cluster 012 and local QuorumKV runs",
  sourceUrl:
    "https://github.com/twitter/cache-trace/tree/1c503676d6972d4394a360e09162149a6c00f516/samples/2020Mar",
  tag: "36 cluster runs",
  teaser: "Can a read reveal more missing writes during a workload or at the end?",
  action: "Compare probes",
  filter: "Workload",
  accent: "#115744",
  tint: "#d0f4e8",
  reading:
    "Compare end and periodic reads within the same key space. Each gets 24 extra probes per run. The control gets none.",
  key: "quorum",
  code: "https://github.com/limingrui679-design/quorum-kv-lab/tree/main/product/validation/replication",
  views: [
    {
      name: "Six slices · pooled",
      rows: [
        ["Native · none", 0.0, "0/928 write omissions caught · 0 probes per run · median 562.1 ms"],
        [
          "Native · end",
          15.517,
          "144/928 write omissions caught · 24 probes per run · median 963.9 ms",
        ],
        [
          "Native · periodic",
          15.517,
          "144/928 write omissions caught · 24 probes per run · median 872.6 ms",
        ],
        [
          "32 keys · none",
          16.272,
          "151/928 write omissions caught · 0 probes per run · median 859.8 ms",
        ],
        [
          "32 keys · end",
          25.97,
          "241/928 write omissions caught · 24 probes per run · median 1042.2 ms",
        ],
        [
          "32 keys · periodic",
          29.418,
          "273/928 write omissions caught · 24 probes per run · median 1045.5 ms",
        ],
      ],
      note: "",
    },
    {
      name: "Later trace · offset 0",
      rows: [
        ["Native · none", 0.0, "0/153 caught · 0 probes · 686.7 ms elapsed"],
        ["Native · end", 15.686274509803921, "24/153 caught · 24 probes · 874.1 ms elapsed"],
        ["Native · periodic", 15.686274509803921, "24/153 caught · 24 probes · 2001.2 ms elapsed"],
        ["32 keys · none", 16.33986928104575, "25/153 caught · 0 probes · 880.7 ms elapsed"],
        ["32 keys · end", 24.18300653594771, "37/153 caught · 24 probes · 1075.6 ms elapsed"],
        ["32 keys · periodic", 31.372549019607842, "48/153 caught · 24 probes · 1045.3 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
    {
      name: "Later trace · offset 1200",
      rows: [
        ["Native · none", 0.0, "0/162 caught · 0 probes · 539.3 ms elapsed"],
        ["Native · end", 14.814814814814815, "24/162 caught · 24 probes · 748.3 ms elapsed"],
        ["Native · periodic", 14.814814814814815, "24/162 caught · 24 probes · 872.1 ms elapsed"],
        ["32 keys · none", 12.962962962962964, "21/162 caught · 0 probes · 815.6 ms elapsed"],
        ["32 keys · end", 24.691358024691358, "40/162 caught · 24 probes · 1008.8 ms elapsed"],
        ["32 keys · periodic", 24.691358024691358, "40/162 caught · 24 probes · 979.7 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
    {
      name: "Later trace · offset 600",
      rows: [
        ["Native · none", 0.0, "0/152 caught · 0 probes · 552.7 ms elapsed"],
        ["Native · end", 15.789473684210526, "24/152 caught · 24 probes · 1009.3 ms elapsed"],
        ["Native · periodic", 15.789473684210526, "24/152 caught · 24 probes · 777.3 ms elapsed"],
        ["32 keys · none", 17.763157894736842, "27/152 caught · 0 probes · 802.8 ms elapsed"],
        ["32 keys · end", 26.973684210526315, "41/152 caught · 24 probes · 956.8 ms elapsed"],
        ["32 keys · periodic", 32.89473684210526, "50/152 caught · 24 probes · 1045.7 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
    {
      name: "Earlier trace · offset 0",
      rows: [
        ["Native · none", 0.0, "0/154 caught · 0 probes · 615.3 ms elapsed"],
        ["Native · end", 15.584415584415584, "24/154 caught · 24 probes · 1125.5 ms elapsed"],
        ["Native · periodic", 15.584415584415584, "24/154 caught · 24 probes · 785.0 ms elapsed"],
        ["32 keys · none", 16.883116883116884, "26/154 caught · 0 probes · 871.4 ms elapsed"],
        ["32 keys · end", 24.675324675324674, "38/154 caught · 24 probes · 1111.9 ms elapsed"],
        ["32 keys · periodic", 29.22077922077922, "45/154 caught · 24 probes · 1607.7 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
    {
      name: "Earlier trace · offset 1200",
      rows: [
        ["Native · none", 0.0, "0/150 caught · 0 probes · 559.8 ms elapsed"],
        ["Native · end", 16.0, "24/150 caught · 24 probes · 918.5 ms elapsed"],
        ["Native · periodic", 16.0, "24/150 caught · 24 probes · 873.1 ms elapsed"],
        ["32 keys · none", 18.0, "27/150 caught · 0 probes · 1051.6 ms elapsed"],
        ["32 keys · end", 30.0, "45/150 caught · 24 probes · 1077.9 ms elapsed"],
        ["32 keys · periodic", 30.666666666666668, "46/150 caught · 24 probes · 1162.3 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
    {
      name: "Earlier trace · offset 600",
      rows: [
        ["Native · none", 0.0, "0/157 caught · 0 probes · 564.4 ms elapsed"],
        ["Native · end", 15.286624203821656, "24/157 caught · 24 probes · 1183.4 ms elapsed"],
        ["Native · periodic", 15.286624203821656, "24/157 caught · 24 probes · 921.7 ms elapsed"],
        ["32 keys · none", 15.92356687898089, "25/157 caught · 0 probes · 848.2 ms elapsed"],
        ["32 keys · end", 25.477707006369428, "40/157 caught · 24 probes · 991.9 ms elapsed"],
        ["32 keys · periodic", 28.02547770700637, "44/157 caught · 24 probes · 1012.8 ms elapsed"],
      ],
      note: "Elapsed time describes one local run. Visibility comes from removing one recorded write at a time after the live run.",
    },
  ],
};
const guide = {
  label: "Does the timing of a read matter?",
  actions: [
    [0, 1, "Native keys"],
    [0, 4, "32 keys"],
    [4, 4, "Earlier trace"],
    [1, 4, "Later trace"],
  ],
  data: null,
  groups: [],
};

function explorer(spec, guide, route) {
  let digits = spec.digits;
  const enc = (s) =>
    String(s).replace(
      /[&<>"']/g,
      (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
    );
  const num = (v, d = digits) =>
    v
      .toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })
      .replace(/^-/, "−");
  const signed = (x) => (x > 0 ? "+" : "") + num(x) + (unit === "%" ? " pp" : unit);
  let unit = spec.unit,
    metric = spec.metric;
  const value = (v) => num(v) + unit;
  const dom = (root, q) => root.querySelector(q);
  const viewUrl = (a, b) => {
    const u = new URL(location.pathname, location.origin);
    u.searchParams.set(route, a + "." + b);
    return u;
  };
  function chart(rows, reference, width, standalone = false, slice = "") {
    const narrow = width < 600,
      left = narrow ? 9 : Math.max(182, Math.min(245, width * 0.26));
    const right = narrow ? width - 10 : width - 108;
    const W = right - left;
    const spans = rows.some((r) => r[3]);
    const values = rows.flatMap((r) => [r[1], ...(r[3] || [])]);
    const lo = Math.min(0, ...values),
      hi = Math.max(0, ...values);
    const x = (v) => left + (W * (v - lo)) / (hi - lo || 1);
    const zero = x(0);
    const stack =
      narrow && rows.some(([label, n]) => (label.length + value(n).length) * 7.7 + 25 > width);
    const step = stack ? 95 : narrow ? 78 : 59,
      header = standalone ? 115 : 0;
    const H = header + step * rows.length + 29 + (standalone ? 70 : 0);
    const ink = "#122635",
      accent = spec.accent;
    const text = (x, y, s, sz, weight = 500, anchor = "start", color = ink) =>
      `<text x="${x}" y="${y}" font-size="${sz}" font-weight="${weight}" text-anchor="${anchor}" fill="${color}">${enc(s)}</text>`;
    const line = (a, b, c, d, color, stroke = 1, dash = "") =>
      `<line x1="${a}" y1="${b}" x2="${c}" y2="${d}" stroke="${color}" stroke-width="${stroke}" stroke-dasharray="${dash}"/>`;
    const pieces = [
      `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${H}" width="${width}" height="${H}" role="img" aria-label="${enc(metric + ". " + slice + ". " + rows.map((r) => r[0] + " " + value(r[1]) + (r[3] ? " interval " + r[3].map((v) => num(v)).join(" to ") : "")).join(". "))}" font-family="Arial, sans-serif"><rect width="100%" height="100%" fill="white"/>`,
    ];
    if (standalone)
      pieces.push(
        text(12, 32, spec.title, 23, 700),
        text(12, 63, metric + "   /   " + slice, 17, 600),
        text(
          12,
          90,
          (spans ? "Whiskers show 95% intervals. " : "") +
            "Diamond marks the reference. Bars start at zero.",
          15,
        ),
      );
    rows.forEach((row, i) => {
      const [name, v, , ci] = row;
      const top = header + i * step,
        y = top + (stack ? 64 : narrow ? 47 : 29),
        at = x(v);
      const col = i === reference ? ink : accent;
      if (i === reference)
        pieces.push(
          `<rect x="0" y="${top + 2}" width="100%" height="${step - 4}" rx="6" fill="#edf3f6"/>`,
        );
      const ty = narrow ? top + 23 : y + 5;
      pieces.push(
        text(9, ty, name, narrow ? 13 : 14, i === reference ? 700 : 500),
        text(width - 9, stack ? ty + 18 : ty, value(v), narrow ? 13 : 15, 700, "end", col),
        line(left, y, right, y, "#ced9dd", 2),
        line(zero, y - 15, zero, y + 15, "#5d6c76", 1.1),
        line(zero, y, at, y, col, ci ? 7 : 11),
      );
      if (ci)
        pieces.push(
          line(x(ci[0]), y, x(ci[1]), y, ink, 1.7),
          ...ci.map((v) => line(x(v), y - 7, x(v), y + 7, ink, 1.8)),
        );
      pieces.push(
        i === reference
          ? `<path d="M${at} ${y - 8} l8 8 -8 8 -8 -8Z" stroke="white" stroke-width="1.5" fill="${col}"/>`
          : `<circle cx="${at}" cy="${y}" r="5.8" stroke="white" stroke-width="1.6" fill="${col}"/>`,
      );
    });
    const lowEnd = H - (standalone ? 70 : 0);
    const ticks = [
      [lo, left, "start"],
      [hi, right, "end"],
    ];
    if (lo < 0 && hi > 0 && Math.min(zero - left, right - zero) > 80)
      ticks.push([0, zero, "middle"]);
    for (const [v, at, a] of ticks)
      pieces.push(text(at, lowEnd - 8, num(v, v === 0 ? 0 : digits), 12, 600, a, "#485866"));
    if (standalone)
      pieces.push(text(12, lowEnd + 24, spec.source, 15), text(12, lowEnd + 49, spec.code, 14));
    return pieces.join("") + "</svg>";
  }
  function download(name, type, data) {
    const u = URL.createObjectURL(new Blob([data], { type })),
      a = document.createElement("a");
    a.href = u;
    a.download = spec.key + (route === "test" ? "-test-" : "-") + name;
    a.click();
    setTimeout(() => URL.revokeObjectURL(u), 2000);
  }
  function mount(origin, idx = 0, ref = 0) {
    if (document.querySelector("dialog[open]")) return;
    const d = document.createElement("dialog");
    d.id = "replica";
    d.dataset.studyRoute = route;
    d.setAttribute("aria-labelledby", "replica-title");
    d.style.setProperty("--rp", spec.accent);
    document.body.append(d);
    const options = (labels) =>
      labels.map((v, i) => `<option value="${i}">${enc(v)}</option>`).join("");
    const viewOptions = guide.groups.length
      ? guide.groups
          .map(
            ([label, from, to]) =>
              `<optgroup label="${enc(label)}">${spec.views
                .slice(from, to)
                .map((v, n) => `<option value="${n + from}">${enc(v.name)}</option>`)
                .join("")}</optgroup>`,
          )
          .join("")
      : options(spec.views.map((v) => v.name));
    d.innerHTML = `<div class="rp-head"><span>${enc(spec.tag)}</span><button type="button" data-rp="close" autofocus>Close <span aria-hidden="true">×</span></button></div>
 <div class="rp-body">
 <h2 id="replica-title">${enc(spec.title)}</h2><p class="rp-find">${enc(spec.answer)}</p>
 <div class="rp-jumps" role="group" aria-label="${enc(guide.label)}">
 <strong>${enc(guide.label)}</strong>
 ${guide.actions.map(([, , name], i) => `<button type="button" data-jump="${i}">${enc(name)}</button>`).join("")}</div>
 <div class="rp-tools">
 <label ${spec.views.length < 2 ? "hidden" : ""}>${enc(spec.filter)}<select data-rp="slice">${viewOptions}</select></label>
 <label>Compare against<select data-rp="ref"></select></label>
 <button data-rp="reset" type="button">Reset comparison</button>
 </div>
 <div class="rp-cue" role="status" aria-atomic="true"><strong></strong><span></span></div>
 <div class="rp-results">
 <section aria-labelledby="rp-caption"><h3 id="rp-caption">${enc(spec.metric)}</h3>
 <p class="rp-key"></p>
 <div data-rp="plot"></div><p class="rp-reading"></p><div class="rp-filings rp-links"></div></section>
 <section aria-labelledby="rp-caption2"><h3 id="rp-caption2">Difference from <span data-rp="base"></span></h3>
 <div data-rp="list"></div></section></div>
 <div class="rp-controls">
 <button type="button" data-rp="share">Copy comparison link</button>
 <button type="button" data-rp="image">Save chart (SVG)</button>
 <button type="button" data-rp="csv">Download CSV</button></div>
 <p role="status" class="rp-msg"></p>
 <div class="rp-context"><div><h3>How we tested it</h3><p>${enc(spec.method)}</p></div>
 <div><h3>Reading the result</h3><p>${enc(spec.boundary)}</p></div></div>
 <div class="rp-links"><a target="_blank" rel="noopener noreferrer" href="${enc(spec.sourceUrl)}">${enc(spec.source)} ↗</a>
 <a target="_blank" rel="noopener noreferrer" href="${enc(spec.code)}">Reproduce on GitHub ↗</a>
 <a href="${enc(new URL(route === "test" ? "extension.json" : "replication.json", import.meta.url).href)}" download="${spec.key}-results.json">Full results (JSON)</a></div></div>`;
    if (!guide.actions.length) {
      dom(d, ".rp-jumps").hidden = true;
      dom(d, ".rp-cue").hidden = true;
    }
    const el = (n) => dom(d, '[data-rp="' + n + '"]');
    const select = el("slice"),
      pick = el("ref"),
      plot = el("plot"),
      note = dom(d, ".rp-msg");
    let cur, rows;
    const draw = () => {
      if (plot.clientWidth > 0)
        plot.innerHTML = chart(rows, ref, plot.clientWidth, false, cur.name);
    };
    const fmt = (x, n) => (x > 0 ? "+" : "") + num(x, n);
    function describePair() {
      if (route === "test") return [cur.name, cur.note];

      const count = (i) => parseInt(rows[i][2], 10);
      const a = count(2) - count(1),
        b = count(5) - count(4);
      return [
        "Extra omissions detected · periodic minus end",
        "Native keys " +
          fmt(a, 0) +
          ", 32 keys " +
          fmt(b, 0) +
          ". Each schedule reads the same keys 24 times per run in total. An earlier read can expose a value before another write replaces it. The 32-key test forces more overwrites.",
      ];
    }
    const jumps = [...d.querySelectorAll("[data-jump]")];
    jumps.forEach(
      (b, i) =>
        (b.onclick = () => {
          const [slice, base] = guide.actions[i];
          update(slice, base);
        }),
    );
    function update(index, choice) {
      idx = index;
      cur = spec.views[idx];
      digits = cur.digits ?? spec.digits;
      rows = cur.rows;
      metric = cur.metric || spec.metric;
      unit = cur.unit ?? spec.unit;
      dom(d, "#rp-caption").textContent = metric;
      dom(d, ".rp-filings").innerHTML = (cur.filings || [])
        .map(
          ([name, url]) =>
            `<a href="${enc(url)}" target="_blank" rel="noopener noreferrer">${enc(name)} ↗</a>`,
        )
        .join(" ");

      ref = choice >= 0 && choice < rows.length ? choice : 0;
      select.value = String(idx);
      pick.innerHTML = options(rows.map((r) => r[0]));
      pick.value = String(ref);
      const [label, base] = rows[ref];
      const [headline, reading] = describePair();
      dom(d, ".rp-cue strong").textContent = headline;
      dom(d, ".rp-cue span").textContent = reading;
      jumps.forEach((b, i) => {
        const [slice, base] = guide.actions[i];
        b.setAttribute("aria-pressed", String(idx === slice && ref === base));
      });
      el("base").textContent = label;
      el("list").innerHTML = rows
        .map(
          ([name, v, hint], i) =>
            `<div class="rp-pair"><div><strong>${enc(name)}</strong><b>${i === ref ? "Reference" : enc(signed(v - base))}</b></div><span>${enc(hint)}</span></div>`,
        )
        .join("");
      dom(d, ".rp-key").textContent =
        cur.name +
        " · ◆ Reference" +
        (rows.some((r) => r[3]) ? " · Whiskers show 95% intervals" : "");
      dom(d, ".rp-reading").textContent = cur.note || spec.reading;
      note.textContent = "";
      draw();
      const u = new URL(location.href);
      u.searchParams.set(route, idx + "." + ref);
      history.replaceState(history.state, "", u);
      if (idx || ref) note.textContent = "Showing " + cur.name + " compared with " + label + ".";
    }
    function exportRows() {
      const csv = [
        [
          "Slice",
          "Measure",
          "Group",
          "Value",
          "Low 95%",
          "High 95%",
          "Reference",
          "Difference",
          "Difference unit",
          "Details",
          "Source",
        ],
        ...rows.map(([name, v, detail, ci]) => [
          cur.name,
          metric,
          name,
          v,
          ci?.[0],
          ci?.[1],
          rows[ref][0],
          +(v - rows[ref][1]).toFixed(9),
          unit === "%" ? "pp" : unit.trim(),
          detail,
          spec.sourceUrl,
        ]),
      ];
      return (
        csv
          .map((row) => row.map((v) => '"' + String(v ?? "").replaceAll('"', '""') + '"').join(","))
          .join("\r\n") + "\r\n"
      );
    }
    const prior = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    d.showModal();
    update(idx, ref);
    const observer = new ResizeObserver(draw);
    observer.observe(plot);
    select.onchange = () => update(Number(select.value), ref);
    pick.onchange = () => update(idx, Number(pick.value));
    el("reset").onclick = () => {
      update(0, 0);
      note.textContent = "Original comparison restored.";
    };
    el("close").onclick = () => d.close();
    d.onclose = () => {
      observer.disconnect();
      d.remove();
      document.body.style.overflow = prior;
      const u = new URL(location.href);
      u.searchParams.delete(route);
      history.replaceState(history.state, "", u);
      if (origin?.isConnected) origin.focus({ preventScroll: true });
    };
    el("share").onclick = async () => {
      const link = viewUrl(idx, ref).href;
      try {
        await navigator.clipboard.writeText(link);
        note.textContent = "Comparison link copied. Includes only this slice and reference.";
      } catch {
        note.textContent = "Copy this link · " + link;
      }
    };
    el("csv").onclick = () => {
      download("comparison.csv", "text/csv;charset=utf-8", exportRows());
      note.textContent = "Saved the comparison and its source.";
    };
    el("image").onclick = () => {
      download(
        "comparison.svg",
        "image/svg+xml;charset=utf-8",
        chart(rows, ref, 1160, true, cur.name),
      );
      note.textContent = "Saved the chart with labels and source.";
    };
  }

  return mount;
}
const emptyGuide = { groups: [], actions: [], label: "" };
function start() {
  const host = document.querySelector("#follow-up");
  if (!host || host.childElementCount) return;
  const latest = { ...nextTest, accent: spec.accent };
  host.style.setProperty("--rp", spec.accent);
  host.style.setProperty("--rp-bg", spec.tint);
  const group = document.createElement("div");
  group.className = "checks";
  group.setAttribute("role", "region");
  group.setAttribute("aria-label", "Explore the evidence");
  const tagline = document.createElement("span");
  tagline.className = "rp-tag";
  tagline.textContent = latest.tag;
  const claim = document.createElement("span");
  claim.className = "rp-topic";
  claim.textContent = latest.teaser;
  group.append(tagline, claim);
  const actions = document.createElement("div");
  actions.className = "check-actions";
  group.append(actions);
  host.append(group);
  function link(key, route, description, config) {
    const open = explorer(description, config, route);
    const button = document.createElement("button");
    button.type = "button";
    button.dataset[key] = "open";
    button.setAttribute("aria-haspopup", "dialog");
    button.textContent = description.action;
    button.title = description.title;
    button.onclick = () => open(button);
    actions.append(button);
    return () => {
      const m = new URL(location.href).searchParams.get(route)?.match(/^(\d{1,3})\.(\d{1,3})$/);
      if (!m || !description.views[Number(m[1])]?.rows[Number(m[2])]) return false;
      open(button, Number(m[1]), Number(m[2]));
      return true;
    };
  }
  const current = link("new", "test", latest, emptyGuide);
  const earlier = link("rp", "replica", spec, guide);
  function enter() {
    if (new URL(location.href).searchParams.has("study")) return;
    if (!current()) earlier();
  }
  if (document.readyState === "complete") enter();
  else window.addEventListener("load", enter, { once: true });
}
start();
