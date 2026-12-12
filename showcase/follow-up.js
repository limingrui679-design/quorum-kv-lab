(() => {
  const panel = document.querySelector("#follow-up");
  function comparison(data, selection) {
    const { trace, deadlinems } = selection;
    const r = data.find(
      (x) =>
        x.cluster === Number(trace) && x.deadline_ms === Number(deadlinems),
    );
    const names = {
      adaptive: "Queue draining",
      fixed: "Fixed batch",
      single: "One command",
    };
    const tied = r.early_ties.length > 1;
    return {
      unit: "Late trace · requests within deadline per second",
      rows: Object.entries(r.late).map(([name, value]) => [names[name], value]),
      digits: 1,
      context: `Three fresh process clusters per policy. Warm-up requests are excluded. The deadline includes the full measured client operation.`,
      conclusion: tied
        ? `The early trace tied ${r.early_ties.map((k) => names[k]).join(", ")}. The late trace’s best rate was ${Math.max(...Object.values(r.late)).toFixed(1)} on-time requests/s.`
        : `The early trace selected ${names[r.selected]}. It delivered ${r.late[r.selected].toFixed(1)} on-time requests/s on the later trace, ${r.regret.toFixed(1)} below the best later rate.`,
    };
  }
  function render(data) {
    const fields = [...panel.querySelectorAll("select")];
    const selection = Object.fromEntries(
      fields.map((s) => [s.dataset.control, s.value]),
    );
    const view = comparison(data, selection);
    panel.querySelector(".case-unit").textContent = view.unit;
    panel.querySelector(".case-result").textContent = view.conclusion;
    panel.querySelector(".case-method").textContent = view.context;
    const scale = Math.max(...view.rows.map(([, x]) => x), 0.001);
    const bars = panel.querySelector(".case-bars");
    bars.replaceChildren(
      ...view.rows.map(([label, value]) => {
        const row = document.createElement("div");
        row.className = "case-row";
        const name = document.createElement("span");
        name.textContent = label;
        const track = document.createElement("span");
        track.className = "case-track";
        track.style.width = (value / scale) * 100 + "%";
        track.setAttribute("aria-hidden", "true");
        const number = document.createElement("b");
        number.textContent = value.toLocaleString("en-US", {
          minimumFractionDigits: view.digits,
          maximumFractionDigits: view.digits,
        });
        row.append(name, track, number);
        return row;
      }),
    );
  }
  fetch("deadlines.json")
    .then((response) => {
      if (!response.ok) throw Error("Comparison unavailable");
      return response.json();
    })
    .then((data) => {
      render(data);
      panel.addEventListener("change", () => render(data));
    })
    .catch(() => {
      panel.querySelector(".case-unit").textContent =
        "Open the source results to read this comparison.";
    });
})();
