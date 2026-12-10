import { element, traceEntry } from "./trace.js";

const select = id => document.getElementById(id);
const runButton = select("run");
const trace = select("trace");
const verdict = select("verdict");
function status(message, modifier = "") {
  verdict.className = "result " + modifier;
  verdict.textContent = message;
}

function observe(event) {
  if (event.kind === "error") throw new Error(event.detail);
  if (event.kind === "result") {
    const label = { block: "Release blocked", pass: "Selected checks passed", inconclusive: "Run inconclusive" };
    status(label[event.verdict], event.verdict === "pass" ? "ok" : "warn");
    if (event.explanation) trace.append(element("li", event.explanation));
    return;
  }
  const entry = traceEntry(event);
  if (entry) trace.append(entry);
}

async function liveRun(id) {
  const response = await fetch("./api/rehearse/" + id, { method: "POST" });
  if (!response.ok) throw new Error(await response.text());
  let pending = "";
  let completed = false;
  const stream = response.body.pipeThrough(new TextDecoderStream());
  for await (const chunk of stream) {
    const lines = (pending + chunk).split("\n");
    pending = lines.pop();
    for (const line of lines) {
      if (!line) continue;
      const event = JSON.parse(line);
      observe(event);
      if (event.kind === "result") completed = true;
    }
  }
  if (!completed) throw new Error("The replay ended before a result was received.");
}

async function main() {
  const report = await fetch("./runs.json").then(response => response.json());
  const runtime = await fetch("./api/runtime").then(response =>
    response.ok && response.headers.get("content-type")?.includes("application/json")
      ? response.json() : null
  ).catch(() => null);
  select("mode").textContent = runtime ? "Live · " + runtime.planner : "Recorded Kafka runs";
  select("benchmark-mode").textContent = report.broker + " · " + report.planner + " · " +
    report.summary.scenarios + " release scenarios";
  for (const [label, value] of [
    ["Schema-only catches", report.summary.schemaCaught + "/" + report.summary.unsafe],
    ["Replay catches", report.summary.replayCaught + "/" + report.summary.unsafe],
    ["False positives", report.summary.falsePositives + "/" + report.summary.safe]
  ]) {
    const stat = element("div", "", "stat");
    stat.append(element("strong", value), element("span", label));
    select("stats").append(stat);
  }

  let selected = report.runs[0];
  const buttons = report.runs.map(scenario => {
    const button = element("button", scenario.title, "scenario");
    button.dataset.id = scenario.id;
    button.addEventListener("click", () => activate(scenario));
    select("scenarios").append(button);
    return button;
  });
  function activate(scenario) {
    selected = scenario;
    for (const button of buttons) button.setAttribute("aria-pressed", button.dataset.id === scenario.id);
    select("scenario-title").textContent = scenario.title;
    select("description").textContent = scenario.description;
    trace.replaceChildren();
    status(runtime ? "Ready for a live rehearsal." : "Ready to inspect a recorded rehearsal.");
  }
  activate(selected);
  runButton.disabled = false;
  runButton.addEventListener("click", async () => {
    runButton.disabled = true;
    for (const button of buttons) button.disabled = true;
    trace.replaceChildren();
    status("Rehearsing the release…");
    try {
      if (runtime) await liveRun(selected.id);
      else {
        for (const event of selected.trace) observe(event);
        if (selected.unsafe && selected.verdict === "pass") status("Missed a seeded regression", "warn");
        else observe({ kind: "result", verdict: selected.verdict });
      }
    } catch (error) {
      status(error.message, "warn");
    } finally {
      runButton.disabled = false;
      for (const button of buttons) button.disabled = false;
    }
  });
}
main().catch(() => status("Benchmark data could not be loaded.", "warn"));
