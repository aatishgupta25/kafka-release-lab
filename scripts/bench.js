import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { rehearse } from "../src/agent.js";
import { modelPlanner } from "../src/model.js";
import { kafkaClient } from "../src/replay.js";
import { scenarios } from "../src/scenarios.js";

const useModel = process.argv.includes("--model");
if (useModel && !process.env.OPENAI_API_KEY) {
  throw new Error("--model requires OPENAI_API_KEY");
}
const kafka = kafkaClient();
const runs = [];
const summary = { scenarios: scenarios.length, unsafe: 0, safe: 0, schemaCaught: 0,
  replayCaught: 0, falsePositives: 0, inconclusive: 0 };

for (const scenario of scenarios) {
  const trace = [];
  const plan = useModel ? modelPlanner(process.env.OPENAI_API_KEY) : undefined;
  const result = await rehearse(kafka, scenario, plan, event => trace.push(event));
  if (!useModel) {
    assert.equal(result.verdict, scenario.unsafe ? "block" : "pass", scenario.id);
    if (scenario.repair) {
      assert.equal(trace.find(event => event.kind === "verification")?.verified, true, scenario.id);
    }
  }
  summary[scenario.unsafe ? "unsafe" : "safe"]++;
  if (scenario.unsafe && !result.schema.pass) summary.schemaCaught++;
  if (scenario.unsafe && result.verdict === "block") summary.replayCaught++;
  if (!scenario.unsafe && result.verdict === "block") summary.falsePositives++;
  if (result.verdict === "inconclusive") summary.inconclusive++;
  runs.push({ id: scenario.id, title: scenario.title, description: scenario.description,
    unsafe: scenario.unsafe, trace, verdict: result.verdict });
  console.log(scenario.id, result.schema.pass ? "schema pass" : "schema block", result.verdict);
}

const report = { planner: useModel ? "OpenAI model" : "Rule-based planner",
  broker: process.env.KAFKA_LABEL || "Kafka broker", summary, runs };
if (process.argv.includes("--record")) {
  await writeFile(new URL("../public/runs.json", import.meta.url), JSON.stringify(report) + "\n");
}
console.log(JSON.stringify(summary, null, 2));
