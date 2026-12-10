import { checkSchema, orderSchema } from "./contracts.js";
import { consumerPolicy, newConsumer, repairs, subscribers } from "./consumers.js";
import { probes } from "./scenarios.js";
import { replay } from "./replay.js";

export function builtInPlanner() {
  let inspection;
  let lastReplay;
  return async function plan(previous) {
    if (!previous) return { name: "inspect", args: {} };
    if (!inspection) {
      inspection = previous.result;
      const { retry, reissue, backfill } = inspection.change;
      const probe = retry ? "retry" : reissue ? "reissue" : backfill ? "stale" : "single";
      return { name: "replay", args: { probe } };
    }
    lastReplay = previous.result;
    const failure = [...lastReplay.checks, ...lastReplay.smoke.checks].find(check => !check.pass);
    let repair = "none";
    if (failure) {
      if (inspection.change.status === "settled") repair = "accept-settled";
      else if (lastReplay.probe === "stale") repair = "restore-ordering";
      else if (["retry", "reissue"].includes(lastReplay.probe)) repair = "restore-dedup";
      else if (failure.consumer === "receipts") repair = "restore-receipt";
    }
    return { name: "report", args: { repair, explanation: failure
      ? failure.consumer + " had " + failure.actual + " side effects; expected " + failure.expected + "."
      : "The selected replay passed for both subscribers." } };
  };
}

export async function rehearse(kafka, scenario, planner = builtInPlanner(), emit = () => {}) {
  const schema = checkSchema(scenario.schema ?? orderSchema);
  emit({ kind: "schema", ...schema });
  if (!schema.pass) return { verdict: "block", schema, replays: [] };

  const replays = new Map();
  let previous;
  let inspected = false;
  for (let step = 0; step < 8; step++) {
    const tool = await planner(previous);
    if (tool.name === "inspect") {
      inspected = true;
      previous = { id: tool.id, result: {
        description: scenario.description, change: scenario.change, subscribers,
        policy: consumerPolicy(scenario), consumerSource: newConsumer.toString(), probes
      } };
      emit({ kind: "inspect", ...previous.result });
    } else if (tool.name === "replay" && inspected && Object.hasOwn(probes, tool.args.probe)) {
      const selected = tool.args.probe;
      for (const probe of new Set(["single", selected])) {
        if (replays.has(probe)) continue;
        const result = await replay(kafka, scenario, probe);
        replays.set(probe, result);
        emit({ kind: "replay", ...result });
      }
      previous = { id: tool.id, result: {
        ...replays.get(selected), smoke: replays.get("single")
      } };
    } else if (tool.name === "report" && replays.size > 0) {
      const evidence = [...replays.values()];
      const blocked = evidence.some(result => !result.pass);
      const repair = blocked && Object.hasOwn(repairs, tool.args.repair) ? tool.args.repair : null;
      if (repair) {
        emit({ kind: "proposal", repair, detail: repairs[repair] });
        const results = [];
        for (const probe of replays.keys()) results.push(await replay(kafka, scenario, probe, repair));
        const verified = results.every(result => result.pass);
        emit({ kind: "verification", repair, results, verified });
      }
      return { verdict: blocked ? "block" : "pass", schema, replays: evidence,
        explanation: String(tool.args.explanation ?? "").slice(0, 500) };
    } else {
      previous = { id: tool.id, result: { error: "Inspect the release and run a valid replay before reporting." } };
    }
  }
  return { verdict: "inconclusive", schema, replays: [...replays.values()] };
}
