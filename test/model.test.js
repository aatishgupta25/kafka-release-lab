import { test } from "node:test";
import assert from "node:assert/strict";
import { modelPlanner } from "../src/model.js";

test("model planner sends the prior observation with its tool call ID", async context => {
  const mock = context.mock.method(globalThis, "fetch", async (_url, options) => {
    const input = JSON.parse(options.body);
    const prior = input.messages.at(-1);
    const name = prior.role === "tool" ? "replay" : "inspect";
    assert.deepEqual(input.tools.map(tool => tool.function.name), [name]);
    if (name === "replay") {
      assert.equal(prior.tool_call_id, "inspection");
      assert.deepEqual(JSON.parse(prior.content), { status: "settled", probes: { single: "one event" } });
    }
    const args = name === "replay" ? { probe: "single" } : {};
    return Response.json({ choices: [{ message: { tool_calls: [
      { id: name === "inspect" ? "inspection" : "replay", type: "function",
        function: { name, arguments: JSON.stringify(args) } }
    ] } }] });
  });
  const plan = modelPlanner("test-key", "test-model");
  const first = await plan();
  assert.equal(first.name, "inspect");
  const second = await plan({ id: first.id, result: { status: "settled", probes: { single: "one event" } } });
  assert.deepEqual(second, { id: "replay", name: "replay", args: { probe: "single" } });
  assert.equal(mock.mock.callCount(), 2);
});
