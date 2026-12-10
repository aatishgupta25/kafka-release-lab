import { test } from "node:test";
import assert from "node:assert/strict";
import { rehearse } from "../src/agent.js";
import { checkSchema, orderSchema } from "../src/contracts.js";
import { scenarios } from "../src/scenarios.js";

test("schema-only check permits a semantic rename and blocks a type change", () => {
  assert.equal(checkSchema(orderSchema).pass, true);
  const scenario = scenarios.find(item => item.id === "schema-type");
  assert.equal(checkSchema(scenario.schema).pass, false);
});

test("an incompatible schema blocks the release without running Kafka or the planner", async () => {
  const scenario = scenarios.find(item => item.id === "schema-type");
  const result = await rehearse(null, scenario, () => {
    assert.fail("Planner should not be called after a schema failure.");
  });
  assert.equal(result.verdict, "block");
  assert.deepEqual(result.replays, []);
});

test("the planner cannot pass a release without providing replay evidence", async () => {
  const result = await rehearse(null, scenarios[0], async () => ({
    name: "report", args: { explanation: "Looks fine.", repair: "none" }
  }));
  assert.equal(result.verdict, "inconclusive");
});
