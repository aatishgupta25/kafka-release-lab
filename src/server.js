import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { rehearse } from "./agent.js";
import { modelPlanner } from "./model.js";
import { kafkaClient } from "./replay.js";
import { scenarios } from "./scenarios.js";

const assets = {
  "/": ["index.html", "text/html; charset=utf-8"],
  "/app.js": ["app.js", "text/javascript; charset=utf-8"],
  "/trace.js": ["trace.js", "text/javascript; charset=utf-8"],
  "/style.css": ["style.css", "text/css; charset=utf-8"],
  "/runs.json": ["runs.json", "application/json"]
};
const kafka = kafkaClient();
const key = process.env.OPENAI_API_KEY;
let activeRuns = 0;

createServer(async (request, response) => {
  const path = new URL(request.url, "http://localhost").pathname;
  if (request.method === "GET" && path === "/api/runtime") {
    return response.writeHead(200, { "content-type": "application/json" })
      .end(JSON.stringify({ planner: key ? "OpenAI model" : "Rule-based planner" }));
  }
  if (request.method === "POST" && path.startsWith("/api/rehearse/")) {
    const scenario = scenarios.find(item => item.id === path.slice("/api/rehearse/".length));
    if (!scenario) return response.writeHead(404).end("Unknown scenario");
    if (activeRuns >= 2) return response.writeHead(429).end("Two runs are already active. Try again shortly.");
    activeRuns++;
    response.writeHead(200, { "content-type": "application/x-ndjson", "cache-control": "no-store" });
    const send = event => { if (!response.destroyed) response.write(JSON.stringify(event) + "\n"); };
    try {
      const result = await rehearse(kafka, scenario, key ? modelPlanner(key) : undefined, send);
      send({ kind: "result", ...result });
    } catch (error) {
      send({ kind: "error", detail: error.message });
    } finally {
      activeRuns--;
      response.end();
    }
    return;
  }
  if (request.method !== "GET" || !Object.hasOwn(assets, path)) {
    return response.writeHead(404).end("Not found");
  }
  try {
    const [name, contentType] = assets[path];
    const content = await readFile(new URL("../public/" + name, import.meta.url));
    return response.writeHead(200, { "content-type": contentType }).end(content);
  } catch {
    return response.writeHead(404).end("Asset unavailable");
  }
}).listen(Number(process.env.PORT || 3000), process.env.HOST || "127.0.0.1", () => {
  console.log("Release Lab listening on port " + (process.env.PORT || 3000));
});
