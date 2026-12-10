# Release Lab

Release Lab rehearses Kafka releases in an isolated broker. It checks Avro
reader/writer compatibility, lets a tool-calling agent choose what to replay,
and compares observed side effects with expectations. Proposed repairs run in
the sandbox. The original release verdict stays blocked.

[Public workbench](https://kafka-release-lab.vercel.app/)

## Run it locally

Requires Node.js 22 or newer and Docker Compose with support for `--wait`.

```sh
npm ci
docker compose up -d --wait
npm run bench -- --record
npm start
```

Open http://127.0.0.1:3000 to run a fresh Kafka rehearsal. With
`OPENAI_API_KEY` set, the local server uses an OpenAI model. `OPENAI_MODEL`
optionally overrides `gpt-4.1-mini`. The rule-based planner runs the same
tools when no key is set. For a separate sandbox broker, set `KAFKA_BROKERS`.

```sh
npm test
npm run bench
npm run bench -- --model
docker compose down
```

## What gets tested

Each replay writes Avro events to a fresh topic. Fulfillment and receipt
consumers run in independent Kafka consumer groups. They report Kafka offsets
and observed side effects, which a deterministic grader compares with the
fixture's expectations.

The agent can inspect consumer code and policies, select a replay, and suggest
a predefined repair. Every run also includes a single-event smoke test.
Missing evidence and broker errors cannot produce a passing verdict.

The eight synthetic fixtures cover a payment status rename, repeated event
IDs, reissued order IDs, stale delivery, a disabled receipt rule, an additive
field, a safe retry, and an incompatible field type. The schema-only baseline
uses Avro resolution to test whether the existing reader accepts the proposed
writer schema.

## Recorded results

| Planner or check | Unsafe changes caught | Safe changes flagged |
| --- | ---: | ---: |
| Avro compatibility | 1/6 | 0/2 |
| Replay with rule-based planner | 6/6 | 0/2 |
| Replay with Qwen2.5-1.5B-Instruct | 5/6 | 0/2 |

The public workbench shows the recorded Qwen runs on Apache Kafka 4.1.2. The
model chose replay cases and repairs through a constrained adapter. It missed
the stale-delivery fixture after selecting a reissue probe. Run the local
server to generate fresh evidence.
