import { randomUUID } from "node:crypto";
import avro from "avsc";
import { Kafka, logLevel } from "kafkajs";
import { consumerPolicy, newConsumer } from "./consumers.js";
import { orderSchema } from "./contracts.js";
import { probeEvents } from "./scenarios.js";

export function kafkaClient() {
  return new Kafka({ clientId: "release-lab",
    brokers: (process.env.KAFKA_BROKERS || "127.0.0.1:9092").split(","),
    requestTimeout: 8000, retry: { retries: 1 }, logLevel: logLevel.NOTHING });
}

export async function replay(kafka, scenario, probe, repair) {
  const topic = "release-lab-" + randomUUID();
  const events = probeEvents(scenario, probe);
  const policies = consumerPolicy(scenario, repair);
  const writer = avro.Type.forSchema(scenario.schema ?? orderSchema);
  const reader = avro.Type.forSchema(orderSchema);
  const resolver = reader.createResolver(writer);
  const admin = kafka.admin();
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  const consumers = [];
  let created = false;

  try {
    await admin.connect();
    created = await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    const setup = await Promise.allSettled(Object.entries(policies).map(async ([name, policy]) => {
      const consumer = kafka.consumer({ groupId: topic + "-" + name,
        allowAutoTopicCreation: false, maxWaitTimeInMs: 500 });
      consumers.push(consumer);
      const observe = newConsumer(policy);
      const receipts = [];
      let complete;
      const observed = new Promise(resolve => { complete = resolve; });
      await consumer.connect();
      await consumer.subscribe({ topic, fromBeginning: true });
      await consumer.run({ autoCommit: false, eachMessage: async ({ message }) => {
        const event = reader.fromBuffer(message.value, resolver);
        const result = observe(event);
        receipts.push({ offset: message.offset, ...event, result });
        if (receipts.length === events.length) complete({ consumer: name, receipts });
      } });
      return { observed };
    }));
    const failure = setup.find(output => output.status === "rejected");
    if (failure) throw failure.reason;
    await producer.send({ topic, messages: events.map(event => ({
      key: event.order, value: writer.toBuffer(event)
    })) });
    return gradeProbe(probe, await withinDeadline(setup.map(output => output.value.observed)));
  } finally {
    await Promise.allSettled([producer.disconnect(), ...consumers.map(consumer => consumer.disconnect())]);
    try {
      if (created) await admin.deleteTopics({ topics: [topic] });
    } finally {
      await admin.disconnect();
    }
  }
}

async function withinDeadline(observations) {
  let timer;
  try {
    return await Promise.race([
      Promise.all(observations),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("Kafka replay did not reach both consumers in 12 seconds.")), 12000);
      })
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function gradeProbe(probe, outputs) {
  const expected = probe === "stale" ? 0 : 1;
  const checks = outputs.map(({ consumer, receipts }) => {
    const actual = receipts.filter(receipt => receipt.result === "created").length;
    return { consumer, expected, actual, pass: actual === expected, receipts };
  });
  return { probe, pass: checks.every(check => check.pass), checks };
}
