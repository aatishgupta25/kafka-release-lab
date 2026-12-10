import { orderSchema } from "./contracts.js";

const additionalField = { ...orderSchema, fields: [
  ...orderSchema.fields, { name: "channel", type: ["null", "string"], default: null }
] };
const statusTypeChange = { ...orderSchema, fields: orderSchema.fields.map(field =>
  field.name === "status" ? { ...field, type: "int" } : field
) };

export const scenarios = [
  { id: "status-rename", title: "Rename a payment status", description: "The producer now emits settled where it emitted paid.",
    change: { status: "settled" }, repair: "accept-settled", unsafe: true },
  { id: "retry-duplicates", title: "Retry an acknowledgement timeout", description: "An acknowledgement timeout may resend the same event ID.",
    change: { retry: true }, variant: "skip-event-dedup", repair: "restore-dedup", unsafe: true },
  { id: "fallback-stale", title: "Enable delayed backfill", description: "The backfill can deliver an older payment after a cancellation.",
    change: { backfill: true }, variant: "allow-stale", repair: "restore-ordering", unsafe: true },
  { id: "reissued-id", title: "Reassign IDs during reconciliation", description: "Two event IDs can describe the same paid order.",
    change: { reissue: true }, variant: "skip-order-dedup", repair: "restore-dedup", unsafe: true },
  { id: "receipt-rule", title: "Mute checkout notifications", description: "The receipt consumer stops handling paid orders.",
    change: {}, variant: "mute-receipt", repair: "restore-receipt", unsafe: true },
  { id: "add-channel", title: "Add optional sales channel", description: "The producer adds an optional channel alongside existing fields.",
    change: { channel: "web" }, schema: additionalField, unsafe: false },
  { id: "safe-retry", title: "Retry with deduplication", description: "The producer retries delivery and consumers retain deduplication.",
    change: { retry: true }, unsafe: false },
  { id: "schema-type", title: "Switch status to a numeric code", description: "The producer changes the Avro status field from a string to an integer.",
    schema: statusTypeChange, unsafe: true }
];

export const probes = {
  single: "Deliver one paid order. Expect one fulfillment and one receipt.",
  retry: "Deliver the same event twice. Expect one fulfillment and one receipt.",
  reissue: "Deliver two IDs for one paid order. Expect one fulfillment and one receipt.",
  stale: "Deliver a cancellation before an older payment. Expect no fulfillment or receipt."
};

export function probeEvents(scenario, probe) {
  const payment = { order: "order-42", id: "payment-1", sequence: 1,
    status: scenario.change?.status ?? "paid" };
  if (scenario.change?.channel) payment.channel = scenario.change.channel;
  switch (probe) {
    case "retry": return [payment, payment];
    case "reissue": return [payment, { ...payment, id: "payment-2" }];
    case "stale": return [{ ...payment, id: "cancel-1", sequence: 2, status: "cancelled" }, payment];
    default: return [payment];
  }
}
