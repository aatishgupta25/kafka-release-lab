export const subscribers = {
  fulfillment: "Creates fulfillment for paid orders, once per event ID and order ID; drops stale sequences.",
  receipts: "Queues a receipt for a paid order, at most once per order, and drops stale sequences."
};

export const repairs = {
  "accept-settled": "Accept both paid and settled as successful payments.",
  "restore-dedup": "Require unique event IDs and unique order IDs before fulfillment.",
  "restore-ordering": "Reject records older than the largest sequence observed for the order.",
  "restore-receipt": "Restore receipt delivery for successful payments."
};

export function consumerPolicy(scenario, repair) {
  const variant = repair && repair === scenario.repair ? null : scenario.variant;
  const statuses = repair === "accept-settled" ? ["paid", "settled"] : ["paid"];
  return {
    fulfillment: {
      statuses, deduplication: variant === "skip-event-dedup" ? "none" :
        variant === "skip-order-dedup" ? "event" : "event-and-order",
      rejectStale: variant !== "allow-stale"
    },
    receipts: {
      statuses: variant === "mute-receipt" ? [] : statuses,
      deduplication: "event-and-order", rejectStale: true
    }
  };
}

export function newConsumer(policy) {
  const orderIds = new Set();
  const eventIds = new Set();
  const maxSequence = new Map();

  return function consume(event) {
    const previous = maxSequence.get(event.order) ?? -1;
    maxSequence.set(event.order, Math.max(previous, event.sequence));
    if (policy.rejectStale && event.sequence < previous) return "ignored stale sequence";
    if (!policy.statuses.includes(event.status)) return "ignored status";
    if (policy.deduplication !== "none" && eventIds.has(event.id)) return "ignored duplicate event";
    if (policy.deduplication === "event-and-order" && orderIds.has(event.order)) {
      return "ignored duplicate order";
    }
    eventIds.add(event.id);
    orderIds.add(event.order);
    return "created";
  };
}
