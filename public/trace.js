export function element(tag, value, className) {
  const node = document.createElement(tag);
  node.textContent = value;
  if (className) node.className = className;
  return node;
}

export function traceEntry(event) {
  let title;
  let detail;
  let evidence;
  switch (event.kind) {
    case "schema":
      title = event.pass ? "Schema compatible" : "Schema incompatible";
      detail = event.detail;
      break;
    case "inspect":
      title = "Inspected downstream subscribers";
      detail = Object.keys(event.subscribers).join(" and ");
      evidence = { policy: event.policy, source: event.consumerSource };
      break;
    case "replay":
      title = "Kafka replay · " + event.probe;
      detail = event.checks.map(check =>
        check.consumer + " " + check.actual + " observed / " + check.expected + " expected"
      ).join(" · ");
      evidence = event.checks;
      break;
    case "proposal":
      title = "Proposed repair";
      detail = event.detail;
      break;
    case "verification":
      title = event.verified ? "Repair verified on Kafka" : "Repair failed verification";
      detail = event.results.length + " replay case(s) after the policy change.";
      evidence = event.results;
      break;
    default: return null;
  }
  const entry = element("li", "");
  entry.append(element("h3", title), element("p", detail));
  if (evidence) {
    const details = element("details", "");
    details.append(element("summary", "Inspect evidence"), element("pre", JSON.stringify(evidence, null, 2)));
    entry.append(details);
  }
  return entry;
}
