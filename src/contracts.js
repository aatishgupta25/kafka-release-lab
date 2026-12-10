import avro from "avsc";

export const orderSchema = {
  type: "record", name: "OrderEvent",
  fields: [
    { name: "id", type: "string" },
    { name: "order", type: "string" },
    { name: "status", type: "string" },
    { name: "sequence", type: "int" }
  ]
};

export function checkSchema(candidate) {
  try {
    const reader = avro.Type.forSchema(orderSchema);
    reader.createResolver(avro.Type.forSchema(candidate));
    return { pass: true, detail: "The existing Avro reader accepts the proposed writer schema." };
  } catch (error) {
    return { pass: false, detail: error.message };
  }
}
