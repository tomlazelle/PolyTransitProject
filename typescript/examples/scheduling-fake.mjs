// Scheduling with the in-memory provider (PT-630): the whole API and every outcome, with no broker, registry or database. Requires `npm run build`.
//   node examples/scheduling-fake.mjs
// Swap FakeScheduleProvider for a real provider (the HTTP scheduling gateway, PT-631..633) and the application code below does not change.
import { FakeScheduleProvider, Scheduler } from "../dist/index.js";

const schema = { type: "object", required: ["orderId"], properties: { orderId: { type: "string" } }, additionalProperties: false };
const provider = new FakeScheduleProvider();
const scheduler = new Scheduler({ provider, schemas: { "orders.order-cancelled:1.0": schema } }); // real apps: registryUrl: "http://registry:5050"
scheduler.events("orders.order-cancelled:1.0");
await scheduler.start();

const due = new Date(Date.now() + 30 * 60_000); // a Date is an absolute instant: there is no "local time" to get wrong
const first = await scheduler.scheduleEvent("orders.order-cancelled", { orderId: "o-1" }, due, { idempotencyKey: "cancel-o-1" });
const again = await scheduler.scheduleEvent("orders.order-cancelled", { orderId: "o-1" }, due, { idempotencyKey: "cancel-o-1" });
console.log("create:", first.outcome, "| retry with the same key:", again.outcome, "| same schedule:", first.id === again.id);

const moved = await scheduler.reschedule(first.id, new Date(due.getTime() + 5 * 60_000));
console.log("reschedule:", moved.outcome, moved.dueAtUtc?.toISOString());

provider.beginDispatch(first.id); // what a backend worker does when the time comes
console.log("cancel while dispatching:", await scheduler.cancel(first.id)); // tooLate: it may already be delivered
provider.completeDispatch(first.id);
console.log("status:", (await scheduler.getStatus(first.id))?.status); // dispatched = the broker confirmed the publish
await scheduler.close();
