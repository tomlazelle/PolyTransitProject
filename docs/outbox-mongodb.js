// PolyTransit outbox for MongoDB (docs/outbox.md, ADR 014). Run with mongosh against the database that holds your business collections:
//   mongosh "mongodb://host/?replicaSet=rs0" --file docs/outbox-mongodb.js --eval 'var dbName = "orders"'
// Multi-document transactions require a replica set or a sharded cluster. Idempotent. Pass createSchema: false to UseMongoDb when you run this yourself.
// ALL times are UTC and leases, retries and retention use the server clock ($$NOW).
//
// polytransit_outbox: one document per message, _id = the envelope messageId (string); owner = the logical outbox scope; state = pending | sent | failed;
//   orderingKey/keySeq/isHead: per-key order (isHead marks the only row of a key a dispatcher may claim); leaseUntil/claimToken = the claim.
// polytransit_outbox_keys: one small state document per (scope, ordering key): pending (non-sent rows) and last (key sequence). Writers of a key conflict on it.
const target = db.getSiblingDB(typeof dbName === "undefined" ? db.getName() : dbName);
["polytransit_outbox", "polytransit_outbox_keys"].forEach(name => {
  if (!target.getCollectionNames().includes(name)) target.createCollection(name);
});
target.polytransit_outbox.createIndex({ owner: 1, state: 1, createdAt: 1, _id: 1 }, { name: "polytransit_outbox_due_idx" });
target.polytransit_outbox.createIndex({ owner: 1, orderingKey: 1, keySeq: 1 }, { name: "polytransit_outbox_key_idx", partialFilterExpression: { orderingKey: { $type: "string" } } });
target.polytransit_outbox.createIndex({ owner: 1, state: 1, sentAt: 1 }, { name: "polytransit_outbox_sent_idx" });
