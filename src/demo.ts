// Try it by hand: npm run demo
import { Consumer } from "./consumer.ts";
import { crashAt, SimulatedCrash } from "./crash.ts";
import { PartitionedLog, partitionFor } from "./log.ts";
import { dump, openSink, simulateRestart } from "./sink-db.ts";

const log = new PartitionedLog(2);
const payments = [
  { id: "p-1", account: "acme", amountCents: 1_500 },
  { id: "p-2", account: "globex", amountCents: 2_000 },
  { id: "p-3", account: "acme", amountCents: -500 },
  { id: "p-3", account: "acme", amountCents: -500 }, // a producer retry
  { id: "p-4", account: "globex", amountCents: 750 },
];
for (const p of payments) log.append(partitionFor(p.account, 2), p);

const db = openSink();
try {
  new Consumer({ log, db, group: "totals", batchSize: 2, hooks: crashAt("after-write", 2) }).run();
} catch (error) {
  if (!(error instanceof SimulatedCrash)) throw error;
  console.log(error.message);
}
console.log(new Consumer({ log, db: simulateRestart(db), group: "totals", batchSize: 2 }).run());
console.table(dump(db, "account_totals"));
console.table(dump(db, "consumer_offsets"));
