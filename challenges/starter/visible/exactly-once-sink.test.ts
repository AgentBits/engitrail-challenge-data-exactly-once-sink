import { expect, it } from "vitest";
import { Consumer } from "../../../src/consumer";
import { crashAt, SimulatedCrash } from "../../../src/crash";
import { PartitionedLog } from "../../../src/log";
import { dump, openSink, simulateRestart } from "../../../src/sink-db";

function sampleLog() {
  const log = new PartitionedLog(2);
  log.append(0, { id: "p-1", account: "acme", amountCents: 1_500 });
  log.append(0, { id: "p-2", account: "acme", amountCents: -500 });
  log.append(0, { id: "p-2", account: "acme", amountCents: -500 }); // a producer retry
  log.append(1, { id: "p-3", account: "globex", amountCents: 2_000 });
  return log;
}

it("consumes every partition, counts a retried payment once and commits the offsets", () => {
  const db = openSink();
  const stats = new Consumer({ log: sampleLog(), db, group: "totals" }).run();
  expect(stats).toEqual({ batches: 2, read: 4, applied: 3, duplicates: 1 });
  expect(dump(db, "account_totals")).toEqual([
    { account: "acme", total_cents: 1_000, payments: 2 },
    { account: "globex", total_cents: 2_000, payments: 1 },
  ]);
  expect(dump(db, "consumer_offsets")).toEqual([
    { consumer_group: "totals", partition: 0, next_offset: 3 },
    { consumer_group: "totals", partition: 1, next_offset: 1 },
  ]);
});

it("a crash after the write but before the commit loses nothing and counts nothing twice", () => {
  const log = sampleLog();
  const db = openSink();
  const crashing = new Consumer({ log, db, group: "totals", hooks: crashAt("after-write", 1) });
  expect(() => crashing.run()).toThrow(SimulatedCrash);
  simulateRestart(db);
  expect(dump(db, "account_totals")).toEqual([]);
  new Consumer({ log, db, group: "totals" }).run();
  expect(dump(db, "account_totals").map((r) => r.total_cents)).toEqual([1_000, 2_000]);
});

it("a crash after the commit doesn't read the batch again", () => {
  const log = sampleLog();
  const db = openSink();
  const crashing = new Consumer({ log, db, group: "totals", hooks: crashAt("after-commit", 1) });
  expect(() => crashing.run()).toThrow(SimulatedCrash);
  const stats = new Consumer({ log, db: simulateRestart(db), group: "totals" }).run();
  expect(stats).toEqual({ batches: 1, read: 1, applied: 1, duplicates: 0 });
});
