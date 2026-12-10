import { expect, it } from "vitest";
import { crashAt, SimulatedCrash } from "../src/crash";
import { PartitionedLog, partitionFor } from "../src/log";
import { dump, openSink, simulateRestart } from "../src/sink-db";

it("the log keeps offsets per partition and reads from an offset", () => {
  const log = new PartitionedLog(2);
  expect(log.append(0, { id: "a", account: "x", amountCents: 1 })).toBe(0);
  expect(log.append(0, { id: "b", account: "x", amountCents: 2 })).toBe(1);
  expect(log.append(1, { id: "c", account: "y", amountCents: 3 })).toBe(0);
  expect(log.read(0, 1, 10).map((r) => [r.offset, r.event.id])).toEqual([[1, "b"]]);
  expect(log.endOffset(0)).toBe(2);
  expect(() => log.read(2, 0, 1)).toThrow(RangeError);
  expect(partitionFor("acme", 4)).toBe(partitionFor("acme", 4));
});

it("the sink starts empty and a restart drops uncommitted work", () => {
  const db = openSink();
  for (const t of ["account_totals", "processed_events", "consumer_offsets"])
    expect(dump(db, t)).toEqual([]);
  db.exec("BEGIN");
  db.exec("INSERT INTO account_totals VALUES ('x', 5, 1)");
  simulateRestart(db);
  expect(dump(db, "account_totals")).toEqual([]);
  const hooks = crashAt("after-write", 2);
  expect(() => hooks.at("after-write", { partition: 0, batch: 2, records: [] })).toThrow(
    SimulatedCrash,
  );
  expect(() => hooks.at("after-write", { partition: 0, batch: 1, records: [] })).not.toThrow();
});
