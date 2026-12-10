// Applying one payment to the sink, at most once per event id.
import type { DatabaseSync } from "node:sqlite";
import type { LogRecord } from "./types.ts";

export type Applied = "applied" | "duplicate";

/**
 * Adds the payment to its account's total, unless its event id was processed before: then it
 * changes nothing and returns "duplicate". Throws a RangeError (writing nothing) if amountCents
 * isn't a safe integer. Doesn't begin or commit a transaction itself.
 */
export function applyPayment(db: DatabaseSync, record: LogRecord): Applied {
  throw new Error("applyPayment isn't built yet");
}
