# EngiTrail data challenge: Count every payment exactly once

A practice challenge from the [EngiTrail](https://engitrail.com) data track. Level: **Advanced**.
Interview type: **coding**.

## The problem

A payments team keeps a running total per merchant account, fed from a partitioned event log (like a
Kafka topic). Finance found the totals drifting away from the bank statements. Two bugs: the
consumer saved its position in the log _after_ writing the totals, in a separate step, so a crash in
between made it read and add the same payments again after a restart. And producers retry when they
don't hear back, so the log itself sometimes holds the same payment twice.

Build a consumer that keeps the totals exact through crashes and retries. The log is in memory
(`src/log.ts`) and the totals live in SQLite (`src/sink-db.ts`, Node's built-in `node:sqlite`).

| File              | What you build                                                                  |
| ----------------- | ------------------------------------------------------------------------------- |
| `src/offsets.ts`  | `readOffset` and `saveOffset`: the consumer's committed position per partition. |
| `src/apply.ts`    | `applyPayment(db, record)`: add one payment, once per event id.                 |
| `src/consumer.ts` | `Consumer`: `consumeBatch(partition)` and `run()`, one transaction per batch.   |

`src/crash.ts` injects crashes, and `npm run demo` runs a crash and a restart on a sample log.

### What "exactly once" means here

The log delivers **at least once**: after a crash the consumer reads some records again, and the
producer can append the same payment twice. Nothing can stop a record being _read_ twice. What we
can make exact is the **effect**: every payment id changes the totals once and only once, however
many times it's read or appended, and whatever moment the consumer crashes. That's
**effectively-once output**, and it rests on two things:

1. **The offset is committed in the same database transaction as the writes.** Either both the
   totals and the new position are saved, or neither is. After a restart the consumer carries on from
   exactly where the last commit left it.
2. **De-duplication by event id.** `processed_events` remembers every id applied. A payment whose id
   is there already changes nothing (the first one wins, even if a later copy has different
   fields). This covers the producer's retries, including copies in other partitions.

It holds only for this sink. Anything outside the transaction (sending an email, calling another
service) would still happen at least once.

### The tables

- `account_totals (account, total_cents, payments)`: per account, the sum of `amountCents` (integer
  cents; refunds are negative) and the number of payments.
- `processed_events (event_id, partition, offset)`: one row per applied id, with where it was first
  read.
- `consumer_offsets (consumer_group, partition, next_offset)`: the **next** offset to read. No row
  means 0. It never moves back: `saveOffset` throws a `RangeError` for a smaller one. Each group has
  its own offsets.

### One batch: `consumeBatch(partition)`

1. Read the committed offset from the database (never from memory: a new `Consumer` must carry on
   from the database) and read up to `batchSize` records from there (default 50). If there are none,
   stop: return `read: 0`, with no transaction and no hooks.
2. Call `hooks.at("before-write", info)`. `info.batch` counts this consumer's non-empty batches from 1.
3. `BEGIN`. Apply each record with `applyPayment`, then `saveOffset` with the last record's offset
   plus one. Call `hooks.at("after-write", info)`, then `COMMIT`.
4. If anything throws inside the transaction (a hook, a bad payment, the database), roll it back and
   throw the error again: nothing of the batch is kept, and the offset stays where it was.
5. Call `hooks.at("after-commit", info)`, then return
   `{ partition, read, applied, duplicates, nextOffset }`.

A crash is a hook that throws. After one, the test calls `simulateRestart(db)` (it drops any
uncommitted transaction, as a dying process would) and starts a new `Consumer` on the same database.

`applyPayment` returns `"applied"` or `"duplicate"`, and throws a `RangeError` without writing anything
if `amountCents` isn't a safe integer. A bad payment stops the consumer at that batch until someone
fixes it. Neither `applyPayment` nor `saveOffset` begins or commits a transaction itself.

### `run()`

Round after round, consume one batch from each partition in order (0, 1, 2, ...), until a whole round
reads nothing. Return `{ batches, read, applied, duplicates }` (`batches` counts non-empty ones). A
second `run()` with nothing new returns all zeros.

## Constraints

- Work in `src/offsets.ts`, `src/apply.ts` and `src/consumer.ts`. Don't change `src/log.ts`,
  `src/sink-db.ts`, `src/crash.ts`, `src/types.ts`, the schema or the exported names and types.
- Keep the committed position in the database only, and commit it in the same transaction as the
  batch's writes.
- No real clock, timers or randomness.
- Use plain TypeScript and Node's built-in `node:sqlite`: no extra packages.
- Don't write answers in for particular values: EngiTrail checks the rules with other logs.

## Done means

- Every payment id is counted once, including retries in the same batch, across batches and across
  partitions.
- At `after-write` the writes and the new offset are in one open transaction; a crash at any of the
  three points, followed by a restart, ends with exact totals and offsets.
- A failure inside a batch (a bad payment, a database error) keeps nothing of that batch and leaves
  the offset where it was; earlier batches stay.
- A new consumer carries on from the committed offsets without reading committed records again.
- The starter tests and the template's own tests pass, and `npm run typecheck` is clean.

## Getting started

New to this? You need [Node.js](https://nodejs.org) 22.18 or newer. Then:

```sh
npm ci
npm test            # the starter tests fail until you build the consumer
npm run typecheck
npm run demo        # a crash, a restart and the totals
```

1. On GitHub, click **Use this template** to make your own copy of this repository.
2. In EngiTrail, open the challenge and connect your copy.
3. Plan your approach on the challenge's Plan board, then build it on the branch EngiTrail
   creates and open a pull request.

When you submit, EngiTrail runs these tests plus extra checks of the same rules on the commit you
submit. Their code isn't shown, so build to the rules above rather than to the tests.
