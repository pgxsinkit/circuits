# 0006 — A TRUNCATE replayed after a crash re-retires the table's shapes

Status: resolved for shapes with proven seed coverage (2026-12-01)
Opened: 2026-08-22 · Area: `apps/engine/src/engine/drift.rs`, `apps/engine/src/engine/retirement.rs`, the catalog record
Reopen trigger: a stream with a proven post-truncation seed disappears on replay, or a stream
retains pre-truncation data after replay.

## Reproduction and repair

The native counts-recovery test now holds the restarted engine's logical replication connection
while allowing normal SQL and shape creation. Before the fix, the replacement count reported
one and the replacement row stream contained exactly the row inserted after the truncation.
Releasing replication retired both shapes and the count handle returned 404.

Retirement now checks the transaction against the completed seed for each dependent. A plain
shape can also recover its original seed from the existing catalog. Circuit counts use the
counts snapshot. A subquery checks the outer snapshot and each affected inner node because
another shape may already be using an older node. An in-flight create, a changes-only feed,
or a restored stream without the original proof still takes the conservative retirement path.
The counts circuit keeps its own restart check.

The fixed test truncates two tables in one statement. Old handles on both tables have retired
before the counts circuit restarts. The replacement row, count and sum streams survive replay
and incorporate the next insert. A second test preserves a fully reseeded subquery, rejects a
replacement that reused a stale shared inner node, and verifies the survivor's next membership
change. Both tests use PostgreSQL 19 and the native engine and log server.

Carried over on 2026-09-29 from issue #12 of `pgxsinkit/electric-circuits`, the repository the engine
came from. Checked against the code on that day: still true.

## The fact

A crash in the window between a `TRUNCATE`'s append to the change log and the slot acknowledgement of that commit (≤ 1 s, the status interval) re-delivers the TRUNCATE at the next boot, and the engine **re-retires** that table's shapes — including shapes created after the restart that already reflect the truncation.

## Consequence

One spurious resync of that table's shapes (their streams are closed then deleted; clients re-subscribe and get fresh snapshots). Correct, wasteful, and rare: it needs a crash inside a one-second window that contains a TRUNCATE.

## Fix direction

Retirement on TRUNCATE should only apply to shapes whose snapshot predates the TRUNCATE's position. That needs the shape's `SnapshotGate` (or its seed LSN) on the catalog record so the retirement can be fenced, or a sequencer round-trip during retirement. ADR-0005 notes the window.

## Not now because

Rare and self-correcting. Surfaced in the slice-2b review (`docs/notes/2026-08-21-upstream-issue-triage.md`, follow-ups).

## Executed observation during 0007 qualification (2026-10-04)

The first real-process counts-recovery test created a replacement aggregate immediately after
the post-TRUNCATE engine reported listening, before the triggering transaction replay finished.
Replay correctly logged that its boot seed already reflected the transaction and avoided another
exit, but retired the new aggregate; its subsequent graph placement assertion found no registered
shape. ADD COLUMN recovery and both fatal boot-refusal cases had passed in that same run.

At the time, the 0007 fixture waited for the triggering xid to reach the change log before
creating the replacement. That allowed it to qualify circuit restart and reseeding. The
observation used a deliberate counts-pipeline exit 75 followed by restart. The observed client
cost was an extra resync.
