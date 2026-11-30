# 0005 — The reconciler does not pick up new or re-created tables without a restart

Status: resolved (2026-11-30)

Opened: 2026-08-22 · Area: table discovery, schema reconciliation and logical replication.
Carried over from issue #11 of `pgxsinkit/electric-circuits`.

## What reproduced

The engine resolved wildcard table selectors at boot. Operators restarted it to pick up a newly created matching table. This could duplicate a change on a previously healthy shape. In the PostgreSQL 19 conformance test, one transaction inserted into a new table and then inserted keys 1 and 2 into the tracked table. The first change-log append landed, then the engine stopped. On restart the wildcard included the new table. The existing shape stream delivered keys **1, 1, 2**. Filtering before assigning sequence numbers had given key 1 a different identity on replay.

A separate test dropped a tracked table, re-created it with identical columns, primary key and `REPLICA IDENTITY FULL`, and wrote to the replacement. The old shape stayed registered. Comparing schemas alone could not distinguish the two physical relations.

A third test held a committed writer in PostgreSQL's synchronous-replication wait. The old engine
acknowledged past the write to an untracked table, leaving no row in the change log. Wildcard
discovery on restart admitted the table while the write was still invisible to a backfill. After
the writer became visible and a second row was inserted, the new shape contained only row 2.

## Resolution

- Ingest assigns sequence numbers to the source publication's row messages before filtering for tracked tables. A complete transaction in the durable change log supplies a restart boundary even when PostgreSQL crash recovery moves its slot backwards. The publication must continue to emit the same source DML for a replay.
- When adopting an existing slot, boot settles writers on newly selected and physically replaced tables before seeding counts or restoring shapes. The catalog records which relations the previous decoder tracked. An unchanged ordinary table can restart while a writer still holds it open. A fresh logical slot has its own consistency point.
- Table fingerprints include the relation OID. The decoder and sequencer can distinguish queued changes for a retired relation from changes for its same-name replacement. Affected shapes retire and resync. Unrelated shapes keep their streams.
- After a migration, `POST /tables/reload` discovers eligible tables under the configured selectors. `GET /tables` shows the admitted set. The engine fences new admissions against concurrent writes and persists the boundary. The existing reconciler continues to monitor tracked schemas. See the [deployment guide](../deployment-postgres.md) for the operating procedure and limits.

Deploy this format with fresh Circuits storage. Each PostgreSQL replication epoch supplies a unique identity for the shape streams it creates. A returning pgxsinkit client receives a different handle after a rebuild and re-snapshots the affected shape.

## Verification

`packages/conformance/src/conformance-mixed-table-replay.test.ts` checks the exact shape envelopes after both a partial append and a complete delivery. The second case runs a durable PostgreSQL cluster through crash recovery, observes the confirmed slot position rewind past the delivered commit, and checks that the next insert still arrives. The schema-drift, fail-closed and refusal-path suites cover same-schema replacement through pgoutput, reconciliation and restore, delayed old-relation envelopes, subquery dependents and counts-pipeline reseeding.

`packages/conformance/src/conformance-subset-seam.test.ts` exercises the committed writer that a
newly discovered table's first snapshot cannot yet see. The precise symptom is a missing row in
the client stream even after a later write has arrived.

`packages/conformance/src/conformance-restart.test.ts` checks that a restored shape keeps its
handle and that the first shape in a fresh catalog gets a different one. A delayed release using
the old handle leaves the new claim intact.

`bun run validate:full` exercises these cases on PostgreSQL 19 alongside the five log-server
protocol configurations and the candidate-image restart smoke test.
