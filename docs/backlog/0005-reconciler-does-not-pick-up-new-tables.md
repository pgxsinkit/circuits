# 0005 — The reconciler does not pick up new or re-created tables without a restart

Status: parked (live reload deferred 2026-11-30 pending a replay-safe design)
Opened: 2026-08-22 · Area: `apps/engine/src/engine/mod.rs` (`setup_postgres`), the reconciler, and replication ingest.
Reopen trigger: a deployment that cannot afford the restart a migration needs, or a re-created table found unsynced in production.

Carried over on 2026-09-29 from issue #11 of `pgxsinkit/electric-circuits`, the repository the engine
came from. Checked against the code on that day: still true.

## The fact

A table added after boot under `*` or `schema.*` stays untracked until restart. An explicit table must exist at boot. `setup_postgres` resolves the selectors and prepares the tables once, and the 60 s reconciler checks only the tables already tracked (ADR-0005).

## Consequence

The [deployment procedure](../deployment-postgres.md) calls for a restart after adding a table. If the reconciler observes a drop, it retires the dependents, closes and deletes their streams, and untracks the table. Re-creating it later leaves it untracked until restart. If the drop and re-create happen between observations, the outcome depends on the fingerprint. A replacement with identical columns, primary key and `REPLICA IDENTITY FULL` compares equal to the previous table. The catalog fingerprint and restore comparison lack a relation OID, and the decoder caches relation metadata by OID but resolves changes against the tracked schema by name. This is a source-confirmed identity gap. It has no executed reproduction or reported production impact in this entry.

## Fix direction

An explicit `POST /tables/reload` could discover tables from the existing selectors and expose the admitted set through `GET /tables`. The change needs a replay-safe cutover. `replication.rs` filters changes through the current tracked set before `TxnDrain` assigns contiguous `seq` values, and the sequencer and plain delivery receipts deduplicate by `(lsn, seq)`. For example, suppose one transaction modifies untracked `new_table`, then tracked `a` and `b`. Ingest originally stamps `a=0, b=1`. If the first chunk lands and a later append fails, admitting `new_table` before replay changes the sequence to `new_table=0, a=1, b=2`. The held-run filter discards sequence 0 and retains both copies of `a`. A complete commit replayed before the slot receives its acknowledgement can likewise put `b=2` beyond its old highwater. These examples follow from the source and describe a proposed map update. Circuits has no reload endpoint yet.

Postgres exposes the slot’s `confirmed_flush_lsn`. The engine publishes `last_lsn` after the final chunk lands and calls `update_applied_lsn`, which updates the client’s local acknowledgement for transmission on its status interval. `last_lsn` or the drain sentinel alone cannot prove that Postgres has advanced beyond every attempted append. A same-session cutover would also have to park ingest between transactions and prove the flush frontier covers any partially landed transaction. Postgres can restore an earlier slot position after a database crash. Boot currently re-resolves selectors, so a runtime-only cutover also leaves a replay window if the engine restarts after the migration. Consider durable admission history or stable change ordinals introduced at a compatible boundary. [Postgres logical decoding and slot recovery](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)

## Acceptance criteria

- A newly matching table becomes visible through `GET /tables`, backfills rows already present at admission, and delivers subsequent inserts, updates and deletes once. Verify that writes overlapping admission converge and unrelated shape IDs and streams survive.
- Re-create a tracked table with the same schema and `REPLICA IDENTITY FULL` between reconciler ticks. Verify durable retirement of its plain and subquery dependents, a new snapshot containing only the replacement’s rows, and live changes even when pgoutput sent the replacement’s `Relation` before reload. Exercise cached or queued changes from the old OID and restart during the cutover.
- Force a mixed-table transaction across multiple appends. Interrupt it after the first chunk lands, attempt reload, then replay. Verify stable identities for pre-cutover effects and exactly-once output after reconnect and engine restart. Include replay of a fully landed transaction after database crash recovery restores an earlier slot position.
- Verify publication membership and whole-row delivery, bounded replica identity setup, epoch reset exclusion, and retry after a failed or cancelled reload. Keep circuit topology fixed. New tables can use the fallback tier and replacing a table with an active counts pipeline needs the existing rebuild path. Verify unchanged pre-upgrade catalogs and envelopes remain readable.
