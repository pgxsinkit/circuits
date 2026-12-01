# Circuits engineering invariants

This is the normative engineering reference linked from [AGENTS.md](../AGENTS.md).
Read it before changing the engine, log server, client or protocol, and before designing
circuit pipelines. The root instructions summarize these rules; the details and exceptions
below remain requirements. Keep this reference aligned with behavior changes.

## Designing dbsp circuits: pipelines vs shapes

The load-bearing mental model: **pipelines are few and fixed; shapes are many and dynamic —
and the fan-out between them lives outside the circuit.** A pipeline's output is keyed by
_cohort groups_ (project, (project, status), aggregate group, …). A shape is a selection or
union over those groups, materialized as a per-shape stream at the delivery edge. Shape
cardinality can vastly exceed pipeline cardinality: a subquery shape filtering issues exists
per _combination_ of projects a client asks for, yet every combination is fed from the same
`issues_by_project` pipeline — the circuit never grows with shape count, only the routing
table does. If a design makes the circuit's structure scale with shapes, users, or parameter
combinations, it is wrong (the circuit-per-shape trap: structure must never scale with
subscriptions).

The recipe for capturing an app's query set in one circuit:

1. **Enumerate call sites → collapse to templates.** Parameters become _data_ (keys in the
   output index, rows in an input relation) — never circuit structure.
2. **Find the access cohort** (in an issue tracker: the project) and key every pipeline output by it,
   never by user or shape. Per-shape work happens only at the fan-out edge: a shape = the set
   of cohort groups its parameters select, unioned by delivery. The union is correct only when
   the cohort key **partitions** the table (a row lives in exactly one group) — overlapping
   groups would double-emit and need dedup at the edge. Genuinely per-user predicates
   (`username = $me`) get their own keyed feed — same pattern, cohort of size one.
3. **Visibility relations drive membership through the registry**: a membership table's
   deltas flip shared inner-set nodes, and move-in/move-out are parallel pooled Postgres
   query-backs with absolute per-pk emission through ordered lanes (row data lives in
   Postgres — there are no local row snapshots to read).
4. **Linear operators are free** (filter / project / `map_index`); **aggregates knowingly** —
   counts pipelines hold O(distinct groups) in memory (`ARCHITECTURE.md` §6b). Aggregate at the
   finest useful group grain and let the reader sum groups, so one pipeline serves every
   filter combination.
5. **Structure ships with deploys.** New templates = circuit rebuild + reseed (layout
   fingerprint) or `Mode::Persistent` bootstrap. Ad-hoc predicates that match no template fall
   back to the dynamic-shape path (standalone evaluator / KeyRouter / registry) — the circuit
   is an optimization tier, never a correctness dependency.

## Build & test

Tools: **bun** (never npm, pnpm or yarn), **podman** (never docker), **mise** for tool versions.
Rust is pinned in `rust-toolchain.toml`; every stable rustc from 1.97.0 to 1.98.1 crashes while
compiling dbsp. Every package script that reaches cargo runs it through `scripts/with-toolchain.sh`
(`mise exec` when mise is on `PATH`, the bare command otherwise, which is what CI does), so
`bun run …` gets the pinned toolchain from any shell; a bare `cargo …` in a shell that has not
activated mise for this directory does not, so run it as `mise exec -- cargo …`. The integration
suites boot ephemeral PostgreSQL 19 clusters. The server binaries are in
`/usr/lib/postgresql/19/bin` on Debian and Ubuntu.

The scripts are check-default: a bare verb never changes a file.

```bash
bun run validate                           # the pre-commit gate: format + typecheck + lint + test
bun run validate:full                      # explicit pre-release gate shared with CI

bun run format                             # check: bun fmt, then cargo fmt --check (rustfmt.toml: 120 cols, Max heuristics)
bun run format:write                       # apply both
bun run lint                               # check: Bun lint (named type-aware rules), then clippy -D warnings: the log server (release profile), the engine (dev profile)
bun run lint:fix                           # Bun lint --fix
bun run typecheck                          # bun check --no-script over the whole TS workspace (seconds; no PG, no engine)
bun run test                               # unit only: both crates' Rust tests + Bun's owned unit suite; no Postgres
bun run test:integration                   # Bun's owned integration suite (boots PG, engine, log server) + the protocol suite
bun run build                              # cargo build of the engine and the log server

bun run engine:build                       # cargo build -p circuits-engine
bun run engine:test                        # cargo test -p circuits-engine   (fast)
bun run durable-streams:build              # cargo build -p durable-streams
bun run test:durable-streams               # cargo test -p durable-streams
bun run test:unit:ts                       # just the owned Bun unit suite
bun run test:integration:harness           # just the owned Bun integration suite: the engine conformance harness
bun run test:conformance                   # just the conformance package
bun run test:durable-streams:conformance   # the Durable Streams protocol suite, against the log server's release build
bun run test:fuzz                          # random-predicate fuzz vs oracle
bun run loop [N]                           # fuzz until failure; replay with SEED=<n>
```

**Commit checks and CI run automatically.** `bun install` points git at `.githooks/` (the
`prepare` script): the pre-commit hook runs `bun run validate`, and CI
(`.github/workflows/validate.yml`) runs the full validation scripts split across its jobs. There
is no local pre-push hook. Run `bun run validate:full` on Linux amd64 with Podman, `taskset`
and PostgreSQL 19 installed. The full check uses a frozen dependency install.

- `validate:rust` runs format, engine Rust tests, the locked release build and Rust tests of the log server, and lint.
- `validate:harness` runs typecheck, TypeScript unit tests and the complete PG19 engine suite at host concurrency. It also runs `validate:lifecycle`, a focused check on at most four CPUs.
- `validate:protocol` runs the five log-server configurations against the release binary. Pass a configuration name such as `wal-small-chunk` to reproduce one failure.
- `test:images` exercises both release images against the CloudNativePG PostgreSQL image pinned in `scripts/smoke-images.ts`, with durable storage across restart. CI publishes the same tested image IDs.

The membership circuit’s default spill directory can outlive a process after a crash.
Reclaim it only after acquiring its ownership lock. A PID can refer to different live
engines sharing a temporary filesystem across namespaces. Explicit membership paths
remain operator-managed. Transaction and pending spill directories have their own
per-engine deployment requirements.

**Typechecking runs before the tests.** `bun run typecheck` checks every TypeScript package and
test file through the root `tsconfig.json`. The compiler runs inside Bun.

**Every owned test belongs to one of two lanes** (`scripts/test.ts`). `unit` is an explicit
list of files that need neither the engine, a log server nor a Postgres server. Its coordinator
only builds the log server, which `packages/ds-rust/src/binary.test.ts` resolves without starting.
`integration` is every other owned file, so a new file enters that lane by default. Native Bun
workers isolate files and run at most four at once. The upstream log-server protocol suite keeps
its own Vitest runner.

Give each integration file its own PostgreSQL cluster. Logical slot creation waits for older
transactions across databases. A test that deliberately leaves a transaction open must not
block engine startup in another file.

**The harness runs the log server built here.** `scripts/test.ts` builds the engine and log
server once before the isolated workers start, and
`packages/ds-rust` spawns that binary. It never falls back to a `durable-streams-server` found
elsewhere on the machine; `DS_RUST_BIN` overrides the path explicitly. `DS_MEMORY=1` removes
durability for max-throughput runs (`--durability memory`, Linux-only).

### Testing checklist before claiming done

**This is a task-completion requirement, not a suggestion: a task that touches the engine or the
log server is not "done" until the suites below have run green, and agents must run them (or
report exactly which ran and why the rest could not) before closing the task.**

```bash
bun run validate                           # format, typecheck, native lint, both crates' Rust tests, TS unit tests
bun run validate:full                      # release-profile tests, engine harness, protocol matrix and image qualification
```

The integration lane includes `packages/conformance` — the engine-vs-oracle harness — and
runs against the always-on circuit on every run (there is no off mode). The
`CIRCUITS_DBSP_INDEXES`/`_COUNTS` tunables decide which shapes the circuit actually serves
versus which fall through to the routing/fallback tiers.

A change to the log server can break the engine without breaking the protocol suite: the engine
depends on behaviour the protocol leaves to the server (read paging, for one). Run
`bun run validate:full`, which runs both, after every log server change.

To exercise dormancy and eviction fast, boot with second-scale knobs
(`CIRCUITS_SHAPE_IDLE_SECS=1 CIRCUITS_RETENTION_SWEEP_SECS=1 …`) — see
`packages/conformance/src/conformance-retention.test.ts` for the canonical sequence.
`GET /shapes/{id}` is deliberately NOT a retention touch, so polling it never keeps a shape alive.

## Invariants (violate these and conformance will catch you — eventually)

- **Postgres is the system of record; the engine's hot path holds no table copy.** Backfills read
  matching rows in a `REPEATABLE READ` snapshot. (The always-on circuit tier
  holds disk-spillable _derived_ state — table arrangements + counts pipelines — rebuildable,
  with Postgres fallback for lookups, never the record of truth; see `ARCHITECTURE.md` §6b.)
- **Backfill↔live is fenced by xid visibility, NOT by LSN.** Every seeded structure carries a
  `pg::SnapshotGate` (from `pg_current_snapshot()`); a replicated change is skipped iff its xid was
  visible to that snapshot. `commit_lsn < seed_lsn` is only the fallback for changes without an xid.
  If you add a read path, use the gate. (Why: a commit's WAL record exists before it becomes
  snapshot-visible; LSN comparison drops rows in that window and duplicates at the boundary.)
  Use modular xid comparison and the snapshot's WAL insertion horizon to handle xid wrap.
  Open reads through the settled-snapshot path: capture the sequenced-xid record for every
  dependent table before opening the snapshot, release pooled connections while waiting for
  visibility, and retain retryable refusal on record overflow. The gate alone cannot recover a
  transaction already sequenced before a shape's registration or a subset feed's captured HEAD.
- **Ingest is at-least-once; consumers restore exactly-once effect.** The ingestor stamps
  `(commit lsn, xid, seq)` and assigns `seq` to each published insert, update or delete before
  filtering for tracked tables. Gaps are valid. PostgreSQL resumes from its confirmed position
  and schema events run again. Within the same slot epoch and timeline, the durable checkpoint
  and change-log tail establish which row appends already landed. An unfinished transaction
  retains its original ordinals on replay. The sequencer de-duplicates by `(lsn, seq)`. Aggregates and subquery contributor
  weights are NOT idempotent under duplicates — never bypass the highwater.
- **Plain Postgres delivery has its own frontier** (ADR-0012). Persist the actual seed snapshot
  gate and immutable registration highwater before acknowledging creation, including empty and
  changes-only shapes. Every output member retains its source `(lsn, seq)`; append caps never split
  one source effect. Use conditional plain append methods and committed storage receipts to filter
  already delivered effects. This frontier never advances global input processing or replaces the
  snapshot gate. Aggregates, asynchronous subqueries, library mode and volatile storage retain
  their explicitly separate contracts.
- **Live shape appends must not drop, and a registered shape's batch is never advanced past without
  either LANDING it or RETIRING the shape.** Use the reliable append methods (`ds.append_plain_reliable`
  for plain Postgres output, `ds.append_reliable` otherwise; retry/backoff). A terminal
  answer — 404/410/`stream-closed` — is _reconciled_, never taken on trust: `append_reliable` asks
  the engine (`Engine::reconcile_gone_shape_stream`, installed on the `DsClient` at construction),
  which retries when the shape is still registered AND `HEAD` finds its stream (the 404 was a proxy's,
  not storage's), and otherwise retires the shape (`Dropped` + close-then-delete + deregister) before
  discarding. Discarding while the shape stays registered is how a committed Postgres change goes
  missing forever with nothing left that remembers it. The sequencer's processed offset is published
  only after the whole batch landed, and each source transaction's appends are flushed before the next
  transaction is processed (per-transaction atomic emission).
- **An append whose FAILURE would retire an acknowledged shape retries first** (`ds.append_retrying`;
  activation's aggregate re-seed, the circuit-aggregate seed, a dormant shape's replay). Those errors
  reach `apply_catalog`/`ensure_active`, which drop and retire the record — so a plain `ds.append`
  there turns one transient 503 during a boot into the permanent loss of a live subscription. Retry
  transient (`ds::is_unavailable`) with backoff, bounded by a budget and the shutdown token; retire
  only on a definite refusal, a `head` that confirms the stream is gone, or an exhausted budget.
- **A transaction is one unit of visibility even when it is several appends** (ADR-0003). A commit
  larger than `CIRCUITS_CHANGES_APPEND_BYTES` reaches the change log as several appends, and
  durable-streams exposes each atomically — so splitting a read page into transactions by
  `(txid, lsn)` alone would flush a fraction of a commit to the shape streams. The rule on the wire is
  the **transaction-end marker**: `headers.last = true` on the LAST envelope of every transaction, and
  only there. Every producer sets it (the ingestor on the final envelope of the final chunk, including
  single-chunk commits; `toTableEnvelope` on each library-mode write, which is a one-envelope
  transaction), and the sequencer HOLDS a trailing run that no marker terminates — carrying it into
  the next read and publishing nothing (not `processed`, not the checkpoint, not the deletion floor,
  not a dormant shape's resume position) past the page that run began in. Two sharp edges: the
  "already held, skip it" `seq` filter applies to the **leading run of a page and only while it is
  the held transaction** (a page-wide filter silently drops acknowledged transactions whose seqs are
  lower — a reconnect re-delivers complete commits ahead of the interrupted one), and a page that
  completes one held run and starts another must **re-pin to its own page**, or the checkpoint
  freezes for the whole catch-up. If you add a producer, stamp the marker; if you add a change-log
  reader that cares about transactions, hold like the sequencer does. A transaction's ingest-side
  ack (`update_applied_lsn`), `last_lsn` and the drain-barrier sentinel come **only after the last
  chunk landed** — never from inside the chunk loop. Between decoded transactions, a server
  keepalive may advance only `update_applied_lsn`; it never publishes `last_lsn` or the sentinel.
- **The sequencer's de-dup highwater is checkpointed with its position** (`Offset { pos, highwater }`),
  and written whenever **either** moves — while a hold pins the position, the highwater still advances
  on the transactions completed before it. A crash can leave a prefix of a chunked commit applied and
  checkpointed while the rest is re-delivered; aggregate and subquery weights are not idempotent, so
  the position alone is not a restart point.
- **The INGESTOR's memory is bounded, and transaction size never invalidates anything** (ADR-0003).
  Its per-transaction buffer holds `Envelope` structs (nothing is serialized on the way in) and spills
  to a temp file past `CIRCUITS_TXN_MEMORY_BYTES` (`txn_buffer.rs`), so its peak is that cap
  plus one chunk. The sequencer keeps incomplete input under the shared pending-memory budget and
  spills overflow with the lossless queue codec. It only applies a complete run, replaying spilled
  input in bounded chunks and flushing effects at the transaction boundary. Its read page and
  transaction-wide output and arrangement staging are separate memory costs. There is no
  "transaction too large" branch: no
  shape is retired, nothing is purged, nothing is refused for being big. If you add work between
  `Begin` and `Commit`, it must not accumulate unbounded state of its own.
- **Schema drift, `TRUNCATE` and a replica-identity regression retire that table's dependents**
  (ADR 0005; `engine/drift.rs`). The compiled schema carries a fingerprint (relation OID,
  `attnum`-ordered `(name, type oid, typmod)`, `relreplident` and primary key). A pgoutput `Relation`
  that disagrees with it or a difference found by the
  `CIRCUITS_SCHEMA_RECONCILE_SECS` reconciler retires every shape on the table and every subquery
  shape referencing it. For `TRUNCATE`, preserve a stream only when its completed seed already
  includes the truncating transaction. Check xid visibility and the commit record against the
  snapshot's WAL horizon on the same timeline. A subquery also needs coverage in each affected
  inner node. A pending create or a stream without seed evidence takes the retirement path.
  Drift also re-introspects and swaps the schema in all holders.
  The ingestor awaits the handling inline, so
  post-DDL DML decodes against the new schema. The decoder checks cached DML and `TRUNCATE` relation
  OIDs against the current schema. The schema digest on each queued envelope includes that OID,
  so the sequencer can identify changes from an already-retired relation. A create that
  overlapped a retirement is refused by the per-table **schema generation** (bumped in the
  retirement's own enumeration critical section,
  captured + re-checked by every create/join/reactivation) plus the per-table **resolve lock** (a
  create registering mid-resolution is refused outright). An unsettleable drift parks the table
  **unresolved** (creates refused, changes dropped, retry task running until a re-introspection
  succeeds). Catalog restore retires shapes whose table moved while the engine was down.
  The circuit-tier restart is gated on the trigger's xid
  against the boot seed for same-OID drift, so an at-least-once re-delivery cannot become an exit loop.
  A changed catalog OID requires rebuilding counts seeded for the previous relation. Retirement
  remains per table.
- **Live table admission observes a Postgres write boundary** (`engine/table_admission.rs`).
  `POST /tables/reload` repeats the boot selectors and verifies whole-row publication coverage
  for each new table. A bounded `SHARE` lock settles every earlier write before the engine
  samples the WAL insertion position, and the decoder is installed before writers can resume.
  The decoder ignores DML, relation drift and `TRUNCATE` for that table in earlier transactions.
  This leaves publication-wide row ordinals intact and does not replace a shape's xid visibility
  gate. The cutoff is confirmed flushed to local PostgreSQL WAL and scopes to its cluster and WAL
  timeline. The API and subquery schema views are published together after the `TableAdmitted`
  record is durable and the schema is rechecked. A canceled reload rolls back the provisional decoder
  entry; retirement of an existing relation runs in an owned task. Counts pipelines are built
  and seeded only at boot.
- **Existing-slot boot settles newly tracked physical relations before seeding or restore.** The
  previous decoder may already have acknowledged WAL for rows it omitted while a writer was still
  invisible to new snapshots. A bounded `SHARE` lock waits for those writers to leave before the
  engine restores or seeds. The catalog records the complete tracked set before ingest can run under
  a changed selection and invalidates a parked or removed table's witness before omitting its WAL.
  Unchanged ordinary relations use their durable OID witness. Tables with inherited children settle
  recursively on existing-slot boot. A newly created logical slot supplies its own consistency point.
- **The replication slot is bound to a catalog epoch** (ADR 0004; `engine/epoch.rs`). A `SlotBound
  { system_identifier, timeline_id, slot }` record in the durable catalog names the epoch every shape
  belongs to, and the slot is verified against it before **every** connection — boot and each ingestor
  reconnect. Slot gone, `wal_status = 'lost'`, foreign output plugin, or a different cluster
  `system_identifier` = **epoch break**: the gap cannot be filled, so either every shape is retired
  and a new epoch bound (`CIRCUITS_RESET_ON_SLOT_LOSS=true`, the default), or the engine
  fails closed with a named reason until `POST /epoch/reset` (`=false`). A slot held by another
  walsender is NOT a break (wait for it) and a changed timeline is recorded, not acted on. Never
  recreate the slot silently: a fresh slot at the WAL head with shapes still being served is the
  exact failure the ADR exists to prevent — which is also why a durable catalog the engine cannot
  READ at boot is fatal (an unreadable log is not an epoch-less one), why the reset drains its
  `Dropped` records to storage BEFORE creating the new slot, and why the break stays latched until
  the new `SlotBound` is written. Before rebinding, verify the new epoch starts in an open,
  empty change-log segment so earlier WAL cannot supply its recovery frontier.
  A create that overlapped a reset is refused (`resetting`) or rolled
  back by the epoch component of `SchemaGens` — the whole-engine twin of the per-table schema
  generation.
- **The change log is segmented; never append to a closed segment** (ADR 0006; `engine/src/changelog.rs`).
  The log is `changes/0`, `changes/1`, … — there is no bare `changes` stream. The ingestor rotates at
  a transaction boundary by bytes or age: create the successor, append ONE control envelope naming
  it, close the predecessor, record `ChangesRotated`. Control envelopes carry
  `type: "__circuits.control"`. Readers recognize them by type anywhere in the segment. The
  sequencer uses a `commit_end` control to finish a held transaction when replay has no
  remaining tracked rows. All controls are excluded from table execution, arrangements and
  shape streams. Every change-log position is a `LogPosition { segment, offset }` — the sequencer's
  checkpoint, a dormant shape's resume state, `GET /tables/{name}/offset` — and comparing bare
  offsets across segments is wrong. Readers cross a boundary only on **closed AND drained**, and step
  to **exactly** the next segment (the writer is the only thing that walks to the first open one). A
  rotated-out segment is deleted only once the **durable** checkpoint (the last `Offset` that reached
  the catalog, not the in-memory position) is past it and no shape pins it — a dormant shape pinning
  past `CIRCUITS_CHANGES_RETAIN_SECS` is evicted first, a reactivating one is never evicted
  mid-replay, and the plan is recomputed after the evictions so a skipped one cannot license a
  delete. The current segment is never deleted by retention. Boot checks every segment from the
  restored checkpoint through the current writer. The live reader verifies each successor and
  confirms a terminal GET with HEAD. Confirmed loss parks replay and withdraws readiness, holding
  the checkpoint at the last proved position until storage is restored and the engine restarts.
- **Engine-initiated retirement closes the stream, then deletes it** (`ds.retire_stream`; ADR 0007):
  purge, eviction, drop-at-restore, schema drift, the degraded subquery reap. The close releases a tailing
  long-poll at once with `stream-closed`. Closing is terminal, so the non-retirement paths never
  close — a parked dormant shape's stream must stay appendable, and a rolled-back create's stream
  had no subscriber (plain `delete_stream`).
- **The catalog writer never drops an event, and the lifecycle records a client is _promised_ are durable
  before it is answered** (`engine/catalog.rs`). A failed append is classified with
  `ds::is_unavailable`: transport/timeout/5xx retries THAT event in place, forever, with backoff
  (100 ms → 5 s) — the queue is ordered and single-consumer, so everything behind it waits, which is
  the point. A definite refusal (a 4xx, an event that will not serialize) exits `74` (`EX_IOERR`),
  because an engine whose memory and durable record disagree has no honest way to continue and only a
  re-fold at boot can reconcile them — but only **once the catalog stream exists in this process**:
  until the creating PUT has succeeded, an append failure can just as well be "the stream is not
  there yet", so every failure is retried (a permanently-4xx PUT is retried forever, and says so).
  The rule for which records wait: **durable-before-ack = every record a CLIENT is told about** —
  `Created`, a plain Postgres shape's `Seeded` witness, and the `Joined` of a NEW claim (`send_durable`, awaited before the HTTP answer, no
  timeout — a create while storage is down waits rather than handing back a shape a restart would
  forget), and the `Left`/`Dropped` of a native `DELETE`, whose success response has to mean the
  release or the purge survives a restart even under `CIRCUITS_SHAPE_IDLE_SECS=0`, where no
  lease will ever repair it. A retry of an idempotent removal finds its mutation already applied,
  enqueues nothing and waits on the same barrier (`CatalogWriter::wait_durable`) rather than
  answering from memory. **Queued-never-dropped = everything the engine does to itself**: a lease
  RENEWAL's `Joined` (that claim is already in the log), and the removals of drift, `TRUNCATE`, the
  epoch reset and retention — those have their own completion barriers, and
  the lease still reconverges them (the restore brings the shape back with its subscriptions' **lease
  ages**, so an unrenewed claim is released within one sweep — ADR-0008). If you add a mutation whose
  acknowledgement PROMISES something — that a shape exists, or that it is gone — use `send_durable`,
  and do the work that follows the wait in a spawned task: a client that times out drops the request
  future, and the promise must not be dropped with it (`purge_shape_inner`).
- **A durability wait is an interval: re-check the closing conditions AFTER it, before answering**
  (`Engine::recheck_after_durability`). `send_durable` is unbounded external I/O, so anyone who can
  make storage slow can hold a create/join open while a `TRUNCATE`, a schema drift, an epoch reset or
  a purge retires the very shape it is about to acknowledge — the pre-wait checks cannot see any of
  it. Every `Created`/`Joined` await is therefore followed by the same closing check (degradation
  latch, captured schema generations, epoch generation) **plus** "is the record still registered, on
  the same stream?" — a purge moves no generation, so registration is checked directly. One helper,
  six callers; a mismatch unwinds through the ordinary rollback (`CreateGuard`, or giving a join's
  provisional refcount back) and is typed `CreateRaced`, which the create redoes up to
  `CREATE_RACE_ATTEMPTS` times before answering 503. Never acknowledge a handle whose shape was
  retired during the wait. The same rule governs a JOIN's target stream: one `HEAD` per join, and a
  stale registry entry (storage lost the stream) is retired so the caller gets a fresh shape.
- **A retirement completes, eventually — durable intent, durable completion** (ADR 0007;
  `engine/retirement.rs`). `Dropped { id }` is written BEFORE the retirement at every site and
  `Retired { id }` only after storage accepted the delete, so a `Dropped` with no `Retired` is exactly
  "this stream must still go". Every `retire_stream` failure enqueues on the background retirement
  queue (retries 500 ms → 5 s until it lands), and every boot re-queues the fold's unmatched intents —
  which is also the orphan-`shape/*` GC, bounded by the catalog because durable-streams has no list
  API. `GET /shapes/{id}` is 404 from the moment the record goes, pending retirement or not. If you
  add a retirement site, write `Dropped` first and go through `Engine::retire_shape_stream`.
- **A shape id is never re-minted, and the surviving records are not the high-water mark.** The boot
  resumes `next_shape_id` past the maximum numeric id of every `Created` the catalog fold saw,
  dropped ones included (`CatalogFold::max_shape_id`), before the `is_empty()` early return and in
  `Park` alike. Postgres shape ids include the durable epoch incarnation UUID, so independently
  created catalogs and epoch resets give clients fresh stream paths. A dropped shape's id stays
  spoken for while its stream is still being retired: re-minting it would PUT the new shape onto
  the dead one's stream (`ensure_stream` is idempotent, so it
  succeeds), backfill alongside rows the new predicate never matched, and then let the pending
  retirement close and delete the LIVE shape's stream — leaving a registered shape whose every append
  is `Gone`.
- **Subqueries: emit outer membership _absolutely_** — per touched pk, `upsert` if the row matches
  _now_ else idempotent `delete`. Flip-driven query-backs run deferred on the flip-propagator task
  (out of commit order relative to the sequencer), so delta-based emission would miss move-outs.
  Symptom when wrong: op-by-op converges, _batched_ mutations diverge.
- **A flip shares its candidate query.** Shape and parent-node dependents each share one PostgreSQL
  read per target table and connecting column. A NULL flip reads the whole target table once per
  tier for its NULL-sensitive dependents. Mark dependents before the read and evaluate each with its
  own recency fence, so a concurrent live decision still wins over an older query-back.
- **NULL flips re-derive any dependent whose `IN` leaf is negated OR under a `Not{…}`** (edge
  `null_sensitive`). Plain-`IN` dependents can't change (monotonicity over FALSE<UNKNOWN<TRUE).
- **Shape creation is atomic.** On any failure, everything (record, share entries, registry
  refcounts/edges, stream) rolls back and the error propagates — including to joiners waiting on the
  share's ready-watch. Never leave a signature pointing at a dead stream.
  Explicit rollback must transfer cleanup to an owned task before disarming its guard: cancelling
  the caller during cleanup must not abandon it. This also applies to provisional join claims.
  A subquery initializer holds its admission guard through phase C or completed rollback, without
  holding the registry lock across the seed; cancelled cleanup owns the guard until it finishes.
- **Sharing lifecycle:** equal shapes share one id+stream, held by a SET of named subscriptions; N
  joiners each release exactly once. The final release does NOT delete anything: the shape stays
  active/warm and is retired by the retention lifecycle (idle → dormant → evicted;
  `engine/src/retention.rs`). Client `close()` is still one-shot, but a repeat is now harmless (see
  the subscription invariant below).
- **A subscription is an identity, and it is a lease** (ADR-0008; `POST /shapes { subscription }`,
  `DELETE /shapes/{id}?subscription=…`). The caller names its claim, so **repeating a create is a
  renewal** (same handle, nothing counted) and **repeating a release is a no-op** — the two
  ambiguous outcomes of an HTTP mutation (a response lost after the server committed) stop being
  corruption. An id held by a different shape is refused 409; an omitted one is minted by the engine
  and returned, with no idempotency on that first create; a `DELETE` with no id is the legacy
  anonymous decrement (not retry-safe, and it takes a minted claim before a named one). The `~` on a
  minted id is a **marker, not a reserved namespace**: it exists only so that anonymous `DELETE`
  tie-break can prefer it, and the engine never checks whether it minted a given `~` id — any
  well-formed id is accepted from any caller, so a returned minted id stays usable after its claim
  lapses, after it is released and across a restart, with nothing remembered to make that true. (A
  caller that names a `~` id of its own only makes its own claim the expendable one.) And because
  native reads go straight to durable-streams where the engine cannot see them, the renewal IS the
  liveness signal: a claim not renewed within `CIRCUITS_SHAPE_IDLE_SECS` is released by the
  retention sweeper exactly as an explicit delete would release it (`Left { lapsed: true }`), and
  the shape then follows the ordinary lifecycle. If you add a create path, thread the subscription
  through it; if you add a release path, name the claim. A provisional claim taken before an await
  needs a guard (`JoinGuard`/`CreateGuard`): a client that disconnects mid-wait must not leave one
  behind, and the compensation is safe precisely because it names its own id.
- **Every catalog event carries an `eid`, and the fold applies each one at most once** (ADR-0008).
  The id is assigned at ENQUEUE (`CatalogWriter::send*`), so every append attempt of one event —
  the first and every retry after a lost response — carries the same one; the boot fold keeps the
  set it has seen and skips repeats. This is what makes "the writer never drops an event" safe for
  records whose effect is not naturally idempotent. A catalog event without an `eid` (or a
  shape-lifecycle event without a `subscription`) is boot-fatal, like the pre-ADR-0002 and
  pre-ADR-0006 formats — greenfield, no compat.
- **A backfill is never materialised.** Every Postgres backfill streams off a `query_raw` cursor and
  is consumed **chunk by chunk** (`pg::BackfillReader`, bounded by
  `CIRCUITS_BACKFILL_APPEND_BYTES`), so engine memory per backfill is one chunk however wide
  the table. A plain shape appends each chunk to its still-pending stream; an aggregate folds each
  chunk into an `AggSeed` (via the same `fold_agg_row` the live path uses) and drops the rows. The
  Subquery inner seeds install each chunk into contributor state while the node remains pending;
  they never stage the whole inner relation as rows. Membership query-back candidate rows may
  still use `BackfillReader::collect`. The chunk budget measures encoded bytes and allows one
  oversized row; contributor/key state and buffered live changes have separate memory costs.
  If you add a backfill site, take chunks; if you find yourself building a
  `Vec<Row>` of a whole table, that is the bug.
- **`SIGTERM` drains; it never retires anything** (`src/shutdown.rs`). Order: `/ready` → 503
  `shutting_down` FIRST (so a load balancer drains) and the port stays open for the drain window;
  stop accepting; the ingestor completes a commit it is _appending_ and records its position
  LOCALLY — the wire ack rides the replication client's status interval (1 s) and is not forced on
  the way out, so the last second's commits are re-delivered and de-duplicated by the sequencer
  highwater; mid-transaction it just stops, having appended nothing. **Shutdown never advances the
  slot.** The sequencer then completes its batch, flushes, and writes a final `Offset` checkpoint;
  the catalog writer drains; exit 0. **Shape streams are left untouched**
  — closing a stream means "this shape is gone, re-subscribe", and a restart is not that. Every
  select that could block past the grace must join the shutdown token (the sequencer's change-log
  long-poll, the ingestor's `recv` and its backoff); if you add a long-poll, join it, and if you add
  a task that must reach a safe point, register a `party`.
- **Shapes vs subset queries stay distinct.** Ranges/`orderBy`/`limit` live ONLY in subset queries
  (never live-tailed); a `changes_only` feed uses a passthrough gate and the client reads from the
  offset captured _before_ the page snapshot.
- **Aggregations follow SQL NULL semantics** (ignore NULLs; `COUNT(col)` = non-NULLs; empty
  SUM/AVG/MIN/MAX = NULL).

## Gotchas (know these before touching the respective areas)

- **`pg_current_wal_lsn()` is not a visibility fence.** A commit's WAL record exists (and the LSN
  moves past it) before the transaction becomes visible to snapshots — the gap includes a WAL fsync.
  The xid gate (`pg_current_snapshot()`) decides both the dropped-row and boundary-duplicate cases
  exactly. See `pg.rs::SnapshotGate`.
- **The client should still release what it creates** (`track()` in `packages/client/src/index.ts`
  is the pattern), but the engine now has a server-side reaper: an unpaired create pins the shape
  active only until the retention sweeper's idle/dormancy/eviction layers retire it
  (`engine/src/retention.rs`). A leaked refcount (double create, missed release) DOES still pin a
  shape active forever — releases must stay paired one-to-one with creates.
- **Backfill and replication must produce byte-identical text values.** `to_jsonb(t)` renders
  timestamps ISO-`T`-style; pgoutput text-mode tuples use Postgres text output. Same cell, different string →
  broken retractions/routing/MIN-MAX. Backfill casts text-mapped columns with `::text`
  (`pg.rs::row_json_expr`). If you add a read path, match it.
  Every query and replication connection starts with UTC and ISO date output. Temporal predicate
  literals are canonicalized to the column's Postgres text form before indexing, circuit-key or
  subquery-bind lookup and evaluation. Unsupported temporal literals are typed request refusals.
- **Ingest is streaming pgoutput** (walsender protocol via `pgwire-replication` + our own
  `pgoutput.rs` decoder, text-mode tuples, never the `binary` option — binary values would break
  the byte-identity above). The slot is `pgoutput`-plugin; a publication `<slot>_pub` (FOR ALL
  TABLES, needs superuser) is created at setup.
- **Read raw stream envelopes, not stream-db's reconciled view, when you need every delta.** A
  subset's live feed must apply _move-outs_; stream-db no-ops a delete for a key it never inserted.
  (`packages/client/subset.ts` reads raw `StreamEnvelope`s.)
- **Deletes must leave tombstones across the page/live seam.** An in-flight `loadMore` whose
  snapshot predates a delete would resurrect the row (or insert a ghost for a never-seen pk) unless
  the per-pk watermark survives the delete. (`subset.ts` keeps LSN tombstones, pruned when no page
  is in flight.)
- **Shape rows stringify the primary key** (TanStack DB keys are strings); non-pk ints stay numbers
  _unless they exceed 2^53_ (see below). Normalize ids when cross-referencing shape rows against
  query-back rows.
- **The envelope `key` must be an injective encoding of the primary-key tuple.** Single-column keys
  are the bare value string; composite keys escape each component (`\` → `\\`, U+001F → `\x1f`) before
  joining with U+001F (`schema::key_string` / `join_key_components`, mirrored in `replication.rs`).
  Raw joining made `('x','y␟z')` and `('x␟y','z')` the same key, and `translate_output` de-duplicates
  by it — one legal row silently disappeared. If you add a key-building site, use the shared helper.
- **An `int` beyond 2^53 is a decimal STRING on the wire, not a rounded number** (`Value::to_json`;
  the rule aggregates' `SUM` already used). Postgres `bigint` outruns a JSON number in every
  JavaScript parser. It applies to every serialised row value — envelopes, `/query`, subset pages,
  MIN/MAX of an int column — so TypeScript sees `number | string` for `int` and `Value::from_json`
  takes the string back. Consumers of the envelope JSON (pgxsinkit) must widen.
- **Text ordering in subsets is code-point order, not the database collation.** The subset page's
  `ORDER BY`, the keyset cursor's range comparisons and the client's window comparator must all
  agree, and the client can only compare the strings it got — so collatable text columns carry an
  explicit `COLLATE "C"` in SQL (`pg::order_term`, `sql::build`) and the client compares code points,
  not UTF-16 code units (`cmpCodePoints`). Equality is never collated (byte equality under any
  deterministic collation), which keeps it index-eligible. Two limits: the collation is emitted only
  for a KNOWN collatable Postgres type (`TableSchema::is_collatable_text`) — a JSON-declared schema
  has no type to check and `COLLATE "C"` on a uuid is an error, so the guarantee needs introspection
  — and `COLLATE "C"` on `<`/`>` cannot use a default-collation btree index, so on a non-`C` database
  an ordered subset over a large table wants an expression index `((col COLLATE "C"))`.
- **A subset whose predicate folds in live UI filters re-creates the engine feed on every click.**
  Prefer per-facet feeds reused across filter changes + a client merge (identical predicates across
  users ⇒ shared engine families).
- **The log server is `apps/durable-streams`, built in this workspace** and spawned for tests by
  `packages/ds-rust` (override the binary with `DS_RUST_BIN`). Appends are group-commit WAL
  `fdatasync`. `DS_MEMORY=1` gives an ephemeral data dir (`--durability memory` is Linux-only,
  macOS falls back to `wal`).
- **Verify against the live stack, not just types.** `bun run typecheck` proves the types line up;
  the conformance suite driving the real client against a running engine catches what it can't.
  **Changing code means realigning docs in the same pass.**
