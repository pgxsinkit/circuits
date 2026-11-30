//! The LSN-ordered sequencer: command protocol, per-table executors, the main loop,
//! envelope processing, activation/backfill, and the reliable flush.

use super::output::stamp_plain_effect;
use super::*;
use crate::pending_buffer::{PendingBudget, SpillQueue};

pub(crate) struct ShapeRegistration {
    pub(crate) position: LogPosition,
    /// The last fully processed source effect, never the raw held transaction prefix.
    pub(crate) source_floor: Option<crate::ds::SourcePosition>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct PlainSeed {
    pub(crate) gate: crate::pg::SnapshotGate,
    pub(crate) source_floor: Option<crate::ds::SourcePosition>,
}

/// Handle to the engine's single **sequencer** task — the LSN-ordered executor consuming the
/// global `changes` stream (Electric's `ShapeLogCollector` pattern): one task processes every
/// table's changes in commit order and flushes each transaction's shape appends before the next
/// transaction, restoring per-transaction atomic emission across tables.
pub(crate) struct SequencerHandle {
    pub(crate) cmd_tx: mpsc::UnboundedSender<SequencerCmd>,
    /// Change-log position up to which every envelope has been processed AND fanned to every shape
    /// (appends landed) — `(segment, offset)`, since the log is segmented (ADR-0006). A harness
    /// polls this against the current segment's tail as the convergence barrier.
    pub(crate) processed: Arc<std::sync::Mutex<LogPosition>>,
    /// Per-table circuit topology (shared families + standalone count), for tests/observability.
    pub(crate) stats: Arc<std::sync::Mutex<HashMap<TableRef, TableStats>>>,
    /// Live per-node state summaries, merged across all tables, keyed by graph node id.
    /// Republished after every processed batch and on shape add/remove; read by `GET /state`.
    pub(crate) node_states: Arc<std::sync::Mutex<HashMap<String, NodeStateSummary>>>,
}

pub(crate) enum SequencerCmd {
    /// Phase 1 of shape creation: register a PENDING shape that buffers this table's deltas while
    /// the creator runs the Postgres backfill concurrently — the sequencer itself never blocks on
    /// Postgres, so one slow backfill cannot stall the whole change pipeline. Buffer registration
    /// is acknowledged BEFORE the creator takes its snapshot, so no change can fall between the
    /// snapshot and activation.
    BeginShape {
        table: TableRef,
        shape_id: String,
        num_id: u64,
        stream_path: String,
        pred: Arc<CompiledPredicate>,
        /// Output projection (column indices to emit), or `None` for the full row.
        out_cols: Option<Arc<Vec<usize>>>,
        kind: CreateKind,
        /// Dormant replay owns a cancellable attempt; fresh creates use their create guard.
        attempt: Option<super::replay::ReplayAttempt>,
        /// Raw consumed position, including a held transaction prefix. Pending registration and
        /// capturing this fixed replay endpoint are one sequencer step.
        ack: tokio::sync::oneshot::Sender<ShapeRegistration>,
    },
    /// Phase 2: the creator's backfill snapshot has been appended chunk by chunk (plain) or folded
    /// into `agg_seed` (aggregates); drain the buffered deltas through the shape's snapshot gate
    /// and go live.
    /// `ready` mirrors the old add-shape handshake: `Ok(())` once the shape is live and its
    /// snapshot + gated buffer are on the stream, `Err(reason)` otherwise.
    ActivateShape {
        table: TableRef,
        shape_id: String,
        gate: crate::pg::SnapshotGate,
        source_floor: Option<crate::ds::SourcePosition>,
        /// An aggregate's fold, already seeded by the creator from the streamed backfill (`None`
        /// for plain shapes — the creator appended their snapshot envelopes chunk by chunk — and
        /// for a reactivation, whose state comes from the change-log replay).
        agg_seed: Option<AggSeed>,
        /// Snapshot envelopes the creator appended (seeds the shape's emit counter).
        emitted_seed: u64,
        attempt: Option<super::replay::ReplayAttempt>,
        /// The error travels typed, not formatted: the catalog restore hands it to the boot, which
        /// retries a storage outage and refuses a real refusal (`pg::boot_disposition`), and a
        /// string cannot say which it was.
        ready: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Creation failed after `BeginShape`: drop the pending buffer.
    AbortShape {
        table: TableRef,
        shape_id: String,
        attempt_id: Option<u64>,
    },
    /// Retention: unregister a plain row shape's routing and hand back its resume state — the
    /// sequencer's fully-processed change-log position (the batch preceding this command was fully
    /// fanned out + flushed, so the shape's stream is complete up to here) and the shape's
    /// backfill-snapshot gate. `None` if the shape is unknown (or an aggregate — not parkable).
    DeactivateShape {
        table: TableRef,
        shape_id: String,
        resp: tokio::sync::oneshot::Sender<
            Option<(LogPosition, crate::pg::SnapshotGate, Option<crate::ds::SourcePosition>)>,
        >,
    },
    RemoveShape {
        table: TableRef,
        shape_id: String,
    },
    /// Schema drift (ADR-0005): forget everything the sequencer holds for this table. The executor
    /// is keyed by the OLD `TableSchema`, so it is dropped outright rather than patched; the next
    /// envelope for the table lazily rebuilds it from the (already swapped) shared schema view.
    /// Every shape it was routing has been retired by the same handler, so there is nothing to
    /// preserve.
    ResetTable {
        table: TableRef,
    },
    /// Create a **circuit-served** COUNT aggregate over the table's counts pipeline: seeded by
    /// summing matching groups, then updated from the pipeline's per-transaction group deltas.
    CreateCircuitAgg {
        table: TableRef,
        shape_id: String,
        stream_path: String,
        constraints: Vec<Option<std::collections::HashSet<Value>>>,
        /// Typed for the same reason as `ActivateShape`'s.
        ready: tokio::sync::oneshot::Sender<Result<()>>,
    },
    /// Start reading the change log. Only a sequencer spawned with `hold_reads` needs it: the
    /// catalog restore sends it once EVERY restored shape is registered (ADR-0009). Acknowledged
    /// from the loop, so the sender knows the next thing the sequencer does is read.
    ReleaseReads {
        done: tokio::sync::oneshot::Sender<()>,
    },
    /// Stop a sequencer whose reads were never released: the undo of a catalog restore that could
    /// not complete (ADR-0009). It exits without a checkpoint — it has read nothing, so it has no
    /// position of its own to record, and the registrations it holds belong to a restore that is
    /// being rolled back. The retried boot spawns a fresh one from the catalog it re-folds.
    Discard {
        done: tokio::sync::oneshot::Sender<()>,
    },
    /// **Start over at `pos`**, forgetting everything held: the epoch reset's half of the recovery
    /// (ADR-0004, ADR-0010). The reset retires every shape and rotates the change log, so nothing in
    /// the old segments may ever be read again — including, after a fail-closed park, the envelope
    /// the sequencer could not process. A sequencer left where it was would replay it and park again.
    ///
    /// Every executor and every pending creation is dropped, so a create still in flight fails at its
    /// `ActivateShape` (no executor, no pending shape) and rolls itself back — which a create racing a
    /// reset would be refused for anyway, by the epoch generation. Reads resume at `pos` with no
    /// de-duplication highwater (the new epoch's log starts empty), and the sequencer records the new
    /// position durably itself before acknowledging, so no checkpoint of its own can be ordered ahead
    /// of it.
    Jump {
        pos: LogPosition,
        done: tokio::sync::oneshot::Sender<()>,
    },
    /// Dump the full internal state of one node (`family:<t>:<cols>` → the routing index
    /// contents; an aggregate `shape:<sid>` → the fold internals incl. the MIN/MAX multiset).
    /// `None` if the node id is unknown. Serves `GET /state/node`.
    DumpNode {
        table: TableRef,
        node_id: String,
        resp: tokio::sync::oneshot::Sender<Option<serde_json::Value>>,
    },
    /// On-demand owned-heap byte-walk of every table's live executor state (see
    /// `introspection::exec_heap_bytes`) — the memory probe's `bytes_executors` term. Sent only
    /// from `Engine::mem_bytes` (called only by `GET /memory` — never the 500ms background
    /// sampler, which calls the cheap `Engine::mem_cardinalities` instead), never from the
    /// per-batch write path, so the walk's cost never lands on ingestion or on the sampler.
    MemBytes {
        resp: tokio::sync::oneshot::Sender<usize>,
    },
}

/// The change-log envelope the sequencer could not process (ADR-0010).
///
/// Recorded on the engine and served on `GET /metrics` and `GET /replication/lsn`, because "the
/// engine is degraded" is not actionable on its own: an operator needs the exact envelope, and the
/// engine is the only thing that knows which one it was.
#[derive(Clone, Debug)]
pub(crate) struct ChangeLogFailure {
    /// Where the sequencer stopped — the position it would re-read from, which is the page the
    /// envelope arrived in (or, if a transaction was held across pages, the page that run began in).
    pub(crate) position: LogPosition,
    /// The envelope's `type`: the table it says it belongs to.
    pub(crate) table: String,
    /// Its `key` — the row, within the page.
    pub(crate) key: String,
    pub(crate) txid: Option<String>,
    pub(crate) lsn: Option<String>,
    /// Which envelope of the (control-filtered, run-merged) page it was, 0-based: a transaction can
    /// carry many envelopes for the same table and key.
    pub(crate) envelope_offset: usize,
    /// The formatted error chain.
    pub(crate) error: String,
}

/// How the sequencer fails closed (ADR-0010): where the failing envelope is recorded, and the latch
/// that makes the engine refuse instead of serving shapes it can no longer maintain.
///
/// A narrow handle rather than an `Engine`: the sequencer's command channel lives inside the engine,
/// so a task holding an `Engine` clone could never be ended by dropping the engine. Both fields are
/// std locks touched without awaiting, so the sequencer can never block the engine state lock —
/// which a create holds while waiting for a sequencer acknowledgement.
#[derive(Clone)]
pub(crate) struct FailClosed {
    pub(crate) failure: Arc<std::sync::Mutex<Option<ChangeLogFailure>>>,
    pub(crate) epoch: Arc<EpochState>,
}

impl FailClosed {
    fn report_missing_segment(&self, error: &anyhow::Error) {
        self.epoch.latch(EpochBreakReason::ChangeLogMissing);
        tracing::error!(
            "change log: required segment is missing ({error:#}); replay parked. Restore the missing segment and restart."
        );
    }
}

/// Confirm a terminal GET with HEAD before marking the replay chain as broken. A proxy can return
/// a stray 404, and a transport error on the follow-up cannot establish that the segment was lost.
async fn read_change_log_page(ds: &DsClient, path: &str, offset: &str) -> Result<Option<crate::ds::ReadResult>> {
    match ds.read(path, offset, true).await {
        Ok(page) => Ok(Some(page)),
        Err(error) if crate::ds::is_stream_gone(&error) => {
            if ds.head(path).await?.is_none() {
                Err(error)
            } else {
                Ok(None)
            }
        }
        Err(error) => Err(error),
    }
}

/// What kind of shape a pending creation becomes at activation.
#[derive(Clone)]
pub(crate) enum CreateKind {
    Plain,
    Aggregate { func: AggFn, col: Option<usize> },
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_sequencer(
    ds: DsClient,
    tables: SharedTables,
    start: LogPosition,
    restore_highwater: Option<(u64, u64)>,
    catalog_tx: CatalogWriter,
    subq: SubqueryHandle,
    trace_tx: tokio::sync::broadcast::Sender<Arc<String>>,
    arr: Option<crate::arrangements::Arrangements>,
    arr_gates: HashMap<TableRef, crate::pg::SnapshotGate>,
    sequenced: Option<Arc<crate::pg::SequencedXids>>,
    // No Postgres behind the engine: writes arrive on the change log through the native write API
    // and carry no replication old-image, so the sequencer keeps the current row per key itself
    // (see `TableExec::library_rows`).
    library_mode: bool,
    // Do not read the change log until `ReleaseReads` (see the command). A restore registers its
    // shapes one at a time, and a sequencer reading while it does would consume — and checkpoint
    // past — changes that a shape registered a moment later never sees.
    hold_reads: bool,
    // Where an envelope the sequencer cannot process is recorded, and how the engine is latched
    // broken for it (ADR-0010).
    fail_closed: FailClosed,
    pending_budget: Arc<PendingBudget>,
    shutdown: crate::shutdown::ShutdownToken,
) -> SequencerHandle {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let processed = Arc::new(std::sync::Mutex::new(start.clone()));
    let stats = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let node_states = Arc::new(std::sync::Mutex::new(HashMap::new()));
    // Registered before the spawn: the shutdown wait must never see "no parties" in the window
    // between deciding to run a sequencer and the task existing.
    let party = shutdown.party("sequencer");
    tokio::spawn(sequencer_loop(
        ds,
        tables,
        start,
        restore_highwater,
        catalog_tx,
        cmd_rx,
        processed.clone(),
        stats.clone(),
        node_states.clone(),
        subq,
        trace_tx,
        arr,
        arr_gates,
        sequenced,
        library_mode,
        hold_reads,
        fail_closed,
        pending_budget,
        shutdown,
        party,
    ));
    SequencerHandle { cmd_tx, processed, stats, node_states }
}

/// Rebuild + publish the merged node-state map and per-table stats to the sequencer's shared
/// handles and, when anyone is subscribed to `/trace`, broadcast the merged map (plus the
/// subquery registry's summaries) as a `{"type":"state"}` event.
pub(crate) async fn publish_all(
    execs: &HashMap<String, TableExec>,
    offset: &str,
    emitted: &HashMap<String, u64>,
    stats: &std::sync::Mutex<HashMap<TableRef, TableStats>>,
    node_states: &std::sync::Mutex<HashMap<String, NodeStateSummary>>,
    subqueries: &Arc<Mutex<SubqueryRegistry>>,
    trace_tx: &tokio::sync::broadcast::Sender<Arc<String>>,
) {
    let mut stats_map = HashMap::new();
    let mut merged: HashMap<String, NodeStateSummary> = HashMap::new();
    for exec in execs.values() {
        stats_map.insert(exec.ts.table.clone(), stats_of(exec));
        merged.extend(build_node_states(
            &exec.ts,
            offset,
            exec.envelopes_total,
            &exec.shapes,
            &exec.families,
            &exec.family_of,
            &exec.aggregates,
            &exec.circuit_aggs,
            emitted,
        ));
    }
    *stats.lock().unwrap() = stats_map;
    *node_states.lock().unwrap() = merged.clone();
    if trace_tx.receiver_count() == 0 {
        return;
    }
    let mut ev_nodes = merged;
    for (id, s) in subqueries.lock().await.state_summaries() {
        ev_nodes.insert(id, s);
    }
    if let Ok(json) = serde_json::to_string(&crate::trace::StateEvent::new(ev_nodes)) {
        let _ = trace_tx.send(Arc::new(json));
    }
}

/// Per-table executor state owned by the sequencer: the routing structures a table's changes fan
/// out through, plus any in-flight (pending) shape creations buffering deltas.
pub(crate) struct TableExec {
    pub(crate) ts: TableSchema,
    pub(crate) shapes: HashMap<String, StandaloneShape>,
    pub(crate) shape_index: StandaloneIndex,
    pub(crate) families: HashMap<Vec<usize>, KeyRouter>,
    pub(crate) family_of: HashMap<String, (Vec<usize>, u64, Row)>,
    pub(crate) aggregates: HashMap<String, AggShape>,
    /// Necessary-conjunct index over the aggregates' predicates (same structure as
    /// `shape_index`): per change only candidate aggregates are folded, so aggregate count
    /// stops being a linear per-change term. Match-all / un-indexable predicates land on the
    /// index's scan list and stay always-candidates.
    pub(crate) agg_index: StandaloneIndex,
    /// Circuit-served COUNT aggregates on this table (see [`CircuitAgg`]).
    pub(crate) circuit_aggs: HashMap<String, CircuitAgg>,
    pub(crate) pending: HashMap<String, PendingShape>,
    pub(crate) envelopes_total: u64,
    /// **Library mode only** — the current row per primary key, as last seen on the change log.
    ///
    /// Stays empty (and unallocated) in Postgres mode, because only [`Self::stamp_before_image`]
    /// ever writes to it and the sequencer calls that only when there is no Postgres. In Postgres
    /// mode the system of record supplies the before-image on every envelope (`REPLICA IDENTITY
    /// FULL`) — which is exactly why the engine's hot path holds no table copy. Library mode has
    /// no such source: the native write API takes `(table, op, pk, row)` and a delete/update
    /// carries no prior row, so the retraction half of every Z-set delta would be missing and a
    /// deleted row could never leave a shape.
    ///
    /// Scope: this is the sequencer's view of the change log as it consumes it, and it is EXACT
    /// from boot rather than best-effort. It is not persisted, but it does not need to be — library
    /// mode has no catalog checkpoint to resume from (`apply_catalog` runs only on the Postgres
    /// boot), so a starting process replays the log from `LogPosition::start()` and rebuilds the
    /// whole view before it serves anything. The one reader this cannot serve is
    /// `replay_changes_until`, which reads the log at a DORMANT SHAPE's resume position while
    /// the view is at the head; that path decides membership absolutely instead
    /// (`output::absolute_envelope`).
    pub(crate) library_rows: HashMap<String, serde_json::Value>,
}

impl TableExec {
    pub(crate) fn new(ts: TableSchema) -> TableExec {
        TableExec {
            ts,
            shapes: HashMap::new(),
            shape_index: StandaloneIndex::default(),
            families: HashMap::new(),
            family_of: HashMap::new(),
            aggregates: HashMap::new(),
            agg_index: StandaloneIndex::default(),
            circuit_aggs: HashMap::new(),
            pending: HashMap::new(),
            envelopes_total: 0,
            library_rows: HashMap::new(),
        }
    }

    /// Give a library-mode envelope the before-image a replicated one would already carry, and
    /// record its after-image for the next change to the same key. Called by the sequencer for
    /// every change-log envelope **when the engine runs without Postgres**, before anything else
    /// looks at it, so a library-mode change is indistinguishable from a replicated one from
    /// `apply_envelope` downwards.
    ///
    /// An envelope that already carries an `old` keeps it — a producer that knows the prior row is
    /// always believed over this cache.
    pub(crate) fn stamp_before_image(&mut self, env: &mut Envelope) {
        if env.old.is_none() {
            env.old = self.library_rows.get(&env.key).cloned();
        }
        match env.headers.operation.as_str() {
            "delete" => {
                self.library_rows.remove(&env.key);
            }
            _ => {
                // An insert/update with no row body says nothing about the key's current value;
                // dropping the remembered one would only lose the next retraction.
                if let Some(v) = env.value.as_ref() {
                    self.library_rows.insert(env.key.clone(), v.clone());
                }
            }
        }
    }
}

/// A shape between `BeginShape` and `ActivateShape`: buffers every processed delta of its table so
/// activation can replay exactly what the backfill snapshot did not see (through the gate).
pub(crate) struct PendingShape {
    pub(crate) num_id: u64,
    pub(crate) stream_path: String,
    pub(crate) pred: Arc<CompiledPredicate>,
    pub(crate) out_cols: Option<Arc<Vec<usize>>>,
    pub(crate) kind: CreateKind,
    pub(crate) buffered: SpillQueue<Envelope>,
    pub(crate) attempt_id: Option<u64>,
}

impl crate::heap_size::HeapSize for PendingShape {
    fn heap_bytes(&self) -> usize {
        self.stream_path.heap_bytes() + self.buffered.heap_bytes()
    }
}

/// Get (or lazily create) the executor for `table`; `None` if `table` is not a known table's
/// **canonical** `schema.name`.
///
/// `execs` is keyed by that canonical string, not by [`TableRef`]: every caller already holds it —
/// the envelope's `type` on the hot path, `cmd.table.as_str()` off it — so the steady-state lookup
/// is a plain `&str` probe with no parse and no allocation.
///
/// **Strict, deliberately.** A non-canonical spelling (a bare `users`) is refused rather than
/// resolved, because resolving it here would be resolved in only HALF the engine: the live fan-out
/// would route it while `replay_changes_until` — the dormant-reactivation / retained-stream
/// catch-up — compares `env.type_ != table.as_str()` and would skip the very same envelopes, so a
/// shape's live stream and its replayed stream would disagree. No legitimate writer produces a
/// non-canonical `type`: the replication ingestor stamps `TableRef::to_string()`, and library-mode
/// writes go through the protocol's `toTableEnvelope`/`canonicalTable`. One that somehow appears is
/// therefore not a routing question but corrupt storage, and [`resolve_exec`] parks the sequencer on
/// it (ADR-0010) — it is the caller, not this function, that tells that apart from a table the engine
/// simply does not compile.
pub(crate) fn exec_for<'a>(
    execs: &'a mut HashMap<String, TableExec>,
    tables: &SharedTables,
    table: &str,
) -> Option<&'a mut TableExec> {
    if !execs.contains_key(table) {
        // Cold miss: resolve the schema registry (keyed by `TableRef`), but only for a spelling
        // that IS already canonical — `parse` alone would accept the bare-name sugar.
        let tref = TableRef::parse(table).ok().filter(|t| t.as_str() == table)?;
        let ts = tables.read().unwrap().get(&tref).cloned()?;
        execs.insert(tref.to_string(), TableExec::new(ts));
    }
    execs.get_mut(table)
}

/// The engine's single LSN-ordered executor: consumes the global `changes` stream in commit order
/// and dispatches each envelope to its table's executor. Each transaction's shape appends are
/// flushed **before the next transaction is processed**, so every shape stream reflects source
/// transactions atomically and in commit order — cross-table included (Electric's
/// `ShapeLogCollector` pattern; the property the old per-table tailers lost).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn sequencer_loop(
    ds: DsClient,
    tables: SharedTables,
    start: LogPosition,
    // The `(lsn, seq)` de-duplication highwater restored with `start` (ADR-0003).
    restore_highwater: Option<(u64, u64)>,
    catalog_tx: CatalogWriter,
    mut cmd_rx: mpsc::UnboundedReceiver<SequencerCmd>,
    processed: Arc<std::sync::Mutex<LogPosition>>,
    stats: Arc<std::sync::Mutex<HashMap<TableRef, TableStats>>>,
    node_states: Arc<std::sync::Mutex<HashMap<String, NodeStateSummary>>>,
    subq: SubqueryHandle,
    trace_tx: tokio::sync::broadcast::Sender<Arc<String>>,
    arr: Option<crate::arrangements::Arrangements>,
    arr_gates: HashMap<TableRef, crate::pg::SnapshotGate>,
    sequenced: Option<Arc<crate::pg::SequencedXids>>,
    library_mode: bool,
    hold_reads: bool,
    fail_closed: FailClosed,
    pending_budget: Arc<PendingBudget>,
    shutdown: crate::shutdown::ShutdownToken,
    // Held for the task's lifetime: dropping it is what tells the shutdown "the sequencer is done".
    _party: crate::shutdown::ShutdownParty,
) {
    let mut execs: HashMap<String, TableExec> = HashMap::new();
    // False until `ReleaseReads` for a held sequencer (see `spawn_sequencer`). Commands are served
    // either way — registering the restored shapes is exactly what a held sequencer is for.
    let mut reading = !hold_reads;
    let mut pos = start;
    // Offset checkpointing: persist the processed position (the restart replay start) at most
    // every ~2s of change — and ALWAYS the moment a segment boundary is crossed, so a restart
    // resumes on the segment the log actually moved to.
    let mut last_ckpt = std::time::Instant::now();
    let mut ckpt_pos = pos.clone();
    // The highwater the last checkpoint carried. While a transaction is HELD the position is
    // pinned, so the position alone stops changing — but transactions completed before the hold
    // keep advancing the highwater, and that progress has to reach the catalog or a crash
    // re-applies them (ADR-0003).
    let mut ckpt_hw: Option<(u64, u64)> = restore_highwater;
    // The rotation pointer this segment carried (ADR-0006). It can arrive in a batch that is not
    // yet flagged `closed` — the pointer append and the close are two requests — so it is
    // remembered until the close actually lands, and the segment is only left once BOTH are in.
    let mut rotate_to: Option<u32> = None;
    // Envelopes appended per shape id — the counters behind the per-node state summaries.
    let mut emitted: HashMap<String, u64> = HashMap::new();
    // De-duplication highwater: the ingestor's delivery is at-least-once (unacknowledged commits
    // re-deliver after a reconnect), and deltas are NOT idempotent for aggregates/subquery
    // weights. Every ingestor envelope carries (commit lsn, seq = position in txn), strictly
    // increasing on the single ordered log, so anything at/below the highwater has already been
    // applied and is skipped. Envelopes without both stamps (library mode) bypass this.
    let mut highwater: Option<(u64, u64)> = restore_highwater;

    // The TRAILING RUN of a page whose last envelope is not marked `headers.last` (ADR-0003).
    //
    // Durable-streams exposes each append atomically, so a commit appended in several chunks
    // arrives as several pages. Splitting on `(txid, lsn)` alone would make chunk 1 look like a
    // whole transaction and flush it to shape streams on its own — a subscriber would see a
    // fraction of a commit, which per-transaction atomic emission forbids. So an unterminated
    // trailing run is HELD here and carried into the next read, and the transaction is processed
    // (and flushed) only once the marker arrives.
    let mut held: Option<super::held::Transaction> = None;
    // Where a restart must resume while a run is held: the read position from BEFORE the page the
    // held run started in. `processed` (and therefore the checkpoint, and therefore the segment
    // deletion floor) never moves past it, so a crash re-reads the whole held transaction. The read
    // cursor `pos` moves on normally — only what is *published* is pinned.
    let mut held_from: Option<LogPosition> = None;
    // When the current hold started, and how many times it has been reported. A hold is normal and
    // short (the ingestor is appending the next chunk), but it freezes `processed` — the restart
    // point, the convergence barrier and the segment-deletion floor — so a hold that does NOT end
    // has to be visible rather than looking like an idle engine.
    let mut held_since: Option<std::time::Instant> = None;
    let mut held_warnings: u32 = 0;
    // PARKED (ADR-0010): an envelope the schema says this engine should be able to process would not
    // decode, so the sequencer stopped reading rather than step over a change a shape needed. It keeps
    // serving commands — the epoch reset's purges and its `Jump` are what recovers — and publishes and
    // checkpoints nothing past the envelope. Distinct from `!reading`, which a HELD restore sequencer
    // also is (and which has read nothing at all).
    let mut parked = false;
    // Tables whose pre-drift envelopes have already been reported, per schema digest: a migrating
    // transaction can outrun the sequencer by thousands of changes, and each of them is the same
    // fact. One line per (table, schema) per sequencer.
    let mut stale_schema_reported: HashSet<(String, u64)> = HashSet::new();
    // The same, for tables the engine does not compile at all (dropped, or parked unresolved).
    let mut unknown_table_reported: HashSet<String> = HashSet::new();

    loop {
        let (read_path, read_off) = (pos.path(), pos.offset.clone());
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => match cmd {
                Some(SequencerCmd::BeginShape { table, shape_id, num_id, stream_path, pred, out_cols, kind, attempt, ack }) => {
                    // A purge can overtake dispatch of a detached replay owner. Never register its
                    // cancelled command after RemoveShape already removed the lifecycle record.
                    if attempt.as_ref().is_some_and(|a| a.is_cancelled()) {
                        continue;
                    }
                    let attempt_id = attempt.as_ref().map(|a| a.id());
                    match exec_for(&mut execs, &tables, table.as_str()) {
                        Some(exec) => {
                            if exec.pending.contains_key(&shape_id) {
                                tracing::error!(%shape_id, "begin_shape: shape already pending");
                                continue;
                            }
                            exec.pending.insert(shape_id, PendingShape {
                                num_id, stream_path, pred, out_cols, kind,
                                buffered: SpillQueue::new(pending_budget.clone()), attempt_id,
                            });
                        }
                        None => tracing::error!("begin_shape: unknown table '{table}'"),
                    }
                    let source_floor = highwater.map(|(lsn, seq)| crate::ds::SourcePosition { lsn, seq });
                    let _ = ack.send(ShapeRegistration { position: pos.clone(), source_floor });
                }
                Some(SequencerCmd::ActivateShape { table, shape_id, gate, source_floor, agg_seed, emitted_seed, attempt, ready }) => {
                    let res = if attempt.as_ref().is_some_and(|a| a.is_cancelled()) {
                        Err(anyhow::anyhow!("replay attempt was cancelled"))
                    } else if execs.get(table.as_str()).and_then(|e| e.pending.get(&shape_id))
                        .is_some_and(|p| p.attempt_id != attempt.as_ref().map(|a| a.id())) {
                        Err(anyhow::anyhow!("stale replay activation"))
                    } else { activate_shape(
                        &ds, &mut execs, &table, &shape_id, gate, source_floor, agg_seed, emitted_seed, &mut emitted,
                        &shutdown, attempt.as_ref(), library_mode,
                    ).await };
                    if let Err(e) = &res {
                        tracing::error!("activate_shape failed: {e:#}");
                    }
                    let _ = ready.send(res);
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::AbortShape { table, shape_id, attempt_id }) => {
                    if let Some(exec) = execs.get_mut(table.as_str())
                        && exec.pending.get(&shape_id).is_some_and(|p| p.attempt_id == attempt_id) {
                        exec.pending.remove(&shape_id);
                    }
                }
                Some(SequencerCmd::DeactivateShape { table, shape_id, resp }) => {
                    // Capture-and-unregister is atomic w.r.t. envelope processing (commands run
                    // between fully-flushed transactions), so the shape's stream is complete up to
                    // the PUBLISHED position — which is the read cursor unless a transaction is
                    // being held mid-append (ADR-0003), in which case it is where that run began.
                    // Handing back the read cursor there would park the shape past a transaction it
                    // never saw, and its reactivation replay would start after those rows. Resuming
                    // from the pin instead re-reads the completed run, which is idempotent: the
                    // replay appends absolute per-pk rows.
                    let gate = execs.get_mut(table.as_str()).and_then(|exec| {
                        if let Some(shape) = exec.shapes.remove(&shape_id) {
                            exec.shape_index.remove(&shape_id);
                            Some((shape.gate, shape.source_floor))
                        } else if let Some((key_cols, num_id, key_tuple)) = exec.family_of.remove(&shape_id) {
                            let mut gate = None;
                            if let Some(router) = exec.families.get_mut(&key_cols) {
                                if let Some(routed) = router.index.get_mut(&key_tuple) {
                                    if let Some(pos) = routed.iter().position(|rs| rs.num_id == num_id) {
                                        let shape = routed.remove(pos);
                                        gate = Some((shape.gate, shape.source_floor));
                                    }
                                    if routed.is_empty() {
                                        router.index.remove(&key_tuple);
                                    }
                                }
                                if router.index.is_empty() {
                                    exec.families.remove(&key_cols);
                                }
                            }
                            gate
                        } else {
                            None // unknown, pending, or an aggregate — not parkable from here
                        }
                    });
                    if gate.is_some() {
                        emitted.remove(&shape_id);
                    }
                    let _ = resp.send(gate.map(|(g, floor)| (published(&pos, &held_from), g, floor)));
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::RemoveShape { table, shape_id }) => {
                    if let Some(exec) = execs.get_mut(table.as_str()) {
                        exec.pending.remove(&shape_id);
                        if exec.circuit_aggs.remove(&shape_id).is_some() {
                            // a circuit-served COUNT — nothing else to unwind
                        } else if exec.aggregates.remove(&shape_id).is_some() {
                            // an aggregation shape — drop its conjunct-index entry too
                            exec.agg_index.remove(&shape_id);
                        } else if exec.shapes.remove(&shape_id).map(|_| exec.shape_index.remove(&shape_id)).is_none()
                            && let Some((key_cols, num_id, key_tuple)) = exec.family_of.remove(&shape_id)
                            && let Some(router) = exec.families.get_mut(&key_cols)
                        {
                            // Drop the shape from its key's routing list (the shape stream is torn
                            // down elsewhere); discard the router once it routes to no shapes.
                            if let Some(routed) = router.index.get_mut(&key_tuple) {
                                routed.retain(|rs| rs.num_id != num_id);
                                if routed.is_empty() {
                                    router.index.remove(&key_tuple);
                                }
                            }
                            if router.index.is_empty() {
                                exec.families.remove(&key_cols);
                            }
                        }
                    }
                    emitted.remove(&shape_id);
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::ResetTable { table }) => {
                    if execs.remove(table.as_str()).is_some() {
                        tracing::warn!("sequencer: dropped the executor for '{table}' (schema drift)");
                    }
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::CreateCircuitAgg { table, shape_id, stream_path, constraints, ready }) => {
                    let res = create_circuit_agg(
                        &ds, arr.as_ref(), &mut execs, &tables, &table, &shape_id, &stream_path, constraints,
                        &shutdown,
                    )
                    .await;
                    if res.is_ok() {
                        emitted.insert(shape_id.clone(), 1);
                    }
                    let _ = ready.send(res);
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::ReleaseReads { done }) => {
                    reading = true;
                    let _ = done.send(());
                }
                Some(SequencerCmd::Discard { done }) => {
                    tracing::info!("sequencer: discarded before it read anything (a catalog restore was rolled back)");
                    let _ = done.send(());
                    break;
                }
                Some(SequencerCmd::Jump { pos: to, done }) => {
                    tracing::warn!(
                        "sequencer: restarting the change-log replay at {to} (epoch reset); dropping {} table \
                         executor(s) and everything they routed",
                        execs.len()
                    );
                    // Everything held describes the epoch that just ended: its shapes are retired and
                    // its segments are never read again. Dropping the executors drops every pending
                    // creation with them, so a create still in flight fails its activation ("no
                    // executor for table") and rolls itself back.
                    execs.clear();
                    emitted.clear();
                    pos = to;
                    held = None;
                    held_from = None;
                    held_since = None;
                    held_warnings = 0;
                    metrics().sequencer_held_run.store(0, Ordering::Relaxed);
                    // The pointer belonged to the segment just left; following it from the new one
                    // would cross to a segment nothing has read.
                    rotate_to = None;
                    highwater = None;
                    // Record the new replay start HERE, and from this task: the catalog writer is a
                    // FIFO, so a checkpoint this sequencer writes after resuming is necessarily
                    // ordered behind it. The engine cannot make that promise — its `Offset` and the
                    // first post-jump periodic checkpoint would race, and the fold is last-wins, so a
                    // stale one would lower the durable start again.
                    catalog_tx.send(CatalogEvent::Offset { pos: pos.clone(), highwater: None });
                    ckpt_pos = pos.clone();
                    ckpt_hw = None;
                    last_ckpt = std::time::Instant::now();
                    *processed.lock().unwrap() = pos.clone();
                    // A PARKED sequencer reads again — that is what the reset is for. One still HELD
                    // by a catalog restore (ADR-0009) stays held: its `ReleaseReads` is the restore's
                    // to send, and it will start from the new position when it arrives.
                    if parked {
                        reading = true;
                    }
                    parked = false;
                    // Acked only once the position is on its way to the catalog and reads are set to
                    // resume, so the reset knows both are true when it returns.
                    let _ = done.send(());
                    publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                }
                Some(SequencerCmd::DumpNode { table, node_id, resp }) => {
                    let val =
                        execs.get(table.as_str()).and_then(|exec| dump_node_json(exec, &pos.to_string(), &emitted, &node_id));
                    let _ = resp.send(val);
                }
                Some(SequencerCmd::MemBytes { resp }) => {
                    // On-demand only (see the variant's doc comment): this sums `exec_heap_bytes`
                    // across every live table executor, which is exactly the walk `stats_of` used
                    // to do on every processed batch before it moved here.
                    let total: usize = execs.values().map(exec_heap_bytes).sum();
                    let _ = resp.send(total);
                }
                None => break,
            },
            // Graceful shutdown. Placed AFTER commands (so anything already queued is still
            // answered — a create waiting on `ready` gets its answer rather than a dropped channel)
            // and BEFORE the read, so the change-log long-poll below is abandoned at once instead
            // of holding the pod's termination grace for its full window. Abandoning a read loses
            // nothing: `pos` is only advanced inside the branch body, so the next boot re-reads
            // from the checkpoint written just below.
            _ = shutdown.wait() => {
                tracing::info!("sequencer: shutdown requested; checkpointing at {}", published(&pos, &held_from));
                break;
            }
            res = read_change_log_page(&ds, &read_path, &read_off), if reading => match res {
                Ok(Some(rr)) => {
                    let next = rr.next_offset.clone();
                    // How much this read delivered, BEFORE control envelopes are filtered out: a
                    // closed segment is only left once a read comes back empty, which is the proof
                    // that everything in it has been consumed.
                    let delivered = rr.envelopes.len();
                    let advanced = rr.next_offset.as_deref().is_some_and(|n| n != pos.offset);
                    if let Some(n) = rr.next_offset { pos.offset = n; }
                    // The transaction splitter needs commit-end metadata. Strip all other
                    // change-log control envelopes before it sees the page, including rotation
                    // pointers (ADR-0006).
                    let mut envs = rr.envelopes;
                    if let Some(n) = crate::changelog::rotation_target_in(&envs) {
                        rotate_to = Some(n);
                    }
                    envs.retain(|e| !crate::changelog::is_control(e) || crate::changelog::is_commit_end(e));
                    // Where a failure in THIS page must rewind to, kept separately from `held_from`:
                    // that pin is cleared the moment a held run completes on this page, and a later
                    // transaction failing must still re-read the completed run, whose appends went out
                    // from here (ADR-0010).
                    //
                    // Captured before the orphan-fragment branch below, so a failure on a page that
                    // DISCARDED a held fragment rewinds to that fragment's page rather than to this
                    // one. Deliberately conservative: the fragment was never emitted, so re-reading it
                    // costs a page and cannot double-apply (the highwater fences what was applied).
                    let held_replay_from = held_from.clone();
                    let page = tokio::select! {
                        biased;
                        result = prepare_transactions(envs, held.take(), pending_budget.clone()) => result,
                        _ = shutdown.wait() => {
                            pos = held_replay_from.clone().unwrap_or_else(|| LogPosition { segment: pos.segment, offset: read_off.clone() });
                            held_from = held_replay_from;
                            break;
                        }
                    };
                    let mut failure = None;
                    let ready = match page {
                        Ok(page) => {
                            held = page.held;
                            if let Some(run) = &held {
                                if page.new_hold {
                                    held_from = Some(LogPosition { segment: pos.segment, offset: read_off.clone() });
                                    held_since = Some(std::time::Instant::now());
                                    held_warnings = 0;
                                }
                                metrics().sequencer_held_run.store(1, Ordering::Relaxed);
                                let since = *held_since.get_or_insert_with(std::time::Instant::now);
                                if since.elapsed() >= HELD_RUN_WARN_AFTER * (held_warnings + 1) {
                                    held_warnings += 1;
                                    tracing::warn!(txid = ?run.key.0, lsn = ?run.key.1, envelopes = run.count,
                                        elapsed = ?since.elapsed(), position = %published(&pos, &held_from),
                                        "sequencer transaction remains incomplete; replay position is pinned");
                                }
                            } else {
                                // Completed input is processed and flushed before this pin is published.
                                held_from = None;
                                held_since = None;
                                held_warnings = 0;
                                metrics().sequencer_held_run.store(0, Ordering::Relaxed);
                            }
                            page.ready
                        }
                        Err(error) => {
                            failure = Some(held_input_failure((None, None), &error));
                            Vec::new()
                        }
                    };
                    // Split the read batch into transactions (runs of equal (txid, lsn) — the
                    // ingestor appends whole commits contiguously, in commit order) and flush each
                    // transaction's appends before processing the next: atomic per-transaction
                    // emission, across tables. Every run left here is COMPLETE: it ends on an
                    // envelope carrying `headers.last`, so a commit appended in several chunks
                    // (ADR-0003) is processed once, whole, not chunk by chunk.
                    let mut touched = false;
                    // The envelope this page could not process, if any (ADR-0010): set once, and
                    // everything after it — the count fold, the flush, the publication, the
                    // checkpoint — is skipped rather than done with a hole in it.
                    let mut input_interrupted = false;
                    let mut page_envelope_offset = 0;
                    for mut transaction in ready {
                        // The de-duplication highwater moves only once the WHOLE transaction is
                        // through: a failure part-way restores it, so the replay re-applies the
                        // transaction from its first envelope rather than from after the prefix that
                        // did work.
                        let txn_highwater = highwater;
                        let (txid, lsn) = transaction.key.clone();
                        let validated = tokio::select! {
                            biased;
                            result = transaction.validate() => result,
                            _ = shutdown.wait() => {
                                input_interrupted = true;
                                break;
                            }
                        };
                        if let Err(error) = validated {
                            failure = Some(held_input_failure(transaction.key.clone(), &error));
                            break;
                        }
                        // Note BEFORE fan-out: any snapshot paired with an already-produced feed
                        // offset must include this transaction, even while its backend is invisible.
                        if let (Some(seen), Some(xid)) = (&sequenced, txid.as_deref().and_then(|t| t.parse::<u64>().ok())) {
                            seen.note(xid, transaction.table_names());
                        }
                        // Stage this transaction's counts deltas for the dbsp pipelines, to be applied
                        // once every envelope has fanned out — the circuit must never absorb a prefix
                        // of a transaction whose fan-out then failed (it has no runtime rebuild, so
                        // there is no way back). The counts layer re-checks its own (lsn, seq)
                        // highwater, so staging pre-dedup envelopes is safe.
                        let mut txn_arr_deltas = Vec::new();
                        let mut txn_pending: HashMap<String, Vec<Envelope>> = HashMap::new();
                        let mut envelope_offset = page_envelope_offset;
                        loop {
                            // Once processing starts, graceful shutdown finishes this transaction:
                            // its earlier envelopes may already have enqueued membership flips.
                            let mut chunk = match transaction.next_chunk().await {
                                Ok(Some(chunk)) => chunk,
                                Ok(None) => break,
                                Err(error) => {
                                    failure = Some(held_input_failure(transaction.key.clone(), &error));
                                    break;
                                }
                            };
                            // Validate the arrangement input for this chunk before mutating any
                            // executor. All arrangement changes remain staged until the final chunk.
                            if let Some(arr) = &arr {
                            for (k, env) in chunk.iter().enumerate() {
                                if crate::changelog::is_control(env) {
                                    continue;
                                }
                                match stamped_delta_for_arrangements(&tables, arr, &arr_gates, env) {
                                    Ok(Some(d)) => txn_arr_deltas.push(d),
                                    // Not a counted table, an empty delta, fenced out by the seed
                                    // gate, or an envelope from before a drift (ADR-0010).
                                    Ok(None) => {}
                                    Err(e) => {
                                        failure = Some(ChangeLogFailure::of(env, envelope_offset + k, &e));
                                        break;
                                    }
                                }
                            }
                            }
                            if failure.is_some() {
                                break;
                            }
                        for (k, env) in chunk.iter_mut().enumerate() {
                            // Skip redelivered changes (see `highwater` above).
                            let pos = match (env.headers.lsn.as_deref(), env.headers.seq) {
                                (Some(l), Some(seq)) => Some((crate::pg::lsn_to_u64(l), seq)),
                                _ => None,
                            };
                            if let (Some(p), Some(hw)) = (pos, highwater)
                                && p <= hw
                            {
                                tracing::debug!("sequencer: skipping duplicate change at {p:?}");
                                continue;
                            }
                            if crate::changelog::is_commit_end(env) {
                                if let Some(p) = pos { highwater = Some(p); }
                                continue;
                            }
                            // Route the envelope to an executor, under THE SCHEMA FENCE (ADR-0010):
                            // ready to decode, consumed without decoding (the only two reasons there
                            // are), or fatal.
                            match resolve_exec(&mut execs, &tables, env) {
                                Resolve::Ready => {}
                                Resolve::Consume(why) => {
                                    // CONSUMED, deliberately: no shape can want this change, so the
                                    // position and the highwater advance and a restart does not come
                                    // back to it. Counted, and reported once per cause — a migration
                                    // (or a dropped table) can orphan thousands of changes, and each
                                    // of them is the same fact.
                                    match why {
                                        Consume::PreDrift(digest) => {
                                            metrics().sequencer_stale_schema_skipped.fetch_add(1, Ordering::Relaxed);
                                            if stale_schema_reported.insert((env.type_.clone(), digest)) {
                                                tracing::warn!(
                                                    "sequencer: skipping changes to '{}' that were decoded under \
                                                     schema {} — a drift has replaced it (ADR-0005) and every \
                                                     dependent shape is retired, so these changes have no consumer \
                                                     left. Counted as sequencer_stale_schema_skipped_total.",
                                                    env.type_,
                                                    crate::schema::digest_hex(digest)
                                                );
                                            }
                                        }
                                        Consume::TableGone => {
                                            metrics().sequencer_unknown_table_skipped.fetch_add(1, Ordering::Relaxed);
                                            if unknown_table_reported.insert(env.type_.clone()) {
                                                tracing::warn!(
                                                    "sequencer: skipping changes to '{}' — the engine does not \
                                                     compile that table (dropped, or parked unresolved — ADR-0005), \
                                                     so its dependents are retired and these changes have no \
                                                     consumer left. Counted as \
                                                     sequencer_unknown_table_skipped_total.",
                                                    env.type_
                                                );
                                            }
                                        }
                                    }
                                    if let Some(p) = pos { highwater = Some(p); }
                                    continue;
                                }
                                Resolve::Fatal(e) => {
                                    failure = Some(ChangeLogFailure::of(env, envelope_offset + k, &e));
                                    break;
                                }
                            }
                            let exec = execs.get_mut(env.type_.as_str()).expect("resolved above");
                            // LIBRARY MODE: no Postgres wrote this change, so nothing stamped a
                            // before-image on it. Fill it in from the sequencer's own per-key view
                            // (`TableExec::library_rows`) HERE — after the de-duplication highwater
                            // (a re-delivered duplicate must never fold into the view twice) and
                            // ahead of everything downstream: the pending-shape buffers, the
                            // fan-out, the aggregate folds. From this point the envelope is
                            // indistinguishable from a replicated one.
                            //
                            // The counts pipelines were fed above, from the un-stamped page. That
                            // is not a gap: the circuit tier seeds from a Postgres snapshot and
                            // refuses to start without a `pg_url`, so `arr` is always `None` here
                            // in library mode.
                            if library_mode {
                                exec.stamp_before_image(env);
                            }
                            // Buffer for in-flight creations on this table: their `BeginShape` was
                            // acknowledged before the creator's snapshot, so everything the
                            // snapshot cannot contain lands in the buffer.
                            for pending in exec.pending.values_mut() {
                                if !pending.buffered.is_failed()
                                    && let Err(e) = pending.buffered.push(env) {
                                    // The create/replay owner observes this latched refusal at
                                    // activation and rolls back. Live shapes remain maintainable;
                                    // a dormant retry retains its original history resume pin.
                                    tracing::error!(stream = %pending.stream_path, error = %e, "pending shape buffering failed");
                                }
                            }
                            if let Err(e) = process_envelope(
                                &exec.ts, &exec.shapes, &exec.shape_index, &exec.families,
                                &mut exec.aggregates, &exec.agg_index, env.clone(), &mut txn_pending,
                                &subq, &trace_tx, library_mode,
                            )
                            .await
                            {
                                // The schema fence says this envelope IS ours, so failing to process
                                // it is an engine bug or corrupt storage — never something to step
                                // over, which would leave a shape silently short of a change. Stop.
                                failure = Some(ChangeLogFailure::of(env, envelope_offset + k, &e));
                                break;
                            }
                            exec.envelopes_total += 1;
                            touched = true;
                            if let Some(p) = pos {
                                highwater = Some(p);
                            }
                        }
                            envelope_offset += chunk.len();
                            if failure.is_some() {
                                break;
                            }
                        }
                        if failure.is_some() || input_interrupted {
                            // Nothing of this transaction is applied further: no count fold (the
                            // deltas were only staged), no flush of the partial `txn_pending` (a
                            // subscriber must never see a fraction of a commit), no highwater.
                            highwater = txn_highwater;
                            break;
                        }
                        // Counts pipeline → circuit-served aggregates. Applied only now, once the
                        // whole transaction has fanned out.
                        let txn_count_deltas =
                            if let Some(arr) = &arr { arr.apply_batch(txn_arr_deltas).await } else { Vec::new() };
                        if !txn_count_deltas.is_empty() {
                            apply_count_deltas(
                                &mut execs, txn_count_deltas, txid.clone(), lsn.clone(), &mut txn_pending,
                                &trace_tx,
                            );
                        }
                        for (path, envs) in &txn_pending {
                            *emitted.entry(sid_of_path(path).to_string()).or_insert(0) += envs.len() as u64;
                        }
                        // Transaction boundary: every append of this commit lands before the next
                        // commit is processed.
                        flush_pending(&ds, txn_pending).await;
                        page_envelope_offset = envelope_offset;
                    }
                    if input_interrupted {
                        pos = held_replay_from.clone().unwrap_or_else(|| LogPosition { segment: pos.segment, offset: read_off.clone() });
                        held_from = held_replay_from;
                        break;
                    }
                    if let Some(mut failure) = failure {
                        // PARK (ADR-0010). Rewind the read cursor to where a replay must start: the
                        // page the held run began in when one was re-attached here (its completed
                        // appends went out from this page, so they have to be re-read), else this
                        // page's own start. `processed` was never advanced, so the published position
                        // — the restart point, `GET /tables/{n}/offset`, the deletion floor — already
                        // agrees with it.
                        match held_replay_from {
                            Some(from) => {
                                pos = from.clone();
                                held_from = Some(from);
                            }
                            None => pos.offset = read_off,
                        }
                        failure.position = published(&pos, &held_from);
                        // Stop reading, keep serving commands: the epoch reset's purges and its
                        // `Jump` are the recovery, and both arrive as commands.
                        reading = false;
                        parked = true;
                        *fail_closed.failure.lock().unwrap() = Some(failure.clone());
                        // Latch the engine broken so `/ready` says `degraded` and every shape route
                        // refuses, rather than serving shapes nothing maintains any more. NEVER
                        // auto-reset: `EpochBreakReason::needs_operator`.
                        fail_closed.epoch.latch(EpochBreakReason::ChangeLogUnprocessable);
                        tracing::error!(
                            "CHANGE LOG UNPROCESSABLE at {} (table '{}', key '{}', txid {:?}, lsn {:?}, envelope {} of \
                             transaction): {}. Processing or reading this input failed, and stepping over it would \
                             leave shapes silently short of a change. The sequencer is PARKED: it \
                             is not retried, no shape is maintained past this point, nothing further is published or \
                             checkpointed, and the engine reports `degraded`. Recovery is an operator's: \
                             POST /epoch/reset retires every shape and restarts the replay on a fresh change-log \
                             segment.",
                            failure.position,
                            failure.table,
                            failure.key,
                            failure.txid,
                            failure.lsn,
                            failure.envelope_offset,
                            failure.error,
                        );
                        continue;
                    }
                    // Publish the processed position only after the whole batch is fanned out +
                    // flushed — and never past a run still being HELD (ADR-0003): a restart must
                    // re-read the whole incomplete transaction, and `processed` is also what
                    // `GET /tables/{name}/offset` and the segment-deletion floor read.
                    if next.is_some() {
                        *processed.lock().unwrap() = published(&pos, &held_from);
                    }
                    // The segment ended (ADR-0006). Cross only once a read of it comes back EMPTY
                    // (or stops advancing): "closed" can arrive alongside a page of data, and
                    // leaving on that page would skip whatever a partial page left behind. A closed
                    // stream answers a long-poll instantly, so the confirming read costs one round
                    // trip per rotation. The crossing is checkpointed immediately — a 2 s-lazy
                    // checkpoint still naming the closed segment's tail would make a restart
                    // re-derive it.
                    let mut crossed = false;
                    if rr.closed && (delivered == 0 || !advanced) {
                        // The writer creates the successor before closing this segment. Check for
                        // it even when we saw a pointer so no checkpoint can advance onto a gap.
                        let successor = tokio::select! {
                            _ = shutdown.wait() => break,
                            result = crate::changelog::next_segment_for_reader(&ds, pos.segment) => result,
                        };
                        match successor {
                            Ok(n) => {
                                if rotate_to.take() != Some(n) {
                                    tracing::warn!(
                                        "sequencer: {} has no matching rotation pointer; verified {}",
                                        pos.path(), segment_path(n)
                                    );
                                }
                                tracing::info!("sequencer: {} closed; continuing on {}", pos.path(), segment_path(n));
                                pos = LogPosition::start_of(n);
                                *processed.lock().unwrap() = published(&pos, &held_from);
                                crossed = true;
                            }
                            Err(e) if crate::ds::is_stream_gone(&e) => {
                                fail_closed.report_missing_segment(&e);
                                reading = false;
                                parked = true;
                            }
                            Err(e) => {
                                tracing::warn!("sequencer: cannot verify the successor of {}: {e:#}; retrying", pos.path());
                                back_off(&shutdown, std::time::Duration::from_millis(500)).await;
                            }
                        }
                    }
                    let ckpt = published(&pos, &held_from);
                    // Either half moving is progress worth persisting: the position, or — while the
                    // position is pinned behind a held run — the de-duplication highwater.
                    let ckpt_moved = ckpt != ckpt_pos || highwater != ckpt_hw;
                    if crossed || (next.is_some() && ckpt_moved && last_ckpt.elapsed() >= std::time::Duration::from_secs(2)) {
                        ckpt_pos = ckpt.clone();
                        ckpt_hw = highwater;
                        last_ckpt = std::time::Instant::now();
                        // The de-duplication highwater rides WITH the position (ADR-0003): a crash
                        // after a prefix of a chunked commit was applied and checkpointed would
                        // otherwise re-apply that prefix on re-delivery, and aggregate/subquery
                        // weights are not idempotent under duplicates.
                        catalog_tx.send(CatalogEvent::Offset { pos: ckpt, highwater });
                    }
                    if touched {
                        publish_all(&execs, &pos.to_string(), &emitted, &stats, &node_states, &subq.registry, &trace_tx).await;
                    }
                }
                Ok(None) => {
                    tracing::warn!("sequencer: GET {read_path} reported a missing segment that HEAD found; retrying");
                    back_off(&shutdown, std::time::Duration::from_millis(200)).await;
                }
                Err(e) if crate::ds::is_stream_gone(&e) => {
                    fail_closed.report_missing_segment(&e);
                    reading = false;
                    parked = true;
                }
                Err(e) => {
                    tracing::warn!("sequencer read error on {read_path}: {e:#}; backing off");
                    back_off(&shutdown, std::time::Duration::from_millis(200)).await;
                }
            },
        }
    }
    drop(held);
    metrics().sequencer_held_run.store(0, Ordering::Relaxed);
    // The loop is only left on shutdown (or on the command channel closing, i.e. the engine going
    // away). Either way the batch it was in the middle of is fully fanned out and flushed — the
    // select only chooses at the TOP of the loop — so one last `Offset` makes the position (and the
    // de-duplication highwater riding with it) durable. Without it, everything since the last lazy
    // 2 s checkpoint would be replayed on the next boot: correct, but a needless storm, and for a
    // held run it would also re-read a transaction the ingestor never finished.
    //
    // A sequencer that never read has nothing to record: its position is still the one it was
    // started from, which the catalog already holds, and a restore being rolled back must not
    // append anything on its way out.
    if !reading && !parked {
        tracing::info!("sequencer: stopped before reading the change log; no checkpoint to write");
        return;
    }
    let ckpt = published(&pos, &held_from);
    catalog_tx.send(CatalogEvent::Offset { pos: ckpt.clone(), highwater });
    if parked {
        // The rewound position, which is AT the envelope that could not be processed and never past
        // it (ADR-0010) — so the next process re-derives the same park instead of stepping over it,
        // and the progress made before it (the highwater) is not replayed.
        tracing::info!("sequencer: stopped while parked at {ckpt} (highwater {highwater:?})");
        return;
    }
    tracing::info!("sequencer: stopped at {ckpt} (highwater {highwater:?})");
}

/// Why an envelope is CONSUMED without being decoded. There are exactly two reasons, and both say
/// the same thing: whatever could have wanted this change has been retired (ADR-0010).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Consume {
    /// It was decoded under a schema a drift has since replaced (ADR-0005).
    PreDrift(u64),
    /// Its table is not one the engine compiles: dropped, or parked unresolved. Same reasoning — the
    /// dependents went with it, and a table that comes back is a fresh backfill behind its own gate.
    TableGone,
}

/// What routing one envelope to an executor produced (ADR-0010).
pub(crate) enum Resolve {
    /// The executor exists and its schema is the one the envelope was decoded under: decode, and treat
    /// a failure as fatal.
    Ready,
    /// Consume it without decoding, for one of the two legitimate reasons.
    Consume(Consume),
    /// Not routable at all, and not for any reason the engine can explain: park.
    Fatal(anyhow::Error),
}

/// Get the executor for an envelope's table, applying the schema fence — the ONE place the live loop
/// decides whether an envelope is its to decode.
///
/// Refreshing a stale executor happens here too (it is the `ResetTable` a drift already sent, taken
/// early), so the caller sees a single answer per envelope and no table is resolved twice.
pub(crate) fn resolve_exec(execs: &mut HashMap<String, TableExec>, tables: &SharedTables, env: &Envelope) -> Resolve {
    if exec_for(execs, tables, &env.type_).is_none() {
        // Two very different things (see `exec_for`): a `type` that is not a canonical `schema.name`
        // at all — which NO producer the engine has can write, so the log itself is corrupt — and a
        // perfectly well-formed table the engine does not compile.
        return match TableRef::parse(&env.type_).ok().filter(|t| t.as_str() == env.type_) {
            Some(_) => Resolve::Consume(Consume::TableGone),
            None => Resolve::Fatal(anyhow::anyhow!(
                "change-log envelope names '{}', which is not a canonical schema.name. Every producer \
                 stamps one (the ingestor from `TableRef`, library-mode writes through `canonicalTable`), \
                 so this envelope was not written by this engine",
                env.type_
            )),
        };
    }
    match schema_fence_of(env, execs, tables) {
        SchemaFence::Decode => Resolve::Ready,
        SchemaFence::PreDrift(digest) => Resolve::Consume(Consume::PreDrift(digest)),
        SchemaFence::StaleExec => {
            // Exactly what `ResetTable` does: the executor is keyed by the OLD schema, so it is
            // dropped rather than patched and rebuilt from the (already swapped) shared view. Every
            // shape it routed to was retired by the same drift handler.
            tracing::warn!(
                "sequencer: dropped the executor for '{}' (schema drift; its ResetTable is still queued \
                 behind this page)",
                env.type_
            );
            execs.remove(env.type_.as_str());
            // Gone from the shared view in the moment since the fence read it ⇒ the table was dropped
            // or parked; consumed like any change on a table the engine no longer compiles.
            let Some(exec) = exec_for(execs, tables, &env.type_) else {
                return Resolve::Consume(Consume::TableGone);
            };
            if let Some(digest) = stamped_digest(env)
                && exec.ts.schema_digest != Some(digest)
            {
                return Resolve::Consume(Consume::PreDrift(digest));
            }
            Resolve::Ready
        }
    }
}

/// What the [`schema_fence`] says about one envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemaFence {
    /// The schema about to decode it is the one it was decoded under: process it, and treat a failure
    /// as fatal.
    Decode,
    /// The executor is stale — the SHARED schema is the envelope's, so a drift has swapped it and the
    /// `ResetTable` that drops this executor is still queued. Replace the executor, then decode.
    StaleExec,
    /// The envelope's digest disagrees with the current schema. A drift retired its dependent
    /// shapes, so it is consumed without being decoded.
    PreDrift(u64),
}

/// The ADR-0010 fence as a pure decision: `env` is the digest the envelope carries, `exec` the one
/// the executor about to process it was compiled from, `shared` the one the table's CURRENT compiled
/// schema has.
///
/// An envelope with no valid stamp is decoded strictly. Library mode writes without a digest, and
/// an invalid stamp supplies no evidence that the envelope belongs to retired shapes.
pub(crate) fn schema_fence(env: Option<u64>, exec: Option<u64>, shared: Option<u64>) -> SchemaFence {
    match env {
        None => SchemaFence::Decode,
        Some(digest) if env != shared => SchemaFence::PreDrift(digest),
        Some(_) if env != exec => SchemaFence::StaleExec,
        Some(_) => SchemaFence::Decode,
    }
}

/// Check a stamped envelope against the shared view even if a stale executor agrees with it.
/// `ResetTable` can be behind this page.
fn schema_fence_of(env: &Envelope, execs: &HashMap<String, TableExec>, tables: &SharedTables) -> SchemaFence {
    let Some(stamped) = stamped_digest(env) else { return SchemaFence::Decode };
    let Some(exec) = execs.get(env.type_.as_str()) else { return SchemaFence::Decode };
    let shared_digest = tables.read().unwrap().get(&exec.ts.table).and_then(|ts| ts.schema_digest);
    schema_fence(Some(stamped), exec.ts.schema_digest, shared_digest)
}

/// The schema digest an envelope carries (ADR-0010), or `None` when it carries none.
fn stamped_digest(env: &Envelope) -> Option<u64> {
    env.headers.schema.as_deref().and_then(crate::schema::digest_from_hex)
}

/// Does `ts` describe this envelope — i.e. would the main loop decode it rather than skip it?
///
/// The replay paths that are NOT the main loop (a pending shape's buffered deltas at activation) use
/// this instead of the full fence: they hold one executor's schema and no ability to refresh it, and
/// an envelope from before a drift belongs to shapes that are already retired either way.
pub(crate) fn schema_describes(ts: &TableSchema, env: &Envelope) -> bool {
    stamped_digest(env).is_none_or(|digest| ts.schema_digest == Some(digest))
}

impl ChangeLogFailure {
    /// Record one envelope's failure. `position` is filled in by the loop, which alone knows where a
    /// replay has to start.
    fn of(env: &Envelope, envelope_offset: usize, error: &anyhow::Error) -> ChangeLogFailure {
        ChangeLogFailure {
            position: LogPosition::start(),
            table: env.type_.clone(),
            key: env.key.clone(),
            txid: env.headers.txid.clone(),
            lsn: env.headers.lsn.clone(),
            envelope_offset,
            error: format!("{error:#}"),
        }
    }
}

/// Wait out a read-error backoff, cut short by a shutdown. The backoff exists to stop a failing
/// read spinning; once the process is going away there is nothing left to pace, and sleeping it out
/// would spend the termination grace on dead time.
async fn back_off(shutdown: &crate::shutdown::ShutdownToken, d: std::time::Duration) {
    tokio::select! {
        _ = tokio::time::sleep(d) => {}
        _ = shutdown.wait() => {}
    }
}

/// How long a transaction may stay incomplete on the change log before the sequencer says so (and
/// again every interval after that). Long enough that appending the next chunk of a genuinely huge
/// commit is never reported, short enough that a stalled ingest is not silent.
const HELD_RUN_WARN_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

/// The position a HELD run pins publication to: while a transaction is only partly on the log
/// (ADR-0003), `processed` — and therefore the restart point, `GET /tables/{name}/offset`, and the
/// segment-deletion floor — stays at the page the held run began in. The read cursor moves on
/// regardless; only what is published is pinned.
fn published(pos: &LogPosition, held_from: &Option<LogPosition>) -> LogPosition {
    held_from.clone().unwrap_or_else(|| pos.clone())
}

/// The `(txid, lsn)` pair identifying the transaction an envelope belongs to — the key the change
/// log's runs are split on.
fn run_key(env: &Envelope) -> (Option<&str>, Option<&str>) {
    (env.headers.txid.as_deref(), env.headers.lsn.as_deref())
}

/// [`run_key`], owned — needed to remember a held run's identity across the move that re-attaches it.
fn run_key_owned(env: &Envelope) -> (Option<String>, Option<String>) {
    (env.headers.txid.clone(), env.headers.lsn.clone())
}

/// Borrow an owned run key back for comparison with [`run_key`].
fn key_ref(k: &(Option<String>, Option<String>)) -> (Option<&str>, Option<&str>) {
    (k.0.as_deref(), k.1.as_deref())
}

/// The index at which a page's trailing, INCOMPLETE transaction begins — `None` when the page ends
/// on a complete one, or carries nothing that could be incomplete.
///
/// "Complete" is the ingestor's transaction-end marker (`headers.last`), set on the final envelope
/// of the final chunk of every commit (ADR-0003). Without it a commit appended in several chunks
/// would be processed chunk by chunk, and each chunk flushed to shape streams as if it were a whole
/// transaction.
///
/// An envelope with no `seq` is NOT held: only the ingestor structures its envelopes into
/// transactions, and a library-mode write is a one-envelope transaction. Holding one would wait for
/// a marker no producer is going to send.
fn unterminated_tail(envs: &[Envelope]) -> Option<usize> {
    let last = envs.last()?;
    if last.headers.last == Some(true) {
        return None;
    }
    last.headers.seq?;
    let (txid, lsn) = (&last.headers.txid, &last.headers.lsn);
    let mut i = envs.len() - 1;
    while i > 0 && (&envs[i - 1].headers.txid, &envs[i - 1].headers.lsn) == (txid, lsn) {
        i -= 1;
    }
    Some(i)
}

struct TransactionPage {
    ready: Vec<super::held::Transaction>,
    held: Option<super::held::Transaction>,
    new_hold: bool,
}

/// Preserve the leading-run redelivery filter without joining a previously spilled transaction
/// into the new page. Only input with its end marker becomes ready for processing.
async fn prepare_transactions(
    mut envelopes: Vec<Envelope>,
    mut held: Option<super::held::Transaction>,
    budget: Arc<PendingBudget>,
) -> Result<TransactionPage> {
    let mut ready = Vec::new();
    if let Some(mut run) = held.take() {
        let lead = envelopes.iter().take_while(|env| run_key(env) == key_ref(&run.key)).count();
        if lead == 0 && !envelopes.is_empty() {
            tracing::warn!(held = ?run.key, next = ?run_key_owned(&envelopes[0]),
                "sequencer: discarding orphan held transaction fragment");
            metrics().sequencer_orphan_fragments.fetch_add(1, Ordering::Relaxed);
        } else {
            let rest = envelopes.split_off(lead);
            // A changed tracked set can leave the last replayed row before the held ordinal.
            // Its transaction end still applies even when the row itself is a duplicate.
            let complete = envelopes.last().is_some_and(|env| env.headers.last == Some(true));
            envelopes.retain(|env| match (env.headers.seq, run.last_seq) {
                (Some(seq), Some(last)) => seq > last,
                _ => true,
            });
            run = run.append(envelopes).await?;
            run.complete |= complete;
            envelopes = rest;
            if run.complete {
                ready.push(run);
            } else if envelopes.is_empty() {
                held = Some(run);
            } else {
                // A reconnect can append an unfinished prefix before earlier complete commits.
                // The full redelivery still follows. Never flush that prefix as a transaction.
                tracing::warn!(held = ?run.key, "sequencer: discarding unterminated transaction before another run");
                metrics().sequencer_orphan_fragments.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    let mut new_hold = false;
    if let Some(cut) = unterminated_tail(&envelopes) {
        let tail = envelopes.split_off(cut);
        held = Some(super::held::Transaction::held(tail, budget).await?);
        new_hold = true;
    }
    let mut iter = envelopes.into_iter().peekable();
    while let Some(first) = iter.next() {
        let key = run_key_owned(&first);
        let mut run = vec![first];
        while iter.peek().is_some_and(|env| run_key(env) == key_ref(&key)) {
            run.push(iter.next().unwrap());
        }
        let last = run.last().unwrap();
        if last.headers.seq.is_some() && last.headers.last != Some(true) {
            tracing::warn!(?key, "sequencer: discarding unterminated transaction before another run");
            metrics().sequencer_orphan_fragments.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        ready.push(super::held::Transaction::page(run));
    }
    Ok(TransactionPage { ready, held, new_hold })
}

fn held_input_failure(key: (Option<String>, Option<String>), error: &anyhow::Error) -> ChangeLogFailure {
    ChangeLogFailure {
        position: LogPosition::start(),
        table: "__circuits.held".into(),
        key: String::new(),
        txid: key.0,
        lsn: key.1,
        envelope_offset: 0,
        error: format!("held transaction scratch failed: {error:#}"),
    }
}

/// Decode one envelope buffered for a pending shape (ADR-0010): `Ok(None)` when it predates a drift
/// and belongs to nothing this executor serves, `Err` when the schema describes it and it still would
/// not decode — which fails the activation, and with it the create.
type BufferedDelta = (Vec<Tup2<Row, ZWeight>>, Option<String>, Option<String>);
fn decode_buffered(ts: &TableSchema, env: &Envelope) -> Result<Option<BufferedDelta>> {
    if !schema_describes(ts, env) {
        return Ok(None);
    }
    Ok(Some(apply_envelope(ts, env)?))
}

/// Make a pending shape live: register its routing, then replay its buffered deltas through the
/// snapshot gate — emitting exactly the changes the backfill snapshot did not see. The buffered
/// replay is appended before the sequencer processes any further change, so the shape stream stays
/// in commit order.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn activate_shape(
    ds: &DsClient,
    execs: &mut HashMap<String, TableExec>,
    table: &TableRef,
    shape_id: &str,
    gate: crate::pg::SnapshotGate,
    source_floor: Option<crate::ds::SourcePosition>,
    agg_seed: Option<AggSeed>,
    emitted_seed: u64,
    emitted: &mut HashMap<String, u64>,
    shutdown: &crate::shutdown::ShutdownToken,
    attempt: Option<&super::replay::ReplayAttempt>,
    library_mode: bool,
) -> Result<()> {
    let exec = execs.get_mut(table.as_str()).with_context(|| format!("no executor for table '{table}'"))?;
    let mut p = exec.pending.remove(shape_id).with_context(|| format!("no pending shape '{shape_id}' (aborted?)"))?;
    p.buffered.check()?;
    if emitted_seed > 0 {
        emitted.insert(shape_id.to_string(), emitted_seed);
    }
    match p.kind {
        CreateKind::Plain => {
            // Drain the buffer through the gate before publishing routing. `matches()` evaluates equality templates
            // and standalone predicates alike, so one replay path covers both placements.
            let mut outs = ActivationOutput::default();
            while let Some(env) = p.buffered.try_pop()? {
                // The same fence the live loop applies (ADR-0010): an envelope from before a drift is
                // skipped (its shapes are retired), and one this schema DOES describe that still will
                // not decode fails the activation — the create is refused rather than quietly serving
                // a shape that is missing a change. The same envelope reaches the main loop, which is
                // what parks the engine.
                let Some((delta, txid, lsn)) = decode_buffered(&exec.ts, &env)? else { continue };
                if !library_mode {
                    let origin = crate::ds::SourcePosition::from_envelope(&env)?;
                    if source_floor.is_some_and(|floor| origin <= floor) {
                        continue;
                    }
                }
                if delta.is_empty() {
                    continue;
                }
                let lsn_u64 = lsn.as_deref().map(crate::pg::lsn_to_u64).unwrap_or(0);
                let xid = txid.as_deref().and_then(|s| s.parse::<u64>().ok());
                if gate.should_skip(lsn_u64, xid) {
                    continue;
                }
                let matched = eval_standalone(&p.pred, &delta);
                if matched.is_empty() {
                    continue;
                }
                let mut group =
                    translate_output(&exec.ts, matched, txid, lsn, p.out_cols.as_deref().map(Vec::as_slice));
                if !library_mode {
                    stamp_plain_effect(&env, &mut group)?;
                }
                outs.push_group(ds, &p.stream_path, group, shutdown, attempt).await?;
            }
            outs.flush(ds, &p.stream_path, shutdown, attempt).await?;
            *emitted.entry(shape_id.to_string()).or_insert(0) += outs.emitted;
            check_replay_attempt(attempt)?;
            // Publish routing after buffered output has landed: equality templates join their
            // family's KeyRouter; other predicates become standalone indexed filters.
            match p.pred.equality_template() {
                Some(pairs) => {
                    let key_cols: Vec<usize> = pairs.iter().map(|(c, _)| *c).collect();
                    let key_tuple = Row(pairs.into_iter().map(|(_, v)| v).collect());
                    let router = exec
                        .families
                        .entry(key_cols.clone())
                        .or_insert_with(|| KeyRouter { key_cols: key_cols.clone(), index: HashMap::new() });
                    router.index.entry(key_tuple.clone()).or_default().push(RoutedShape {
                        num_id: p.num_id,
                        stream_path: p.stream_path.clone(),
                        gate: gate.clone(),
                        source_floor,
                        out_cols: p.out_cols.clone(),
                    });
                    exec.family_of.insert(shape_id.to_string(), (key_cols, p.num_id, key_tuple));
                }
                None => {
                    exec.shape_index.insert(shape_id, &p.pred);
                    exec.shapes.insert(
                        shape_id.to_string(),
                        StandaloneShape {
                            pred: p.pred.clone(),
                            stream_path: p.stream_path.clone(),
                            gate: gate.clone(),
                            source_floor,
                            out_cols: p.out_cols.clone(),
                        },
                    );
                }
            }
        }
        CreateKind::Aggregate { func, col } => {
            // Adopt the fold the creator built while STREAMING the backfill (no backfill rows ever
            // existed in one place), emit the initial value, then fold the gated buffer (emitting a
            // value envelope whenever the aggregate moves).
            let seed = agg_seed.unwrap_or_default();
            let mut agg = AggShape {
                pred: p.pred.clone(),
                func,
                col,
                stream_path: p.stream_path.clone(),
                gate: gate.clone(),
                count: seed.count,
                nn_count: seed.nn_count,
                sum: seed.sum,
                multiset: seed.multiset,
                last: None,
            };
            let mut outs = ActivationOutput::default();
            outs.push(ds, &p.stream_path, agg.envelope(&exec.ts, None, None), shutdown, attempt).await?;
            agg.last = Some(agg.value());
            while let Some(env) = p.buffered.try_pop()? {
                // The fence, as in the plain branch above (ADR-0010).
                let Some((delta, txid, lsn)) = decode_buffered(&exec.ts, &env)? else { continue };
                if delta.is_empty() {
                    continue;
                }
                let lsn_u64 = lsn.as_deref().map(crate::pg::lsn_to_u64).unwrap_or(0);
                let xid = txid.as_deref().and_then(|s| s.parse::<u64>().ok());
                if gate.should_skip(lsn_u64, xid) {
                    continue;
                }
                if agg.apply(&delta) {
                    let val = agg.value();
                    if agg.last.as_ref() != Some(&val) {
                        agg.last = Some(val.clone());
                        outs.push(ds, &p.stream_path, agg.envelope(&exec.ts, txid, lsn), shutdown, attempt).await?;
                    }
                }
            }
            // Retried, not propagated on the first failure: at RESTORE this append's error fails the
            // whole restore (ADR-0009), and one transient 503 must not cost a boot attempt — it once
            // cost the acknowledged aggregate itself.
            outs.flush(ds, &p.stream_path, shutdown, attempt).await?;
            *emitted.entry(shape_id.to_string()).or_insert(0) += outs.emitted;
            check_replay_attempt(attempt)?;
            exec.agg_index.insert(shape_id, &agg.pred);
            exec.aggregates.insert(shape_id.to_string(), agg);
        }
    }
    Ok(())
}

fn check_replay_attempt(attempt: Option<&super::replay::ReplayAttempt>) -> Result<()> {
    if attempt.is_some_and(|a| a.is_cancelled()) {
        bail!("replay attempt was cancelled");
    }
    Ok(())
}

/// The buffered input can be arbitrarily long on disk, so activation cannot expand it into one
/// output vector. Each append holds at most 256 envelopes / 256 KiB estimated owned memory,
/// except for one oversized envelope. The source envelope and one decoded delta remain separate.
#[derive(Default)]
struct ActivationOutput {
    envelopes: Vec<Envelope>,
    bytes: u64,
    emitted: u64,
}

impl ActivationOutput {
    async fn push(
        &mut self,
        ds: &DsClient,
        path: &str,
        env: Envelope,
        shutdown: &crate::shutdown::ShutdownToken,
        attempt: Option<&super::replay::ReplayAttempt>,
    ) -> Result<()> {
        self.push_group(ds, path, vec![env], shutdown, attempt).await
    }

    async fn push_group(
        &mut self,
        ds: &DsClient,
        path: &str,
        group: Vec<Envelope>,
        shutdown: &crate::shutdown::ShutdownToken,
        attempt: Option<&super::replay::ReplayAttempt>,
    ) -> Result<()> {
        check_replay_attempt(attempt)?;
        let bytes = group.iter().map(crate::ds::envelope_memory_bytes).sum::<u64>();
        if !self.envelopes.is_empty()
            && (self.envelopes.len().saturating_add(group.len()) > 256 || self.bytes.saturating_add(bytes) > 256 * 1024)
        {
            self.flush(ds, path, shutdown, attempt).await?;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.envelopes.extend(group);
        Ok(())
    }

    async fn flush(
        &mut self,
        ds: &DsClient,
        path: &str,
        shutdown: &crate::shutdown::ShutdownToken,
        attempt: Option<&super::replay::ReplayAttempt>,
    ) -> Result<()> {
        check_replay_attempt(attempt)?;
        if self.envelopes.is_empty() {
            return Ok(());
        }
        let append = async {
            if self.envelopes[0].headers.seq.is_some() {
                ds.append_plain_retrying(path, &self.envelopes, DsClient::RESTORE_APPEND_BUDGET, shutdown).await
            } else {
                ds.append_retrying(path, &self.envelopes, DsClient::RESTORE_APPEND_BUDGET, shutdown).await
            }
        };
        if let Some(attempt) = attempt {
            tokio::select! {
                biased;
                _ = attempt.cancelled() => bail!("replay attempt was cancelled"),
                result = append => result?,
            }
        } else {
            append.await?;
        }
        self.emitted += self.envelopes.len() as u64;
        self.envelopes.clear();
        self.bytes = 0;
        Ok(())
    }
}

/// Creator-side half of the two-phase shape creation: await the pending-buffer ack, **stream** the
/// Postgres backfill on a pooled connection (appending it chunk by chunk for a plain shape, folding
/// it for an aggregate), then activate. The sequencer keeps processing other work the whole time —
/// a slow backfill only delays THIS shape. Returns the creation outcome, with its cause kept typed:
/// the catalog restore hands it to the boot's retry-or-refuse decision (ADR-0009).
///
/// **Nothing here ever holds a whole backfill.** The snapshot arrives in chunks bounded by
/// `CIRCUITS_BACKFILL_APPEND_BYTES`, and each chunk is appended (or folded) and dropped
/// before the next is read, so the creator's memory is one chunk for a table of any size. Chunking
/// needs no protocol change: the shape is PENDING until `ActivateShape` lands, so a partly-appended
/// snapshot is on a stream no subscriber is reading yet, and a failure aborts the pending shape and
/// rolls the whole creation back exactly as before.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn backfill_and_activate(
    ds: &DsClient,
    pg_url: &Option<String>,
    cmd_tx: &mpsc::UnboundedSender<SequencerCmd>,
    ts: &TableSchema,
    table: &TableRef,
    shape_id: &str,
    stream_path: &str,
    pred: &Arc<CompiledPredicate>,
    out_cols: Option<&Arc<Vec<usize>>>,
    changes_only: bool,
    // `Some((func, col))` makes this an aggregate: the backfill is FOLDED into an `AggSeed` rather
    // than appended as snapshot envelopes.
    aggregate: Option<(AggFn, Option<usize>)>,
    shutdown: &crate::shutdown::ShutdownToken,
    ack_rx: tokio::sync::oneshot::Receiver<ShapeRegistration>,
    restored_seed: Option<PlainSeed>,
) -> Result<PlainSeed> {
    let abort = || {
        let _ = cmd_tx.send(SequencerCmd::AbortShape {
            table: table.clone(),
            shape_id: shape_id.to_string(),
            attempt_id: None,
        });
    };
    let registration = ack_rx.await.context("sequencer dropped the begin-shape ack")?;
    // Backfill: current matching rows from a REPEATABLE READ snapshot, predicate pushed into the
    // SELECT; `matches()` is the final authority (a safety net if the SQL is ever a looser
    // superset). A `changes_only` feed skips the backfill and forwards only future matches
    // (passthrough gate) — the non-materialized live tail a subset query follows.
    let (gate, agg_seed, emitted_seed) = if let Some(seed) = &restored_seed {
        (seed.gate.clone(), None, 0u64)
    } else if changes_only {
        (crate::pg::SnapshotGate::passthrough(), None, 0u64)
    } else {
        let t0 = std::time::Instant::now();
        match stream_backfill(ds, pg_url, ts, pred, out_cols, stream_path, aggregate, shutdown, t0).await {
            Ok(v) => v,
            Err(e) => {
                abort();
                return Err(e);
            }
        }
    };
    let source_floor = restored_seed.as_ref().map_or(registration.source_floor, |seed| seed.source_floor);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    if cmd_tx
        .send(SequencerCmd::ActivateShape {
            table: table.clone(),
            shape_id: shape_id.to_string(),
            gate: gate.clone(),
            source_floor,
            agg_seed,
            emitted_seed,
            attempt: None,
            ready: ready_tx,
        })
        .is_err()
    {
        bail!("sequencer is gone");
    }
    ready_rx.await.unwrap_or_else(|_| Err(anyhow::anyhow!("sequencer dropped the ready channel")))?;
    Ok(PlainSeed { gate, source_floor })
}

/// What a create is refused with when a shutdown interrupts it. The client's move is to retry
/// against the next process, so it reads as a retry instruction, not as a failure of the request.
pub(crate) const SHUTTING_DOWN: &str = "engine is shutting down; retry the create against the next process";

/// Stream one shape's backfill: chunk in, chunk out, nothing accumulated.
///
/// For a plain shape each chunk is filtered, translated and appended to the (still pending) shape
/// stream; for an aggregate each chunk is folded into the seed. Returns the snapshot gate, the
/// aggregate seed, and how many envelopes the snapshot appended (which seeds the shape's emit
/// counter).
#[allow(clippy::too_many_arguments)]
async fn stream_backfill(
    ds: &DsClient,
    pg_url: &Option<String>,
    ts: &TableSchema,
    pred: &Arc<CompiledPredicate>,
    out_cols: Option<&Arc<Vec<usize>>>,
    stream_path: &str,
    aggregate: Option<(AggFn, Option<usize>)>,
    shutdown: &crate::shutdown::ShutdownToken,
    t0: std::time::Instant,
) -> Result<(crate::pg::SnapshotGate, Option<AggSeed>, u64)> {
    // Library/no-source mode: the shape simply starts empty (and an aggregate starts at its
    // empty-set value), exactly as the materialising version did.
    let Some(url) = pg_url.as_deref() else {
        return Ok((crate::pg::SnapshotGate::passthrough(), aggregate.map(|_| AggSeed::default()), 0));
    };
    let mut client = crate::pg::pool_for(url).get().await?;
    let scope = crate::pg::SettleScope::request(&ts.table);
    let mut reader = crate::pg::backfill_reader(&mut client, ts, Some(pred.as_ref()), &scope).await?;

    let mut agg_seed = aggregate.map(|_| AggSeed::default());
    let mut rows_total = 0u64;
    let mut emitted_seed = 0u64;
    let mut appends = 0u64;
    loop {
        // A chunk boundary is this loop's safe point. Without it a backfill over a large table is
        // an un-interruptible span of the termination grace — the exact shape of the boot's
        // un-raced connect. Aborting costs nothing: the shape is still PENDING, so the caller's
        // rollback removes the partly-appended stream and the client simply creates it again.
        if shutdown.is_shutting_down() {
            bail!(SHUTTING_DOWN);
        }
        let Some(chunk) = reader.next_chunk().await? else { break };
        rows_total += chunk.len() as u64;
        match (&mut agg_seed, aggregate) {
            // The sequencer no longer receives rows for an aggregate: the fold happens here, one
            // chunk at a time, and the chunk is dropped.
            (Some(seed), Some((func, col))) => seed.fold_rows(pred.as_ref(), func, col, &chunk),
            _ => {
                let out: Vec<(Row, ZWeight)> = chunk.into_iter().filter(|r| pred.matches(r)).map(|r| (r, 1)).collect();
                if out.is_empty() {
                    continue;
                }
                let envs = translate_output(ts, out, None, None, out_cols.map(|c| c.as_slice()));
                emitted_seed += envs.len() as u64;
                if let Err(e) = ds.append(stream_path, &envs).await {
                    return Err(e.context("append snapshot"));
                }
                appends += 1;
            }
        }
    }
    // A backfill that fit in one append contributes 0, same accounting as a chunked commit's.
    if appends > 1 {
        metrics().backfill_chunked_appends.fetch_add(appends, Ordering::Relaxed);
        tracing::info!(
            table = %ts.table,
            rows = rows_total,
            chunks = appends,
            duration_ms = t0.elapsed().as_secs_f64() * 1000.0,
            "large backfill appended in chunks"
        );
    }
    let fences = reader.finish().await;
    Ok((fences.gate, agg_seed, emitted_seed))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn process_envelope(
    ts: &TableSchema,
    shapes: &HashMap<String, StandaloneShape>,
    shape_index: &StandaloneIndex,
    families: &HashMap<Vec<usize>, KeyRouter>,
    aggregates: &mut HashMap<String, AggShape>,
    agg_index: &StandaloneIndex,
    env: Envelope,
    pending: &mut HashMap<String, Vec<Envelope>>,
    subq: &SubqueryHandle,
    trace_tx: &tokio::sync::broadcast::Sender<Arc<String>>,
    library_mode: bool,
) -> Result<()> {
    let (delta, txid, lsn) = apply_envelope(ts, &env)?;
    // No before-image (library mode only — see `needs_absolute_emission`): the plain tiers below
    // decide membership ABSOLUTELY per pk instead of from the delta, so a delete with no delta at
    // all still has work to do.
    let absolute = library_mode && needs_absolute_emission(&env);
    if delta.is_empty() && !absolute {
        return Ok(());
    }
    // Per-envelope trace collection (hops, reached shape ids). `None` when nobody is subscribed,
    // so the untraced hot path pays only this one atomic load — see `crate::trace`.
    let mut tr: Option<(Vec<crate::trace::TraceHop>, Vec<String>)> = if trace_tx.receiver_count() > 0 {
        Some((vec![crate::trace::TraceHop::new(format!("table:{}", ts.table), "passed")], Vec::new()))
    } else {
        None
    };
    // `lsn` (the commit-LSN string) is stamped onto output envelopes so a subset client can position
    // its live tail at the page snapshot (drop deltas with `lsn < snapshot_lsn`); `lsn_u64` is the
    // numeric fallback for the per-shape backfill-skip compare, and `xid` (the transaction id the
    // ingestor stamps as `txid`) is the primary fence — see `pg::SnapshotGate` for why xid visibility,
    // not LSN order, is the sound backfill↔replication reconciliation.
    let lsn_u64 = lsn.as_deref().map(crate::pg::lsn_to_u64).unwrap_or(0);
    let xid = txid.as_deref().and_then(|s| s.parse::<u64>().ok());
    let origin = if !library_mode && (!shapes.is_empty() || !families.is_empty()) {
        Some(crate::ds::SourcePosition::from_envelope(&env)?)
    } else {
        None
    };
    metrics().envelopes.fetch_add(1, Ordering::Relaxed);
    let _t = Timer::new(&metrics().process_envelope);
    // Standalone shapes: evaluate each stateless filter directly on the delta (no thread, no clone).
    // Skip changes already visible to the shape's backfill snapshot (xid-visibility gate, LSN
    // fallback for changes without a parseable xid). On the untraced hot path only the index's
    // candidates are visited (a non-candidate's necessary conjunct fails, so it cannot match);
    // with a trace subscriber the full scan is kept so every filter node still reports a hop.
    //
    // ABSOLUTE emission takes over both plain tiers when the envelope has no before-image: the
    // row's current value (`row_now`, `None` for a delete) decides each shape's membership
    // outright — matches ⇒ `upsert`, otherwise ⇒ `delete <key>`. It costs a visit to EVERY shape
    // on the table (a shape the row no longer matches is exactly the one that must be told to drop
    // the key, so an index of *candidates* cannot find it), which is the price of not having an
    // old row. On the LIVE path that price is almost never paid: the per-key view is exact from
    // boot, so an old-less delete/update here means a key the change log never carried.
    let row_now: Option<&Row> = delta.iter().find(|Tup2(_, w)| *w > 0).map(|Tup2(r, _)| r);
    if absolute {
        for (sid, shape) in shapes.iter() {
            if shape.gate.should_skip(lsn_u64, xid)
                || origin.zip(shape.source_floor).is_some_and(|(p, floor)| p <= floor)
            {
                if let Some((hops, _)) = tr.as_mut() {
                    hops.push(crate::trace::TraceHop::new(format!("filter:{sid}"), "dropped"));
                }
                continue;
            }
            let held = row_now.filter(|r| shape.pred.matches(r));
            if let Some((hops, ids)) = tr.as_mut() {
                hops.push(crate::trace::TraceHop::new(
                    format!("filter:{sid}"),
                    if held.is_some() { "passed" } else { "dropped" },
                ));
                hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), "passed"));
                ids.push(sid.clone());
            }
            if let Some(mut e) = absolute_envelope(
                ts,
                &env.key,
                held,
                txid.clone(),
                lsn.clone(),
                shape.out_cols.as_deref().map(Vec::as_slice),
            ) {
                if !library_mode {
                    stamp_plain_effect(&env, std::slice::from_mut(&mut e))?;
                }
                pending.entry(shape.stream_path.clone()).or_default().push(e);
            }
        }
        let _s = Timer::new(&metrics().family_step);
        for router in families.values() {
            // A routed shape's membership IS the key match, so the row belongs to exactly the one
            // key group its CURRENT value names; every other group must drop it.
            let new_key = row_now.map(|r| key_of(r, &router.key_cols));
            for (key, routed) in router.index.iter() {
                let held = if new_key.as_ref() == Some(key) { row_now } else { None };
                for rs in routed {
                    if rs.gate.should_skip(lsn_u64, xid)
                        || origin.zip(rs.source_floor).is_some_and(|(p, floor)| p <= floor)
                    {
                        continue;
                    }
                    if let Some((hops, ids)) = tr.as_mut() {
                        let sid = sid_of_path(&rs.stream_path);
                        hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), "passed"));
                        ids.push(sid.to_string());
                    }
                    if let Some(mut e) = absolute_envelope(
                        ts,
                        &env.key,
                        held,
                        txid.clone(),
                        lsn.clone(),
                        rs.out_cols.as_deref().map(Vec::as_slice),
                    ) {
                        if !library_mode {
                            stamp_plain_effect(&env, std::slice::from_mut(&mut e))?;
                        }
                        pending.entry(rs.stream_path.clone()).or_default().push(e);
                    }
                }
            }
        }
    }
    let candidate_ids;
    let candidates: Box<dyn Iterator<Item = (&String, &StandaloneShape)>> = if absolute {
        Box::new(std::iter::empty())
    } else if tr.is_some() {
        Box::new(shapes.iter())
    } else {
        candidate_ids = shape_index.candidates(&delta);
        Box::new(candidate_ids.iter().filter_map(|sid| shapes.get_key_value(sid)))
    };
    for (sid, shape) in candidates {
        if shape.gate.should_skip(lsn_u64, xid) || origin.zip(shape.source_floor).is_some_and(|(p, floor)| p <= floor) {
            if let Some((hops, _)) = tr.as_mut() {
                hops.push(crate::trace::TraceHop::new(format!("filter:{sid}"), "dropped"));
            }
            continue;
        }
        let out = eval_standalone(&shape.pred, &delta);
        if out.is_empty() {
            if let Some((hops, _)) = tr.as_mut() {
                hops.push(crate::trace::TraceHop::new(format!("filter:{sid}"), "dropped"));
            }
            continue;
        }
        if let Some((hops, ids)) = tr.as_mut() {
            hops.push(crate::trace::TraceHop::new(format!("filter:{sid}"), "passed"));
            hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), "passed"));
            ids.push(sid.clone());
        }
        let mut envs =
            translate_output(ts, out, txid.clone(), lsn.clone(), shape.out_cols.as_deref().map(Vec::as_slice));
        if !library_mode {
            stamp_plain_effect(&env, &mut envs)?;
        }
        pending.entry(shape.stream_path.clone()).or_default().extend(envs);
    }
    // Equality routers: route each delta row by its key to exactly the shapes registered on that key.
    // No table copy, no join state — membership is the key match (an equality-template predicate matches a
    // row iff its key equals the shape's constants). Each shape's own snapshot gate is applied, so
    // changes already in that shape's backfill are skipped.
    let _s = Timer::new(&metrics().family_step);
    for router in families.values().filter(|_| !absolute) {
        type ShapeOut<'a> = (&'a str, Option<&'a [usize]>, Vec<(Row, ZWeight)>);
        let mut by_shape: HashMap<u64, ShapeOut> = HashMap::new();
        let mut routed_keys: Vec<Row> = Vec::new();
        for Tup2(row, w) in &delta {
            let key = key_of(row, &router.key_cols);
            let Some(routed) = router.index.get(&key) else { continue };
            if tr.is_some() && !routed_keys.contains(&key) {
                routed_keys.push(key);
            }
            for rs in routed {
                if rs.gate.should_skip(lsn_u64, xid) || origin.zip(rs.source_floor).is_some_and(|(p, floor)| p <= floor)
                {
                    continue;
                }
                by_shape
                    .entry(rs.num_id)
                    .or_insert_with(|| (rs.stream_path.as_str(), rs.out_cols.as_deref().map(Vec::as_slice), Vec::new()))
                    .2
                    .push((row.clone(), *w));
            }
        }
        if let Some((hops, ids)) = tr.as_mut() {
            // Node id matches the visualizer's logical graph: family:<table>:<key cols by name>.
            let cols = router
                .key_cols
                .iter()
                .map(|i| ts.columns.get(*i).map(|(n, _)| n.clone()).unwrap_or_else(|| format!("col{i}")))
                .collect::<Vec<_>>()
                .join(",");
            let node = format!("family:{}:{cols}", ts.table);
            if by_shape.is_empty() {
                hops.push(crate::trace::TraceHop::new(node, "dropped"));
            } else {
                for key in &routed_keys {
                    let key_json = serde_json::Value::Array(key.0.iter().map(crate::value::Value::to_json).collect());
                    hops.push(crate::trace::TraceHop::routed(node.clone(), key_json));
                }
                for (path, _, _) in by_shape.values() {
                    let sid = sid_of_path(path);
                    hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), "passed"));
                    ids.push(sid.to_string());
                }
            }
        }
        if by_shape.is_empty() {
            continue;
        }
        metrics().family_steps.fetch_add(1, Ordering::Relaxed);
        for (_sid, (stream_path, out_cols, rows)) in by_shape {
            let mut envs = translate_output(ts, rows, txid.clone(), lsn.clone(), out_cols);
            if !library_mode {
                stamp_plain_effect(&env, &mut envs)?;
            }
            if !envs.is_empty() {
                pending.entry(stream_path.to_string()).or_default().extend(envs);
            }
        }
    }
    // A delete with no before-image carries no delta at all, so the subquery registry and the
    // aggregate folds have nothing to apply — and nothing they COULD apply, since correcting them
    // needs the old row. That is sound rather than a gap: the per-key view supplies the old row for
    // every key the change log actually carried (so a real delete DOES reach the folds), an
    // aggregate never goes dormant so the replay path never feeds one, and a delete for a key that
    // was never inserted must move no aggregate anyway.
    if delta.is_empty() {
        publish_envelope_trace(trace_tx, tr, ts, &delta, &txid, &lsn);
        return Ok(());
    }
    // Subquery shapes/nodes: route this delta through the cross-table registry. Under the lock it
    // updates the shared inner-set nodes (in-memory) and emits outer-shape deltas; the flip-driven
    // Postgres query-backs are handed to the engine's flip-propagator task so they never block
    // this tailer. The convergence barrier is processed offsets + a drained flip queue
    // (`pending_flips == 0`).
    {
        let mut work = std::collections::VecDeque::new();
        {
            let mut reg = subq.registry.lock().await;
            if reg.touches(&ts.table) {
                let mut sq_hops: Option<Vec<crate::trace::TraceHop>> = tr.as_ref().map(|_| Vec::new());
                work = reg.on_table_delta(ts, &delta, lsn_u64, xid, txid.clone(), sq_hops.as_mut()).await?;
                if let (Some((hops, ids)), Some(sq)) = (tr.as_mut(), sq_hops) {
                    for h in &sq {
                        if h.outcome == "passed"
                            && let Some(sid) = h.node.strip_prefix("shape:")
                            && !ids.iter().any(|i| i == sid)
                        {
                            ids.push(sid.to_string());
                        }
                    }
                    hops.extend(sq);
                }
            }
        }
        if !work.is_empty() {
            subq.pending_flips.fetch_add(1, Ordering::SeqCst);
            if subq.flip_tx.send(FlipWork::Walk { work, txid: txid.clone(), lsn: lsn.clone() }).is_err() {
                // Propagator gone (shutdown) — don't leave the barrier stuck.
                subq.pending_flips.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }
    // Scalar aggregations: fold this delta into each *candidate* aggregate (necessary-conjunct
    // index — a non-candidate's predicate provably matches no delta row, so skipping it leaves
    // the fold unchanged); emit the new value when it changes. Skips changes already counted in
    // the seed (the aggregate's snapshot gate). Under an attached trace subscriber the index is
    // bypassed (like the standalone tier) so every aggregate node reports a folded/dropped hop.
    let agg_candidates: Option<HashSet<String>> =
        if tr.is_none() { Some(agg_index.candidates(&delta).into_iter().collect()) } else { None };
    for (sid, agg) in aggregates.iter_mut() {
        if let Some(c) = &agg_candidates
            && !c.contains(sid)
        {
            continue;
        }
        if agg.gate.should_skip(lsn_u64, xid) {
            if let Some((hops, _)) = tr.as_mut() {
                hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), "dropped"));
            }
            continue;
        }
        let mut folded = false;
        if agg.apply(&delta) {
            let val = agg.value();
            if agg.last.as_ref() != Some(&val) {
                agg.last = Some(val.clone());
                let env = agg.envelope(ts, txid.clone(), lsn.clone());
                pending.entry(agg.stream_path.clone()).or_default().push(env);
                folded = true;
            }
        }
        if let Some((hops, ids)) = tr.as_mut() {
            hops.push(crate::trace::TraceHop::new(format!("shape:{sid}"), if folded { "folded" } else { "dropped" }));
            if folded {
                ids.push(sid.clone());
            }
        }
    }
    publish_envelope_trace(trace_tx, tr, ts, &delta, &txid, &lsn);
    Ok(())
}

/// Publish one envelope's trace event (serialize once; lossy send — see `crate::trace`). No-op when
/// nothing was collected, i.e. when nobody is subscribed.
fn publish_envelope_trace(
    trace_tx: &tokio::sync::broadcast::Sender<Arc<String>>,
    tr: Option<(Vec<crate::trace::TraceHop>, Vec<String>)>,
    ts: &TableSchema,
    delta: &[Tup2<Row, ZWeight>],
    txid: &Option<String>,
    lsn: &Option<String>,
) {
    let Some((hops, shape_ids)) = tr else { return };
    let ev = crate::trace::TraceEvent {
        lsn: lsn.clone(),
        txid: txid.clone(),
        table: ts.table.clone(),
        delta: delta
            .iter()
            .take(crate::trace::DELTA_CAP)
            .map(|Tup2(row, w)| crate::trace::TraceDelta { row: ts.row_to_json(row), w: *w })
            .collect(),
        hops,
        shapes: shape_ids,
    };
    if let Ok(json) = serde_json::to_string(&ev) {
        let _ = trace_tx.send(Arc::new(json));
    }
}

/// Flush the batch's staged appends, bounded-concurrently. Each envelope keeps its own txid, so
/// `awaitTxId` semantics are preserved; only the HTTP round-trips are coalesced + parallelized.
///
/// Appends are **reliable**: transient failures retry with backoff (`append_reliable`) rather than
/// being dropped — a lost shape append is a permanent divergence for that shape's subscribers, and
/// the tailer's processed-offset barrier (published after this returns) must mean "every subscriber
/// stream reflects the batch". The only non-retried case is a retired stream (404/410/closed — the
/// shape was dropped or evicted mid-flush), which discards cleanly.
pub(crate) async fn flush_pending(ds: &DsClient, pending: HashMap<String, Vec<Envelope>>) {
    const CAP: usize = 32; // bound in-flight appends so we don't swamp the storage server
    let mut items: Vec<(String, Vec<Envelope>)> = pending.into_iter().collect();
    while !items.is_empty() {
        let take = items.len().min(CAP);
        let batch = items.split_off(items.len() - take);
        let mut set = tokio::task::JoinSet::new();
        for (path, envs) in batch {
            let ds = ds.clone();
            set.spawn(async move {
                let _t = Timer::new(&metrics().append);
                if envs.first().is_some_and(|env| env.headers.seq.is_some()) {
                    ds.append_plain_reliable(&path, &envs).await;
                } else {
                    ds.append_reliable(&path, &envs).await;
                }
                metrics().shape_appends.fetch_add(1, Ordering::Relaxed);
            });
        }
        while set.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod txn_boundary_tests {
    use super::*;
    use crate::ds::EnvelopeHeaders;

    /// One change-log envelope as the ingestor stamps it.
    fn env(lsn: &str, txid: &str, seq: u64, last: bool) -> Envelope {
        Envelope {
            type_: "public.t".into(),
            key: seq.to_string(),
            value: None,
            old: None,
            headers: EnvelopeHeaders {
                operation: "insert".into(),
                txid: Some(txid.into()),
                offset: None,
                lsn: Some(lsn.into()),
                seq: Some(seq),
                last: last.then_some(true),
                schema: None,
            },
        }
    }

    /// A library-mode write: no transaction structure at all (no `seq`).
    fn lib_env(key: &str) -> Envelope {
        Envelope {
            type_: "public.t".into(),
            key: key.into(),
            value: None,
            old: None,
            headers: EnvelopeHeaders {
                operation: "insert".into(),
                txid: None,
                offset: None,
                lsn: None,
                seq: None,
                last: None,
                schema: None,
            },
        }
    }

    /// A page that ends on a marked envelope is entirely processable; one that does not has its
    /// trailing run held back, from the run's FIRST envelope — never mid-transaction.
    #[test]
    fn a_page_ending_mid_transaction_holds_back_the_whole_trailing_run() {
        // Complete: nothing held.
        let done = vec![env("0/10", "1", 0, false), env("0/10", "1", 1, true)];
        assert_eq!(unterminated_tail(&done), None);

        // Incomplete: the trailing run starts at index 0.
        let open = vec![env("0/10", "1", 0, false), env("0/10", "1", 1, false)];
        assert_eq!(unterminated_tail(&open), Some(0));

        // A complete transaction followed by the first chunk of the next: only the second is held.
        let mixed = vec![env("0/10", "1", 0, true), env("0/20", "2", 0, false), env("0/20", "2", 1, false)];
        assert_eq!(unterminated_tail(&mixed), Some(1));

        // Empty page: nothing to hold.
        assert_eq!(unterminated_tail(&[]), None);
    }

    /// A library-mode envelope is a one-envelope transaction with no `seq`. Holding one would wait
    /// forever for a marker no producer sends, so it is never held.
    #[test]
    fn an_envelope_with_no_transaction_structure_is_never_held() {
        assert_eq!(unterminated_tail(&[lib_env("a")]), None);
        assert_eq!(unterminated_tail(&[env("0/10", "1", 0, true), lib_env("a")]), None);
    }

    /// While a run is held, everything PUBLISHED — the restart point, `GET /tables/{n}/offset`, the
    /// segment-deletion floor — stays at the page the run began in, even after the read cursor has
    /// moved on (and even across a segment crossing). Otherwise a crash would resume past a
    /// transaction that was never applied.
    #[test]
    fn publication_is_pinned_to_where_a_held_run_began() {
        let cursor = LogPosition { segment: 3, offset: "99".into() };
        assert_eq!(published(&cursor, &None), cursor, "nothing held: the read cursor is published");

        let held_from = LogPosition { segment: 2, offset: "40".into() };
        assert_eq!(published(&cursor, &Some(held_from.clone())), held_from);
    }

    async fn drained(mut transaction: super::super::held::Transaction) -> Vec<Envelope> {
        transaction.validate().await.unwrap();
        let mut envelopes = Vec::new();
        while let Some(mut chunk) = transaction.next_chunk().await.unwrap() {
            envelopes.append(&mut chunk);
        }
        envelopes
    }

    #[tokio::test]
    async fn a_replay_end_marker_completes_a_held_run_even_if_its_row_is_filtered() {
        let scratch = crate::pending_buffer::tests::Scratch::new();
        let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
            memory_bytes: 0,
            spill_dir: scratch.path().join("spill"),
        });
        let original = prepare_transactions(vec![env("0/20", "2", 1, false)], None, budget.clone()).await.unwrap();
        let replay = prepare_transactions(vec![env("0/20", "2", 1, true)], original.held, budget).await.unwrap();
        assert!(replay.held.is_none());
        let [done] = replay.ready.try_into().ok().unwrap();
        assert_eq!(drained(done).await.len(), 1);
    }

    #[tokio::test]
    async fn held_spill_filters_only_leading_redelivery_before_the_next_complete_transaction() {
        let scratch = crate::pending_buffer::tests::Scratch::new();
        let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
            memory_bytes: 0,
            spill_dir: scratch.path().join("spill"),
        });
        let first = prepare_transactions(vec![env("0/20", "2", 0, false)], None, budget.clone()).await.unwrap();
        assert!(first.ready.is_empty());
        assert!(first.new_hold);
        assert!(budget.stats().spill_bytes > 0);
        let final_page = prepare_transactions(
            vec![env("0/20", "2", 0, false), env("0/20", "2", 1, true), env("0/30", "3", 0, true)],
            first.held,
            budget.clone(),
        )
        .await
        .unwrap();
        assert!(final_page.held.is_none());
        assert_eq!(final_page.ready.len(), 2);
        let mut ready = final_page.ready.into_iter();
        let continued = drained(ready.next().unwrap()).await;
        assert_eq!(continued.iter().map(|env| env.headers.seq).collect::<Vec<_>>(), [Some(0), Some(1)]);
        let following = drained(ready.next().unwrap()).await;
        assert_eq!(following.len(), 1, "the lower sequence of another transaction is not filtered");
        assert_eq!(following[0].headers.txid.as_deref(), Some("3"));
        assert_eq!(budget.stats().items, 0);
        assert_eq!(budget.stats().spill_bytes, 0);
    }

    #[tokio::test]
    async fn consecutive_held_transactions_start_a_fresh_publication_pin() {
        let scratch = crate::pending_buffer::tests::Scratch::new();
        let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
            memory_bytes: 0,
            spill_dir: scratch.path().join("spill"),
        });
        let first = prepare_transactions(vec![env("0/10", "1", 0, false)], None, budget.clone()).await.unwrap();
        let continued = prepare_transactions(Vec::new(), first.held, budget.clone()).await.unwrap();
        assert!(!continued.new_hold, "an empty poll keeps the original transaction's pin");
        let next = prepare_transactions(
            vec![env("0/10", "1", 1, true), env("0/20", "2", 0, false)],
            continued.held,
            budget.clone(),
        )
        .await
        .unwrap();
        assert!(next.new_hold, "a different trailing transaction pins its own first page");
        assert_eq!(next.ready.len(), 1);
        let transaction = next.ready.into_iter().next().unwrap();
        assert_eq!(drained(transaction).await.len(), 2);
        assert_eq!(next.held.as_ref().unwrap().key.0.as_deref(), Some("2"));
        drop(next.held);
        assert_eq!(budget.stats().items, 0);
        assert_eq!(budget.stats().spill_bytes, 0);
    }

    #[tokio::test]
    async fn orphan_held_spill_is_deleted_without_emitting_its_unterminated_prefix() {
        let scratch = crate::pending_buffer::tests::Scratch::new();
        let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
            memory_bytes: 0,
            spill_dir: scratch.path().join("spill"),
        });
        let first = prepare_transactions(vec![env("0/20", "2", 0, false)], None, budget.clone()).await.unwrap();
        let next = prepare_transactions(
            vec![env("0/20", "2", 1, false), env("0/10", "1", 0, true)],
            first.held,
            budget.clone(),
        )
        .await
        .unwrap();
        assert!(next.held.is_none());
        assert_eq!(next.ready.len(), 1);
        let output = drained(next.ready.into_iter().next().unwrap()).await;
        assert_eq!(output[0].headers.txid.as_deref(), Some("1"));
        assert_eq!(budget.stats().items, 0);
        assert_eq!(budget.stats().spill_bytes, 0);
    }
}

/// The schema fence (ADR-0010): which of the three things the sequencer does with an envelope.
#[cfg(test)]
mod schema_fence_tests {
    use super::*;
    use crate::ds::EnvelopeHeaders;
    use crate::schema::{FingerprintColumn, REPLICA_IDENTITY_FULL, SchemaFingerprint, TableDef};

    const CURRENT: u64 = 0x1111_1111_1111_1111;
    const OLD: u64 = 0x2222_2222_2222_2222;
    const ELSEWHERE: u64 = 0x3333_3333_3333_3333;

    /// The ordinary case: the executor was compiled from the schema the envelope names, so it is
    /// processed — and a failure is the caller's to treat as fatal.
    #[test]
    fn a_matching_stamp_is_decoded() {
        assert_eq!(schema_fence(Some(CURRENT), Some(CURRENT), Some(CURRENT)), SchemaFence::Decode);
        // Library mode: no digests anywhere, and every envelope is still processed.
        assert_eq!(schema_fence(None, None, None), SchemaFence::Decode);
    }

    /// The SHARED schema is the envelope's, so the drift has already landed and only this executor is
    /// behind: its `ResetTable` is still queued behind the page being processed. Refresh and decode —
    /// skipping here would drop changes that belong to the CURRENT schema.
    #[test]
    fn an_executor_the_shared_view_has_moved_past_is_refreshed() {
        assert_eq!(schema_fence(Some(CURRENT), Some(OLD), Some(CURRENT)), SchemaFence::StaleExec);
    }

    /// Neither the executor's schema nor the current one: the envelope was encoded before a drift
    /// whose dependents are all retired. Consumed without decoding.
    #[test]
    fn an_envelope_from_before_a_drift_is_skipped() {
        assert_eq!(schema_fence(Some(OLD), Some(CURRENT), Some(CURRENT)), SchemaFence::PreDrift(OLD));
        // Two migrations while the sequencer was behind: still pre-drift, whatever the executor holds.
        assert_eq!(schema_fence(Some(OLD), Some(ELSEWHERE), Some(CURRENT)), SchemaFence::PreDrift(OLD));
    }

    /// Without a valid stamp the decoder has no evidence that a table's shapes have retired, so a
    /// strict decode exposes a malformed change instead of silently discarding it.
    #[test]
    fn an_unstamped_envelope_is_decoded_as_current() {
        assert_eq!(schema_fence(None, Some(CURRENT), Some(CURRENT)), SchemaFence::Decode);
    }

    fn fingerprint(cols: &[(&str, u32)]) -> SchemaFingerprint {
        SchemaFingerprint {
            columns: cols
                .iter()
                .map(|(n, oid)| FingerprintColumn { name: (*n).into(), type_oid: *oid, typmod: -1 })
                .collect(),
            replident: REPLICA_IDENTITY_FULL,
            pk: Some(vec!["id".into()]),
            relation_oid: 42,
        }
    }

    fn items(fp: Option<SchemaFingerprint>) -> TableSchema {
        let mut def: TableDef = serde_json::from_value(serde_json::json!({
            "columns": { "id": { "type": "int" }, "n": { "type": "int" } },
            "primaryKey": "id"
        }))
        .unwrap();
        def.fingerprint = fp;
        TableSchema::from_def(&TableRef::parse("items").unwrap(), &def).unwrap()
    }

    fn env(digest: Option<u64>) -> Envelope {
        Envelope {
            type_: "public.items".into(),
            key: "1".into(),
            value: Some(serde_json::json!({ "id": 1, "n": 1 })),
            old: None,
            headers: EnvelopeHeaders {
                operation: "insert".into(),
                txid: Some("7".into()),
                offset: None,
                lsn: Some("0/10".into()),
                seq: Some(0),
                last: Some(true),
                schema: digest.map(crate::schema::digest_hex),
            },
        }
    }

    #[tokio::test]
    async fn spilled_plain_and_aggregate_activation_append_in_bounded_chunks() {
        use axum::extract::{Request, State};
        use axum::http::StatusCode;
        type Captured = Arc<std::sync::Mutex<Vec<Vec<Envelope>>>>;
        async fn capture(State(captured): State<Captured>, request: Request) -> StatusCode {
            let body = axum::body::to_bytes(request.into_body(), usize::MAX).await.unwrap();
            captured.lock().unwrap().push(serde_json::from_slice(&body).unwrap());
            StatusCode::OK
        }
        let captured = Captured::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ds = DsClient::new(format!("http://{}", listener.local_addr().unwrap()));
        let app = axum::Router::new().fallback(axum::routing::any(capture)).with_state(captured.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ts = items(None);
        let shutdown = crate::shutdown::ShutdownToken::new();
        for kind in [CreateKind::Plain, CreateKind::Aggregate { func: AggFn::Count, col: None }] {
            let aggregate = matches!(kind, CreateKind::Aggregate { .. });
            captured.lock().unwrap().clear();
            let dir = crate::pending_buffer::tests::Scratch::new();
            let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
                memory_bytes: 0,
                spill_dir: dir.path().join("spill"),
            });
            let mut buffered = SpillQueue::new(budget.clone());
            for id in 0..1000 {
                let mut value = env(None);
                value.key = id.to_string();
                value.value = Some(serde_json::json!({"id": id, "n": id}));
                buffered.push(&value).unwrap();
            }
            let mut exec = TableExec::new(ts.clone());
            exec.pending.insert(
                "s1".into(),
                PendingShape {
                    num_id: 1,
                    stream_path: "shape/s1".into(),
                    pred: Arc::new(CompiledPredicate::MatchAll),
                    out_cols: None,
                    kind,
                    buffered,
                    attempt_id: None,
                },
            );
            let mut execs = [(ts.table.to_string(), exec)].into_iter().collect();
            let mut emitted = HashMap::new();
            activate_shape(
                &ds,
                &mut execs,
                &ts.table,
                "s1",
                crate::pg::SnapshotGate::passthrough(),
                None,
                None,
                0,
                &mut emitted,
                &shutdown,
                None,
                true,
            )
            .await
            .unwrap();
            let captured = captured.lock().unwrap();
            assert!(captured.len() >= 4);
            assert!(captured.iter().all(|append| append.len() <= 256));
            assert_eq!(captured.iter().map(Vec::len).sum::<usize>(), if aggregate { 1001 } else { 1000 });
            assert_eq!(emitted["s1"], if aggregate { 1001 } else { 1000 });
            if aggregate {
                assert_eq!(execs[ts.table.as_str()].aggregates["s1"].count, 1000);
            }
            assert_eq!(budget.stats(), crate::pending_buffer::PendingStats::default());
            assert!(execs[ts.table.as_str()].pending.is_empty());
            assert_eq!(std::fs::read_dir(dir.path().join("spill")).unwrap().count(), 0);
        }
        server.abort();
    }

    #[tokio::test]
    async fn pg_activation_never_splits_a_key_change_effect_at_the_append_cap() {
        use axum::extract::{Request, State};
        use axum::http::Method;
        use axum::response::{IntoResponse, Response};
        type Captured = Arc<std::sync::Mutex<(Option<String>, Vec<Vec<Envelope>>)>>;
        async fn capture(State(state): State<Captured>, req: Request) -> Response {
            if *req.method() == Method::HEAD {
                let mut response = "".into_response();
                response.headers_mut().insert("stream-seq-guard", "durable-v1".parse().unwrap());
                if let Some(sequence) = state.lock().unwrap().0.as_ref() {
                    response.headers_mut().insert("stream-seq", sequence.parse().unwrap());
                }
                return response;
            }
            let desired = req.headers()["stream-seq"].to_str().unwrap().to_string();
            let expected: Option<String> =
                serde_json::from_str(req.headers()["stream-expected-seq"].to_str().unwrap()).unwrap();
            let body = axum::body::to_bytes(req.into_body(), usize::MAX).await.unwrap();
            let mut state = state.lock().unwrap();
            assert_eq!(expected, state.0);
            state.0 = Some(desired.clone());
            state.1.push(serde_json::from_slice(&body).unwrap());
            ([("stream-seq-guard", "durable-v1".to_string()), ("stream-seq", desired)], "").into_response()
        }
        let captured = Captured::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ds = DsClient::new(format!("http://{}", listener.local_addr().unwrap()));
        let app = axum::Router::new().fallback(axum::routing::any(capture)).with_state(captured.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ts = items(None);
        let dir = crate::pending_buffer::tests::Scratch::new();
        let budget = PendingBudget::new(crate::pending_buffer::PendingBufferConfig {
            memory_bytes: 0,
            spill_dir: dir.path().join("spill"),
        });
        let mut buffered = SpillQueue::new(budget);
        let seed: PlainSeed = serde_json::from_value(
            serde_json::to_value(PlainSeed {
                gate: crate::pg::SnapshotGate::parse_with_horizon("5:9:7", "0/15", "0/30"),
                source_floor: Some(crate::ds::SourcePosition { lsn: 0xe, seq: 0 }),
            })
            .unwrap(),
        )
        .unwrap();
        let mut already_seeded = env(None);
        already_seeded.value = Some(serde_json::json!({"id": 60000, "n": 60000}));
        already_seeded.headers.lsn = Some("0/F".into());
        already_seeded.headers.txid = Some("6".into());
        assert!(
            crate::ds::SourcePosition::from_envelope(&already_seeded).unwrap() > seed.source_floor.unwrap(),
            "the creation floor cannot suppress this snapshot-visible effect"
        );
        buffered.push(&already_seeded).unwrap();
        for id in 0..255 {
            let mut value = env(None);
            value.key = id.to_string();
            value.value = Some(serde_json::json!({"id": id, "n": id}));
            value.headers.seq = Some(id as u64);
            buffered.push(&value).unwrap();
        }
        let mut changed_key = env(None);
        changed_key.old = Some(serde_json::json!({"id": 10000, "n": 10000}));
        changed_key.value = Some(serde_json::json!({"id": 10001, "n": 10001}));
        changed_key.headers.operation = "update".into();
        changed_key.headers.seq = Some(255);
        buffered.push(&changed_key).unwrap();
        let mut exec = TableExec::new(ts.clone());
        exec.pending.insert(
            "s1".into(),
            PendingShape {
                num_id: 1,
                stream_path: "shape/s1".into(),
                pred: Arc::new(CompiledPredicate::MatchAll),
                out_cols: None,
                kind: CreateKind::Plain,
                buffered,
                attempt_id: None,
            },
        );
        let mut execs = [(ts.table.to_string(), exec)].into_iter().collect();
        let result = activate_shape(
            &ds,
            &mut execs,
            &ts.table,
            "s1",
            seed.gate,
            seed.source_floor,
            None,
            0,
            &mut HashMap::new(),
            &crate::shutdown::ShutdownToken::new(),
            None,
            false,
        )
        .await;
        server.abort();
        result.unwrap();
        let captured = captured.lock().unwrap();
        assert_eq!(captured.1.iter().map(Vec::len).collect::<Vec<_>>(), [255, 2]);
        let final_group = &captured.1[1];
        assert!(
            final_group.iter().all(|env| env.headers.seq == Some(255) && env.headers.lsn.as_deref() == Some("0/10"))
        );
        assert_eq!(
            final_group.iter().map(|env| env.key.as_str()).collect::<std::collections::HashSet<_>>(),
            ["10000", "10001"].into_iter().collect::<std::collections::HashSet<_>>()
        );
        assert_eq!(
            final_group.iter().map(|env| env.headers.operation.as_str()).collect::<std::collections::HashSet<_>>(),
            ["delete", "upsert"].into_iter().collect::<std::collections::HashSet<_>>()
        );
    }

    #[tokio::test]
    async fn begin_replay_ack_captures_raw_cursor_and_cancelled_commands_cannot_resurrect() {
        use axum::extract::{Request, State};
        use axum::http::{Method, StatusCode};
        use axum::response::{IntoResponse, Response};
        let mut complete = env(None);
        complete.headers.lsn = Some("0/10".into());
        let mut held = env(None);
        held.headers.lsn = Some("0/20".into());
        held.headers.txid = Some("8".into());
        held.headers.last = None;
        let body = serde_json::to_string(&[complete, held]).unwrap();
        let offset = format!("{:016}_{:016}", 0, body.len() - 1);
        type Page = (String, String, Arc<tokio::sync::Notify>);
        async fn handler(State((body, offset, consumed)): State<Page>, request: Request) -> Response {
            let at = request
                .uri()
                .query()
                .unwrap_or("")
                .split('&')
                .find_map(|kv| kv.strip_prefix("offset="))
                .unwrap_or("-1");
            if request.method() == Method::GET && request.uri().path().starts_with("/changes") {
                if at == "-1" {
                    return ([("stream-next-offset", offset.as_str()), ("stream-up-to-date", "1")], body)
                        .into_response();
                }
                consumed.notify_one();
                return ([("stream-next-offset", offset.as_str()), ("stream-up-to-date", "1")], "[]").into_response();
            }
            StatusCode::OK.into_response()
        }
        let consumed = Arc::new(tokio::sync::Notify::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let engine = Engine::new(DsClient::new(format!("http://{}", listener.local_addr().unwrap())));
        let app = axum::Router::new().fallback(axum::routing::any(handler)).with_state((
            body,
            offset.clone(),
            consumed.clone(),
        ));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ts = items(None);
        engine.tables_shared.write().unwrap().insert(ts.table.clone(), ts.clone());
        let sequencer = engine.spawn_sequencer_task(false);
        tokio::time::timeout(std::time::Duration::from_secs(2), consumed.notified()).await.unwrap();
        assert_eq!(
            *sequencer.processed.lock().unwrap(),
            LogPosition::start(),
            "held transaction pins published progress"
        );
        let attempt = super::super::replay::ReplayAttempt::new();
        let begin = |attempt: Option<super::super::replay::ReplayAttempt>| {
            let (ack, rx) = tokio::sync::oneshot::channel();
            sequencer
                .cmd_tx
                .send(SequencerCmd::BeginShape {
                    table: ts.table.clone(),
                    shape_id: "s1".into(),
                    num_id: 1,
                    stream_path: "shape/s1".into(),
                    pred: Arc::new(CompiledPredicate::MatchAll),
                    out_cols: None,
                    kind: CreateKind::Plain,
                    attempt,
                    ack,
                })
                .unwrap();
            rx
        };
        let horizon = begin(Some(attempt.clone())).await.unwrap();
        assert_eq!(horizon.position.offset, offset, "the ack includes completed rows after the published pin");
        assert_eq!(
            horizon.source_floor,
            Some(crate::ds::SourcePosition { lsn: 0x10, seq: 0 }),
            "registration floor excludes the held, not-yet-sequenced transaction"
        );
        let stale = super::super::replay::ReplayAttempt::new();
        sequencer
            .cmd_tx
            .send(SequencerCmd::AbortShape {
                table: ts.table.clone(),
                shape_id: "s1".into(),
                attempt_id: Some(stale.id()),
            })
            .unwrap();
        let (ready, rx) = tokio::sync::oneshot::channel();
        sequencer
            .cmd_tx
            .send(SequencerCmd::ActivateShape {
                table: ts.table.clone(),
                shape_id: "s1".into(),
                gate: crate::pg::SnapshotGate::passthrough(),
                source_floor: None,
                agg_seed: None,
                emitted_seed: 0,
                attempt: Some(attempt.clone()),
                ready,
            })
            .unwrap();
        rx.await.unwrap().expect("stale abort must preserve the current pending attempt");
        sequencer.cmd_tx.send(SequencerCmd::RemoveShape { table: ts.table.clone(), shape_id: "s1".into() }).unwrap();
        attempt.cancel();
        assert!(begin(Some(attempt)).await.is_err(), "cancelled queued begin must drop its ack without registering");
        let (ready, rx) = tokio::sync::oneshot::channel();
        sequencer
            .cmd_tx
            .send(SequencerCmd::ActivateShape {
                table: ts.table.clone(),
                shape_id: "s1".into(),
                gate: crate::pg::SnapshotGate::passthrough(),
                source_floor: None,
                agg_seed: None,
                emitted_seed: 0,
                attempt: None,
                ready,
            })
            .unwrap();
        assert!(rx.await.unwrap().is_err(), "removed shape cannot be activated by the cancelled begin");
        engine.shutdown_token().begin();
        assert!(engine.shutdown_token().wait_for_parties(std::time::Duration::from_secs(2)).await);
        server.abort();
    }

    /// The live loop's wrapper resolves the same three answers off real state: the executor map for
    /// what a table is compiled under, and the shared view for what it is compiled under NOW.
    #[test]
    fn the_live_wrapper_checks_the_shared_schema_even_with_a_matching_executor() {
        let old = items(Some(fingerprint(&[("id", 23), ("n", 23)])));
        let new = items(Some(fingerprint(&[("id", 23), ("n", 25)])));
        let old_digest = old.schema_digest.unwrap();
        let new_digest = new.schema_digest.unwrap();
        assert_ne!(old_digest, new_digest);

        let tables: SharedTables = Arc::new(std::sync::RwLock::new(HashMap::new()));
        tables.write().unwrap().insert(new.table.clone(), new.clone());
        let mut execs = HashMap::new();
        execs.insert("public.items".to_string(), TableExec::new(old.clone()));

        // The executor is the OLD schema; the shared view has already been swapped.
        assert_eq!(schema_fence_of(&env(Some(new_digest)), &execs, &tables), SchemaFence::StaleExec);
        assert_eq!(schema_fence_of(&env(Some(old_digest)), &execs, &tables), SchemaFence::PreDrift(old_digest));
        assert_eq!(schema_fence_of(&env(None), &execs, &tables), SchemaFence::Decode);
        // A digest from two schemas ago is neither.
        assert_eq!(schema_fence_of(&env(Some(0xdead_beef)), &execs, &tables), SchemaFence::PreDrift(0xdead_beef));
        // An unknown table has no executor to fence against; the caller's unknown-table branch owns it.
        let mut other = env(Some(old_digest));
        other.type_ = "public.elsewhere".into();
        assert_eq!(schema_fence_of(&other, &execs, &tables), SchemaFence::Decode);
    }

    #[test]
    fn a_replacement_fences_queued_rows_before_the_executor_is_reset() {
        let old_fp = fingerprint(&[("id", 23), ("n", 23)]);
        let old_digest = old_fp.digest();
        let new_fp = SchemaFingerprint { relation_oid: 43, ..old_fp.clone() };
        let old = items(Some(old_fp));
        let replacement = items(Some(new_fp));
        let execs = HashMap::from([(old.table.to_string(), TableExec::new(old.clone()))]);
        let tables =
            Arc::new(std::sync::RwLock::new(HashMap::from([(replacement.table.clone(), replacement.clone())])));

        let queued = env(old.schema_digest);
        assert_eq!(schema_fence_of(&queued, &execs, &tables), SchemaFence::PreDrift(old_digest));
        assert!(!schema_describes(&replacement, &queued));
        let current = env(replacement.schema_digest);
        assert_eq!(schema_fence_of(&current, &execs, &tables), SchemaFence::StaleExec);
        assert!(schema_describes(&replacement, &current));
    }

    /// The activation replay's narrower form of the same rule (one executor, no view to refresh from):
    /// an envelope this schema describes is decoded, and a failure is the activation's to propagate;
    /// one from before a drift is skipped.
    #[test]
    fn a_buffered_envelope_is_decoded_only_when_its_schema_describes_it() {
        let ts = items(Some(fingerprint(&[("id", 23), ("n", 23)])));
        let digest = ts.schema_digest.unwrap();
        assert!(decode_buffered(&ts, &env(Some(digest))).unwrap().is_some(), "matching: decoded");
        assert!(decode_buffered(&ts, &env(None)).unwrap().is_some(), "unstamped: decoded as current");
        assert!(decode_buffered(&ts, &env(Some(0xdead_beef))).unwrap().is_none(), "pre-drift: skipped");

        // Matching, and undecodable: the create fails rather than going live a change short.
        let mut bad = env(Some(digest));
        bad.value = Some(serde_json::json!({ "id": 1, "n": "not-an-int" }));
        assert!(decode_buffered(&ts, &bad).is_err());
        // ...but the same undecodable body from before a drift is simply skipped.
        let mut stale = bad.clone();
        stale.headers.schema = Some(crate::schema::digest_hex(0xdead_beef));
        assert!(decode_buffered(&ts, &stale).unwrap().is_none());
    }

    /// Library mode: nothing is stamped, so nothing is ever fenced out — the digest machinery is
    /// invisible there.
    #[test]
    fn library_mode_never_fences_anything() {
        let ts = items(None);
        assert!(ts.schema_digest.is_none());
        assert!(schema_describes(&ts, &env(None)));
        assert!(decode_buffered(&ts, &env(None)).unwrap().is_some());
    }

    /// The table resolution half of the fence (ADR-0010). A well-formed table the engine does not
    /// compile is CONSUMED — its dependents went with it — while a `type` that is not a canonical
    /// `schema.name` at all is corrupt storage and parks the sequencer. The old code logged an
    /// `ERROR` per envelope and stepped over both.
    #[test]
    fn an_uncompiled_table_is_consumed_and_an_unspellable_one_is_fatal() {
        let ts = items(Some(fingerprint(&[("id", 23), ("n", 23)])));
        let digest = ts.schema_digest.unwrap();
        let tables: SharedTables = Arc::new(std::sync::RwLock::new(HashMap::new()));
        let mut execs = HashMap::new();

        // Nothing compiled at all: the table was dropped, or is parked unresolved (ADR-0005).
        let gone = resolve_exec(&mut execs, &tables, &env(Some(digest)));
        assert!(matches!(gone, Resolve::Consume(Consume::TableGone)), "an uncompiled table is consumed");
        assert!(execs.is_empty(), "and no executor is created for it");

        // A `type` no producer can write: the bare-name sugar (canonical is always qualified), an
        // empty one, a second dot. A case-different spelling is NOT one of them — Postgres identifiers
        // are byte-exact, so `PUBLIC.items` is a perfectly well-formed reference to a table the engine
        // does not compile, and the case above governs it.
        for spelling in ["items", "", "public.items.extra"] {
            let mut bad = env(Some(digest));
            bad.type_ = spelling.to_string();
            match resolve_exec(&mut execs, &tables, &bad) {
                Resolve::Fatal(e) => assert!(
                    format!("{e:#}").contains("canonical schema.name"),
                    "the refusal must say what is wrong with '{spelling}': {e:#}"
                ),
                other => panic!(
                    "'{spelling}' is not a canonical schema.name and must be fatal, got {}",
                    match other {
                        Resolve::Ready => "Ready",
                        Resolve::Consume(_) => "Consume",
                        Resolve::Fatal(_) => unreachable!(),
                    }
                ),
            }
        }

        let mut cased = env(Some(digest));
        cased.type_ = "PUBLIC.items".to_string();
        assert!(matches!(resolve_exec(&mut execs, &tables, &cased), Resolve::Consume(Consume::TableGone)));

        // Compiled: the ordinary answer.
        tables.write().unwrap().insert(ts.table.clone(), ts);
        assert!(matches!(resolve_exec(&mut execs, &tables, &env(Some(digest))), Resolve::Ready));
        assert!(execs.contains_key("public.items"));
    }

    /// A durable-streams stand-in serving ONE page of `changes/0` (swappable between calls) and 200
    /// for everything else — enough to drive the production fixed-horizon replay.
    async fn serve_one_page(body: Arc<std::sync::Mutex<String>>) -> String {
        use axum::extract::{Request, State};
        use axum::http::{Method, StatusCode};
        use axum::response::{IntoResponse, Response};

        async fn handler(State(body): State<Arc<std::sync::Mutex<String>>>, req: Request) -> Response {
            let path = req.uri().path().trim_start_matches('/').to_string();
            let at =
                req.uri().query().unwrap_or("").split('&').find_map(|kv| kv.strip_prefix("offset=")).unwrap_or("-1");
            match *req.method() {
                Method::HEAD if path.starts_with("changes") => {
                    let offset = format!("{:016}_{:016}", 0, body.lock().unwrap().len() - 1);
                    ([("stream-next-offset", offset.as_str())], "").into_response()
                }
                // The page, once: `up-to-date` ends the replay after it.
                Method::GET if path.starts_with("changes") && at == "-1" => {
                    let body = body.lock().unwrap().clone();
                    let offset = format!("{:016}_{:016}", 0, body.len() - 1);
                    ([("stream-next-offset", offset.as_str()), ("stream-up-to-date", "1")], body).into_response()
                }
                Method::GET => ([("stream-next-offset", at), ("stream-up-to-date", "1")], "[]").into_response(),
                _ => StatusCode::OK.into_response(),
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(axum::routing::any(handler)).with_state(body);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        url
    }

    /// The dormant-reactivation replay applies the fence too, and **must** (ADR-0010): it reads from
    /// the shape's resume position to the head of the open segment, ahead of the live loop, so an
    /// envelope skipped here is served as a live shape until the live loop reaches the same envelope
    /// and parks. A pre-drift envelope is consumed; one this schema describes and that will not decode
    /// fails the reactivation.
    #[tokio::test]
    async fn the_reactivation_replay_skips_pre_drift_and_fails_on_its_own_schema() {
        let ts = items(Some(fingerprint(&[("id", 23), ("n", 23)])));
        let digest = ts.schema_digest.unwrap();
        // Undecodable against `ts` (a text value in an int column), as a page of one envelope.
        let page = |stamp: u64| {
            let mut e = env(Some(stamp));
            e.value = Some(serde_json::json!({ "id": 1, "n": "not-an-int" }));
            Arc::new(std::sync::Mutex::new(serde_json::to_string(&vec![e]).unwrap()))
        };

        let body = page(0xdead_beef);
        let ds = DsClient::new(serve_one_page(body.clone()).await);
        let pred = CompiledPredicate::compile_opt(None, &ts).unwrap();
        let gate = crate::pg::SnapshotGate::passthrough();
        let shutdown = crate::shutdown::ShutdownToken::new();
        let replay = |ds: DsClient, ts: TableSchema, pred: CompiledPredicate, gate, shutdown, until| async move {
            let controls = Arc::new(super::super::replay::ReplayControls::new(Default::default()));
            let attempt = super::super::replay::ReplayAttempt::new();
            let permit = controls.acquire(&attempt, &shutdown).await.unwrap();
            super::super::replay::replay_changes_until(
                &ds,
                &ts,
                &ts.table.clone(),
                &pred,
                None,
                &gate,
                None,
                "shape/s1",
                &LogPosition::start(),
                &until,
                false,
                &shutdown,
                &attempt,
                &permit,
            )
            .await
        };

        // Pre-drift: consumed, nothing emitted, counted.
        let before = metrics().sequencer_stale_schema_skipped.load(Ordering::Relaxed);
        let horizon =
            || LogPosition { segment: 0, offset: format!("{:016}_{:016}", 0, body.lock().unwrap().len() - 1) };
        let emitted = replay(ds.clone(), ts.clone(), pred.clone(), gate.clone(), shutdown.clone(), horizon())
            .await
            .expect("skipped, not failed");
        assert_eq!(emitted, 0, "a pre-drift envelope emits nothing");
        assert_eq!(metrics().sequencer_stale_schema_skipped.load(Ordering::Relaxed), before + 1);

        // The same body, stamped with the schema the replay holds: the reactivation fails instead of
        // reporting the shape live one change short.
        *body.lock().unwrap() = page(digest).lock().unwrap().clone();
        let err = replay(ds, ts, pred, gate, shutdown, horizon())
            .await
            .expect_err("a decodable-by-claim envelope must fail loudly");
        let chain = format!("{err:#}");
        assert!(chain.contains("cannot be applied"), "unexpected error: {chain}");
        assert!(chain.contains("expected an integer"), "the cause must survive: {chain}");
    }
}
