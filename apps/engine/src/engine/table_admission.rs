//! Explicit discovery under the selectors fixed at boot. A new table first enters the decoder
//! and sequencer while Postgres holds its write lock, and enters the control plane only once
//! its replay boundary is durable. Shape creation still uses the ordinary settled-snapshot gate.

use std::time::Duration;

use tokio::sync::OwnedMutexGuard;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Transaction};

use super::*;
use crate::schema::AdmissionBoundary;

const RELOAD_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ReloadConflict(String);

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ReloadUnavailable(String);

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct BootAdmissionUnavailable(String);

pub(super) async fn resolve_selectors(
    client: &Client,
    selectors: &[TableSelector],
    boot: bool,
) -> Result<Vec<TableRef>> {
    let default = [TableSelector::AllIn(crate::table_ref::PUBLIC_SCHEMA.to_string())];
    let explicit = !selectors.is_empty();
    let selectors = if explicit { selectors } else { &default };
    let mut tables = Vec::new();
    for selector in selectors {
        match selector {
            TableSelector::One(table) => tables.push(table.clone()),
            TableSelector::AllIn(schema) => {
                let discovered = crate::pg::list_tables(client, schema).await?;
                if boot && explicit && discovered.is_empty() {
                    bail!(
                        "CIRCUITS_PG_TABLES selects '{schema}.*', but schema '{schema}' \
                         has no base tables with a primary key"
                    );
                }
                if boot {
                    tracing::info!("introspect-all '{schema}.*': {} table(s)", discovered.len());
                }
                tables.extend(discovered);
            }
        }
    }
    tables.sort();
    tables.dedup();
    Ok(tables)
}

impl Engine {
    pub(super) async fn settle_boot_tables(
        &self,
        client: &mut Client,
        compiled: &HashMap<TableRef, TableSchema>,
        previous: Option<&catalog::TrackedRelations>,
        current: &catalog::TrackedRelations,
    ) -> Result<()> {
        let oids: Vec<_> = current.relations.values().copied().collect();
        let parents = crate::pg::tables_with_descendants(client, &oids).await?;
        for (table, oid) in &current.relations {
            if previous.and_then(|tracked| tracked.relations.get(table)) == Some(oid) && !parents.contains(oid) {
                continue;
            }
            let settle = async {
                let tx = client.transaction().await.context("begin startup table admission")?;
                if let Err(error) = lock_table_writes(&tx, table, true).await {
                    if error
                        .downcast_ref::<tokio_postgres::Error>()
                        .is_some_and(|pg| pg.code() == Some(&SqlState::UNDEFINED_TABLE))
                    {
                        return Err(BootAdmissionUnavailable(format!(
                            "table '{table}' disappeared during startup admission"
                        ))
                        .into());
                    }
                    return Err(error);
                }
                let observed = crate::pg::fingerprints(&tx, std::slice::from_ref(table)).await?;
                if observed.get(table) != compiled[table].fingerprint.as_ref() {
                    return Err(
                        BootAdmissionUnavailable(format!("table '{table}' changed during startup admission")).into()
                    );
                }
                tx.commit().await.context("release the startup table admission lock")
            };
            tokio::select! {
                biased;
                _ = self.shutdown.wait() => bail!("{}", sequencer::SHUTTING_DOWN),
                result = tokio::time::timeout(RELOAD_TIMEOUT, settle) => {
                    result.map_err(|_| BootAdmissionUnavailable(format!("startup admission timed out on '{table}'")))??;
                }
            }
        }
        Ok(())
    }

    /// Admit newly eligible tables through the ordinary serving path. A replacement of an already
    /// tracked relation uses the usual drift retirement. An accepted table is ready even if the
    /// caller loses the response.
    pub async fn reload_tables(&self) -> Result<Vec<TableRef>> {
        let url = self.pg_url.as_deref().ok_or_else(|| ReloadConflict("table reload requires Postgres mode".into()))?;
        self.ensure_booted()?;
        self.ensure_not_degraded()?;
        // Keep the cutoff and its catalog event in one slot epoch. Bound the work so a lock wait
        // or a slow catalog append cannot indefinitely postpone a reset.
        let epoch = self
            .epoch
            .reset_lock
            .clone()
            .try_lock_owned()
            .map(Arc::new)
            .map_err(|_| ReloadUnavailable("another table reload or epoch reset is in progress; retry".into()))?;
        let _party = self.shutdown.party("table reload");
        tokio::select! {
            biased;
            _ = self.shutdown.wait() => Err(ReloadUnavailable("engine is shutting down".into()).into()),
            result = tokio::time::timeout(RELOAD_TIMEOUT, self.discover_new_tables(url, &epoch)) => {
                let result = result.map_err(|_| ReloadUnavailable("table reload timed out; retry".into()))?;
                result.map_err(|error| {
                    if error.downcast_ref::<tokio_postgres::Error>().is_some_and(|e| {
                        e.code() == Some(&SqlState::UNDEFINED_TABLE)
                            || crate::pg::classify(crate::pg::failure_of(e)) == crate::pg::BootFailure::Retryable
                    }) {
                        ReloadUnavailable(format!("table reload: {error:#}")).into()
                    } else {
                        error
                    }
                })
            }
        }
    }

    async fn discover_new_tables(&self, url: &str, epoch: &Arc<OwnedMutexGuard<()>>) -> Result<Vec<TableRef>> {
        let selectors = self.table_selectors.get().context("missing boot table selectors")?;
        let binding = self.epoch_binding().context("missing Postgres epoch binding")?;
        let publication = format!("{}_pub", binding.slot);
        let mut client = crate::pg::connect(url).await?;
        let catalog = crate::pg::observe_slot(&client, &binding.slot).await?;
        if catalog.system_identifier != binding.system_identifier
            || !catalog.slot.as_ref().is_some_and(|s| {
                s.plugin.as_deref() == Some(crate::pg::PGOUTPUT) && s.wal_status.as_deref() != Some("lost")
            })
        {
            return Err(ReloadUnavailable("table reload requires the bound slot and its WAL timeline".into()).into());
        }
        let mut added = Vec::new();
        self.reconcile_replaced_tables(&client, epoch).await?;
        for table in resolve_selectors(&client, selectors, false).await? {
            if self.admit_table(&mut client, &table, &publication, &catalog).await? {
                added.push(table);
            }
        }
        // A successful reload also makes its live tracking witness reusable at boot. A retry
        // joins an earlier attempt that published the table but timed out waiting for its record.
        self.catalog_tx.wait_durable().await;
        Ok(added)
    }

    async fn reconcile_replaced_tables(&self, client: &Client, epoch: &Arc<OwnedMutexGuard<()>>) -> Result<()> {
        let current: HashMap<_, _> = self
            .state
            .lock()
            .await
            .tables
            .iter()
            .filter_map(|(table, ts)| ts.relation_oid().map(|oid| (table.clone(), oid)))
            .collect();
        let tables: Vec<_> = current.keys().cloned().collect();
        let fingerprints = crate::pg::fingerprints(client, &tables).await?;
        for (table, oid) in current {
            if Some(oid) == fingerprints.get(&table).map(|fp| fp.relation_oid) {
                continue;
            }
            let engine = self.clone();
            let party = self.shutdown.party("reload table replacement");
            let epoch = epoch.clone();
            // A request timeout may discard its answer. The established drift path must keep
            // running until it has completed every retirement. The replacement must then pass
            // normal admission, including publication membership, before it can serve shapes.
            tokio::spawn(async move {
                let _party = party;
                let _epoch = epoch;
                engine.forget_replaced_table(&table, oid).await;
            })
            .await
            .context("reload table replacement task")?;
        }
        Ok(())
    }

    async fn admit_table(
        &self,
        client: &mut Client,
        table: &TableRef,
        publication: &str,
        lineage: &crate::pg::SlotObservation,
    ) -> Result<bool> {
        // Most reloads find nothing new. Avoid marking unchanged tables resolving even briefly.
        if self.state.lock().await.tables.contains_key(table) || table.as_str() == "public.__el_sync" {
            return Ok(false);
        }
        let _guard = self.begin_resolve(table).await;
        if self.state.lock().await.tables.contains_key(table) {
            return Ok(false);
        }
        let tx = client.transaction().await.context("begin table admission")?;
        if let Err(error) = lock_writes(&tx, table).await {
            if error
                .downcast_ref::<tokio_postgres::Error>()
                .is_some_and(|e| e.code() == Some(&SqlState::UNDEFINED_TABLE))
            {
                return Ok(false);
            }
            return Err(error);
        }
        validate_publication(&tx, table, publication).await?;
        let mut def = crate::pg::introspect(&tx, table).await?;
        if def.fingerprint.as_ref().is_some_and(|fp| fp.replident != crate::schema::REPLICA_IDENTITY_FULL) {
            tx.batch_execute(&format!("ALTER TABLE ONLY {} REPLICA IDENTITY FULL", table.quote_qualified()))
                .await
                .with_context(|| format!("set REPLICA IDENTITY FULL on {table}"))?;
            def = crate::pg::introspect(&tx, table).await?;
        }
        let mut ts = TableSchema::from_def(table, &def)?;
        let rebuild_counts =
            self.arrangements.lock().unwrap().as_ref().is_some_and(|arr| arr.counts_group_cols(table).is_some());
        if rebuild_counts {
            // An in-process circuit can still have the groups of a table that was dropped or
            // replaced. Validate its replacement, then rebuild before routing any writes to it.
            tx.commit().await.context("release the counts replacement lock")?;
            self.exit_if_circuit_served(table, "table replacement", None).await;
            return Ok(false);
        }
        // SHARE excludes writers. Every earlier write's COMMIT record is before this WAL
        // insertion position, and the write is already snapshot-visible. Later writes cannot
        // start until the decoder is ready. This fence is about admission, not snapshot visibility.
        let row = tx.query_one("select pg_current_wal_insert_lsn()::text", &[]).await?;
        let lsn: String = row.get(0);
        let fence = AdmissionBoundary {
            lsn: crate::pg::lsn_to_u64(&lsn),
            system_identifier: lineage.system_identifier.clone(),
            timeline_id: lineage.timeline_id,
        };
        ts.admission = Some(Arc::new(fence.clone()));
        let mut staged = StagedDecoder::install(&self.tables_shared, &ts);
        tx.commit().await.context("release the table admission lock")?;

        // The decoder and sequencer may already process new writes and record their xids. The
        // API still refuses shapes: a crash can recover only what the catalog has already seen.
        // No PostgreSQL table lock is held while waiting for storage.
        // A read-only admission transaction need not force asynchronous PostgreSQL commits to WAL.
        // External durability is only safe once this cutoff cannot disappear in a PostgreSQL crash.
        wait_for_local_flush(client, &lsn).await?;
        self.catalog_tx.send_durable(CatalogEvent::TableAdmitted { table: table.clone(), fence }).await;
        self.ensure_not_degraded()?;

        let tx = client.transaction().await.context("recheck table admission")?;
        lock_writes(&tx, table).await?;
        validate_publication(&tx, table, publication).await?;
        if crate::pg::fingerprints(&tx, std::slice::from_ref(table)).await?.get(table) != ts.fingerprint.as_ref() {
            return Err(ReloadUnavailable(format!("table '{table}' changed during reload; retry")).into());
        }
        self.swap_table_schema(table, Some(ts)).await;
        staged.published = true;
        // Dropping this read-only transaction releases the second lock. Nothing is written in
        // this transaction, so the request does not need to wait for a COMMIT to become durable.
        drop(tx);
        Ok(true)
    }
}

pub(super) async fn lock_writes(tx: &Transaction<'_>, table: &TableRef) -> Result<()> {
    lock_table_writes(tx, table, false).await
}

async fn lock_table_writes(tx: &Transaction<'_>, table: &TableRef, include_children: bool) -> Result<()> {
    tx.batch_execute("SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '2s'; SET LOCAL idle_in_transaction_session_timeout = '5s'; SET LOCAL synchronous_commit = local")
        .await?;
    let only = if include_children { "" } else { "ONLY " };
    tx.batch_execute(&format!("LOCK TABLE {only}{} IN SHARE MODE", table.quote_qualified()))
        .await
        .with_context(|| format!("lock {table} for admission"))
}

async fn wait_for_local_flush(client: &Client, lsn: &str) -> Result<()> {
    loop {
        let row = client.query_one("select pg_current_wal_flush_lsn() >= $1::text::pg_lsn", &[&lsn]).await?;
        if row.get::<_, bool>(0) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn validate_publication(tx: &Transaction<'_>, table: &TableRef, publication: &str) -> Result<()> {
    // Restrict live discovery to ordinary, permanent, non-inherited tables. Partition or
    // inheritance layouts can turn a SELECT and a published relation into different row sets.
    let row = tx
        .query_one(
            "select c.relkind = 'r' and c.relpersistence = 'p' and not exists ( \
           select 1 from pg_catalog.pg_inherits i where c.oid in (i.inhrelid, i.inhparent) \
         ) from pg_catalog.pg_class c where c.oid = pg_catalog.to_regclass($1)",
            &[&table.quote_qualified()],
        )
        .await
        .context("check admission table kind")?;
    if !row.get::<_, bool>(0) {
        return Err(ReloadConflict(format!("table '{table}' is not an ordinary permanent table")).into());
    }
    let info = crate::pg::inspect_publication(tx, publication, std::slice::from_ref(table)).await.map_err(|e| {
        if e.is::<tokio_postgres::Error>() { e } else { ReloadConflict(format!("table '{table}': {e:#}")).into() }
    })?;
    if info.publish_generated != crate::pg::publish_generated() {
        return Err(ReloadConflict(format!("publication '{publication}' changed generated-column policy")).into());
    }
    Ok(())
}

/// Cancellation and timeouts can drop the request at any await point. Until publication only
/// the shared decode view has changed. Roll it back synchronously while the resolve guard still
/// excludes any competing reload or schema replacement for this table.
struct StagedDecoder<'a> {
    shared: &'a SharedTables,
    table: TableRef,
    published: bool,
}

impl<'a> StagedDecoder<'a> {
    fn install(shared: &'a SharedTables, ts: &TableSchema) -> Self {
        shared.write().unwrap().insert(ts.table.clone(), ts.clone());
        Self { shared, table: ts.table.clone(), published: false }
    }
}

impl Drop for StagedDecoder<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.shared.write().unwrap().remove(&self.table);
        }
    }
}
