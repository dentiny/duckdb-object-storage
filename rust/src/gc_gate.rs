//! Coordinates SlateDB background garbage collection with active writer reads.
//!
//! Writer reads and scans (`Db::get`, `Db::scan_*`, `DbTransaction::scan_*`)
//! snapshot the writer's in-memory `db_state` without creating a SlateDB
//! checkpoint. Because SlateDB's compacted GC evaluates `min_age` against each
//! SST's creation time rather than when it left the manifest, an SST created in
//! an earlier session can be compacted out of the manifest and immediately
//! deleted by GC while an in-flight writer iterator (or a stale `db_state`
//! waiting for `manifest_poll_interval`) still references it.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use slatedb::{Db, GcFilter, ObjectMetadata};
use tokio::sync::watch;

#[derive(Clone, Default)]
enum DbAttachment {
    #[default]
    Pending,
    Attached(Weak<Db>),
    Aborted,
}

/// Bundles a writer [`Db`] with the [`ActiveReadGcGate`] protecting its reads.
#[derive(Clone)]
pub(crate) struct WriterDb {
    pub(crate) db: Arc<Db>,
    pub(crate) gc_gate: Arc<ActiveReadGcGate>,
}

impl WriterDb {
    pub(crate) fn new(db: Arc<Db>, gc_gate: Arc<ActiveReadGcGate>) -> Self {
        Self { db, gc_gate }
    }

    #[cfg(test)]
    pub(crate) fn unmanaged(db: Arc<Db>) -> Self {
        let gc_gate = Arc::new(ActiveReadGcGate::new());
        gc_gate.attach_db(&db);
        Self { db, gc_gate }
    }
}

/// [`GcFilter`] that defers object deletion while any writer read or scan is in
/// flight, and refreshes the writer's manifest before releasing candidates so
/// future reads cannot snapshot SSTs that GC is about to delete.
pub(crate) struct ActiveReadGcGate {
    active_reads: AtomicUsize,
    attachment_tx: watch::Sender<DbAttachment>,
    attachment_rx: watch::Receiver<DbAttachment>,
}

impl ActiveReadGcGate {
    pub(crate) fn new() -> Self {
        let (attachment_tx, attachment_rx) = watch::channel(DbAttachment::Pending);
        Self {
            active_reads: AtomicUsize::new(0),
            attachment_tx,
            attachment_rx,
        }
    }

    /// Returns a guard that marks initialization aborted on drop unless
    /// [`AttachGuard::attach`] is called first.
    pub(crate) fn attach_guard(&self) -> AttachGuard<'_> {
        AttachGuard {
            gate: self,
            attached: false,
        }
    }

    pub(crate) fn attach_db(&self, db: &Arc<Db>) {
        let _ = self
            .attachment_tx
            .send(DbAttachment::Attached(Arc::downgrade(db)));
    }

    fn abort(&self) {
        let _ = self.attachment_tx.send(DbAttachment::Aborted);
    }

    /// Registers an active writer read or scan until the returned guard drops.
    pub(crate) fn enter(&self) -> ActiveReadGuard<'_> {
        self.active_reads.fetch_add(1, Ordering::SeqCst);
        ActiveReadGuard { gate: self }
    }

    async fn wait_for_db(&self) -> Option<Arc<Db>> {
        let mut rx = self.attachment_rx.clone();
        loop {
            match &*rx.borrow_and_update() {
                DbAttachment::Pending => {}
                DbAttachment::Attached(db) => return db.upgrade(),
                DbAttachment::Aborted => return None,
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    }
}

pub(crate) struct ActiveReadGuard<'a> {
    gate: &'a ActiveReadGcGate,
}

impl Drop for ActiveReadGuard<'_> {
    fn drop(&mut self) {
        self.gate.active_reads.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) struct AttachGuard<'a> {
    gate: &'a ActiveReadGcGate,
    attached: bool,
}

impl AttachGuard<'_> {
    pub(crate) fn attach(mut self, db: &Arc<Db>) {
        self.gate.attach_db(db);
        self.attached = true;
    }
}

impl Drop for AttachGuard<'_> {
    fn drop(&mut self) {
        if !self.attached {
            self.gate.abort();
        }
    }
}

fn is_compacted_sst(location: &object_store::path::Path) -> bool {
    let mut parts = location.parts().rev();
    let Some(file_name) = parts.next() else {
        return false;
    };
    let Some(dir_name) = parts.next() else {
        return false;
    };
    dir_name.as_ref() == "compacted" && file_name.as_ref().ends_with(".sst")
}

#[async_trait]
impl GcFilter for ActiveReadGcGate {
    async fn filter(&self, candidates: HashSet<ObjectMetadata>) -> HashSet<ObjectMetadata> {
        let (compacted, mut passthrough): (HashSet<_>, HashSet<_>) = candidates
            .into_iter()
            .partition(|meta| is_compacted_sst(&meta.location));
        if compacted.is_empty() {
            return passthrough;
        }
        if self.active_reads.load(Ordering::SeqCst) > 0 {
            return passthrough;
        }

        let Some(db) = self.wait_for_db().await else {
            return passthrough;
        };

        // Ensure the writer's in-memory `db_state` has caught up to at least
        // the manifest GC just inspected, closing the `manifest_poll_interval`
        // staleness window. Any read that started before this refresh and has
        // not yet finished is guaranteed to be visible in `active_reads` below.
        let refreshed = db.refresh_manifest().await.is_ok();
        drop(db);
        if !refreshed {
            return passthrough;
        }

        if self.active_reads.load(Ordering::SeqCst) > 0 {
            return passthrough;
        }

        passthrough.extend(compacted);
        passthrough
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::TryStreamExt;
    use object_store::path::Path;
    use object_store::ObjectStore;
    use object_store_opendal::OpendalStore;
    use opendal::services::Memory;
    use opendal::Operator;
    use slatedb::config::{
        CompactionWorkerOptions, CompactorOptions, FlushOptions, FlushType,
        GarbageCollectorDirectoryOptions, GarbageCollectorOptions, ScanOptions, Settings,
        SizeTieredCompactionSchedulerOptions,
    };
    use slatedb::GarbageCollectorBuilder;

    use super::*;

    fn sample_candidates() -> HashSet<ObjectMetadata> {
        let mut candidates = HashSet::new();
        candidates.insert(ObjectMetadata {
            location: Path::from("db/compacted/01J00000000000000000000000.sst"),
            last_modified: Default::default(),
            size: 1024,
            e_tag: None,
            version: None,
        });
        candidates
    }

    #[tokio::test]
    async fn defers_deletion_while_read_guard_is_active() {
        let operator = Operator::new(Memory::default()).expect("create memory operator");
        let store = Arc::new(OpendalStore::new(operator));
        let gate = Arc::new(ActiveReadGcGate::new());
        let db = Arc::new(
            Db::builder("gc-gate-active-read", store)
                .build()
                .await
                .expect("open db"),
        );
        gate.attach_db(&db);

        let candidates = sample_candidates();
        {
            let _guard = gate.enter();
            assert!(gate.filter(candidates.clone()).await.is_empty());
        }

        let allowed = gate.filter(candidates.clone()).await;
        assert_eq!(allowed.len(), candidates.len());

        db.close().await.expect("close db");
    }

    #[tokio::test]
    async fn defers_deletion_when_attachment_is_aborted() {
        let gate = ActiveReadGcGate::new();
        {
            let _attach_guard = gate.attach_guard();
        }
        assert!(gate.filter(sample_candidates()).await.is_empty());
    }

    #[tokio::test]
    async fn passes_through_non_compacted_candidates_during_active_reads() {
        let gate = ActiveReadGcGate::new();
        let _guard = gate.enter();

        let mut candidates = sample_candidates();
        let manifest = ObjectMetadata {
            location: Path::from("db/manifest/00000000000000000001.manifest"),
            last_modified: Default::default(),
            size: 256,
            e_tag: None,
            version: None,
        };
        let wal = ObjectMetadata {
            location: Path::from("db/wal/00000000000000000001.sst"),
            last_modified: Default::default(),
            size: 512,
            e_tag: None,
            version: None,
        };
        candidates.insert(manifest.clone());
        candidates.insert(wal.clone());

        let allowed = gate.filter(candidates).await;
        assert_eq!(allowed.len(), 2);
        assert!(allowed.contains(&manifest));
        assert!(allowed.contains(&wal));
    }

    #[tokio::test]
    async fn protects_active_writer_scan_from_concurrent_compaction_and_gc() {
        let object_store: Arc<dyn ObjectStore> =
            Arc::new(slatedb::object_store::memory::InMemory::new());
        let db_path = "gc-gate-compaction-race";

        let gc_options = GarbageCollectorOptions {
            manifest_options: Some(GarbageCollectorDirectoryOptions {
                interval: Some(Duration::from_millis(50)),
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            wal_options: Some(GarbageCollectorDirectoryOptions {
                interval: Some(Duration::from_millis(50)),
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            compacted_options: Some(GarbageCollectorDirectoryOptions {
                interval: Some(Duration::from_millis(50)),
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            compactions_options: Some(GarbageCollectorDirectoryOptions {
                interval: Some(Duration::from_millis(50)),
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            ..GarbageCollectorOptions::default()
        };

        let gate = Arc::new(ActiveReadGcGate::new());
        let attach_guard = gate.attach_guard();
        let settings = Settings {
            l0_sst_size_bytes: 64 * 1024,
            l0_max_ssts: 8,
            manifest_poll_interval: Duration::from_millis(50),
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                scheduler_options: SizeTieredCompactionSchedulerOptions {
                    min_compaction_sources: 2,
                    max_compaction_sources: 8,
                    include_size_threshold: 4.0,
                    sorted_run_consolidation_threshold: 0,
                }
                .into(),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(50),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            }),
            garbage_collector_options: None,
            ..Settings::default()
        };
        let gc_builder = GarbageCollectorBuilder::new(db_path, Arc::clone(&object_store))
            .with_options(gc_options)
            .with_gc_filter(Arc::clone(&gate) as Arc<dyn GcFilter>);
        let db = Arc::new(
            Db::builder(db_path, Arc::clone(&object_store))
                .with_settings(settings)
                .with_gc_builder(gc_builder)
                .build()
                .await
                .expect("open db"),
        );
        attach_guard.attach(&db);

        // Flush enough L0 SSTs to create compacted sorted runs on object storage.
        let memtable_flush = FlushOptions {
            flush_type: FlushType::MemTable,
        };
        let payload = vec![b'a'; 1024];
        for i in 0_u32..32 {
            let key = format!("k/{i:08x}");
            db.put(key.as_bytes(), &payload).await.expect("put initial");
            if i % 8 == 7 {
                db.flush_with_options(memtable_flush.clone())
                    .await
                    .expect("flush initial memtable");
            }
        }

        // Wait for initial SSTs to appear on object storage.
        let compacted_prefix = Path::from(format!("{db_path}/compacted"));
        let list_compacted = || async {
            object_store
                .list(Some(&compacted_prefix))
                .try_collect::<Vec<_>>()
                .await
                .expect("list compacted")
                .into_iter()
                .map(|meta| meta.location)
                .collect::<HashSet<_>>()
        };

        // Wait briefly for initial compaction to settle so the scan captures
        // compacted SSTs.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let initial_ssts = list_compacted().await;
        assert!(
            !initial_ssts.is_empty(),
            "expected compacted SSTs before scan"
        );

        // Start a guarded writer scan and pause mid-scan while overwriting all
        // keys across multiple L0 flushes so compaction supersedes the SSTs the
        // iterator is reading.
        let scan_guard = gate.enter();
        let scan_options = ScanOptions::default()
            .with_read_ahead_bytes(1)
            .with_max_fetch_tasks(1)
            .with_cache_blocks(false);
        let mut iter = db
            .scan_prefix_with_options(b"k/", .., &scan_options)
            .await
            .expect("start scan");
        let first = iter.next().await.expect("first item");
        assert!(first.is_some());

        let updated_payload = vec![b'b'; 1024];
        for round in 0_u32..4 {
            for i in 0_u32..32 {
                let key = format!("k/{i:08x}");
                db.put(key.as_bytes(), &updated_payload)
                    .await
                    .expect("put overwrite");
            }
            db.flush_with_options(memtable_flush.clone())
                .await
                .expect("flush overwrite memtable");
            tokio::time::sleep(Duration::from_millis(75 + u64::from(round) * 25)).await;
        }

        // Wait for compaction to produce new SSTs, then expire the compactor's
        // temporary checkpoints (which normally live 15 minutes) so superseded
        // SSTs become immediately eligible for compacted GC while the scan is
        // still paused.
        let mut saw_new_ssts = false;
        for _ in 0..40 {
            let current = list_compacted().await;
            if current.len() > initial_ssts.len() {
                saw_new_ssts = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            saw_new_ssts,
            "expected overwrite flushes to create new SSTs"
        );

        let admin = slatedb::admin::Admin::builder(db_path, Arc::clone(&object_store)).build();
        for checkpoint in admin
            .list_checkpoints(None)
            .await
            .expect("list checkpoints")
        {
            admin
                .delete_checkpoint(checkpoint.id)
                .await
                .expect("delete compactor checkpoint");
        }

        // Let several GC ticks run with `min_age = 0`. None of `initial_ssts`
        // may be deleted while the scan guard is held.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let current = list_compacted().await;
        assert!(
            initial_ssts.is_subset(&current),
            "GC must not delete initial SSTs while scan guard is held"
        );

        // The guarded scan must finish reading all remaining keys without 404.
        let mut count = 1_usize;
        while iter.next().await.expect("scan next without 404").is_some() {
            count += 1;
        }
        assert_eq!(count, 32);
        drop(iter);
        drop(scan_guard);

        // Once the scan guard is released, GC should reclaim superseded SSTs.
        let mut reclaimed = false;
        for _ in 0..60 {
            let current = list_compacted().await;
            if initial_ssts.iter().any(|sst| !current.contains(sst)) {
                reclaimed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            reclaimed,
            "expected GC to reclaim superseded SSTs after read guard dropped"
        );

        db.close().await.expect("close db");
    }
}
