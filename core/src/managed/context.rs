//! Caller-bound execution context for exactly one managed rewrite attempt.
//!
//! The context carries the resources a caller leases to the core for the
//! duration of one publication attempt: the `DataFusion` runtime, a memory pool,
//! a scratch root whose lifetime the caller owns, a cancellation token, and the
//! rewrite observer.
//!
//! Leasing rather than constructing is the point. The core does not decide how
//! much memory an attempt may use, where it may spill, or how long that scratch
//! lives; it charges the caller's pool, spills under the caller's root, and
//! stops when told to. No durable behavior
//! moves into the core as a result: the context holds no tenant identity, no
//! catalog authority, and no commit permission.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::execution::TempFileFactory;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use tokio_util::sync::CancellationToken;

use super::bridge::AttemptLedger;
use super::observer::{AttemptId, RewriteObserver, noop_observer};
use crate::error::{CompactionError, Result};

/// A caller-leased scratch root.
///
/// The core never creates or removes the root: the caller owns its lifetime,
/// which is what makes scratch usage auditable against a lease rather than
/// against whatever the OS temp directory happens to allow.
///
/// By default the runtime spills directly under the root. A caller that
/// accounts scratch bytes itself attaches a [`TempFileFactory`] with
/// [`SpillLease::with_temp_file_factory`], and every spill file is then
/// created through that factory instead.
#[derive(Clone)]
pub struct SpillLease {
    root: PathBuf,
    temp_file_factory: Option<Arc<dyn TempFileFactory>>,
}

impl std::fmt::Debug for SpillLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillLease")
            .field("root", &self.root)
            .field("temp_file_factory", &self.temp_file_factory.is_some())
            .finish()
    }
}

impl SpillLease {
    /// Creates a lease over an existing directory.
    ///
    /// # Errors
    ///
    /// Returns [`CompactionError::Config`] when `root` is not an existing
    /// directory. Creating it is the caller's responsibility precisely because
    /// the caller owns when it goes away.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        if !root.is_dir() {
            return Err(CompactionError::Config(format!(
                "spill root {} does not exist or is not a directory",
                root.display()
            )));
        }
        Ok(Self {
            root,
            temp_file_factory: None,
        })
    }

    /// Routes every spill file of the attempt through the caller's factory.
    ///
    /// This lets the caller charge spill bytes to its own scratch accounting.
    /// The runtime's disk manager then only delegates file creation, so any
    /// size limit is the factory's to enforce; `DataFusion`'s own
    /// `max_temp_directory_size` does not apply to custom factories.
    ///
    /// The caller's contract: the factory creates every file under
    /// [`SpillLease::root`]. The core does not check this, because a custom
    /// [`SpillFile`](datafusion::execution::SpillFile) need not have a local
    /// path at all.
    #[must_use]
    pub fn with_temp_file_factory(mut self, factory: Arc<dyn TempFileFactory>) -> Self {
        self.temp_file_factory = Some(factory);
        self
    }

    /// Returns the leased scratch root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }
}

/// Resources a caller leases to the core for one publication attempt.
///
/// Construct with [`ManagedExecutionContextBuilder`]. The context is shared
/// behind an `Arc` by the executor and by every rewrite it runs, so a single
/// attempt's memory, scratch, cancellation, and observation are one unit even
/// when several rewrites run concurrently.
#[derive(Debug)]
pub struct ManagedExecutionContext {
    attempt_id: AttemptId,
    runtime_env: Arc<RuntimeEnv>,
    cancellation: CancellationToken,
    observer: Arc<dyn RewriteObserver>,
    ledger: Arc<AttemptLedger>,
}

impl ManagedExecutionContext {
    /// Starts building a context.
    #[must_use]
    pub fn builder() -> ManagedExecutionContextBuilder {
        ManagedExecutionContextBuilder::default()
    }

    /// Returns the attempt this context belongs to.
    #[must_use]
    pub fn attempt_id(&self) -> AttemptId {
        self.attempt_id
    }

    /// Returns the leased `DataFusion` runtime.
    ///
    /// Every rewrite builds its own isolated session over this one runtime, so
    /// the memory and disk budget is shared while session catalog state is not.
    #[must_use]
    pub fn runtime_env(&self) -> Arc<RuntimeEnv> {
        Arc::clone(&self.runtime_env)
    }

    /// Returns the caller's cancellation token.
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Returns whether the caller has requested cancellation.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Returns the rewrite observer.
    #[must_use]
    pub fn observer(&self) -> &Arc<dyn RewriteObserver> {
        &self.observer
    }

    /// Returns the attempt's one output ledger.
    ///
    /// The ledger belongs to the attempt, not to a rewrite call: an attempt
    /// that executes several plans must number every object it opens in one
    /// strictly increasing space and must be able to report the cumulative set
    /// at its terminal event. A per-call ledger would restart ordinals at zero
    /// for every plan, so two objects from one attempt could carry ordinal `0`,
    /// and a later plan's terminal event would name only that plan's objects —
    /// silently discarding evidence about objects an earlier plan left in
    /// storage.
    #[must_use]
    pub fn ledger(&self) -> &Arc<AttemptLedger> {
        &self.ledger
    }
}

/// Builds a [`ManagedExecutionContext`].
///
/// Every field has a safe default, so a caller that only wants cancellation
/// need not describe a memory or scratch policy it does not have.
#[derive(Debug, Default)]
pub struct ManagedExecutionContextBuilder {
    attempt_id: Option<AttemptId>,
    memory_pool: Option<Arc<dyn MemoryPool>>,
    spill: Option<SpillLease>,
    cancellation: Option<CancellationToken>,
    observer: Option<Arc<dyn RewriteObserver>>,
}

impl ManagedExecutionContextBuilder {
    /// Adopts the caller's attempt identity instead of minting one.
    #[must_use]
    pub fn with_attempt_id(mut self, attempt_id: AttemptId) -> Self {
        self.attempt_id = Some(attempt_id);
        self
    }

    /// Leases a memory pool.
    ///
    /// The runtime charges this pool directly, so the caller's own limit and
    /// spill semantics govern every reservation the attempt makes.
    #[must_use]
    pub fn with_memory_pool(mut self, pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = Some(pool);
        self
    }

    /// Leases a scratch root for operator spilling.
    #[must_use]
    pub fn with_spill_lease(mut self, spill: SpillLease) -> Self {
        self.spill = Some(spill);
        self
    }

    /// Binds the caller's cancellation token.
    #[must_use]
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    /// Installs the rewrite observer.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn RewriteObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Builds the context, constructing the leased runtime.
    ///
    /// The runtime is built here rather than accepted whole so the leased pool
    /// and the leased scratch root are guaranteed to be installed: a caller
    /// cannot hand in a runtime that silently spills somewhere the lease does
    /// not account for. A lease carrying a temp file factory installs that
    /// factory; otherwise the runtime spills directly under the lease root.
    ///
    /// # Errors
    ///
    /// Returns [`CompactionError::DataFusion`] when the runtime cannot be built.
    pub fn build(self) -> Result<Arc<ManagedExecutionContext>> {
        let pool = self
            .memory_pool
            .unwrap_or_else(|| Arc::new(UnboundedMemoryPool::default()) as Arc<dyn MemoryPool>);
        let mut runtime = RuntimeEnvBuilder::new().with_memory_pool(pool);
        if let Some(spill) = self.spill {
            let disk = match spill.temp_file_factory {
                Some(factory) => DiskManagerBuilder::default().with_temp_file_factory(factory),
                None => DiskManagerBuilder::default()
                    .with_mode(DiskManagerMode::Directories(vec![spill.root])),
            };
            runtime = runtime.with_disk_manager_builder(disk);
        }

        let attempt_id = self.attempt_id.unwrap_or_default();
        let observer = self.observer.unwrap_or_else(noop_observer);
        let ledger = AttemptLedger::new(attempt_id, Arc::clone(&observer));

        Ok(Arc::new(ManagedExecutionContext {
            attempt_id,
            runtime_env: runtime.build_arc()?,
            cancellation: self.cancellation.unwrap_or_default(),
            observer,
            ledger,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::SpillFile;
    use datafusion::execution::disk_manager::DiskManager;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};

    use super::*;

    /// The runtime charges the leased pool and spills under the leased root.
    ///
    /// Both leases are the caller's governance: a reservation the leased pool
    /// does not see, or a spill file outside the leased root, would escape the
    /// budget the caller admitted.
    ///
    /// # Panics
    ///
    /// Panics when the context cannot be built, when a reservation bypasses the
    /// leased pool, or when a spill file lands outside the leased root.
    #[test]
    fn managed_context_charges_leased_pool_and_spills_under_leased_root() {
        let root = tempfile::tempdir().expect("scratch root");
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let context = ManagedExecutionContext::builder()
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_lease(SpillLease::new(root.path()).expect("the scratch root exists"))
            .build()
            .expect("a leased context builds");
        let runtime = context.runtime_env();

        let reservation = MemoryConsumer::new("lease").register(&runtime.memory_pool);
        reservation.try_grow(512).expect("a grant inside the lease");
        assert_eq!(pool.reserved(), 512, "the runtime charges the leased pool");
        assert!(
            reservation.try_grow(1024).is_err(),
            "the leased pool's own limit refuses an overdraw"
        );

        let spill = runtime
            .disk_manager
            .create_tmp_file("managed scratch lease")
            .expect("a spill file inside the lease is created");
        assert!(
            spill
                .path()
                .is_some_and(|path| path.starts_with(root.path())),
            "spill files land under the leased root"
        );
    }

    /// Counts the spill files it creates under a delegate disk manager.
    struct CountingFactory {
        disk: Arc<DiskManager>,
        created: AtomicUsize,
    }

    impl TempFileFactory for CountingFactory {
        fn create_temp_file(
            &self,
            description: &str,
        ) -> datafusion::error::Result<Arc<dyn SpillFile>> {
            self.created.fetch_add(1, Ordering::SeqCst);
            self.disk.create_tmp_file(description)
        }
    }

    /// A lease's temp file factory creates every spill file of the runtime.
    ///
    /// The factory is how a caller charges spill bytes to its own scratch
    /// accounting; a spill file that bypassed it would escape that charge.
    ///
    /// # Panics
    ///
    /// Panics when the context cannot be built, when a spill file bypasses the
    /// factory, or when it lands outside the leased root.
    #[test]
    fn managed_context_spills_through_the_lease_temp_file_factory() {
        let root = tempfile::tempdir().expect("scratch root");
        let factory = Arc::new(CountingFactory {
            disk: DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![
                    root.path().to_path_buf(),
                ]))
                .build()
                .map(Arc::new)
                .expect("the delegate disk manager builds"),
            created: AtomicUsize::new(0),
        });
        let lease = SpillLease::new(root.path())
            .expect("the scratch root exists")
            .with_temp_file_factory(Arc::clone(&factory) as Arc<dyn TempFileFactory>);
        let context = ManagedExecutionContext::builder()
            .with_spill_lease(lease)
            .build()
            .expect("a leased context builds");

        let spill = context
            .runtime_env()
            .disk_manager
            .create_tmp_file("managed scratch factory")
            .expect("the factory creates the spill file");
        assert_eq!(
            factory.created.load(Ordering::SeqCst),
            1,
            "the runtime creates spill files through the lease factory"
        );
        assert!(
            spill
                .path()
                .is_some_and(|path| path.starts_with(root.path())),
            "the factory's spill files land under the leased root"
        );
    }
}
