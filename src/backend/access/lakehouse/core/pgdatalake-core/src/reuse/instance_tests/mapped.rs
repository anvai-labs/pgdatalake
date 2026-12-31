//! Each owner maps the same size-sealed memory file in its own process.
//! Only one process has a mapping. The parent keeps an unmapped handle.
use super::super::SLOTS;
use super::{stop_at, trigger, Child, Client, Edge, DIRECTORY, OBSERVER, TEST};
use crate::reuse::ranges::instance::local;
use rustix::fs::{fcntl_add_seals, memfd_create, MemfdFlags, SealFlags};
use std::fs::{self, File};
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::{Duration, Instant};

pub(super) struct Mapped {
    pub(super) cleanup_commits: usize,
    pub(super) child: Child,
    pub(super) client: Client,
}

pub(super) fn start() -> (tempfile::TempDir, File, Mapped) {
    let root = tempfile::Builder::new()
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .tempdir_in("/tmp")
        .unwrap();
    let table = File::from(
        memfd_create(
            "test-ledger",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .unwrap(),
    );
    let len = crate::memory::host::table_bytes(SLOTS).unwrap();
    table.set_len(len as u64).unwrap();
    fcntl_add_seals(
        &table,
        SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL,
    )
    .unwrap();
    let owner = Mapped::spawn(root.path(), &table, 1);
    (root, table, owner)
}

const BUDGET: &str = "PGDL_TEST_MAPPED_BUDGET";

fn launch(dir: &Path, table: &File, total: u64) -> Child {
    let budget = total.to_string();
    Child::with_input(
        TEST,
        &[(DIRECTORY, dir), (BUDGET, Path::new(&budget))],
        table.try_clone().unwrap().into(),
    )
}

// Give this child a separate directory so the next process may retry
// epoch two without inheriting its socket or checkpoint files.
pub(super) fn interrupt_recovery(root: &Path, table: &File, edge: Edge) {
    let dir = root.join("interrupted/2");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(trigger(edge)), []).unwrap();
    let mut child = launch(&dir, table, 7);
    child.until(|| dir.join("parked").exists() || dir.join("ready").exists());
    assert!(dir.join("parked").exists());
    assert!(!dir.join("ready").exists());
    child.terminate();
}

impl Mapped {
    pub(super) fn spawn(root: &Path, table: &File, epoch: u64) -> Self {
        Self::with_budget(root, table, epoch, if epoch == 1 { 8192 } else { 7 })
    }

    pub(super) fn with_budget(root: &Path, table: &File, epoch: u64, total: u64) -> Self {
        let dir = root.join(epoch.to_string());
        fs::create_dir(&dir).unwrap();
        let mut child = launch(&dir, table, total);
        child.until(|| dir.join("ready").exists());
        let client = Client {
            path: Some(dir.join("socket").to_str().unwrap().into()),
            partition: [0; 32],
            permitted: Arc::new(AtomicBool::new(true)),
        };
        let cleanup_commits = fs::read_to_string(dir.join("ready"))
            .unwrap()
            .parse()
            .unwrap();
        Self {
            cleanup_commits,
            child,
            client,
        }
    }

    pub(super) fn memory(&self) -> serde_json::Value {
        let raw = local::status(self.client.path.as_deref().unwrap()).unwrap();
        serde_json::from_slice::<serde_json::Value>(&raw).unwrap()["memory"].clone()
    }
}

pub(super) fn serve(dir: &Path) {
    // Count only published cleanup transitions during attachment, before
    // the first status call or other request could settle anything.
    thread_local! {
        static CLEANUP: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    let epoch = dir.file_name().unwrap().to_str().unwrap().parse().unwrap();
    let total = std::env::var(BUDGET).unwrap().parse().unwrap();
    OBSERVER.set(Some(|edge| {
        stop_at(edge);
        if edge == Edge::Published {
            CLEANUP.set(CLEANUP.get() + 1);
        }
    }));
    crate::ffi::start_mapped_test_owner(
        &dir.join("socket"),
        epoch,
        total,
        u32::try_from(SLOTS).unwrap(),
    );
    OBSERVER.set(Some(stop_at));
    fs::write(dir.join("count"), CLEANUP.get().to_string()).unwrap();
    fs::rename(dir.join("count"), dir.join("ready")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if !local::tick() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    panic!("mapped owner outlived its request");
}
