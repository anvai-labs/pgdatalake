//! Each owner maps the same size-sealed memory file in its own process.
//! Only one process has a mapping. The parent keeps an unmapped handle.
use super::super::SLOTS;
use super::{Child, Client, DIRECTORY, TEST};
use crate::reuse::ranges::instance::local;
use rustix::fs::{fcntl_add_seals, memfd_create, MemfdFlags, SealFlags};
use std::fs::{self, File};
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::{Duration, Instant};

pub(super) struct Mapped {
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

impl Mapped {
    pub(super) fn spawn(root: &Path, table: &File, epoch: u64) -> Self {
        let dir = root.join(epoch.to_string());
        fs::create_dir(&dir).unwrap();
        let mut child = Child::with_input(
            TEST,
            &[(DIRECTORY, &dir)],
            table.try_clone().unwrap().into(),
        );
        child.until(|| dir.join("ready").exists());
        let client = Client {
            path: Some(dir.join("socket").to_str().unwrap().into()),
            partition: [0; 32],
            permitted: Arc::new(AtomicBool::new(true)),
        };
        Self { child, client }
    }

    pub(super) fn memory(&self) -> serde_json::Value {
        let raw = local::status(self.client.path.as_deref().unwrap()).unwrap();
        serde_json::from_slice::<serde_json::Value>(&raw).unwrap()["memory"].clone()
    }
}

pub(super) fn serve(dir: &Path) {
    let epoch = dir.file_name().unwrap().to_str().unwrap().parse().unwrap();
    let total = if epoch == 1 { 8192 } else { 7 };
    crate::ffi::start_mapped_test_owner(
        &dir.join("socket"),
        epoch,
        total,
        u32::try_from(SLOTS).unwrap(),
    );
    fs::write(dir.join("ready"), []).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if !local::tick() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    panic!("mapped owner outlived its request");
}
