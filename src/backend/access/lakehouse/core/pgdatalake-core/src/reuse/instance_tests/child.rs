//! A separate Linux process gives the socket owner a distinct peer generation.
use std::io::Read;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub(super) struct Child(std::process::Child);

impl Child {
    pub(super) fn spawn(test: &str, paths: &[(&str, &Path)]) -> Self {
        Self::with_input(test, paths, Stdio::piped())
    }

    pub(super) fn with_input(test: &str, paths: &[(&str, &Path)], input: Stdio) -> Self {
        Self(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .envs(paths.iter().copied())
                .stdin(input)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    pub(super) fn id(&self) -> u32 {
        self.0.id()
    }

    // The deadline bounds a broken fixture. Only the observed event advances it.
    pub(super) fn until(&mut self, mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert_eq!(self.0.try_wait().unwrap(), None, "child exited early");
            assert!(Instant::now() < deadline, "child did not reach checkpoint");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // The parent never writes. EOF also ends the child if the parent dies.
    pub(super) fn park() {
        let _ = std::io::stdin().read_exact(&mut [0]);
    }

    pub(super) fn terminate(mut self) {
        self.0.kill().unwrap();
        assert_eq!(self.0.wait().unwrap().signal(), Some(libc::SIGKILL));
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        // Also reap a child if the test fails before the expected exit.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
