//! Mounted cold ranges for the instance owner (module 21a, 2026-12-15).
//!
//! One segment file per object and mount under `<base>/<system id>/`. The
//! cluster subdirectory is owned through its marker and only exact names are
//! ever removed. Limits are ceilings: the last gigabyte of a mount is never
//! taken, and a write that cannot proceed warns instead of failing a read.

use std::cmp::Reverse;
use std::collections::btree_map;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use ring::digest::{Context, SHA256};

use super::spill::{read_span, MAX_BLOCK};
use super::{uncovered, File as Resident, Id};

const GIB: u64 = 1 << 30;
/// The automatic default: at least this share of a mount large enough to hold it...
const DEFAULT_FLOOR: u64 = 4 * GIB;
/// ...a tenth of the mount, and never more than this, so a large root volume
/// is no surprise. A configured entry is bounded or unbounded as its admin says.
const DEFAULT_CEILING: u64 = 32 * GIB;
/// The cache never takes the last gigabyte of a mount.
pub(crate) const FLOOR: u64 = GIB;
const MIN_INODES: u64 = 1024;
/// Span slots in one segment file. A full table chains to the next file.
const SLOTS: usize = 256;
const PREAMBLE: usize = 256;
const TAG_MAX: usize = 192;
const SLOT: usize = 56;
const HEADER: usize = PREAMBLE + SLOTS * SLOT;
const MAGIC: [u8; 8] = *b"LHSEG2\0\0";
const MARKER: &str = ".owner";
/// The resident index is bounded; past it the least recently used segment goes first.
const MAX_INDEX_SPANS: usize = 262_144;
const UNLINK_BATCH: usize = 1_000;
const WARN_INTERVAL: Duration = Duration::from_secs(60);
const BACKOFF: Duration = Duration::from_secs(30);
const BACKOFF_MAX: Duration = Duration::from_secs(600);

// A chain number is local to a segment's mount after failover.
type SegKey = (Id, u32, usize);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Recency {
    Restored(SystemTime),
    Live(u64),
}

fn span_context(id: &Id, len: u64, tag: &str, offset: u64, size: usize) -> Context {
    let mut hash = Context::new(&SHA256);
    hash.update(id);
    hash.update(&len.to_be_bytes());
    hash.update(&(tag.len() as u64).to_be_bytes());
    hash.update(tag.as_bytes());
    hash.update(&offset.to_be_bytes());
    hash.update(&(size as u64).to_be_bytes());
    hash
}

fn span_hash(id: &Id, len: u64, tag: &str, offset: u64, bytes: &[u8]) -> [u8; 32] {
    let mut hash = span_context(id, len, tag, offset, bytes.len());
    hash.update(bytes);
    hash.finish().as_ref().try_into().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FsKind {
    Disk,
    Memory,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Report {
    pub kind: FsKind,
    pub fsid: u64,
    pub total: u64,
    pub available: u64,
    pub inodes: u64,
}

pub(crate) trait Space: Send + Sync {
    fn survey(&self, dir: &Path) -> io::Result<Report>;

    fn mounted_home(&self, dir: &Path, _home: &File, fsid: u64) -> bool {
        self.survey(dir).is_ok_and(|report| report.fsid == fsid)
    }
}

/// The Linux filesystems the cache runs on.
#[cfg(target_os = "linux")]
pub(crate) struct SystemSpace;

#[cfg(target_os = "linux")]
impl Space for SystemSpace {
    fn survey(&self, dir: &Path) -> io::Result<Report> {
        use rustix::fs::{statfs, statvfs};
        // Linux tmpfs and ramfs would defeat the resident budget.
        let kind = match statfs(dir)?.f_type {
            0x0102_1994 | 0x8584_58f6 => FsKind::Memory,
            _ => FsKind::Disk,
        };
        let vfs = statvfs(dir)?;
        Ok(Report {
            kind,
            fsid: vfs.f_fsid,
            total: vfs.f_blocks.saturating_mul(vfs.f_frsize),
            available: vfs.f_bavail.saturating_mul(vfs.f_frsize),
            inodes: vfs.f_favail,
        })
    }

    fn mounted_home(&self, _dir: &Path, home: &File, fsid: u64) -> bool {
        rustix::fs::fstatvfs(home).is_ok_and(|vfs| vfs.f_fsid == fsid)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Limit {
    /// The owner's rule for the unconfigured default directory.
    Rule,
    /// An entry without a limit takes the whole volume.
    Whole,
    Bytes(u64),
    Percent(u8),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Mount {
    pub dir: PathBuf,
    pub limit: Limit,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Config {
    pub mounts: Vec<Mount>,
    pub system_id: u64,
    pub data_dir: PathBuf,
    refused_default: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Active,
    NoRoom,
    Backoff,
    Disabled,
}

pub(crate) fn default_dir() -> PathBuf {
    automatic_directory(&std::env::temp_dir())
}

fn automatic_directory(tmp: &Path) -> PathBuf {
    let base = if tmp.is_absolute() {
        tmp
    } else {
        Path::new("/tmp")
    };
    base.join("lakehouse-cache")
}

/// The owner's rule (2026-12-15) for a mount of `volume` bytes: a tenth under
/// 4 GiB, otherwise a tenth with a floor of 4 GiB and a ceiling of 32 GiB.
pub(crate) fn default_limit(volume: u64) -> u64 {
    if volume < DEFAULT_FLOOR {
        volume / 10
    } else {
        (volume / 10).clamp(DEFAULT_FLOOR, DEFAULT_CEILING)
    }
}

/// Peel off only absent names. A dangling link exists according to lstat,
/// so canonicalizing the remaining prefix fails instead of hiding the link.
/// Never fold a parent step across a missing name.
fn resolved_directory(dir: &Path, reject_final_link: bool) -> io::Result<PathBuf> {
    let mut prefix = dir;
    let mut missing = Vec::new();
    let meta = loop {
        match fs::symlink_metadata(prefix) {
            Ok(meta) => break meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some((parent, name)) = prefix.parent().zip(prefix.file_name()) else {
                    return Err(error);
                };
                missing.push(name);
                prefix = parent;
            }
            Err(error) => return Err(error),
        }
    };
    if reject_final_link && missing.is_empty() && meta.is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a symbolic link is not a cache directory",
        ));
    }
    let mut real = fs::canonicalize(prefix)?;
    real.extend(missing.into_iter().rev());
    Ok(real)
}

fn cache_directory(dir: &Path, data_dir: &Path) -> Result<PathBuf, String> {
    // Strip trailing separators and dot components before inspecting the
    // final name. Ancestor links and parent steps retain filesystem order.
    let dir: PathBuf = dir.components().collect();
    let real = resolved_directory(&dir, true)
        .map_err(|error| format!("cannot resolve the cache directory: {error}"))?;
    let data = resolved_directory(data_dir, false)
        .map_err(|error| format!("cannot resolve the data directory: {error}"))?;
    if real.starts_with(data) {
        return Err("the directory is inside the data directory".into());
    }
    Ok(real)
}

/// Read the setting: empty selects the default directory under the rule,
/// `none` disables the tier, otherwise `dir[:limit]` entries.
pub(crate) fn parse(spec: &str, system_id: u64, data_dir: &Path) -> Result<Config, String> {
    parse_with_default(spec, system_id, data_dir, &default_dir())
}

fn parse_with_default(
    spec: &str,
    system_id: u64,
    data_dir: &Path,
    default: &Path,
) -> Result<Config, String> {
    let text = spec.trim();
    let mut refused_default = None;
    let mounts = if text.is_empty() {
        match cache_directory(default, data_dir) {
            Ok(dir) => vec![Mount {
                dir,
                limit: Limit::Rule,
            }],
            Err(reason) => {
                // The boot value must remain valid when an explicit setting is loaded.
                refused_default = Some(format!("{}: {reason}", default.display()));
                Vec::new()
            }
        }
    } else if text == "none" {
        Vec::new()
    } else {
        let mut mounts: Vec<Mount> = Vec::new();
        for entry in text.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err("an entry is empty".into());
            }
            let mut fields = entry.split(':');
            let raw = fields.next().unwrap_or_default().trim_end_matches('/');
            let dir = PathBuf::from(raw);
            if !dir.is_absolute() {
                return Err(format!("{entry}: the directory must be absolute"));
            }
            let dir =
                cache_directory(&dir, data_dir).map_err(|reason| format!("{entry}: {reason}"))?;
            let limit = match fields.next() {
                None => Limit::Whole,
                Some(field) => parse_limit(field)?,
            };
            if fields.next().is_some() {
                return Err(format!(
                    "{entry}: unexpected field; a write rate is not supported yet"
                ));
            }
            if mounts.iter().any(|mount| mount.dir == dir) {
                return Err(format!("{entry}: duplicate directory"));
            }
            mounts.push(Mount { dir, limit });
        }
        mounts
    };
    Ok(Config {
        mounts,
        system_id,
        data_dir: data_dir.to_path_buf(),
        refused_default,
    })
}

fn parse_limit(field: &str) -> Result<Limit, String> {
    let field = field.trim();
    if let Some(percent) = field.strip_suffix('%') {
        let value: u8 = percent
            .parse()
            .map_err(|_| format!("{field}: invalid percentage"))?;
        return if (1..=100).contains(&value) {
            Ok(Limit::Percent(value))
        } else {
            Err(format!("{field}: a percentage is 1 to 100"))
        };
    }
    let split = field
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(field.len());
    let (digits, unit) = field.split_at(split);
    let value: u64 = digits
        .parse()
        .map_err(|_| format!("{field}: invalid size"))?;
    let multiplier: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" | "kib" => 1 << 10,
        "mb" | "mib" => 1 << 20,
        "gb" | "gib" => 1 << 30,
        "tb" | "tib" => 1 << 40,
        other => return Err(format!("{field}: unknown unit {other}")),
    };
    let bytes = value
        .checked_mul(multiplier)
        .ok_or_else(|| format!("{field}: the size is too large"))?;
    if bytes == 0 {
        return Err(format!("{field}: the size must be positive"));
    }
    Ok(Limit::Bytes(bytes))
}

fn resolve(limit: Limit, total: u64) -> u64 {
    match limit {
        Limit::Rule => default_limit(total),
        Limit::Whole => total,
        Limit::Bytes(bytes) => bytes,
        Limit::Percent(percent) => total.saturating_mul(u64::from(percent)) / 100,
    }
}

fn create_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn segment_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits().cast_signed());
        options.mode(0o600);
    }
    options
}

fn relative_file(home: &File, path: &Path, write: bool, fresh: bool) -> io::Result<File> {
    #[cfg(unix)]
    {
        use rustix::fs::{openat, Mode, OFlags};
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let mut flags = OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        flags |= if write { OFlags::RDWR } else { OFlags::RDONLY };
        if fresh {
            flags |= OFlags::CREATE | OFlags::EXCL;
        }
        openat(home, name, flags, Mode::RUSR | Mode::WUSR)
            .map(File::from)
            .map_err(io::Error::from)
    }
    #[cfg(not(unix))]
    {
        let _ = home;
        segment_options()
            .read(true)
            .write(write)
            .create_new(fresh)
            .open(path)
    }
}

fn owned_home(
    space: &dyn Space,
    dir: &Path,
    home: &Path,
    fsid: u64,
    marker: &str,
) -> io::Result<File> {
    let home_file = segment_options().read(true).open(home)?;
    if !home_file.metadata()?.is_dir() || !space.mounted_home(dir, &home_file, fsid) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the cache filesystem changed",
        ));
    }
    let marker_file = relative_file(&home_file, &home.join(MARKER), false, false)?;
    let mut found = Vec::new();
    if !marker_file.metadata()?.is_file()
        || marker_file
            .take(marker.len() as u64 + 1)
            .read_to_end(&mut found)
            .is_err()
        || found != marker.as_bytes()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the cache ownership marker changed",
        ));
    }
    Ok(home_file)
}

fn unlink_in_home(home: &File, path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use rustix::fs::{unlinkat, AtFlags};
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        unlinkat(home, name, AtFlags::empty()).map_err(io::Error::from)
    }
    #[cfg(not(unix))]
    {
        let _ = home;
        fs::remove_file(path)
    }
}

fn create_marker(path: &Path, bytes: &[u8]) -> io::Result<()> {
    segment_options()
        .write(true)
        .create_new(true)
        .open(path)?
        .write_all(bytes)
}

/// Leave the marker in place if the directory still contains other files.
fn discard_home(home: &Path, marker: &str) {
    if !fs::read_dir(home).is_ok_and(|mut entries| {
        entries.all(|entry| entry.is_ok_and(|entry| entry.file_name() == MARKER))
    }) {
        return;
    }
    if fs::remove_file(home.join(MARKER)).is_ok() && fs::remove_dir(home).is_err() {
        let _ = create_marker(&home.join(MARKER), marker.as_bytes());
    }
}

fn modified(path: &Path) -> SystemTime {
    fs::symlink_metadata(path)
        .and_then(|meta| meta.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

fn segment_name(id: &Id, chain: u32) -> String {
    use std::fmt::Write as _;
    let mut name = String::with_capacity(80);
    name.push_str("lh-");
    for byte in id {
        let _ = write!(name, "{byte:02x}");
    }
    let _ = write!(name, "-{chain}.seg");
    name
}

fn parse_name(name: &str) -> Option<(Id, u32)> {
    let hex = name.strip_prefix("lh-")?;
    let (hex, tail) = hex.rsplit_once('-')?;
    let (chain, "seg") = tail.split_once('.')? else {
        return None;
    };
    let chain = chain.parse().ok()?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut id = [0u8; 32];
    for (slot, pair) in id.iter_mut().zip(hex.as_bytes().as_chunks::<2>().0) {
        let high = (pair[0] as char).to_digit(16)?;
        let low = (pair[1] as char).to_digit(16)?;
        *slot = u8::try_from(high * 16 + low).ok()?;
    }
    (segment_name(&id, chain) == name).then_some((id, chain))
}

/// Parts of a retired resident file that no stored span covers.
fn parts<'a>(resident: &'a Resident, coverage: &BTreeMap<u64, u64>) -> Vec<(u64, &'a [u8])> {
    let mut parts = Vec::new();
    for (&base, bytes) in &resident.blocks {
        for gap in uncovered(coverage, base, base + bytes.len() as u64, |size| {
            usize::try_from(*size).unwrap_or(usize::MAX)
        }) {
            let from = usize::try_from(gap.start - base).unwrap();
            let to = usize::try_from(gap.end - base).unwrap();
            let mut offset = gap.start;
            for part in bytes[from..to].chunks(MAX_BLOCK) {
                parts.push((offset, part));
                offset += part.len() as u64;
            }
        }
    }
    parts
}

/// The mounted store. Only the instance owner holds one.
pub(crate) struct Store {
    system_id: u64,
    mounts: Vec<MountState>,
    next: usize,
    next_mount_id: usize,
    objects: BTreeMap<Id, Object>,
    segments: BTreeMap<SegKey, Segment>,
    /// Least recently used first, over every mount.
    order: BTreeSet<(Recency, SegKey)>,
    tick: u64,
    spans: usize,
    retired: BTreeMap<PathBuf, RetiredMount>,
    warnings: VecDeque<String>,
    warn_interval: Duration,
    backoff: Duration,
    space: Arc<dyn Space>,
    /// The data directory's owner, the only user a cache directory may belong to.
    owner: Option<u32>,
}

struct RetiredMount {
    dir: PathBuf,
    fsid: u64,
    paths: VecDeque<PathBuf>,
    retry_at: Option<Instant>,
}

#[derive(Clone)]
struct MountState {
    id: usize,
    order: BTreeSet<(Recency, SegKey)>,
    detached_paths: BTreeSet<PathBuf>,
    dir: PathBuf,
    home: PathBuf,
    limit: Limit,
    total: u64,
    cap: u64,
    used: u64,
    fsid: Option<u64>,
    state: State,
    until: Option<Instant>,
    pause: Duration,
    warned: HashMap<&'static str, Instant>,
}

impl MountState {
    fn new(mount: &Mount, id: usize, system_id: u64, backoff: Duration) -> MountState {
        MountState {
            id,
            order: BTreeSet::new(),
            detached_paths: BTreeSet::new(),
            home: mount.dir.join(system_id.to_string()),
            dir: mount.dir.clone(),
            limit: mount.limit,
            total: 0,
            cap: 0,
            used: 0,
            fsid: None,
            state: State::Disabled,
            until: None,
            pause: backoff,
            warned: HashMap::new(),
        }
    }

    fn room(&self) -> u64 {
        self.cap.saturating_sub(self.used)
    }
}

struct Object {
    len: u64,
    tag: Arc<str>,
    segments: Vec<SegKey>,
    recovered_at: Option<SystemTime>,
}

struct Segment {
    mount: usize,
    chain: u32,
    path: PathBuf,
    spans: BTreeMap<u64, Span>,
    tail: u64,
    tick: Recency,
}

struct Span {
    position: u64,
    size: u32,
    hash: [u8; 32],
}

/// The offset, position, size and hash of the last complete slot of a
/// segment.
type NewestSlot = (u64, u64, u32, [u8; 32]);

impl Store {
    pub(super) fn open(cfg: &Config, space: Arc<dyn Space>) -> Store {
        Self::with_intervals(cfg, space, WARN_INTERVAL, BACKOFF)
    }

    fn with_intervals(
        cfg: &Config,
        space: Arc<dyn Space>,
        warn_interval: Duration,
        backoff: Duration,
    ) -> Store {
        let mounts = cfg
            .mounts
            .iter()
            .enumerate()
            .map(|(id, mount)| MountState::new(mount, id, cfg.system_id, backoff))
            .collect();
        #[cfg(unix)]
        let owner = fs::metadata(&cfg.data_dir).ok().map(|meta| {
            use std::os::unix::fs::MetadataExt;
            meta.uid()
        });
        #[cfg(not(unix))]
        let owner = None;
        let mut store = Store {
            owner,
            system_id: cfg.system_id,
            mounts,
            next: 0,
            next_mount_id: cfg.mounts.len(),
            objects: BTreeMap::new(),
            segments: BTreeMap::new(),
            order: BTreeSet::new(),
            tick: 0,
            spans: 0,
            retired: BTreeMap::new(),
            warnings: VecDeque::new(),
            warn_interval,
            backoff,
            space,
        };
        store.note_refused_default(cfg);
        for i in 0..store.mounts.len() {
            store.adopt(i);
        }
        store
    }

    /// Budget and charged bytes across the mounts (memory plan M0). A sum of
    /// mount caps may exceed the type: it saturates rather than wrap.
    pub(super) fn usage(&self) -> (u64, u64) {
        self.mounts.iter().fold((0, 0), |(budget, used), mount| {
            (
                budget.saturating_add(mount.cap),
                used.saturating_add(mount.used),
            )
        })
    }

    /// The resolved ceiling of one mount.
    #[cfg(test)]
    pub(super) fn limit(&self, dir: &Path) -> Option<u64> {
        self.mounts
            .iter()
            .find(|mount| mount.dir == dir)
            .map(|mount| mount.cap)
    }

    /// The base of a mount is a directory of the owner of the data directory,
    /// and no symbolic link; a missing one is made. A refusal is the kind and
    /// the text of its warning.
    fn check_base(&self, dir: &Path) -> Result<(), (&'static str, String)> {
        match fs::symlink_metadata(dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err((
                        "symlink",
                        format!(
                            "{}: a symbolic link is not a cache directory; refusing it",
                            dir.display()
                        ),
                    ));
                }
                if !meta.is_dir() {
                    return Err((
                        "notdir",
                        format!("{}: not a directory; refusing it", dir.display()),
                    ));
                }
                #[cfg(unix)]
                if let Some(owner) = self.owner {
                    use std::os::unix::fs::MetadataExt;
                    if meta.uid() != owner {
                        return Err((
                            "owner",
                            format!(
                                "{}: owned by another user than the data directory; refusing it",
                                dir.display()
                            ),
                        ));
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Only the last component: a mistyped parent must not gain
                // directories on the root volume.
                if let Err(error) = create_dir(dir) {
                    return Err((
                        "create",
                        format!("{}: cannot create it: {error}", dir.display()),
                    ));
                }
            }
            Err(error) => {
                return Err((
                    "stat",
                    format!("{}: cannot stat it: {error}", dir.display()),
                ));
            }
        }
        Ok(())
    }

    /// Bring one mount up: directory, marker, survey, limit and index. A
    /// failed retry of a mount in backoff stays in backoff.
    fn adopt(&mut self, i: usize) {
        let retry = self.mounts[i].state == State::Backoff;
        let (dir, home) = (self.mounts[i].dir.clone(), self.mounts[i].home.clone());
        self.mounts[i].state = State::Disabled;
        self.mounts[i].until = None;
        let failure = |store: &mut Self, kind, text: String| {
            if retry {
                store.mounts[i].state = State::Backoff;
                store.mounts[i].until = Some(Instant::now() + store.mounts[i].pause);
            }
            store.warn(i, kind, text);
        };
        if let Err((kind, text)) = self.check_base(&dir) {
            failure(self, kind, text);
            return;
        }
        let report = match self.space.survey(&dir) {
            Ok(report) => report,
            Err(error) => {
                failure(
                    self,
                    "survey",
                    format!("{}: cannot survey the filesystem: {error}", dir.display()),
                );
                return;
            }
        };
        // A mount that left and came back as another filesystem keeps its
        // recorded identity until the original one returns.
        if self.mounts[i]
            .fsid
            .is_some_and(|known| known != report.fsid)
        {
            self.lost(i, "changed");
            return;
        }
        if report.kind != FsKind::Disk {
            failure(self, "memory", format!("{}: a memory-backed filesystem holds no disk tier; set lakehouse.instance_cache_dirs to a disk directory", dir.display()));
            return;
        }
        if segment_options().read(true).open(&home).is_ok_and(|file| {
            file.metadata().is_ok_and(|meta| meta.is_dir())
                && !self.space.mounted_home(&dir, &file, report.fsid)
        }) {
            failure(
                self,
                "home",
                format!(
                    "{}: the cache home must share its base filesystem",
                    home.display()
                ),
            );
            return;
        }
        if !self.own(i, &home) {
            if retry {
                self.mounts[i].state = State::Backoff;
                self.mounts[i].until = Some(Instant::now() + self.mounts[i].pause);
            }
            return;
        }
        self.mounts[i].fsid = Some(report.fsid);
        self.mounts[i].total = report.total;
        self.mounts[i].cap = resolve(self.mounts[i].limit, report.total);
        self.rebuild(i);
        self.trim_to_limit(i);
        if self.mounts[i].state != State::Backoff {
            self.mounts[i].state = State::Active;
            self.mounts[i].detached_paths.clear();
        }
        let origin = match self.mounts[i].limit {
            Limit::Rule => "automatic rule",
            Limit::Whole => "whole volume",
            Limit::Bytes(_) | Limit::Percent(_) => "configured",
        };
        self.note(format!(
            "mount {}: limit {} bytes ({origin})",
            home.display(),
            self.mounts[i].cap
        ));
    }

    fn marker(&self) -> String {
        format!("lakehouse-cache v1 {}\n", self.system_id)
    }

    /// A cluster subdirectory belongs to this cache only through its marker.
    fn own(&mut self, i: usize, home: &Path) -> bool {
        let marker = home.join(MARKER);
        match fs::symlink_metadata(home) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    self.warn(
                        i,
                        "home",
                        format!(
                            "{}: not a directory we can own; refusing it",
                            home.display()
                        ),
                    );
                    return false;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if let Err(error) = create_dir(home) {
                    self.warn(
                        i,
                        "create",
                        format!("{}: cannot create it: {error}", home.display()),
                    );
                    return false;
                }
            }
            Err(error) => {
                self.warn(
                    i,
                    "stat",
                    format!("{}: cannot stat it: {error}", home.display()),
                );
                return false;
            }
        }
        #[cfg(unix)]
        if let Some(owner) = self.owner {
            use std::os::unix::fs::MetadataExt;
            if !fs::symlink_metadata(home).is_ok_and(|meta| meta.uid() == owner) {
                self.warn(
                    i,
                    "owner",
                    format!(
                        "{}: not owned by the data directory user; refusing it",
                        home.display()
                    ),
                );
                return false;
            }
        }
        if fs::symlink_metadata(&marker).is_ok_and(|meta| !meta.is_file()) {
            self.warn(
                i,
                "marker",
                format!("{}: the marker is not a regular file", home.display()),
            );
            return false;
        }
        let text = self.marker();
        match fs::read(&marker) {
            Ok(found) => {
                if found != text.as_bytes() {
                    let who = String::from_utf8_lossy(&found).trim().to_owned();
                    self.warn(
                        i,
                        "foreign",
                        format!("{}: owned by another cluster ({who}); refusing it. Set lakehouse.instance_cache_dirs to a directory of this cluster", home.display()),
                    );
                    return false;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let empty = fs::read_dir(home).is_ok_and(|mut entries| entries.next().is_none());
                if !empty {
                    self.warn(
                        i,
                        "foreign",
                        format!("{}: not empty and not owned by this cache; refusing it and leaving its files alone", home.display()),
                    );
                    return false;
                }
                if let Err(error) = create_marker(&marker, text.as_bytes()) {
                    self.warn(
                        i,
                        "marker",
                        format!("{}: cannot write the marker: {error}", marker.display()),
                    );
                    return false;
                }
            }
            Err(error) => {
                self.warn(
                    i,
                    "marker",
                    format!("{}: cannot read the marker: {error}", marker.display()),
                );
                return false;
            }
        }
        true
    }

    /// Index every segment file of one mount, oldest modification first.
    fn rebuild(&mut self, i: usize) {
        let home = self.mounts[i].home.clone();
        let directory = match self.open_home(i) {
            Ok(directory) => directory,
            Err(error) => {
                self.io_error(i, &error);
                return;
            }
        };
        let entries = match fs::read_dir(&home) {
            Ok(entries) => entries,
            Err(error) => {
                self.io_error(i, &error);
                return;
            }
        };
        self.detach_mount(i).for_each(drop);
        self.mounts[i].used = 0;
        let mut files = Vec::new();
        let mut unknown = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                unknown += 1;
                continue;
            };
            match parse_name(name) {
                Some((id, chain)) if entry.file_type().is_ok_and(|kind| kind.is_file()) => {
                    let path = entry.path();
                    files.push((modified(&path), path, id, chain));
                }
                None if name == MARKER => {}
                _ => unknown += 1,
            }
        }
        if unknown > 0 {
            self.warn(
                i,
                "unknown",
                format!(
                    "{}: {unknown} files are not cache segments; left alone",
                    home.display()
                ),
            );
        }
        files.sort_by_key(|(mtime, ..)| *mtime);
        for (mtime, path, id, chain) in files {
            self.load(i, &directory, path, id, chain, mtime);
        }
    }

    /// The spans a segment's slots record, as far as their payloads reach,
    /// with the end of the last one and the newest slot.
    fn recorded_spans(
        slots: &[u8; SLOTS * SLOT],
        file_len: u64,
        len: u64,
    ) -> (BTreeMap<u64, Span>, u64, Option<NewestSlot>) {
        let mut spans = BTreeMap::new();
        let mut end = HEADER as u64;
        // The last slot is the only one a crash can tear inside its hash: a
        // payload is on disk before its slot is written.
        let mut newest: Option<(u64, u64, u32, [u8; 32])> = None;
        for slot in slots.as_chunks::<SLOT>().0 {
            if slot.iter().all(|byte| *byte == 0) {
                break;
            }
            let offset = u64::from_be_bytes(slot[0..8].try_into().unwrap());
            let position = u64::from_be_bytes(slot[8..16].try_into().unwrap());
            let size = u32::from_be_bytes(slot[16..20].try_into().unwrap());
            // A record counts only once its payload is on disk.
            let complete = size != 0
                && size as usize <= MAX_BLOCK
                && position == end
                && u64::from(size) <= file_len.saturating_sub(position)
                && u64::from(size) <= len.saturating_sub(offset)
                && !spans.contains_key(&offset);
            if !complete {
                break;
            }
            let hash: [u8; 32] = slot[24..56].try_into().unwrap();
            newest = Some((offset, position, size, hash));
            spans.insert(
                offset,
                Span {
                    position,
                    size,
                    hash,
                },
            );
            end = end.max(position + u64::from(size));
        }
        (spans, end, newest)
    }

    /// Why a recovered segment of another generation than the indexed
    /// object must go, if it must; else the indexed generation is dropped.
    fn outranked(
        &mut self,
        id: &Id,
        len: u64,
        tag: &str,
        mtime: SystemTime,
    ) -> Option<&'static str> {
        if let Some(object) = self.objects.get(id) {
            if object.len != len || object.tag.as_ref() != tag {
                // Live writes outrank recovered files. A cold restart keeps
                // the most recently written generation across mounts.
                if object.recovered_at.is_none_or(|known| known >= mtime) {
                    return Some("an older generation");
                }
                self.drop_object(id);
                if self.objects.contains_key(id) {
                    return Some("a competing generation is still indexed");
                }
            }
        }
        None
    }

    /// Read one segment back. A torn tail is cut; an incomplete file goes.
    fn load(
        &mut self,
        i: usize,
        directory: &File,
        path: PathBuf,
        id: Id,
        chain: u32,
        mtime: SystemTime,
    ) {
        let Ok(mut file) = relative_file(directory, &path, true, false) else {
            self.bad(i, &path, "cannot open it");
            return;
        };
        let mut preamble = [0u8; PREAMBLE];
        let mut slots = [0u8; SLOTS * SLOT];
        let Ok(metadata) = file.metadata() else {
            return;
        };
        if !metadata.is_file() {
            return;
        }
        let file_len = metadata.len();
        let read = file
            .read_exact(&mut preamble)
            .and_then(|()| file.read_exact(&mut slots));
        if file_len < HEADER as u64 || read.is_err() || preamble[..8] != MAGIC {
            self.bad(i, &path, "not a complete segment");
            return;
        }
        let stored: [u8; 32] = preamble[8..40].try_into().unwrap();
        let len = u64::from_be_bytes(preamble[40..48].try_into().unwrap());
        let tag_len = usize::from(u16::from_be_bytes(preamble[48..50].try_into().unwrap()));
        if stored != id || tag_len > TAG_MAX {
            self.bad(i, &path, "a mismatched preamble");
            return;
        }
        let Ok(tag) = std::str::from_utf8(&preamble[50..50 + tag_len]) else {
            self.bad(i, &path, "unreadable validator");
            return;
        };
        let (mut spans, mut end, newest) = Self::recorded_spans(&slots, file_len, len);
        if let Some((offset, position, size, hash)) = newest {
            // One read per file settles whether the last slot was torn.
            let size = size as usize;
            let read = read_span(
                &mut file,
                position,
                size,
                0..0,
                span_context(&id, len, tag, offset, size),
                &mut Vec::new(),
            );
            if !read.is_ok_and(|read| read.as_ref() == hash) {
                spans.remove(&offset);
                end = spans
                    .values()
                    .map(|span| span.position + u64::from(span.size))
                    .fold(HEADER as u64, u64::max);
            }
        }
        if spans.is_empty() {
            self.bad(i, &path, "no complete span");
            return;
        }
        if end < file_len {
            if let Err(error) = file.set_len(end) {
                self.mounts[i].used = self.mounts[i].used.saturating_add(file_len);
                self.io_error(i, &error);
                return;
            }
        }
        drop(file);
        if let Some(reason) = self.outranked(&id, len, tag, mtime) {
            self.bad(i, &path, reason);
            return;
        }
        let tick = Recency::Restored(mtime);
        if !self.make_recovery_room(i, end, spans.len(), tick) {
            self.bad(i, &path, "the segment does not fit the recovery budget");
            return;
        }
        let key = (id, chain, self.mounts[i].id);
        self.spans += spans.len();
        self.mounts[i].used += end;
        let object = self.objects.entry(id).or_insert_with(|| Object {
            len,
            tag: Arc::from(tag),
            segments: Vec::new(),
            recovered_at: Some(mtime),
        });
        object.recovered_at = object.recovered_at.map(|known| known.max(mtime));
        object.segments.push(key);
        self.segments.insert(
            key,
            Segment {
                mount: i,
                chain,
                path,
                spans,
                tail: end,
                tick,
            },
        );
        self.order.insert((tick, key));
        self.mounts[i].order.insert((tick, key));
    }

    fn bad(&mut self, i: usize, path: &Path, why: &str) {
        match self.unlink_owned(i, path) {
            Ok(()) => self.warn(i, "bad", format!("{}: {why}; removed", path.display())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                if let Ok(meta) = fs::symlink_metadata(path) {
                    self.mounts[i].used = self.mounts[i].used.saturating_add(meta.len());
                }
                self.io_error(i, &error);
            }
        }
    }

    pub(super) fn candidate(&self, id: &Id) -> Option<(u64, Arc<str>)> {
        let object = self.objects.get(id)?;
        object
            .segments
            .iter()
            .any(|key| {
                self.segments
                    .get(key)
                    .is_some_and(|seg| self.readable(seg.mount))
            })
            .then(|| (object.len, object.tag.clone()))
    }

    fn readable(&self, mount: usize) -> bool {
        matches!(self.mounts[mount].state, State::Active | State::NoRoom)
    }

    // One candidate per readable segment. Heap ties follow the object's
    // original segment order, including overlapping failover spans. A jump
    // past another candidate invalidates its predecessor, so seek it again
    // before deciding which segment wins at this cursor. The store cannot
    // change between preflight and reading a successful plan.
    fn read_plan(&self, object: &Object, mut cursor: u64, end: u64) -> Option<Vec<usize>> {
        let ready = |index: usize, at: u64| {
            let segment = self.segments.get(&object.segments[index])?;
            if !self.readable(segment.mount) || at >= end {
                return None;
            }
            let spans = &segment.spans;
            if let Some((&start, span)) = spans.range(..=at).next_back() {
                if start + u64::from(span.size) > at {
                    return Some(Reverse((at, index)));
                }
            }
            spans
                .range(at..end)
                .next()
                .map(|(&offset, _)| Reverse((offset, index)))
        };
        let mut heap: BinaryHeap<_> = (0..object.segments.len())
            .filter_map(|i| ready(i, cursor))
            .collect();
        let mut plan = Vec::new();
        while cursor < end {
            let Reverse((at, index)) = heap.pop()?;
            if at > cursor {
                return None;
            }
            if at == cursor {
                let segment = self.segments.get(&object.segments[index])?;
                let (&offset, span) = segment.spans.range(..=cursor).next_back()?;
                cursor = offset + u64::from(span.size);
                plan.push(index);
            }
            if let Some(next) = ready(index, cursor) {
                heap.push(next);
            }
        }
        Some(plan)
    }

    pub(super) fn lookup(&mut self, id: &Id, tag: &str, start: u64, size: u64) -> Option<Vec<u8>> {
        let end = start.checked_add(size)?;
        let object = self.objects.get(id)?;
        if object.len < end || &*object.tag != tag {
            return None;
        }
        let object_len = object.len;
        let plan = self.read_plan(object, start, end)?;
        let mut result = Vec::with_capacity(usize::try_from(size).ok()?);
        let mut used = Vec::new();
        let mut opened = None;
        let mut cursor = start;
        for index in plan {
            let key = object.segments[index];
            let segment = self.segments.get(&key)?;
            let (offset, span) = segment.spans.range(..=cursor).next_back()?;
            let (position, len, hash) = (span.position, span.size, span.hash);
            let (offset, mount) = (*offset, segment.mount);
            let stop = end.min(offset + u64::from(len));
            let read = (|| {
                // Consecutive spans within a segment share a descriptor
                // for this lookup. File ownership still ends at the call.
                if opened
                    .as_ref()
                    .is_none_or(|(opened_key, _)| *opened_key != key)
                {
                    let directory = self.open_home(mount)?;
                    let file = relative_file(&directory, &segment.path, false, false)?;
                    opened = Some((key, file));
                }
                let (_, file) = opened.as_mut().expect("segment file opened");
                let len = len as usize;
                // Both lie within the span, whose size is a `u32`.
                let requested = usize::try_from(cursor - offset).map_err(io::Error::other)?
                    ..usize::try_from(stop - offset).map_err(io::Error::other)?;
                read_span(
                    file,
                    position,
                    len,
                    requested,
                    span_context(id, object_len, tag, offset, len),
                    &mut result,
                )
            })();
            match read {
                Ok(read) if read.as_ref() == hash => {}
                Ok(_) => {
                    self.corrupt(&key, "a span failed its checksum");
                    return None;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.corrupt(&key, "a segment file is gone");
                    return None;
                }
                Err(error) => {
                    self.io_error(mount, &error);
                    return None;
                }
            }
            cursor = stop;
            if used.last() != Some(&key) {
                used.push(key);
            }
        }
        for key in used {
            self.touch(&key);
        }
        Some(result)
    }

    /// Evicts on mount `m` until `charge` more bytes fit under its limit.
    /// False, with a warning, when they cannot.
    fn fit_under_limit(&mut self, m: usize, id: &Id, charge: u64) -> bool {
        // Eviction cannot help when the charge alone passes the limit.
        if charge > self.mounts[m].cap {
            self.warn(
                m,
                "limit",
                format!(
                    "{}: the limit {} bytes cannot hold {} bytes; not caching",
                    self.mounts[m].home.display(),
                    self.mounts[m].cap,
                    charge
                ),
            );
            return false;
        }
        while self.mounts[m].used + charge > self.mounts[m].cap {
            if self.evict(m, Some(id)).is_none() {
                break;
            }
        }
        if self.mounts[m].used + charge > self.mounts[m].cap {
            self.warn(
                m,
                "limit",
                format!(
                    "{}: the limit {} bytes cannot hold {} bytes; not caching",
                    self.mounts[m].home.display(),
                    self.mounts[m].cap,
                    charge
                ),
            );
            return false;
        }
        true
    }

    pub(super) fn spill(&mut self, id: Id, resident: &Resident) {
        if self.mounts.is_empty() || resident.tag.len() > TAG_MAX {
            return;
        }
        // Readoption can change coverage. Complete it before planning the write.
        for m in 0..self.mounts.len() {
            if self.mounts[m].state == State::Backoff {
                self.ready(m);
            }
        }
        // A replaced object never keeps the spans of its previous generation.
        if self
            .objects
            .get(&id)
            .is_some_and(|object| object.len != resident.len || object.tag != resident.tag)
        {
            self.drop_object(&id);
            if self.objects.contains_key(&id) {
                // An unlink failed and the old generation is still charged.
                return;
            }
        }
        let coverage = self.coverage(&id);
        let parts = parts(resident, &coverage);
        let size: u64 = parts.iter().map(|(_, part)| part.len() as u64).sum();
        if size == 0 {
            return;
        }
        let preferred = self
            .last_segment(&id)
            .map(|segment| segment.mount)
            .filter(|&m| self.mounts[m].room() >= self.charge(&id, m, size, parts.len()));
        for m in self.candidates(preferred) {
            if !self.readable(m) {
                continue;
            }
            let Some((report, directory)) = self.survey(m) else {
                continue;
            };
            // Charge new headers to both the free-space floor and the limit.
            let headers = self.fresh_headers(&id, m, parts.len()) as u64;
            let charge = size + HEADER as u64 * headers;
            if report.available.saturating_sub(charge) < FLOOR
                || report.inodes.saturating_sub(headers) < MIN_INODES
            {
                self.no_room(m, report.available);
                continue;
            }
            if !self.fit_under_limit(m, &id, charge) {
                continue;
            }
            if self.spans + parts.len() > MAX_INDEX_SPANS && !self.make_room(parts.len(), &id) {
                self.warn(
                    m,
                    "index",
                    format!(
                        "{}: the segment index is full; not caching",
                        self.mounts[m].home.display()
                    ),
                );
                return;
            }
            // One segment holds at most SLOTS spans; the rest chain.
            let mut rest = parts.as_slice();
            while !rest.is_empty() {
                let Some(taken) = self.write(m, &directory, &id, resident, rest) else {
                    return;
                };
                rest = &rest[taken..];
            }
            self.next = (m + 1) % self.mounts.len();
            if self.mounts[m].state == State::NoRoom {
                self.mounts[m].state = State::Active;
                self.warn(
                    m,
                    "resumed",
                    format!(
                        "{}: room again; caching resumed",
                        self.mounts[m].home.display()
                    ),
                );
            }
            return;
        }
    }

    fn last_segment(&self, id: &Id) -> Option<&Segment> {
        self.objects
            .get(id)?
            .segments
            .iter()
            .filter_map(|key| self.segments.get(key))
            .max_by_key(|segment| (segment.chain, segment.tick))
    }

    fn charge(&self, id: &Id, m: usize, bytes: u64, parts: usize) -> u64 {
        bytes + HEADER as u64 * self.fresh_headers(id, m, parts) as u64
    }

    /// Headers an admission would add: one per segment it chains.
    fn fresh_headers(&self, id: &Id, m: usize, parts: usize) -> usize {
        let last = self.last_segment(id);
        let free = match last {
            Some(segment) if segment.mount == m => SLOTS - segment.spans.len(),
            _ => 0,
        };
        (parts.saturating_sub(free)).div_ceil(SLOTS)
    }

    /// Candidate mounts: the object's own mount first when it has room, then
    /// by the largest free share of the limit, ties in round-robin order.
    fn candidates(&self, preferred: Option<usize>) -> Vec<usize> {
        let n = self.mounts.len();
        let mut order: Vec<usize> = (0..n).map(|k| (self.next + k) % n).collect();
        order.sort_by(|&a, &b| {
            let share = |m: usize| u128::from(self.mounts[m].room());
            let (fa, fb) = (
                share(a) * u128::from(self.mounts[b].cap),
                share(b) * u128::from(self.mounts[a].cap),
            );
            fb.cmp(&fa)
        });
        if let Some(at) = order.iter().position(|&m| Some(m) == preferred) {
            order[..=at].rotate_right(1);
        }
        order
    }

    /// Retry a paused mount before measuring coverage for a new write.
    fn ready(&mut self, m: usize) {
        if self.mounts[m]
            .until
            .is_none_or(|until| Instant::now() >= until)
        {
            self.adopt(m);
        }
    }

    fn survey(&mut self, m: usize) -> Option<(Report, File)> {
        match self.space.survey(&self.mounts[m].dir) {
            Ok(report) if self.mounts[m].fsid == Some(report.fsid) => {
                if let Ok(directory) = self.open_home(m) {
                    return Some((report, directory));
                }
                self.lost(m, "changed");
            }
            Ok(_) => self.lost(m, "changed"),
            Err(_) => self.lost(m, "unavailable"),
        }
        None
    }

    fn no_room(&mut self, m: usize, available: u64) {
        if self.mounts[m].state != State::NoRoom {
            self.mounts[m].state = State::NoRoom;
            self.warn(
                m,
                "no room",
                format!(
                    "{}: {available} bytes free leaves no room above the 1 GiB floor; caching paused",
                    self.mounts[m].home.display()
                ),
            );
        }
    }

    /// The header of a new segment: the object, its length and its tag.
    fn segment_header(id: &Id, resident: &Resident) -> Vec<u8> {
        let mut header = vec![0u8; HEADER];
        header[..8].copy_from_slice(&MAGIC);
        header[8..40].copy_from_slice(id);
        header[40..48].copy_from_slice(&resident.len.to_be_bytes());
        // The header has no room for a tag whose length passes a `u16`:
        // the copy below it would not fit either.
        let tag_length = u16::try_from(resident.tag.len()).unwrap_or(u16::MAX);
        header[48..50].copy_from_slice(&tag_length.to_be_bytes());
        header[50..50 + resident.tag.len()].copy_from_slice(resident.tag.as_bytes());
        header
    }

    /// Enters the spans just written into the index, under an object that
    /// is live from now on.
    fn index_written(
        &mut self,
        key: SegKey,
        m: usize,
        path: PathBuf,
        mut spans: BTreeMap<u64, Span>,
        tail: u64,
        resident: &Resident,
    ) {
        let (id, chain) = (&key.0, key.1);
        self.spans += spans.len();
        match self.segments.entry(key) {
            btree_map::Entry::Occupied(entry) => {
                let segment = entry.into_mut();
                segment.spans.append(&mut spans);
                segment.tail = tail;
            }
            btree_map::Entry::Vacant(entry) => {
                entry.insert(Segment {
                    mount: m,
                    chain,
                    path,
                    spans,
                    tail,
                    tick: Recency::Live(0),
                });
                self.objects
                    .entry(*id)
                    .or_insert_with(|| Object {
                        len: resident.len,
                        tag: resident.tag.clone(),
                        segments: Vec::new(),
                        recovered_at: None,
                    })
                    .segments
                    .push(key);
            }
        }
        self.objects
            .get_mut(id)
            .expect("indexed segment has an object")
            .recovered_at = None;
        self.touch(&key);
    }

    /// Write one segment's worth of parts. Slots follow their payloads, so a
    /// torn write leaves unindexed bytes and never a span without bytes.
    fn write(
        &mut self,
        m: usize,
        directory: &File,
        id: &Id,
        resident: &Resident,
        parts: &[(u64, &[u8])],
    ) -> Option<usize> {
        let last = self.last_segment(id);
        let (chain, first, before) = match last {
            Some(segment) if segment.mount == m && segment.spans.len() < SLOTS => {
                (segment.chain, segment.spans.len(), segment.tail)
            }
            Some(segment) => (segment.chain.checked_add(1)?, 0, 0),
            None => (0, 0, 0),
        };
        let key = (*id, chain, self.mounts[m].id);
        let fresh = before == 0;
        let path = self.mounts[m].home.join(segment_name(id, chain));
        let mut file = match relative_file(directory, &path, true, fresh) {
            Ok(file) => file,
            Err(error) => {
                self.io_error(m, &error);
                return None;
            }
        };
        let taken = (SLOTS - first).min(parts.len());
        let mut tail = before;
        let mut spans = BTreeMap::new();
        let mut records = Vec::with_capacity(taken * SLOT);
        let mut failed = None;
        if fresh {
            let header = Self::segment_header(id, resident);
            match file.write_all(&header) {
                Ok(()) => tail = HEADER as u64,
                Err(error) => failed = Some(error),
            }
        }
        for (offset, part) in &parts[..taken] {
            if failed.is_some() {
                break;
            }
            // A part is a chunk of at most MAX_BLOCK bytes.
            let size = match u32::try_from(part.len()) {
                Ok(size) => size,
                Err(error) => {
                    failed = Some(io::Error::other(error));
                    break;
                }
            };
            let write = file
                .seek(SeekFrom::Start(tail))
                .and_then(|_| file.write_all(part));
            if let Err(error) = write {
                failed = Some(error);
                break;
            }
            let hash = span_hash(id, resident.len, &resident.tag, *offset, part);
            spans.insert(
                *offset,
                Span {
                    position: tail,
                    size,
                    hash,
                },
            );
            records.extend_from_slice(&offset.to_be_bytes());
            records.extend_from_slice(&tail.to_be_bytes());
            records.extend_from_slice(&size.to_be_bytes());
            records.extend_from_slice(&0u32.to_be_bytes());
            records.extend_from_slice(&hash);
            tail += part.len() as u64;
        }
        if failed.is_none() {
            let at = (PREAMBLE + first * SLOT) as u64;
            if let Err(error) = file
                .seek(SeekFrom::Start(at))
                .and_then(|_| file.write_all(&records))
            {
                failed = Some(error);
            }
        }
        drop(file);
        if let Some(error) = failed {
            if fresh {
                let _ = unlink_in_home(directory, &path);
            }
            self.io_error(m, &error);
            return None;
        }
        let grown = tail - before;
        self.index_written(key, m, path, spans, tail, resident);
        self.mounts[m].used += grown;
        Some(taken)
    }

    fn coverage(&self, id: &Id) -> BTreeMap<u64, u64> {
        let mut coverage = BTreeMap::new();
        if let Some(object) = self.objects.get(id) {
            for key in &object.segments {
                if let Some(segment) = self.segments.get(key) {
                    for (offset, span) in &segment.spans {
                        coverage.insert(*offset, u64::from(span.size));
                    }
                }
            }
        }
        coverage
    }

    pub(super) fn forget(&mut self, id: &Id) {
        self.drop_object(id);
    }

    pub(super) fn clear(&mut self) {
        for id in self.objects.keys().copied().collect::<Vec<_>>() {
            self.drop_object(&id);
        }
        self.drain_pending();
    }

    /// Apply a changed setting: listed directories stay or arrive, the rest
    /// go. Their files are unlinked in bounded batches.
    pub(crate) fn reconfigure(&mut self, cfg: &Config) {
        self.note_refused_default(cfg);
        let listed: Vec<Option<usize>> = self
            .mounts
            .iter()
            .map(|state| cfg.mounts.iter().position(|mount| mount.dir == state.dir))
            .collect();
        for (i, listed) in listed.iter().enumerate() {
            if listed.is_none() {
                self.retire(i);
            }
        }
        let mut mounts = Vec::with_capacity(cfg.mounts.len());
        let mut remap = vec![usize::MAX; self.mounts.len()];
        for (new, mount) in cfg.mounts.iter().enumerate() {
            if let Some(old) = listed.iter().position(|at| *at == Some(new)) {
                remap[old] = new;
                let mut state = self.mounts[old].clone();
                if state.limit != mount.limit {
                    state.limit = mount.limit;
                    state.cap = resolve(mount.limit, state.total);
                }
                mounts.push(state);
            } else {
                let state = MountState::new(mount, self.next_mount_id, cfg.system_id, self.backoff);
                self.next_mount_id += 1;
                // Retired files already unlinked are misses. The rest
                // belong to the active mount again.
                self.retired.remove(&state.home);
                mounts.push(state);
            }
        }
        self.mounts = mounts;
        for segment in self.segments.values_mut() {
            if let Some(new) = remap.get(segment.mount) {
                segment.mount = *new;
            }
        }
        for i in 0..self.mounts.len() {
            if self.mounts[i].state == State::Disabled {
                self.adopt(i);
            } else {
                self.trim_to_limit(i);
            }
        }
        if self.next >= self.mounts.len() {
            self.next = 0;
        }
    }

    fn retire(&mut self, i: usize) {
        let mut paths = std::mem::take(&mut self.mounts[i].detached_paths);
        paths.extend(self.detach_mount(i).map(|segment| segment.path));
        let mount = &self.mounts[i];
        let Some(fsid) = mount.fsid else {
            return;
        };
        let count = paths.len();
        self.retired.insert(
            mount.home.clone(),
            RetiredMount {
                dir: mount.dir.clone(),
                fsid,
                paths: paths.into_iter().collect(),
                retry_at: None,
            },
        );
        self.warn(
            i,
            "removed",
            format!(
                "{}: mount removed; unlinking {count} segment files",
                mount.home.display()
            ),
        );
    }

    fn detach_mount(&mut self, i: usize) -> impl Iterator<Item = Segment> + '_ {
        let keys: Vec<_> = self.mounts[i].order.iter().map(|(_, key)| *key).collect();
        keys.into_iter().filter_map(|key| self.take_segment(&key))
    }

    /// Once a second: a mount that went away or came back, another consumer
    /// taking the space, and the unlinks a removal queued.
    pub(super) fn maintain(&mut self) {
        for i in 0..self.mounts.len() {
            if self.mounts[i].state == State::Disabled {
                continue;
            }
            if self.mounts[i]
                .until
                .is_some_and(|until| Instant::now() < until)
            {
                continue;
            }
            if self.mounts[i].state == State::Backoff {
                self.adopt(i);
                continue;
            }
            let Some((report, _)) = self.survey(i) else {
                continue;
            };
            let mut available = report.available;
            let mut evicted = 0usize;
            while available < FLOOR {
                let Some(freed) = self.evict(i, None) else {
                    break;
                };
                available += freed;
                evicted += 1;
            }
            if evicted > 0 {
                self.warn(
                    i,
                    "pressure",
                    format!(
                        "{}: free space fell below the 1 GiB floor under pressure; evicted {evicted} least recently used segments",
                        self.mounts[i].home.display()
                    ),
                );
            }
            if self.mounts[i].state == State::NoRoom && available >= FLOOR {
                self.mounts[i].state = State::Active;
                self.warn(
                    i,
                    "resumed",
                    format!(
                        "{}: room again; caching resumed",
                        self.mounts[i].home.display()
                    ),
                );
            }
        }
        self.drain_pending();
    }

    pub(super) fn take_warning(&mut self) -> Option<String> {
        self.warnings.pop_front()
    }

    fn drain_pending(&mut self) {
        let marker = self.marker();
        let mut budget = UNLINK_BATCH;
        self.retired.retain(|home, mount| {
            if budget == 0 || mount.retry_at.is_some_and(|at| Instant::now() < at) {
                return true;
            }
            let Ok(directory) =
                owned_home(self.space.as_ref(), &mount.dir, home, mount.fsid, &marker)
            else {
                mount.retry_at = Some(Instant::now() + BACKOFF);
                return true;
            };
            while budget > 0 {
                let Some(path) = mount.paths.front() else {
                    break;
                };
                budget -= 1;
                if let Err(error) = unlink_in_home(&directory, path) {
                    if error.kind() != io::ErrorKind::NotFound {
                        mount.retry_at = Some(Instant::now() + BACKOFF);
                        return true;
                    }
                }
                mount.paths.pop_front();
            }
            if mount.paths.is_empty() {
                // For directory cleanup also require the pathname to refer
                // to the pinned home. Segment deletion already used that fd.
                if let Ok(current) = segment_options().read(true).open(home) {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        if current
                            .metadata()
                            .ok()
                            .zip(directory.metadata().ok())
                            .is_some_and(|(current, pinned)| {
                                (current.dev(), current.ino()) == (pinned.dev(), pinned.ino())
                            })
                        {
                            discard_home(home, &marker);
                        }
                    }
                    #[cfg(not(unix))]
                    {
                        let _ = current;
                        discard_home(home, &marker);
                    }
                }
                false
            } else {
                true
            }
        });
    }

    fn trim_to_limit(&mut self, i: usize) {
        while self.mounts[i].used > self.mounts[i].cap {
            if self.evict(i, None).is_none() {
                break;
            }
        }
    }

    fn drop_object(&mut self, id: &Id) {
        let Some(keys) = self.objects.get(id).map(|object| object.segments.clone()) else {
            return;
        };
        for key in keys {
            self.drop_segment(&key);
        }
    }

    /// Remove the least recently used segment of one mount, never of `keep`.
    fn evict(&mut self, m: usize, keep: Option<&Id>) -> Option<u64> {
        let key = self.mounts[m]
            .order
            .iter()
            .find(|(_, key)| keep.is_none_or(|id| key.0 != *id))
            .map(|(_, key)| *key)?;
        self.drop_segment(&key)
    }

    /// Plan byte and span evictions together. A rejected recovery candidate
    /// cannot evict a segment that would otherwise fit both budgets.
    fn make_recovery_room(
        &mut self,
        mount: usize,
        bytes: u64,
        spans: usize,
        tick: Recency,
    ) -> bool {
        let state = &self.mounts[mount];
        if bytes > state.cap {
            return false;
        }
        let needed = state.used.saturating_sub(state.cap - bytes);
        let mut reclaimed = 0;
        let mut span_count = self.spans + spans;
        let mut victims = BTreeSet::new();
        for &(age, key) in &state.order {
            if reclaimed >= needed {
                break;
            }
            let segment = &self.segments[&key];
            reclaimed += segment.tail;
            span_count -= segment.spans.len();
            victims.insert((age, key));
        }
        if reclaimed < needed {
            return false;
        }
        for &(age, key) in &self.order {
            if span_count <= MAX_INDEX_SPANS || age >= tick {
                break;
            }
            if victims.insert((age, key)) {
                span_count -= self.segments[&key].spans.len();
            }
        }
        span_count <= MAX_INDEX_SPANS
            && victims
                .into_iter()
                .all(|(_, key)| self.drop_segment(&key).is_some())
    }

    /// Evict anything least recently used until `extra` spans fit the index.
    fn make_room(&mut self, extra: usize, keep: &Id) -> bool {
        while self.spans + extra > MAX_INDEX_SPANS {
            let Some(key) = self
                .order
                .iter()
                .find(|(_, key)| key.0 != *keep)
                .map(|(_, key)| *key)
            else {
                return false;
            };
            if self.drop_segment(&key).is_none() {
                return false;
            }
        }
        true
    }

    fn open_home(&self, mount: usize) -> io::Result<File> {
        let state = &self.mounts[mount];
        let fsid = state.fsid.ok_or(io::ErrorKind::InvalidData)?;
        owned_home(
            self.space.as_ref(),
            &state.dir,
            &state.home,
            fsid,
            &self.marker(),
        )
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    fn unlink_owned(&self, mount: usize, path: &Path) -> io::Result<()> {
        // An absent segment counts only after validating the owning directory.
        unlink_in_home(&self.open_home(mount)?, path)
    }

    /// An eviction frees space only after an unlink or confirmed absence.
    fn drop_segment(&mut self, key: &SegKey) -> Option<u64> {
        let segment = self.segments.get(key)?;
        let freed = match self.unlink_owned(segment.mount, &segment.path) {
            Ok(()) => segment.tail,
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => {
                self.io_error(segment.mount, &error);
                return None;
            }
        };
        self.take_segment(key).map(|_| freed)
    }

    fn take_segment(&mut self, key: &SegKey) -> Option<Segment> {
        let segment = self.segments.remove(key)?;
        self.order.remove(&(segment.tick, *key));
        self.mounts[segment.mount]
            .order
            .remove(&(segment.tick, *key));
        self.spans -= segment.spans.len();
        self.mounts[segment.mount].used =
            self.mounts[segment.mount].used.saturating_sub(segment.tail);
        if let Some(object) = self.objects.get_mut(&key.0) {
            object.segments.retain(|other| other != key);
            if object.segments.is_empty() {
                self.objects.remove(&key.0);
            }
        }
        Some(segment)
    }

    fn touch(&mut self, key: &SegKey) {
        let tick = self.bump();
        if let Some(segment) = self.segments.get_mut(key) {
            self.order.remove(&(segment.tick, *key));
            let order = &mut self.mounts[segment.mount].order;
            order.remove(&(segment.tick, *key));
            segment.tick = tick;
            self.order.insert((tick, *key));
            order.insert((tick, *key));
        }
    }

    fn bump(&mut self) -> Recency {
        self.tick += 1;
        Recency::Live(self.tick)
    }

    fn corrupt(&mut self, key: &SegKey, why: &str) {
        let m = self.segments.get(key).map_or(0, |segment| segment.mount);
        self.warn(
            m,
            "checksum",
            format!(
                "{}: {why}; dropped the object",
                self.mounts[m].home.display()
            ),
        );
        self.drop_object(&key.0);
    }

    fn io_error(&mut self, m: usize, error: &io::Error) {
        self.pause(m);
        self.warn(
            m,
            "io",
            format!(
                "{}: a disk error ({error}); paused for a while",
                self.mounts[m].home.display()
            ),
        );
    }

    /// The mount is not the one we indexed: its entries go, its files stay.
    fn lost(&mut self, m: usize, kind: &'static str) {
        let paths: Vec<_> = self.detach_mount(m).map(|segment| segment.path).collect();
        let count = paths.len();
        self.mounts[m].detached_paths.extend(paths);
        self.pause(m);
        self.warn(
            m,
            kind,
            format!(
                "{}: the filesystem changed or went away; {count} segments dropped until it returns",
                self.mounts[m].home.display()
            ),
        );
    }

    fn pause(&mut self, m: usize) {
        self.mounts[m].state = State::Backoff;
        self.mounts[m].until = Some(Instant::now() + self.mounts[m].pause);
        self.mounts[m].pause = (self.mounts[m].pause * 2).min(BACKOFF_MAX);
    }

    /// Warnings of one kind on one mount are rate limited; the first always out.
    fn warn(&mut self, m: usize, kind: &'static str, text: String) {
        let last = self.mounts[m].warned.get(kind).copied();
        if self.warn_interval.is_zero() || last.is_none_or(|at| at.elapsed() >= self.warn_interval)
        {
            self.mounts[m].warned.insert(kind, Instant::now());
            self.warnings.push_back(text);
        }
    }

    fn note_refused_default(&mut self, cfg: &Config) {
        if let Some(reason) = &cfg.refused_default {
            self.note(format!(
                "{reason}; disk tier disabled. Set lakehouse.instance_cache_dirs"
            ));
        }
    }

    fn note(&mut self, text: String) {
        self.warnings.push_back(text);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::io::{Seek, SeekFrom};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Mutex;

    const TERABYTE: u64 = 1 << 40;
    const SYSTEM: u64 = 4242;
    /// One segment file of a 4 KiB object.
    const FILE: u64 = (256 + 256 * 56) as u64 + 4096;

    #[derive(Clone, Copy, Debug)]
    struct Volume {
        kind: FsKind,
        fsid: u64,
        total: u64,
        available: u64,
        inodes: u64,
        home_matches: bool,
    }

    #[derive(Default)]
    struct FakeSpace {
        volumes: Mutex<HashMap<PathBuf, Volume>>,
    }

    impl FakeSpace {
        fn disk(&self, dir: &Path) {
            self.volumes.lock().unwrap().insert(
                dir.to_path_buf(),
                Volume {
                    kind: FsKind::Disk,
                    fsid: 7,
                    total: TERABYTE,
                    available: TERABYTE / 2,
                    inodes: 1 << 20,
                    home_matches: true,
                },
            );
        }

        fn change(&self, dir: &Path, edit: impl FnOnce(&mut Volume)) {
            edit(
                self.volumes
                    .lock()
                    .unwrap()
                    .get_mut(dir)
                    .expect("a surveyed directory"),
            );
        }

        fn available(&self, dir: &Path, available: u64) {
            self.change(dir, |v| v.available = available);
        }
    }

    impl Space for FakeSpace {
        fn survey(&self, dir: &Path) -> io::Result<Report> {
            self.volumes
                .lock()
                .unwrap()
                .get(dir)
                .map(|v| Report {
                    kind: v.kind,
                    fsid: v.fsid,
                    total: v.total,
                    available: v.available,
                    inodes: v.inodes,
                })
                .ok_or(io::ErrorKind::NotFound.into())
        }

        fn mounted_home(&self, dir: &Path, _home: &File, fsid: u64) -> bool {
            self.volumes
                .lock()
                .unwrap()
                .get(dir)
                .is_some_and(|v| v.fsid == fsid && v.home_matches)
        }
    }

    fn id(byte: u8) -> Id {
        [byte; 32]
    }

    fn tag() -> String {
        format!("\"{}\"", "ab".repeat(16))
    }

    fn resident(
        _byte: u8,
        len: u64,
        blocks: impl IntoIterator<Item = (u64, Box<[u8]>)>,
    ) -> Resident {
        Resident {
            tag: Arc::from(tag()),
            len,
            tick: 0,
            cost: 0,
            blocks: blocks.into_iter().collect(),
            reservations: Vec::new(),
        }
    }

    fn whole(byte: u8, bytes: &[u8]) -> Resident {
        resident(byte, bytes.len() as u64, [(0, Box::from(bytes))])
    }

    fn spaced(byte: u8, count: u64) -> Resident {
        resident(byte, count, (0..count).map(|i| (i, Box::from([byte]))))
    }

    fn config<P: AsRef<Path>>(mounts: &[(&P, Limit)]) -> Config {
        Config {
            mounts: mounts
                .iter()
                .map(|(dir, limit)| Mount {
                    dir: dir.as_ref().to_path_buf(),
                    limit: *limit,
                })
                .collect(),
            system_id: SYSTEM,
            data_dir: PathBuf::from("/pgdata"),
            refused_default: None,
        }
    }

    /// Warnings wait an hour, so a second one is a defect; backoff is immediate.
    fn open<P: AsRef<Path>>(mounts: &[(&P, Limit)], space: Arc<FakeSpace>) -> Store {
        for (dir, _) in mounts {
            space.disk(dir.as_ref());
        }
        Store::with_intervals(
            &config(mounts),
            space,
            Duration::from_secs(3600),
            Duration::ZERO,
        )
    }

    fn hex(byte: u8) -> String {
        format!("{byte:02x}").repeat(32)
    }

    fn home(dir: &Path) -> PathBuf {
        dir.join(SYSTEM.to_string())
    }

    fn path(dir: &Path, byte: u8, chain: u32) -> PathBuf {
        home(dir).join(format!("lh-{}-{chain}.seg", hex(byte)))
    }

    fn names(dir: &Path) -> BTreeSet<String> {
        fs::read_dir(home(dir))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| Path::new(n).extension().is_some_and(|ext| ext == "seg"))
            .collect()
    }

    fn drain(store: &mut Store) -> Vec<String> {
        let mut all = Vec::new();
        while let Some(warning) = store.take_warning() {
            all.push(warning);
        }
        all
    }

    fn two(tmp: &Path) -> (PathBuf, PathBuf) {
        (tmp.join("a"), tmp.join("b"))
    }

    #[test]
    fn default_limit_follows_the_owner_rule() {
        // Under 4 GiB a tenth; then at least 4 GiB, a tenth once the mount
        // passes 40 GiB, and never more than 32 GiB for an unconfigured default.
        assert_eq!(default_limit(2 << 30), (2 << 30) / 10);
        assert_eq!(default_limit(8 << 30), 4 << 30);
        assert_eq!(default_limit(40 << 30), 4 << 30);
        assert_eq!(default_limit(100 << 30), 10 << 30);
        assert_eq!(default_limit(320 << 30), 32 << 30);
        assert_eq!(default_limit(1 << 40), 32 << 30);
    }

    #[test]
    fn parse_reads_the_setting() {
        let data = Path::new("/pg/data");
        assert_eq!(
            automatic_directory(Path::new("")),
            Path::new("/tmp/lakehouse-cache")
        );
        assert_eq!(
            automatic_directory(Path::new("relative")),
            Path::new("/tmp/lakehouse-cache")
        );
        let tmp = tempfile::tempdir().unwrap();
        let default = automatic_directory(tmp.path());
        let empty = parse_with_default("", 7, data, &default).unwrap();
        assert_eq!(
            empty.mounts,
            vec![Mount {
                dir: automatic_directory(&fs::canonicalize(tmp.path()).unwrap()),
                limit: Limit::Rule,
            }]
        );
        assert_eq!(parse("none", 7, data).unwrap().mounts, Vec::<Mount>::new());
        let list = parse(" /a/lc:20GB, /b/lc/:15%, /c ", 7, data).unwrap();
        assert_eq!(
            list.mounts,
            vec![
                Mount {
                    dir: PathBuf::from("/a/lc"),
                    limit: Limit::Bytes(20 << 30),
                },
                Mount {
                    dir: PathBuf::from("/b/lc"),
                    limit: Limit::Percent(15),
                },
                Mount {
                    dir: PathBuf::from("/c"),
                    limit: Limit::Whole,
                },
            ]
        );
        assert_eq!(
            parse(" /a:4kib ", 7, data).unwrap().mounts[0].limit,
            Limit::Bytes(4096)
        );
        assert!(parse("/pg/database", 7, data).is_ok());
        // The unconfigured default is a directory too: never inside the data directory.
        assert_eq!(
            parse("", 7, &default_dir()).unwrap().mounts,
            Vec::<Mount>::new()
        );
        let refused = parse_with_default("", 7, &default, &default).unwrap();
        assert_eq!(refused.mounts, Vec::<Mount>::new());
        assert!(refused
            .refused_default
            .unwrap()
            .contains("inside the data directory"));
        for bad in [
            "relative:1GB",
            "/a:20XB",
            "/a,/a",
            "/a:1GB:2MB/s",
            "/a:0",
            "/a:101%",
            "/a,,/b",
            "/a:-1MB",
            "NONE",
            "/pg/data/x",
            "/pg/data",
        ] {
            assert!(parse(bad, 7, data).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_aggregate_budget_saturates_instead_of_wrapping() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        space.disk(&a);
        space.disk(&b);
        space.change(&a, |v| v.total = u64::MAX);
        space.change(&b, |v| v.total = u64::MAX);
        let store = open(
            &[(&a, Limit::Bytes(u64::MAX)), (&b, Limit::Bytes(u64::MAX))],
            space,
        );
        assert_eq!(store.usage(), (u64::MAX, 0), "two caps of u64::MAX");
    }

    #[test]
    fn limits_resolve_from_the_mount() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let store = open(
            &[(&a, Limit::Percent(15)), (&b, Limit::Whole)],
            space.clone(),
        );
        assert_eq!(store.limit(&a), Some(TERABYTE * 15 / 100));
        assert_eq!(store.limit(&b), Some(TERABYTE));
    }

    #[test]
    fn round_robin_places_whole_objects_and_skips_a_full_mount() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        // Room for two files on each mount, not for a third.
        let cap = Limit::Bytes(2 * FILE + 2048);
        let mut store = open(&[(&a, cap), (&b, cap)], space.clone());
        assert!(drain(&mut store)
            .iter()
            .any(|w| w.contains(&format!("limit {}", 2 * FILE + 2048))));
        let bytes = [7u8; 4096];
        for n in 1..=5u8 {
            store.spill(id(n), &whole(n, &bytes));
        }
        assert!(
            store.candidate(&id(1)).is_none(),
            "the fifth object evicted the first"
        );
        for n in 2..=5u8 {
            assert!(store.candidate(&id(n)).is_some(), "object {n}");
            assert!(
                path(&a, n, 0).exists() != path(&b, n, 0).exists(),
                "object {n} was split"
            );
        }
        assert_eq!(names(&a).len(), 2);
        assert_eq!(names(&b).len(), 2);
        assert!(home(&a).join(".owner").is_file());
        assert_eq!(
            store.lookup(&id(3), &tag(), 8, 16).as_deref(),
            Some(&bytes[8..24])
        );
    }

    #[test]
    fn lru_evicts_the_least_recently_used_segment() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Bytes(2 * FILE + 2048))], space.clone());
        let bytes = [9u8; 4096];
        store.spill(id(1), &whole(1, &bytes));
        store.spill(id(2), &whole(2, &bytes));
        assert!(store.lookup(&id(1), &tag(), 0, 16).is_some());
        store.spill(id(3), &whole(3, &bytes));
        assert!(store.candidate(&id(2)).is_none());
        assert!(!path(&a, 2, 0).exists());
        assert!(store.candidate(&id(1)).is_some());
        assert!(store.candidate(&id(3)).is_some());
    }

    #[test]
    fn a_limit_below_one_segment_refuses_without_evicting() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        // Room for one 1 KiB object, exactly.
        let cap = Limit::Bytes(FILE - 4096 + 1024);
        let mut store = open(&[(&a, cap)], space.clone());
        store.spill(id(1), &whole(1, &[1u8; 1024]));
        assert!(store.candidate(&id(1)).is_some());
        store.spill(id(2), &whole(2, &[2u8; 4096]));
        assert!(store.candidate(&id(2)).is_none());
        assert!(
            store.candidate(&id(1)).is_some(),
            "a refused write evicted a resident segment"
        );
        assert!(drain(&mut store).iter().any(|w| w.contains("cannot hold")));
    }

    #[test]
    fn a_paused_mount_keeps_its_index_when_readopted() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1u8; 64]));
        store.spill(id(2), &whole(2, &[2u8; 64]));
        // What a write error does: pause with the entries intact.
        store.pause(0);
        store.maintain();
        assert!(
            store.candidate(&id(1)).is_some(),
            "readoption dropped the index"
        );
        assert!(
            store.candidate(&id(2)).is_some(),
            "readoption dropped the index"
        );
        assert!(store.lookup(&id(1), &tag(), 0, 64).is_some());
        assert!(
            path(&a, 1, 0).exists(),
            "readoption unlinked a healthy file"
        );
        assert!(
            path(&a, 2, 0).exists(),
            "readoption unlinked a healthy file"
        );
    }

    #[test]
    fn a_torn_slot_record_is_cut_not_indexed() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        // A slot write torn inside its hash leaves the tail of the hash zero:
        // eight bytes first, then three, which no zero-tail rule can see.
        for torn in [8usize, 3] {
            let mut store = open(&[(&a, Limit::Whole)], space.clone());
            store.spill(id(1), &spaced(1, 8));
            drop(store);
            let mut file = OpenOptions::new().write(true).open(path(&a, 1, 0)).unwrap();
            file.seek(SeekFrom::Start((256 + 7 * 56 + 56 - torn) as u64))
                .unwrap();
            file.write_all(&vec![0u8; torn]).unwrap();
            drop(file);
            let mut store = open(&[(&a, Limit::Whole)], space.clone());
            assert!(
                store.lookup(&id(1), &tag(), 7, 1).is_none(),
                "tear of {torn}"
            );
            assert_eq!(
                store.lookup(&id(1), &tag(), 0, 7).as_deref(),
                Some(&[1u8; 7][..]),
                "tear of {torn} cost the healthy spans"
            );
            assert_eq!(fs::metadata(path(&a, 1, 0)).unwrap().len(), FILE - 4096 + 7);
            fs::remove_file(path(&a, 1, 0)).unwrap();
        }
    }

    #[test]
    fn a_retired_directory_with_strays_keeps_its_marker() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mounts = [(&a, Limit::Whole), (&b, Limit::Whole)];
        let mut store = open(&mounts, space.clone());
        let bytes = [3u8; 64];
        for n in 1..=4u8 {
            store.spill(id(n), &whole(n, &bytes));
        }
        fs::write(home(&b).join("stray.txt"), b"kept").unwrap();
        store.reconfigure(&config(&[(&a, Limit::Whole)]));
        store.maintain();
        // The stray file keeps the directory; the marker must stay with it.
        assert!(home(&b).join("stray.txt").exists());
        assert!(
            home(&b).join(".owner").is_file(),
            "the marker went with the files"
        );
        store.reconfigure(&config(&mounts));
        drain(&mut store);
        store.spill(id(5), &whole(5, &bytes));
        assert!(
            !drain(&mut store).iter().any(|w| w.contains("not owned")),
            "the returning mount was refused"
        );
        assert!(store.candidate(&id(5)).is_some());
    }

    #[test]
    fn cache_path_refuses_a_linked_default_without_failing_startup() {
        let tmp = tempfile::tempdir().unwrap();
        let default = automatic_directory(tmp.path());
        std::os::unix::fs::symlink("missing", &default).unwrap();
        let cfg = parse_with_default("", SYSTEM, tmp.path(), &default).unwrap();
        assert_eq!(cfg.mounts, Vec::<Mount>::new());
        let mut store = Store::open(&cfg, Arc::new(FakeSpace::default()));
        let warning = store.take_warning().unwrap();
        assert!(warning.contains("symbolic link") && warning.contains("disk tier disabled"));
        assert!(default.is_symlink());
    }

    #[test]
    fn cache_path_resolves_existing_prefixes_on_both_sides() {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&root, &alias).unwrap();
        let data = root.join("data");
        fs::create_dir(&data).unwrap();
        let data_link = root.join("data-link");
        std::os::unix::fs::symlink(&data, &data_link).unwrap();
        assert!(parse(data.to_str().unwrap(), 7, &data_link).is_err());
        let cache = alias.join("data/missing/deeper/cache");
        assert!(parse(cache.to_str().unwrap(), 7, &data).is_err());
        let outside = alias.join("database/missing/cache");
        let real = root.join("database/missing/cache");
        let cfg = parse(outside.to_str().unwrap(), 7, &data).unwrap();
        assert_eq!(cfg.mounts[0].dir, real);
        assert!(!root.join("database").exists());
        let both = format!("{},{}", outside.display(), real.display());
        assert!(parse(&both, 7, &data).unwrap_err().contains("duplicate"));
        assert!(parse(real.to_str().unwrap(), 7, &alias.join("database")).is_err());
    }

    #[test]
    fn cache_path_requires_resolvable_parent_steps() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let data = root.join("data");
        let inner = data.join("inner");
        fs::create_dir_all(&inner).unwrap();
        std::os::unix::fs::symlink(&inner, root.join("link")).unwrap();
        for name in ["link/../cache", "missing/../data/cache", "missing/.."] {
            assert!(
                parse(root.join(name).to_str().unwrap(), 7, &data).is_err(),
                "{name}"
            );
        }
        let outside = root.join("link/../../cache");
        let cfg = parse(outside.to_str().unwrap(), 7, &data).unwrap();
        assert_eq!(
            cfg.mounts[0].dir,
            fs::canonicalize(root).unwrap().join("cache")
        );
    }

    #[test]
    fn cache_path_refuses_final_links_and_unresolvable_ancestors() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let data = root.join("data");
        fs::create_dir(&data).unwrap();
        for (name, target) in [
            ("link", "data"),
            ("outside", "."),
            ("dangling", "gone"),
            ("cycle", "cycle"),
        ] {
            std::os::unix::fs::symlink(target, root.join(name)).unwrap();
            for suffix in ["", "/", "/."] {
                let path = root.join(format!("{name}{suffix}"));
                assert!(parse(path.to_str().unwrap(), 7, &data).is_err(), "{path:?}");
            }
        }
        for name in ["dangling/missing/cache", "cycle/cache"] {
            assert!(
                parse(root.join(name).to_str().unwrap(), 7, &data).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn a_symlinked_parent_into_the_data_directory_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("pg").join("data");
        fs::create_dir_all(&data).unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&data, &link).unwrap();
        assert!(parse(&format!("{}/cache", link.display()), 7, &data).is_err());
        assert!(parse(
            &format!("{}/elsewhere/cache", tmp.path().display()),
            7,
            &data
        )
        .is_ok());
    }

    #[test]
    fn a_new_segment_chains_past_the_highest_chain_whatever_the_index_order() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        // 300 one-byte spans of a 600-byte object fill chain 0 and start chain 1.
        store.spill(
            id(1),
            &resident(1, 600, (0..300).map(|i| (i, Box::from([1u8])))),
        );
        // Make chain 0 look newer, so a rebuild lists it after chain 1.
        File::options()
            .write(true)
            .open(path(&a, 1, 0))
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(60))
            .unwrap();
        store.pause(0);
        store.maintain();
        // The same generation gains its second half: new spans, new chain.
        store.spill(
            id(1),
            &resident(1, 600, (300..600).map(|i| (i, Box::from([1u8])))),
        );
        assert_eq!(
            store.lookup(&id(1), &tag(), 300, 100).as_deref(),
            Some(&[1u8; 100][..])
        );
        assert!(
            path(&a, 1, 2).exists(),
            "no segment chained past the highest chain"
        );
    }

    #[test]
    fn round_robin_ties_follow_the_cursor() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1]));
        assert!(path(&a, 1, 0).exists());
        store.forget(&id(1));
        // Equal free shares again, with the cursor advanced by the write.
        store.spill(id(2), &whole(2, &[2]));
        assert!(path(&b, 2, 0).exists());
    }

    #[test]
    fn an_existing_object_keeps_its_mount_when_it_has_room() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space);
        store.spill(
            id(1),
            &resident(1, 2, [(0, Box::from([1_u8]) as Box<[u8]>)]),
        );
        assert!(path(&a, 1, 0).exists());

        // B has a larger free share. This span still belongs on A.
        store.spill(
            id(1),
            &resident(1, 2, [(1, Box::from([2_u8]) as Box<[u8]>)]),
        );
        assert!(!path(&b, 1, 1).exists());
        assert_eq!(
            store.lookup(&id(1), &tag(), 0, 2).as_deref(),
            Some(&[1, 2][..])
        );
    }

    #[test]
    fn a_reopened_chain_charges_only_the_header_it_needs() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space);
        store.spill(
            id(1),
            &resident(1, 301, (0..300).map(|i| (i, Box::from([1_u8])))),
        );
        File::options()
            .write(true)
            .open(path(&a, 1, 0))
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(60))
            .unwrap();
        store.pause(0);
        store.maintain();
        assert_eq!(
            store.objects[&id(1)].segments.last(),
            Some(&(id(1), 0, store.mounts[0].id))
        );
        store.mounts[0].cap = store.mounts[0].used + 1;

        store.spill(
            id(1),
            &resident(1, 301, [(300, Box::from([2_u8]) as Box<[u8]>)]),
        );
        assert_eq!(
            store.lookup(&id(1), &tag(), 300, 1).as_deref(),
            Some(&[2][..])
        );
        assert_eq!(store.mounts[0].used, store.mounts[0].cap);
        assert_eq!(names(&a).len(), 2);
    }

    #[test]
    fn a_new_segment_reserves_headroom_for_its_header() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        space.available(&a, FLOOR + FILE - 1);
        store.spill(id(1), &whole(1, &[1; 4096]));
        assert!(store.candidate(&id(1)).is_none());
        assert!(names(&a).is_empty());
        space.available(&a, FLOOR + FILE);
        store.spill(id(1), &whole(1, &[1; 4096]));
        assert!(store.candidate(&id(1)).is_some());
    }

    #[test]
    fn reopening_enforces_a_smaller_mount_limit_before_the_first_hit() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1; 4096]));
        store.spill(id(2), &whole(2, &[2; 4096]));
        File::options()
            .write(true)
            .open(path(&a, 2, 0))
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(60))
            .unwrap();
        drop(store);

        let store = open(&[(&a, Limit::Bytes(FILE))], space);
        assert_eq!(store.mounts[0].used, FILE);
        assert!(store.candidate(&id(1)).is_none());
        assert!(store.candidate(&id(2)).is_some());
    }

    #[test]
    fn readoption_drops_index_entries_for_files_that_disappeared() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space);
        store.spill(id(1), &whole(1, &[1; 4096]));
        store.spill(id(2), &whole(2, &[2; 4096]));
        store.pause(0);
        fs::remove_file(path(&a, 1, 0)).unwrap();
        store.maintain();
        assert_eq!(store.mounts[0].used, FILE);
        assert!(store.candidate(&id(1)).is_none());
        assert!(store.candidate(&id(2)).is_some());
    }

    #[test]
    fn relisting_a_mount_cancels_its_pending_retirement() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space);
        store.spill(id(1), &whole(1, &[1; 4096]));
        store.reconfigure(&config::<PathBuf>(&[]));
        store.reconfigure(&config(&[(&a, Limit::Whole)]));
        store.maintain();
        assert!(path(&a, 1, 0).exists());
        assert!(store.lookup(&id(1), &tag(), 0, 4096).is_some());
    }

    #[test]
    fn floor_is_never_taken_and_pressure_evicts() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Bytes(1 << 20))], space.clone());
        drain(&mut store);
        space.available(&a, FLOOR + FILE);
        store.spill(id(1), &whole(1, &[1u8; 4096]));
        assert!(path(&a, 1, 0).exists());
        store.spill(id(2), &whole(2, &[2u8; 8192]));
        store.spill(id(3), &whole(3, &[3u8; 8192]));
        assert!(!path(&a, 2, 0).exists());
        let warnings = drain(&mut store);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("no room"), "{warnings:?}");
        space.available(&a, FLOOR - 1);
        store.maintain();
        assert!(!path(&a, 1, 0).exists(), "pressure kept the file");
        let warnings = drain(&mut store);
        assert!(
            warnings.iter().any(|w| w.contains("pressure")),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().any(|w| w.contains("resumed")),
            "{warnings:?}"
        );
        space.available(&a, FLOOR << 1);
        store.maintain();
        assert_eq!(drain(&mut store), Vec::<String>::new());
        store.spill(id(2), &whole(2, &[2u8; 8192]));
        assert!(path(&a, 2, 0).exists());
    }

    #[test]
    fn rebuild_recovers_headers_and_truncates_a_torn_tail() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let bytes = [1u8; 300];
        let kept;
        {
            let mut store = open(&[(&a, Limit::Whole)], space.clone());
            store.spill(id(1), &whole(1, &bytes));
            store.spill(id(2), &whole(2, &[2u8; 500]));
            kept = fs::metadata(path(&a, 1, 0)).unwrap().len();
        }
        let mut torn = OpenOptions::new()
            .append(true)
            .open(path(&a, 1, 0))
            .unwrap();
        torn.write_all(b"garbage").unwrap();
        drop(torn);
        File::options()
            .write(true)
            .open(path(&a, 2, 0))
            .unwrap()
            .set_len(100)
            .unwrap();
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        assert_eq!(
            store.lookup(&id(1), &tag(), 0, 300).as_deref(),
            Some(&bytes[..])
        );
        assert_eq!(fs::metadata(path(&a, 1, 0)).unwrap().len(), kept);
        assert!(store.candidate(&id(2)).is_none());
        assert!(!path(&a, 2, 0).exists());
        assert!(drain(&mut store).iter().any(|w| w.contains("removed")));
    }

    #[test]
    fn marker_protects_foreign_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let real = tmp.path().join("real");
        let link = tmp.path().join("link");
        fs::create_dir_all(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let space = Arc::new(FakeSpace::default());
        let bytes = [4u8; 64];
        // (a) content without a marker
        fs::create_dir_all(home(&a)).unwrap();
        fs::write(home(&a).join("keep.txt"), b"not ours").unwrap();
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        assert!(!path(&a, 1, 0).exists());
        assert_eq!(fs::read(home(&a).join("keep.txt")).unwrap(), b"not ours");
        assert!(drain(&mut store).iter().any(|w| w.contains("not owned")));
        drop(store);
        // (b) another cluster's marker
        fs::write(home(&a).join(".owner"), b"lakehouse-cache v1 9999\n").unwrap();
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        assert!(!path(&a, 1, 0).exists());
        assert!(drain(&mut store)
            .iter()
            .any(|w| w.contains("another cluster")));
        drop(store);
        // (c) the base is a symbolic link
        let mut store = open(&[(&link, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        assert!(!real.join(SYSTEM.to_string()).exists());
        assert!(drain(&mut store)
            .iter()
            .any(|w| w.contains("symbolic link")));
        drop(store);
        // (d) an owned directory with an unknown file is adopted; the file stays
        fs::write(home(&a).join(".owner"), b"lakehouse-cache v1 4242\n").unwrap();
        fs::write(home(&a).join("stray.dat"), b"x").unwrap();
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        assert!(path(&a, 1, 0).exists());
        assert_eq!(fs::read(home(&a).join("stray.dat")).unwrap(), b"x");
        assert!(drain(&mut store)
            .iter()
            .any(|w| w.contains("not cache segments")));
    }

    /// What `adopt` asks of a base before it surveys it: a file is refused
    /// and left alone, and only the last component of a missing path is made.
    #[test]
    fn a_base_that_is_no_directory_is_refused_and_no_parent_is_made() {
        let tmp = tempfile::tempdir().unwrap();
        let space = Arc::new(FakeSpace::default());
        let bytes = [4u8; 64];
        let file = tmp.path().join("file");
        fs::write(&file, b"x").unwrap();
        let mut store = open(&[(&file, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        let warnings = drain(&mut store);
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("not a directory; refusing it")),
            "{warnings:?}"
        );
        assert_eq!(fs::read(&file).unwrap(), b"x");
        drop(store);

        let orphan = tmp.path().join("absent").join("leaf");
        let mut store = open(&[(&orphan, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &bytes));
        let warnings = drain(&mut store);
        assert!(
            warnings.iter().any(|w| w.contains("cannot create it: ")),
            "{warnings:?}"
        );
        assert!(!tmp.path().join("absent").exists(), "a parent was made");
        drop(store);

        let leaf = tmp.path().join("leaf");
        let mut store = open(&[(&leaf, Limit::Whole)], space);
        store.spill(id(1), &whole(1, &bytes));
        assert!(path(&leaf, 1, 0).exists());
    }

    #[test]
    fn memory_backed_and_missing_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        space.disk(&a);
        space.disk(&b);
        space.change(&a, |v| v.kind = FsKind::Memory);
        let mounts = [(&a, Limit::Whole), (&b, Limit::Whole)];
        let mut store = Store::with_intervals(
            &config(&mounts),
            space.clone(),
            Duration::from_secs(3600),
            Duration::ZERO,
        );
        store.spill(id(1), &whole(1, &[5u8; 64]));
        assert!(!home(&a).exists(), "a memory-backed mount was used");
        assert!(path(&b, 1, 0).exists());
        assert_eq!(
            fs::metadata(&b).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(drain(&mut store)
            .iter()
            .any(|w| w.contains("memory-backed")));
    }

    #[test]
    fn a_changed_filesystem_drops_entries_until_it_returns() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space.clone());
        let bytes = [6u8; 64];
        store.spill(id(1), &whole(1, &bytes));
        assert!(path(&a, 1, 0).exists());
        space.change(&a, |v| v.fsid = 9);
        store.maintain();
        assert!(store.candidate(&id(1)).is_none());
        assert!(drain(&mut store).iter().any(|w| w.contains("changed")));
        store.spill(id(2), &whole(2, &bytes));
        assert!(path(&b, 2, 0).exists());
        assert!(!path(&a, 2, 0).exists());
        space.change(&a, |v| v.fsid = 7);
        store.maintain();
        assert!(
            store.lookup(&id(1), &tag(), 0, 64).is_some(),
            "the mount was not readopted"
        );
    }

    #[test]
    fn a_checksum_mismatch_drops_only_that_object() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1u8; 64]));
        store.spill(id(2), &whole(2, &[2u8; 64]));
        let mut file = OpenOptions::new().write(true).open(path(&a, 1, 0)).unwrap();
        file.seek(SeekFrom::Start(256 + 256 * 56)).unwrap();
        file.write_all(&[9u8]).unwrap();
        drop(file);
        assert!(store.lookup(&id(1), &tag(), 63, 1).is_none());
        assert!(!path(&a, 1, 0).exists());
        assert!(store.lookup(&id(2), &tag(), 0, 64).is_some());
        assert!(drain(&mut store).iter().any(|w| w.contains("checksum")));
    }

    #[test]
    fn a_late_hole_skips_even_the_first_segment_read() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space);
        let mut blocks = spaced(1, 300);
        blocks.blocks.remove(&298);
        store.spill(id(1), &blocks);
        let first = path(&a, 1, 0);
        let mut file = OpenOptions::new().write(true).open(&first).unwrap();
        file.seek(SeekFrom::Start(HEADER as u64)).unwrap();
        file.write_all(&[9]).unwrap();
        drop(file);
        assert!(store.lookup(&id(1), &tag(), 0, 300).is_none());
        assert!(
            first.exists(),
            "read the corrupt prefix before finding a later gap"
        );
        assert!(store.lookup(&id(1), &tag(), 0, 298).is_none());
        assert!(!first.exists(), "a covered lookup still verifies the span");
    }

    #[test]
    fn spans_chain_into_a_second_segment_file() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &spaced(1, 300));
        assert!(path(&a, 1, 0).exists());
        assert!(path(&a, 1, 1).exists());
        assert_eq!(
            store.lookup(&id(1), &tag(), 250, 40).as_deref(),
            Some(&[1u8; 40][..])
        );
    }

    #[test]
    fn reconfigure_removes_a_mount_and_unlinks_its_files() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space.clone());
        let bytes = [8u8; 64];
        for n in 1..=4u8 {
            store.spill(id(n), &whole(n, &bytes));
        }
        store.reconfigure(&config(&[(&a, Limit::Whole)]));
        assert!(store.candidate(&id(1)).is_some());
        assert!(store.candidate(&id(2)).is_none());
        store.maintain();
        assert!(!home(&b).exists(), "the removed mount kept files");
        assert!(drain(&mut store).iter().any(|w| w.contains("removed")));
        store.reconfigure(&config::<PathBuf>(&[]));
        store.maintain();
        assert!(!home(&a).exists(), "the last mount kept files");
    }

    #[test]
    fn a_directory_alias_does_not_retire_the_active_mount() {
        let tmp = tempfile::tempdir().unwrap();
        // The temporary directory itself may sit behind a symlink (macOS:
        // /var is /private/var); start from its real path, as on Linux.
        let root = fs::canonicalize(tmp.path()).unwrap();
        let (a, b) = two(&root);
        let disk = a.join("cache");
        fs::create_dir(&a).unwrap();
        std::os::unix::fs::symlink(&a, &b).unwrap();
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&disk, Limit::Whole)], space);
        store.spill(id(1), &whole(1, &[7]));
        let via_alias = b.join("cache");
        let cfg = parse(via_alias.to_str().unwrap(), SYSTEM, Path::new("/pgdata")).unwrap();
        assert_eq!(cfg.mounts[0].dir, disk);
        fs::create_dir(disk.join("inner")).unwrap();
        let via_parent = disk.join("inner/..");
        let cfg = parse(via_parent.to_str().unwrap(), SYSTEM, Path::new("/pgdata")).unwrap();
        assert_eq!(cfg.mounts[0].dir, disk);
        store.reconfigure(&cfg);
        store.maintain();
        assert_eq!(
            store.lookup(&id(1), &tag(), 0, 1).as_deref(),
            Some(&[7][..])
        );
    }

    #[test]
    fn a_retirement_retries_after_the_mount_returns() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[7]));
        store.reconfigure(&config::<PathBuf>(&[]));
        space.change(&a, |v| v.fsid = 9);
        store.maintain();
        assert!(path(&a, 1, 0).exists());

        space.change(&a, |v| v.fsid = 7);
        store
            .retired
            .values_mut()
            .for_each(|mount| mount.retry_at = None);
        store.maintain();
        assert!(!home(&a).exists());
    }

    #[test]
    fn a_retired_mount_remembers_segments_detached_when_it_went_away() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[7]));
        space.change(&a, |v| v.fsid = 9);
        store.maintain();
        assert!(store.candidate(&id(1)).is_none());
        store.reconfigure(&config::<PathBuf>(&[]));
        store.maintain();
        assert!(path(&a, 1, 0).exists());

        space.change(&a, |v| v.fsid = 7);
        store
            .retired
            .values_mut()
            .for_each(|mount| mount.retry_at = None);
        store.maintain();
        assert!(!home(&a).exists());
    }

    #[test]
    fn failover_ranges_survive_when_the_original_mount_returns() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space.clone());
        store.spill(
            id(1),
            &resident(1, 2, [(0, Box::from([1_u8]) as Box<[u8]>)]),
        );
        space.change(&a, |v| v.fsid = 9);
        store.maintain();
        store.spill(
            id(1),
            &resident(1, 2, [(1, Box::from([2_u8]) as Box<[u8]>)]),
        );
        assert!(path(&a, 1, 0).exists());
        assert!(path(&b, 1, 0).exists());
        space.change(&a, |v| v.fsid = 7);
        store.maintain();

        assert_eq!(
            store.lookup(&id(1), &tag(), 0, 2).as_deref(),
            Some(&[1, 2][..])
        );
        assert_eq!(store.segments.len(), 2);
    }

    #[test]
    fn a_returning_mount_preserves_the_live_generation() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole), (&b, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1]));
        space.change(&a, |v| v.fsid = 9);
        store.maintain();
        let mut fresh = whole(1, &[2]);
        fresh.tag = Arc::from("\"new-generation\"");
        store.spill(id(1), &fresh);
        space.change(&a, |v| v.fsid = 7);
        store.maintain();

        assert_eq!(
            store.lookup(&id(1), &fresh.tag, 0, 1).as_deref(),
            Some(&[2][..])
        );
        assert!(path(&b, 1, 0).exists());
    }

    #[test]
    fn recovery_enforces_the_index_ceiling_across_mounts() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let c = tmp.path().join("c");
        let spans = (MAX_INDEX_SPANS / 2 + SLOTS) as u64;
        open(&[(&a, Limit::Whole)], space.clone()).spill(id(1), &spaced(1, spans));
        open(&[(&b, Limit::Whole)], space.clone()).spill(id(2), &spaced(2, spans));
        open(&[(&c, Limit::Whole)], space.clone()).spill(id(3), &whole(3, &[1, 2]));
        File::options()
            .write(true)
            .open(path(&c, 3, 0))
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(120))
            .unwrap();
        for name in names(&a) {
            File::options()
                .write(true)
                .open(home(&a).join(name))
                .unwrap()
                .set_modified(SystemTime::now() + Duration::from_secs(60))
                .unwrap();
        }

        let store = open(
            &[
                (&a, Limit::Whole),
                (&b, Limit::Whole),
                (&c, Limit::Bytes(HEADER as u64 + 1)),
            ],
            space,
        );
        assert!(store.candidate(&id(3)).is_none());
        assert_eq!(store.spans, MAX_INDEX_SPANS);
        assert_eq!(
            store.mounts[0].order.len(),
            usize::try_from(spans).unwrap() / SLOTS
        );
        assert_eq!(
            store.order.len(),
            2 * (usize::try_from(spans).unwrap() / SLOTS) - 2
        );
        assert_eq!(
            store.mounts.iter().map(|m| m.order.len()).sum::<usize>(),
            store.order.len()
        );
    }

    #[test]
    fn recovery_rejection_preserves_the_segment_that_fits_both_limits() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &spaced(1, (MAX_INDEX_SPANS - 1) as u64));
        let mut recovered = open(&[(&b, Limit::Whole)], space);
        recovered.spill(id(2), &whole(2, &[8]));
        recovered.spill(id(3), &spaced(3, 2));
        drop(recovered);
        File::options()
            .write(true)
            .open(path(&b, 3, 0))
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(60))
            .unwrap();
        store.reconfigure(&config(&[
            (&a, Limit::Whole),
            (&b, Limit::Bytes(HEADER as u64 + 2)),
        ]));
        assert!(store.candidate(&id(3)).is_none());
        assert_eq!(
            store.lookup(&id(2), &tag(), 0, 1).as_deref(),
            Some(&[8][..])
        );
        assert_eq!(store.spans, MAX_INDEX_SPANS);
    }

    #[test]
    fn a_failed_oldest_eviction_preserves_the_newer_recovery_victim() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let mut store = open(
            &[(&a, Limit::Bytes(2 * FILE))],
            Arc::new(FakeSpace::default()),
        );
        store.spill(id(2), &whole(2, &[2; 4096]));
        store.spill(id(1), &whole(1, &[1; 4096]));
        let oldest = path(&a, 2, 0);
        fs::rename(&oldest, oldest.with_extension("saved")).unwrap();
        fs::create_dir(&oldest).unwrap();

        assert!(!store.make_recovery_room(0, 2 * FILE, 1, Recency::Restored(SystemTime::now())));
        assert!(path(&a, 1, 0).exists());
        assert_eq!(store.mounts[0].used, 2 * FILE);
    }

    #[test]
    fn eviction_failure_preserves_the_mount_charge_until_retry() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space);
        store.spill(id(1), &whole(1, &[1; 4096]));
        let segment = path(&a, 1, 0);
        let saved = segment.with_extension("saved");
        fs::rename(&segment, &saved).unwrap();
        fs::create_dir(&segment).unwrap();
        store.reconfigure(&config(&[(&a, Limit::Bytes(FILE - 1))]));
        assert_eq!(store.mounts[0].used, FILE);
        assert_eq!(store.mounts[0].state, State::Backoff);
        assert!(store.candidate(&id(1)).is_none());

        fs::remove_dir(&segment).unwrap();
        fs::rename(&saved, &segment).unwrap();
        store.maintain();
        assert_eq!(store.mounts[0].used, 0);
        assert!(!segment.exists());
    }

    #[test]
    fn an_absent_segment_does_not_count_as_space_freed_by_pressure_eviction() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1; 4096]));
        store.spill(id(2), &whole(2, &[2; 4096]));
        fs::remove_file(path(&a, 1, 0)).unwrap();
        space.available(&a, FLOOR - 1);
        store.maintain();
        assert!(!path(&a, 2, 0).exists());
        assert_eq!(store.mounts[0].used, 0);
    }

    #[test]
    fn a_cap_change_cannot_unlink_from_a_replaced_filesystem() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1; 4096]));
        space.change(&a, |volume| volume.fsid = 9);
        store.reconfigure(&config(&[(&a, Limit::Bytes(FILE - 1))]));
        assert!(path(&a, 1, 0).exists());
        assert_eq!(store.mounts[0].used, FILE);
        assert!(store.candidate(&id(1)).is_none());
    }

    #[test]
    fn a_changed_home_filesystem_blocks_new_segments() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1]));
        space.change(&a, |volume| volume.home_matches = false);
        store.spill(id(2), &whole(2, &[2]));
        assert!(store.candidate(&id(1)).is_none());
        assert!(!path(&a, 2, 0).exists());
        space.change(&a, |volume| volume.home_matches = true);
        store.maintain();
        assert_eq!(
            store.lookup(&id(1), &tag(), 0, 1).as_deref(),
            Some(&[1][..])
        );
    }

    #[test]
    fn span_digest_binds_identity_generation_and_range() {
        let original = span_hash(&id(1), 100, &tag(), 20, &[1, 2]);
        assert_ne!(original, span_hash(&id(2), 100, &tag(), 20, &[1, 2]));
        assert_ne!(original, span_hash(&id(1), 102, &tag(), 20, &[1, 2]));
        assert_ne!(original, span_hash(&id(1), 100, "other", 20, &[1, 2]));
        assert_ne!(original, span_hash(&id(1), 100, &tag(), 22, &[1, 2]));
        assert_ne!(original, span_hash(&id(1), 100, &tag(), 20, &[1, 2, 0]));
    }

    #[test]
    fn forget_and_clear_remove_only_own_files() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, _) = two(tmp.path());
        let space = Arc::new(FakeSpace::default());
        let mut store = open(&[(&a, Limit::Whole)], space.clone());
        store.spill(id(1), &whole(1, &[1u8; 64]));
        store.spill(id(2), &whole(2, &[2u8; 64]));
        store.forget(&id(1));
        assert!(!path(&a, 1, 0).exists());
        assert!(path(&a, 2, 0).exists());
        fs::write(home(&a).join("stray"), b"x").unwrap();
        store.clear();
        assert!(!path(&a, 2, 0).exists());
        assert!(home(&a).join("stray").exists());
    }
}
