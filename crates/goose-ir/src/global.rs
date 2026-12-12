// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The build scripts also load global.rs by path, which changes the child module directory.
#[path = "global/cpu_clock.rs"]
mod cpu_clock;
use std::any::Any;
use std::any::TypeId;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::io::Read;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

pub use cpu_clock::ThreadCpuClock;

#[derive(Clone, Copy)]
enum HostMode {
    System,
    Hermetic,
}

// Gather the live operations in one place so the rest of the workspace can use
// the same configuration and make deterministic overrides in tests.
#[expect(
    clippy::disallowed_methods,
    reason = "GlobalContext is the sole host OS boundary"
)]
impl HostMode {
    fn env(self, key: &OsStr) -> Option<OsString> {
        match self {
            Self::System => std::env::var_os(key),
            Self::Hermetic => None,
        }
    }

    fn now(self) -> SystemTime {
        match self {
            Self::System => SystemTime::now(),
            Self::Hermetic => UNIX_EPOCH,
        }
    }

    fn parallelism(self) -> usize {
        match self {
            Self::System => std::thread::available_parallelism().map_or(8, |value| value.get()),
            Self::Hermetic => 1,
        }
    }

    fn read(self, path: &Path) -> io::Result<Vec<u8>> {
        match self {
            Self::System => std::fs::read(path),
            Self::Hermetic => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Host file is outside the isolated context: {}",
                    path.display()
                ),
            )),
        }
    }

    fn is_file(self, path: &Path) -> bool {
        matches!(self, Self::System) && path.is_file()
    }

    fn read_limited(self, path: &Path, limit: usize) -> io::Result<Vec<u8>> {
        if matches!(self, Self::Hermetic) {
            return self.read(path);
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(limit as u64)
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn cgroup_memory_limit(self) -> Option<usize> {
        if matches!(self, Self::Hermetic) || !cfg!(target_os = "linux") {
            return None;
        }
        [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        ]
        .iter()
        .filter_map(|path| {
            let bytes = self.read(Path::new(path)).ok()?;
            parse_cgroup_limit(std::str::from_utf8(&bytes).ok()?)
        })
        .min()
    }
}

// Linux and Darwin's 64-bit POSIX ABIs use two consecutive signed longs for timespec.
// Keep the platform clock and its ABI here alongside the other host observations.
#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn native_clock_ns(clock: i32) -> Option<u64> {
    use std::ffi::c_int;
    use std::ffi::c_long;
    #[repr(C)]
    struct Timespec {
        seconds: c_long,
        nanoseconds: c_long,
    }
    unsafe extern "C" {
        fn clock_gettime(id: c_int, time: *mut Timespec) -> c_int;
    }
    let mut time = Timespec {
        seconds: 0,
        nanoseconds: 0,
    };
    // SAFETY: time is a writable, aligned timespec for the target C ABI.
    (unsafe { clock_gettime(clock, &mut time) } == 0)
        .then(|| time.seconds as u64 * 1_000_000_000 + time.nanoseconds as u64)
}

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn native_thread_cpu_ns() -> Option<u64> {
    #[cfg(target_os = "linux")]
    const THREAD_CPU: i32 = 3;
    #[cfg(target_os = "macos")]
    const THREAD_CPU: i32 = 16;
    native_clock_ns(THREAD_CPU)
}

#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
)))]
fn native_thread_cpu_ns() -> Option<u64> {
    None
}

fn parse_cgroup_limit(raw: &str) -> Option<usize> {
    let value = raw.trim().parse::<u64>().ok()?;
    if value == 0 || value >= 1 << 60 {
        return None;
    }
    usize::try_from(value).ok()
}

/// Explicit host configuration and lazily initialized per-context services.
pub struct GlobalContext {
    host: HostMode,
    env: HashMap<OsString, Option<OsString>>,
    home: Option<PathBuf>,
    working_dir: Option<PathBuf>,
    clock: Option<SystemTime>,
    parallelism: Option<usize>,
    cgroup_limit: Option<Option<usize>>,
    files: HashMap<PathBuf, Vec<u8>>,
    extensions: RwLock<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<GlobalContext>>> = const { RefCell::new(None) };
}

/// Restores the previous context when dropped on the entering thread.
#[must_use]
pub struct GlobalContextGuard(
    Option<Arc<GlobalContext>>,
    std::marker::PhantomData<std::rc::Rc<()>>,
);

impl Drop for GlobalContextGuard {
    fn drop(&mut self) {
        CURRENT.with(|current| current.replace(self.0.take()));
    }
}

impl GlobalContext {
    /// Default process context.
    pub fn global() -> &'static Arc<Self> {
        static DEFAULT: OnceLock<Arc<GlobalContext>> = OnceLock::new();
        DEFAULT.get_or_init(|| Self::builder_from_host().build())
    }

    /// Shares the host configuration while starting an independent set of runtime services.
    pub fn fork_extensions(&self) -> Arc<Self> {
        Arc::new(Self {
            host: self.host,
            env: self.env.clone(),
            home: self.home.clone(),
            working_dir: self.working_dir.clone(),
            clock: self.clock,
            parallelism: self.parallelism,
            cgroup_limit: self.cgroup_limit,
            files: self.files.clone(),
            extensions: RwLock::default(),
        })
    }

    /// Context active on this thread, or the process default.
    pub fn current() -> Arc<Self> {
        CURRENT.with(|current| {
            current
                .borrow()
                .clone()
                .unwrap_or_else(|| Self::global().clone())
        })
    }

    /// Enters a context for a synchronous scope.
    pub fn enter(self: &Arc<Self>) -> GlobalContextGuard {
        GlobalContextGuard(
            CURRENT.with(|current| current.replace(Some(self.clone()))),
            std::marker::PhantomData,
        )
    }

    /// Enters a context on every poll, including after an executor moves the future.
    pub fn scope<F: Future>(self: &Arc<Self>, future: F) -> WithGlobalContext<F> {
        WithGlobalContext {
            ctx: self.clone(),
            future: Box::pin(future),
        }
    }

    /// Uses the host unless a setting is explicitly overridden.
    pub fn builder_from_host() -> GlobalContextBuilder {
        GlobalContextBuilder::new(HostMode::System)
    }

    /// Uses only configured host inputs and fixed defaults.
    pub fn isolated() -> GlobalContextBuilder {
        GlobalContextBuilder::new(HostMode::Hermetic)
    }

    pub fn env_var_os(&self, key: impl AsRef<OsStr>) -> Option<OsString> {
        let key = key.as_ref();
        match self.env.get(key) {
            Some(value) => value.clone(),
            None => self.host.env(key),
        }
    }

    pub fn env_var(&self, key: impl AsRef<OsStr>) -> Option<String> {
        self.env_var_os(key)?.into_string().ok()
    }

    pub fn non_empty_env(&self, key: impl AsRef<OsStr>) -> Option<String> {
        self.env_var(key).filter(|value| !value.trim().is_empty())
    }

    pub fn home_dir(&self) -> Option<PathBuf> {
        self.home.clone().or_else(|| {
            let key = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            self.env_var_os(key)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        })
    }

    /// Resolves a data path without opening the target or following symlinks.
    pub fn absolute_path(&self, path: impl AsRef<Path>) -> io::Result<PathBuf> {
        let path = path.as_ref();
        if path.is_absolute() {
            return Ok(path.to_owned());
        }
        if path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Empty data path",
            ));
        }
        if let Some(base) = &self.working_dir {
            let absolute = base.join(path);
            if !base.is_absolute() || !absolute.is_absolute() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Working directory must be absolute",
                ));
            }
            return Ok(absolute);
        }
        match self.host {
            HostMode::System => std::path::absolute(path),
            HostMode::Hermetic => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "No working directory configured for relative paths",
            )),
        }
    }

    pub fn now_system_time(&self) -> SystemTime {
        self.clock.unwrap_or_else(|| self.host.now())
    }

    pub fn now_unix_secs(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000_000_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_millis(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_micros(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_nanos(&self) -> i128 {
        match self.now_system_time().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_nanos() as i128,
            Err(error) => -(error.duration().as_nanos() as i128),
        }
    }

    /// CPU time consumed by the calling thread when provided by this host.
    pub fn thread_cpu_time_ns(&self) -> Option<u64> {
        if matches!(self.host, HostMode::Hermetic) {
            return None;
        }
        native_thread_cpu_ns()
    }

    pub fn available_parallelism(&self) -> usize {
        self.parallelism
            .unwrap_or_else(|| self.host.parallelism())
            .max(1)
    }

    pub fn cgroup_memory_limit_bytes(&self) -> Option<usize> {
        self.cgroup_limit
            .unwrap_or_else(|| self.host.cgroup_memory_limit())
    }

    /// Usable machine capacity for sizing a worker when no container limit is supplied.
    pub fn memory_capacity_bytes(&self) -> Option<usize> {
        if let Some(limit) = self.cgroup_memory_limit_bytes() {
            return Some(limit);
        }
        #[cfg(target_os = "linux")]
        {
            let info = self.read_host_to_string("/proc/meminfo").ok()?;
            let value = info
                .lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))?;
            value
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse::<usize>()
                .ok()?
                .checked_mul(1024)
        }
        #[cfg(target_os = "macos")]
        {
            if matches!(self.host, HostMode::Hermetic) {
                return None;
            }
            use std::ffi::c_char;
            use std::ffi::c_int;
            use std::ffi::c_void;
            unsafe extern "C" {
                fn sysctlbyname(
                    name: *const c_char,
                    out: *mut c_void,
                    size: *mut usize,
                    input: *mut c_void,
                    input_size: usize,
                ) -> c_int;
            }
            let mut bytes = 0_u64;
            let mut size = size_of_val(&bytes);
            // SAFETY: hw.memsize returns a uint64_t. The writable buffer and size match,
            // and the null input requests a read-only lookup.
            let status = unsafe {
                sysctlbyname(
                    c"hw.memsize".as_ptr(),
                    std::ptr::from_mut(&mut bytes).cast(),
                    &mut size,
                    std::ptr::null_mut(),
                    0,
                )
            };
            (status == 0 && size == size_of_val(&bytes) && bytes > 0)
                .then(|| usize::try_from(bytes).ok())
                .flatten()
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            None
        }
    }

    fn host_file_override(&self, path: &Path) -> Option<&[u8]> {
        if self.files.is_empty() {
            return None;
        }
        self.files
            .get(path)
            .or_else(|| self.files.get(&normalized_path(path)))
            .map(Vec::as_slice)
    }

    /// Distinguish a missing optional host file from an unreadable path.
    pub fn host_file_regular_status(&self, path: &Path) -> io::Result<bool> {
        if self.host_file_override(path).is_some() {
            return Ok(true);
        }
        match self.host {
            HostMode::Hermetic => Err(io::ErrorKind::NotFound.into()),
            HostMode::System => std::fs::metadata(path).map(|m| m.is_file()),
        }
    }

    pub fn host_file_is_regular(&self, path: impl AsRef<Path>) -> bool {
        let path = path.as_ref();
        self.host_file_override(path).is_some() || self.host.is_file(path)
    }

    /// Reads at most `limit` bytes from a host configuration file.
    pub fn read_host_file_limited(
        &self,
        path: impl AsRef<Path>,
        limit: usize,
    ) -> io::Result<Vec<u8>> {
        let path = path.as_ref();
        match self.host_file_override(path) {
            Some(bytes) => Ok(bytes[..limit.min(bytes.len())].to_vec()),
            None => self.host.read_limited(path, limit),
        }
    }

    pub fn read_host_file(&self, path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        let path = path.as_ref();
        match self.host_file_override(path) {
            Some(bytes) => Ok(bytes.to_vec()),
            None => self.host.read(path),
        }
    }

    /// Creates a new user-requested file without replacing an existing path.
    pub fn create_host_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        use std::io::Write;
        if matches!(self.host, HostMode::Hermetic) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Host writes are disabled",
            ));
        }
        std::fs::File::create_new(path)?.write_all(contents)
    }

    pub fn read_host_to_string(&self, path: impl AsRef<Path>) -> io::Result<String> {
        String::from_utf8(self.read_host_file(path)?)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    pub fn extension<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.extensions
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(&TypeId::of::<T>())
            .cloned()
            .map(downcast_extension)
    }

    pub fn extension_or_init<T: Send + Sync + 'static>(
        &self,
        init: impl FnOnce(&Self) -> T,
    ) -> Arc<T> {
        if let Some(value) = self.extension() {
            return value;
        }
        let mut value = Some(Arc::new(init(self)));
        let selected = self
            .extensions
            .write()
            .unwrap_or_else(|error| error.into_inner())
            .entry(TypeId::of::<T>())
            .or_insert_with(|| value.take().expect("extension was initialized"))
            .clone();
        downcast_extension(selected)
    }

    pub fn set_extension<T: Send + Sync + 'static>(&self, value: Arc<T>) {
        let previous = self
            .extensions
            .write()
            .unwrap_or_else(|error| error.into_inner())
            .insert(TypeId::of::<T>(), value);
        drop(previous);
    }
}

fn downcast_extension<T: Send + Sync + 'static>(value: Arc<dyn Any + Send + Sync>) -> Arc<T> {
    value
        .downcast::<T>()
        .expect("extension keyed by its concrete type")
}

fn normalized_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                ) =>
            {
                normalized.pop();
            }
            Component::ParentDir if normalized.has_root() => {}
            component => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

/// Per-poll context scope that can move with its inner future.
pub struct WithGlobalContext<F> {
    ctx: Arc<GlobalContext>,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for WithGlobalContext<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _context = self.ctx.enter();
        self.future.as_mut().poll(cx)
    }
}

/// Builds a host-backed or isolated global context.
pub struct GlobalContextBuilder(GlobalContext);

impl GlobalContextBuilder {
    fn new(host: HostMode) -> Self {
        Self(GlobalContext {
            host,
            env: HashMap::new(),
            home: None,
            working_dir: None,
            clock: None,
            parallelism: None,
            cgroup_limit: None,
            files: HashMap::new(),
            extensions: RwLock::new(HashMap::new()),
        })
    }

    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), Some(value.into()));
        self
    }

    pub fn unset_env(mut self, key: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), None);
        self
    }

    pub fn home_dir(mut self, home: PathBuf) -> Self {
        self.0.home = Some(home);
        self
    }

    /// Sets the absolute base for relative data paths, including in forked sessions.
    pub fn working_dir(mut self, path: PathBuf) -> Self {
        self.0.working_dir = Some(path);
        self
    }

    pub fn fixed_time(mut self, clock: SystemTime) -> Self {
        self.0.clock = Some(clock);
        self
    }

    pub fn unix_micros(self, micros: i64) -> Self {
        let offset = Duration::from_micros(micros.unsigned_abs());
        self.fixed_time(if micros < 0 {
            UNIX_EPOCH - offset
        } else {
            UNIX_EPOCH + offset
        })
    }

    pub fn parallelism(mut self, parallelism: usize) -> Self {
        self.0.parallelism = Some(parallelism);
        self
    }

    pub fn cgroup_memory_limit_bytes(mut self, limit: Option<usize>) -> Self {
        self.0.cgroup_limit = Some(limit);
        self
    }

    pub fn host_file(mut self, path: impl AsRef<Path>, bytes: impl Into<Vec<u8>>) -> Self {
        self.0
            .files
            .insert(normalized_path(path.as_ref()), bytes.into());
        self
    }

    pub fn build(self) -> Arc<GlobalContext> {
        Arc::new(self.0)
    }
}

/// Deterministic counter-based sampling used by seeded SQL random values and generated data.
/// The SplitMix64 permutation is part of the reproducible sample sequence.
pub fn sample_bits(counter: u64) -> u64 {
    let x = counter.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_host_uses_only_explicit_inputs() {
        let context = GlobalContext::isolated()
            .env("EXAMPLE_KEY", "value")
            .env("REMOVED", "no")
            .unset_env("REMOVED")
            .home_dir("/virtual-home".into())
            .unix_micros(-42)
            .parallelism(0)
            .host_file("/config/rc", b"settings")
            .build();
        assert_eq!(context.env_var("EXAMPLE_KEY").as_deref(), Some("value"));
        assert!(context.env_var("HOME").is_none());
        assert!(context.env_var("REMOVED").is_none());
        assert_eq!(context.home_dir().unwrap(), Path::new("/virtual-home"));
        assert_eq!(context.now_unix_micros(), -42);
        assert_eq!(context.now_unix_millis(), -1);
        assert_eq!(context.available_parallelism(), 1);
        assert_eq!(context.cgroup_memory_limit_bytes(), None);
        assert_eq!(
            context.read_host_to_string("/config/x/../rc").unwrap(),
            "settings"
        );
        assert_eq!(
            context.read_host_file_limited("/config/rc", 3).unwrap(),
            b"set"
        );
        assert_eq!(
            context.read_host_file("/unconfigured").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn nested_scopes_restore_context_and_extensions_can_initialize_other_types() {
        let ambient = GlobalContext::current();
        let outer = GlobalContext::isolated().build();
        {
            let _entered_outer = outer.enter();
            let inner = GlobalContext::isolated().build();
            {
                let _entered_inner = inner.enter();
                assert!(Arc::ptr_eq(&GlobalContext::current(), &inner));
                assert_eq!(
                    *inner.extension_or_init(|context| {
                        assert_eq!(*context.extension_or_init(|_| 32_u32), 32);
                        64_u64
                    }),
                    64
                );
                inner.set_extension(Arc::new(2_u64));
                assert_eq!(*inner.extension::<u64>().unwrap(), 2);
            }
            assert!(Arc::ptr_eq(&GlobalContext::current(), &outer));
            assert!(outer.extension::<u64>().is_none());
        }
        assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
    }

    #[test]
    fn cgroup_memory_values_ignore_unlimited_and_invalid_inputs() {
        for raw in ["max", "9223372036854771712", "bad", "0"] {
            assert_eq!(parse_cgroup_limit(raw), None);
        }
        assert_eq!(parse_cgroup_limit("1073741824\n"), Some(1 << 30));
    }
}
