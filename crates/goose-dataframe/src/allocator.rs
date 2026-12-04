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

//! Rust allocation for the embedded library and the CLI that links it.
//! Foreign buffers keep their producer's release callback.

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// SF10 Iceberg Q18, eight query threads, 1,536 MiB query budget.
// macOS arm64 retains System: hot median 8.32 s vs 9.43 s at 5 s decay.
// The Linux configurations use one arena per available CPU and purge on idle.
const OPTIONS: &[u8] = if cfg!(target_arch = "aarch64") {
    // With 64 KiB allocator pages, 1 s peaked at 2,231 MiB (3.65 s hot).
    // At 5 s the hot phase reached 3,100 MiB on the same 4 KiB kernel.
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas_ratio:1\0"
} else {
    // On x86-64, 5 s used 2,743 MiB hot and took 4.25 s, versus 5.52 s
    // with glibc. At 10 s the hot peak reached 3,172 MiB.
    b"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:0,narenas_ratio:1\0"
};

// jemalloc reads this thin pointer to a NUL-terminated string at startup.
#[export_name = "_rjem_malloc_conf"]
static MALLOC_CONF: &u8 = &OPTIONS[0];

#[cfg(test)]
mod tests {
    use tikv_jemalloc_ctl::opt;
    use tikv_jemalloc_ctl::thread;
    use tikv_jemalloc_ctl::Access;
    use tikv_jemalloc_ctl::AsName;

    #[test]
    fn runtime_options_match_platform_policy() {
        assert!(opt::background_thread::read().unwrap());
        let dirty_ms: isize = b"opt.dirty_decay_ms\0".name().read().unwrap();
        let muzzy_ms: isize = b"opt.muzzy_decay_ms\0".name().read().unwrap();
        assert_eq!(
            dirty_ms,
            if cfg!(target_arch = "aarch64") {
                1000
            } else {
                5000
            }
        );
        assert_eq!(muzzy_ms, 0);

        // jemalloc sizes its arena set from the CPU affinity mask at startup.
        // A cgroup CPU-time quota can independently limit parallelism.
        let cpus = rustix::thread::sched_getaffinity(None).unwrap();
        assert_eq!(opt::narenas::read().unwrap(), cpus.count());
        #[cfg(target_arch = "aarch64")]
        {
            let page_bytes: usize = b"arenas.page\0".name().read().unwrap();
            assert_eq!(page_bytes, 64 * 1024);
        }
    }

    #[test]
    fn rust_buffers_use_the_linked_allocator() {
        let allocated = thread::allocatedp::read().unwrap();
        let deallocated = thread::deallocatedp::read().unwrap();
        let before = allocated.get();
        let buffer = std::hint::black_box(vec![0_u8; 1 << 20]);
        assert!(allocated.get() - before >= buffer.len() as u64);
        let before = deallocated.get();
        let len = buffer.len() as u64;
        drop(buffer);
        assert!(deallocated.get() - before >= len);
    }
}
