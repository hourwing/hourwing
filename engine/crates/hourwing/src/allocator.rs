// SPDX-License-Identifier: Apache-2.0

#[global_allocator]
static ALLOCATOR: hourwing_cluster::ProcessAllocator = hourwing_cluster::ProcessAllocator;

// jemalloc reads a single pointer before main. Keep the array width in the
// type so this is a thin pointer to the complete NUL-terminated string.
// Fewer arenas let more workers reuse the same freed decode buffers.
// The prefixed allocator accepts operator overrides via _RJEM_MALLOC_CONF.
#[cfg(all(any(target_os = "linux", target_os = "macos"), feature = "jemalloc"))]
#[export_name = "_rjem_malloc_conf"]
pub static MALLOC_CONF: &[u8; 55] = b"narenas_ratio:0.25,dirty_decay_ms:800,muzzy_decay_ms:0\0";
