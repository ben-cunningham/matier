//! Buffer facade over `bytesbuf`. Everything in Matier touches `bytesbuf` through this module so the
//! (frequently breaking, 0.x) dependency can be swapped or upgraded locally.

use std::io::IoSlice;

pub use bytesbuf::mem::{GlobalPool, Memory, MemoryShared, OpaqueMemory};
pub use bytesbuf::{BytesBuf, BytesView};

/// Body chunk type everywhere.
pub type Chunk = BytesView;

thread_local! {
    // One pool per thread: `GlobalPool` is fastest when not moved across threads (see bytesbuf docs).
    static POOL: GlobalPool = GlobalPool::new();
}

/// Memory a client's connections reserve their read buffers from.
///
/// A pool never hands memory back to the allocator: it keeps the most it ever had reserved at once for as
/// long as it lives. By default ([`ConnMemory::per_thread`]) every thread reserves from its own pool, so
/// reservations stay local to the thread, but a process keeps the sum of every thread's peak, and that sum
/// grows with uptime as bursts land on different threads. [`ConnMemory::shared`] makes every connection
/// reserve from one provider instead, normally the application's own `GlobalPool`, so buffers are reused
/// across connections, threads and the application's other byte sequences, and the process keeps a single
/// peak.
#[derive(Clone, Debug, Default)]
pub struct ConnMemory(Option<OpaqueMemory>);

impl ConnMemory {
    /// One pool per thread (the default).
    #[must_use]
    pub const fn per_thread() -> Self {
        Self(None)
    }

    /// Every connection reserves from `memory` (for example a `GlobalPool` the application shares).
    #[must_use]
    pub fn shared(memory: impl Into<OpaqueMemory>) -> Self {
        Self(Some(memory.into()))
    }

    /// Whether connections reserve from a supplied provider rather than per-thread pools.
    #[must_use]
    pub const fn is_shared(&self) -> bool {
        self.0.is_some()
    }
}

impl Memory for ConnMemory {
    fn reserve(&self, min_bytes: usize) -> BytesBuf {
        match &self.0 {
            Some(memory) => memory.reserve(min_bytes),
            None => POOL.with(|pool| pool.reserve(min_bytes)),
        }
    }
}

/// This thread's pooled memory (1/4/16/64 KiB blocks), as a clone of its `GlobalPool` (a cheap shared
/// handle). Connections reserve through their [`ConnMemory`] instead, which uses this pool by default.
///
/// Deviation from the contract: returns the concrete `GlobalPool` rather than `impl Memory`
/// (it is a strict superset: `Clone`, `Memory`, `MemoryShared`).
#[must_use]
pub fn memory() -> GlobalPool {
    POOL.with(Clone::clone)
}

/// Zero-copy conversion (costs one small heap allocation for the refcount block).
#[must_use]
pub fn from_bytes(b: bytes::Bytes) -> Chunk {
    b.into()
}

/// Wraps static data without copying (costs one small allocation, like [`from_bytes`]).
/// bytesbuf deliberately has no `From<&'static [u8]>`; this goes through `Bytes::from_static`.
#[must_use]
pub fn from_static(b: &'static [u8]) -> Chunk {
    bytes::Bytes::from_static(b).into()
}

/// Copies `b` into pooled memory from [`memory()`].
#[must_use]
pub fn copy_from_slice(b: &[u8]) -> Chunk {
    BytesView::copied_from_slice(b, &memory())
}

/// Converts to `Bytes`: zero-copy for 0/1 spans, otherwise copies. Avoid on hot paths.
#[must_use]
pub fn to_bytes(v: BytesView) -> bytes::Bytes {
    v.into()
}

/// Fills `out` with one `IoSlice` per span of `view` (starting at its current front) and returns how
/// many were filled. Use for `poll_write_vectored`, then `view.advance(n)` with the bytes written.
pub fn io_slices<'a>(view: &'a BytesView, out: &mut [IoSlice<'a>]) -> usize {
    bytes::Buf::chunks_vectored(view, out)
}
