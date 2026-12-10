//! Append-only vector with one writer at a time and lock-free readers.
//!
//! Elements live in buckets whose sizes double (bucket `b` holds `FIRST << b` elements), so an
//! element never moves once written and readers need no lock. Pushes must be serialized by the
//! caller (`push` takes `&self` but is `unsafe`-free only through [`AppendVec::writer`], which
//! hands out a guard holding an internal mutex). Untouched bucket capacity is never written, so
//! it does not become resident memory.

use parking_lot::{Mutex, MutexGuard};
use std::alloc::{alloc, dealloc, Layout};
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};

const FIRST_SHIFT: u32 = 10;
const FIRST: usize = 1 << FIRST_SHIFT;
const BUCKETS: usize = 40;

pub struct AppendVec<T: Copy> {
    buckets: [AtomicPtr<T>; BUCKETS],
    len: AtomicUsize,
    lock: Mutex<()>,
}

unsafe impl<T: Copy + Send> Send for AppendVec<T> {}
unsafe impl<T: Copy + Send + Sync> Sync for AppendVec<T> {}

#[inline]
fn locate(i: usize) -> (usize, usize) {
    // Bucket b covers [FIRST*(2^b - 1), FIRST*(2^(b+1) - 1)).
    let x = i / FIRST + 1;
    let b = (usize::BITS - 1 - x.leading_zeros()) as usize;
    let start = FIRST * ((1usize << b) - 1);
    (b, i - start)
}

#[inline]
fn bucket_cap(b: usize) -> usize {
    FIRST << b
}

impl<T: Copy> Default for AppendVec<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy> AppendVec<T> {
    pub fn new() -> Self {
        assert!(std::mem::size_of::<T>() > 0);
        AppendVec {
            buckets: std::array::from_fn(|_| AtomicPtr::new(std::ptr::null_mut())),
            len: AtomicUsize::new(0),
            lock: Mutex::new(()),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// Returns element `i`, or None if it has not been published yet.
    #[inline]
    pub fn get(&self, i: usize) -> Option<T> {
        if i >= self.len() {
            return None;
        }
        let (b, off) = locate(i);
        let p = self.buckets[b].load(Ordering::Acquire);
        debug_assert!(!p.is_null());
        // SAFETY: i < len, and len is published (Release) only after the element at i was written
        // and its bucket pointer stored; elements are never moved or freed while self lives.
        Some(unsafe { p.add(off).read() })
    }

    /// Serializes pushes.
    pub fn writer(&self) -> Writer<'_, T> {
        Writer {
            v: self,
            _g: self.lock.lock(),
        }
    }

    /// Bytes of bucket capacity allocated (an upper bound of resident memory).
    pub fn allocated_bytes(&self) -> usize {
        let mut n = 0;
        for (b, p) in self.buckets.iter().enumerate() {
            if !p.load(Ordering::Acquire).is_null() {
                n += bucket_cap(b) * std::mem::size_of::<T>();
            }
        }
        n
    }
}

pub struct Writer<'a, T: Copy> {
    v: &'a AppendVec<T>,
    _g: MutexGuard<'a, ()>,
}

impl<T: Copy> Writer<'_, T> {
    /// Appends `x` and returns its index.
    pub fn push(&mut self, x: T) -> usize {
        let v = self.v;
        let i = v.len.load(Ordering::Relaxed);
        let (b, off) = locate(i);
        assert!(b < BUCKETS, "AppendVec overflow");
        let mut p = v.buckets[b].load(Ordering::Relaxed);
        if p.is_null() {
            let layout = Layout::array::<T>(bucket_cap(b)).expect("layout");
            // SAFETY: layout has nonzero size.
            p = unsafe { alloc(layout) } as *mut T;
            if p.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            v.buckets[b].store(p, Ordering::Release);
        }
        // SAFETY: off < bucket_cap(b); the slot is not yet visible to readers (i >= len).
        unsafe { p.add(off).write(x) };
        v.len.store(i + 1, Ordering::Release);
        i
    }
}

impl<T: Copy> Drop for AppendVec<T> {
    fn drop(&mut self) {
        for (b, p) in self.buckets.iter().enumerate() {
            let p = p.load(Ordering::Acquire);
            if !p.is_null() {
                let layout = Layout::array::<T>(bucket_cap(b)).expect("layout");
                // SAFETY: allocated in push with the same layout; T: Copy needs no drop.
                unsafe { dealloc(p as *mut u8, layout) };
            }
        }
    }
}

/// Append-only byte arena readable without locks: strings are stored in 64 KiB chunks and never
/// span chunks. A reference packs (chunk, offset, len) into a u64.
pub struct ByteArena {
    chunks: AppendVec<usize>,
    state: Mutex<ArenaState>,
}

struct ArenaState {
    cur: *mut u8,
    cur_idx: usize,
    used: usize,
}

unsafe impl Send for ByteArena {}
unsafe impl Sync for ByteArena {}

pub const CHUNK: usize = 1 << 16;
pub const MAX_ITEM: usize = CHUNK;

impl Default for ByteArena {
    fn default() -> Self {
        Self::new()
    }
}

impl ByteArena {
    pub fn new() -> Self {
        ByteArena {
            chunks: AppendVec::new(),
            state: Mutex::new(ArenaState {
                cur: std::ptr::null_mut(),
                cur_idx: 0,
                used: CHUNK,
            }),
        }
    }

    /// Stores `b` (at most [`MAX_ITEM`] bytes) and returns its reference. Stored bytes are visible
    /// to readers of the returned reference once the reference itself has been published with
    /// release ordering (e.g. through an AppendVec push or a mutex).
    pub fn push(&self, b: &[u8]) -> u64 {
        assert!(b.len() <= MAX_ITEM);
        let mut s = self.state.lock();
        if s.used + b.len() > CHUNK || s.cur.is_null() {
            let layout = Layout::array::<u8>(CHUNK).unwrap();
            // SAFETY: nonzero size.
            let p = unsafe { alloc(layout) };
            if p.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            s.cur_idx = self.chunks.writer().push(p as usize);
            s.cur = p;
            s.used = 0;
        }
        let off = s.used;
        // SAFETY: off + len <= CHUNK; the range has never been handed out.
        unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), s.cur.add(off), b.len()) };
        s.used += b.len();
        ((s.cur_idx as u64) << 34) | ((off as u64) << 17) | b.len() as u64
    }

    /// Returns the bytes for a reference produced by [`ByteArena::push`].
    ///
    /// # Safety
    /// `r` must have been returned by `push` on this arena, and the caller must have obtained it
    /// through a release/acquire publication that happened after that push (for example by
    /// reading it from an `AppendVec` element or under a mutex the pusher released). Otherwise
    /// the bytes may be uninitialized or not yet visible.
    #[inline]
    pub(crate) unsafe fn get(&self, r: u64) -> &[u8] {
        let idx = (r >> 34) as usize;
        let off = ((r >> 17) & 0x1_ffff) as usize;
        let len = (r & 0x1_ffff) as usize;
        debug_assert!(off + len <= CHUNK, "invalid arena reference");
        let base = self.chunks.get(idx).expect("arena chunk") as *const u8;
        // SAFETY: by the caller's contract the range was written by push inside chunk `idx`.
        unsafe { std::slice::from_raw_parts(base.add(off), len) }
    }

    pub fn allocated_bytes(&self) -> usize {
        self.chunks.len() * CHUNK + self.chunks.allocated_bytes()
    }
}

impl Drop for ByteArena {
    fn drop(&mut self) {
        let layout = Layout::array::<u8>(CHUNK).unwrap();
        for i in 0..self.chunks.len() {
            let p = self.chunks.get(i).unwrap() as *mut u8;
            // SAFETY: allocated in push with this layout.
            unsafe { dealloc(p, layout) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn locate_is_contiguous() {
        let mut prev = (0usize, 0usize);
        for i in 0..100_000usize {
            let (b, off) = locate(i);
            if i > 0 {
                assert!(
                    b == prev.0 && off == prev.1 + 1 || b == prev.0 + 1 && off == 0,
                    "i={i}"
                );
            }
            assert!(off < bucket_cap(b));
            prev = (b, off);
        }
    }

    #[test]
    fn concurrent_readers_see_published_elements() {
        let v = Arc::new(AppendVec::<u64>::new());
        let w = v.clone();
        let h = std::thread::spawn(move || {
            for i in 0..200_000u64 {
                w.writer().push(i * 3);
            }
        });
        let mut readers = Vec::new();
        for _ in 0..3 {
            let r = v.clone();
            readers.push(std::thread::spawn(move || {
                let mut seen = 0;
                while seen < 200_000 {
                    let n = r.len();
                    for i in seen..n {
                        assert_eq!(r.get(i), Some(i as u64 * 3));
                    }
                    seen = n;
                }
            }));
        }
        h.join().unwrap();
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(v.get(200_000), None);
    }

    #[test]
    #[deny(unused_unsafe)] // Reading an arena reference must require the caller's safety proof.
    fn arena_roundtrip() {
        let a = ByteArena::new();
        let mut refs = Vec::new();
        for i in 0..10_000usize {
            let s: Vec<u8> = (0..(i % 300)).map(|j| (i + j) as u8).collect();
            refs.push((a.push(&s), s));
        }
        let big = vec![7u8; MAX_ITEM];
        let rb = a.push(&big);
        for (r, s) in &refs {
            // SAFETY: references from push on this arena, same thread.
            assert_eq!(unsafe { a.get(*r) }, &s[..]);
        }
        assert_eq!(unsafe { a.get(rb) }, &big[..]);
    }
}
