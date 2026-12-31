// SPDX-License-Identifier: Apache-2.0
//! Bound the bytes a probe or merge brings into the process. Each merge
//! input owns one small read buffer. Cold probes coalesce bounded buckets
//! and scan longer collision chains in fixed-size windows.
use super::*;

const WINDOW: usize = 64 << 10;
const INLINE_BUCKET: usize = 512;
const MAX_BUCKET_READ: usize = 16 << 10;

impl Slab {
    pub(super) fn copy_at(&self, offset: usize, dst: &mut [u8]) {
        assert!(offset <= self.len() && dst.len() <= self.len() - offset);
        match self {
            Slab::File(file, range) => {
                #[cfg(test)]
                let was_touched = file.is_mapping_touched();
                file.copy_at(range.start + offset, dst);
                #[cfg(test)]
                if file.kind() == PageKind::Allocator {
                    tests::ALLOCATOR_COPY_AT_CALLS.set(tests::ALLOCATOR_COPY_AT_CALLS.get() + 1);
                    if file.has_backing_fd() && !was_touched && !file.is_mapping_touched() {
                        tests::ALLOCATOR_COPY_AT_OK.set(tests::ALLOCATOR_COPY_AT_OK.get() + 1);
                    }
                }
            }
            Slab::Heap(bytes) => dst.copy_from_slice(&bytes[offset..offset + dst.len()]),
        }
    }

    pub(super) fn append_range(
        &self,
        out: &mut PageWriter,
        range: Range<usize>,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        let mut pos = range.start;
        while pos < range.end {
            let count = (range.end - pos).min(WINDOW);
            if scratch.len() < count {
                scratch.resize(count, 0);
            }
            self.copy_at(pos, &mut scratch[..count]);
            out.append(&scratch[..count])?;
            pos += count;
        }
        Ok(())
    }

    pub(super) fn stream(&self) -> Window<'_, Vec<u8>> {
        Window::new(self, 0..self.len(), vec![0; self.len().min(WINDOW)])
    }
}

pub(super) struct Window<'a, B> {
    slab: &'a Slab,
    remaining: Range<usize>,
    ready: Range<usize>,
    buffer: B,
}

impl<'a, B: AsMut<[u8]> + AsRef<[u8]>> Window<'a, B> {
    pub(super) fn new(slab: &'a Slab, remaining: Range<usize>, buffer: B) -> Self {
        debug_assert!(buffer.as_ref().len() >= remaining.len().min(MAX_ENTRY));
        Self {
            slab,
            remaining,
            ready: 0..0,
            buffer,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }

    // Always present at least one whole row. A variable-width row crossing
    // the end of the buffer is re-read from its first byte.
    pub(super) fn head(&mut self) -> &[u8] {
        if self.ready.len() < self.remaining.len().min(MAX_ENTRY) {
            let dst = self.buffer.as_mut();
            let count = self.remaining.len().min(dst.len());
            self.slab.copy_at(self.remaining.start, &mut dst[..count]);
            #[cfg(test)]
            tests::WINDOW_READS.set(tests::WINDOW_READS.get() + 1);
            self.ready = 0..count;
        }
        &self.buffer.as_ref()[self.ready.clone()]
    }

    pub(super) fn advance(&mut self, n: usize) {
        assert!(n <= self.ready.len());
        self.remaining.start += n;
        self.ready.start += n;
    }

    pub(super) fn rows<T, D: Fn(&[u8]) -> T>(
        mut self,
        width: fn(&[u8]) -> usize,
        decode: D,
    ) -> impl Iterator<Item = T> + use<'a, B, T, D> {
        std::iter::from_fn(move || {
            if self.is_empty() {
                return None;
            }
            let bytes = self.head();
            let n = width(bytes);
            let item = decode(&bytes[..n]);
            self.advance(n);
            Some(item)
        })
    }
}

impl Run {
    /// The in-memory filter and the bucket mask are negative hints only.
    /// A matching fingerprint can still have multiple scope/label pairs.
    pub(super) fn find<T>(
        &self,
        fp: u64,
        width: fn(&[u8]) -> usize,
        check: impl FnMut(&[u8]) -> Option<T>,
    ) -> Option<T> {
        self.find_with_budget(fp, width, 0, check)
    }

    pub(super) fn find_with_budget<T>(
        &self,
        fp: u64,
        width: fn(&[u8]) -> usize,
        kind_budget: u64,
        mut check: impl FnMut(&[u8]) -> Option<T>,
    ) -> Option<T> {
        let range = self.bucket_range_with_budget(fp, kind_budget);
        if range.is_empty() {
            return None;
        }
        if let Some(data) = self.data.as_slice_with_budget(kind_budget) {
            let mut bytes = &data[range];
            while !bytes.is_empty() {
                let n = width(bytes);
                if word(bytes, 0) == fp {
                    if let Some(hit) = check(&bytes[..n]) {
                        return Some(hit);
                    }
                }
                bytes = &bytes[n..];
            }
            return None;
        }
        // Read up to 512 short rows in one pass. Keep small buckets and
        // unbounded collision chains on the stack.
        let len = if range.len() <= MAX_BUCKET_READ {
            range.len()
        } else {
            INLINE_BUCKET
        };
        let mut buffer = smallvec::SmallVec::<[u8; INLINE_BUCKET]>::from_elem(0, len);
        let mut cursor = Window::new(&self.data, range, buffer.as_mut_slice());
        while !cursor.is_empty() {
            let bytes = cursor.head();
            let n = width(bytes);
            if word(bytes, 0) == fp {
                if let Some(hit) = check(&bytes[..n]) {
                    return Some(hit);
                }
            }
            cursor.advance(n);
        }
        None
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use hourwing_faultfs::{Fs, RealFs};

    thread_local! {
        pub(super) static WINDOW_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub(super) static ALLOCATOR_COPY_AT_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        pub(super) static ALLOCATOR_COPY_AT_OK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(in super::super) fn allocator_copy_at_counts() -> (u64, u64) {
        (ALLOCATOR_COPY_AT_CALLS.get(), ALLOCATOR_COPY_AT_OK.get())
    }

    fn collision_run(rows: u64, widths: &[(u64, usize)]) -> (Run, PageFile) {
        let tmp = std::env::temp_dir();
        let mut file = RealFs::default().page_writer(&tmp).unwrap().unwrap();
        file.append(b"prefix").unwrap();
        let start = file.position();
        for i in 0..rows {
            let (flag, len) = widths[i as usize % widths.len()];
            write_words(&mut file, &[7, flag | i, 0, 0, 0, 0][..len]).unwrap();
        }
        let end = file.position();
        write_words(
            &mut file,
            &[u64::from(u32::MAX) << 32, (end - start) as u64],
        )
        .unwrap();
        let image = file.seal_for_reads().unwrap();
        let run = Run {
            data: Slab::File(image.clone(), start..end),
            offsets: Slab::File(image.clone(), end..end + 16),
            absent_filter: FingerprintFilter::new(0, 0),
            shift: 63,
            sealed: rows as usize,
            sealed_slabs: 0,
            sealed_slab_bytes: 0,
        };
        (run, image)
    }

    #[test]
    fn cold_bucket_probes_read_bounded_buckets_once_without_pinning() {
        for (rows, targets) in [
            (16, [0, 15, 16]),
            (18, [15, 16, 17]),
            (17, [15, 16, 17]),
            (512, [0, 511, 512]),
        ] {
            let (run, image) = collision_run(rows, &[(SHORT, 4)]);
            let reads = targets.map(|target| {
                WINDOW_READS.set(0);
                let hit = run.find(7, frozen_width, |row| {
                    let id = word(row, 8) & !WIDTH_TAG;
                    (id == target).then_some(id)
                });
                assert_eq!(hit, (target < rows).then_some(target));
                WINDOW_READS.get()
            });
            assert_eq!(reads, [1; 3], "{rows} short rows, targets {targets:?}");
            assert_eq!(image.try_is_touched(), Some(false));
        }
    }

    #[test]
    fn mixed_width_rows_and_collisions_cross_refills_without_pinning_the_run() {
        let rows = 7001;
        let (run, image) = collision_run(rows, &[(SHORT, 4), (MEDIUM, 5), (0, 6)]);
        let ids = run
            .data
            .stream()
            .rows(frozen_width, |bytes| word(bytes, 8) & !WIDTH_TAG);
        assert!(ids.eq(0..rows));
        WINDOW_READS.set(0);
        let hit = run.find(7, frozen_width, |row| {
            let id = word(row, 8) & !WIDTH_TAG;
            (id == rows - 1).then_some(id)
        });
        assert_eq!(hit, Some(rows - 1));
        assert!(WINDOW_READS.get() > 1);
        assert_eq!(run.find(9, frozen_width, |_| Some(())), None);
        let mut out = RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap();
        run.data
            .append_range(&mut out, 3..run.data.len() - 7, &mut Vec::new())
            .unwrap();
        let copy = out.seal().unwrap();
        assert_eq!(image.try_is_touched(), Some(false));
        assert_eq!(copy.as_ref(), &run.data[3..run.data.len() - 7]);
    }
}
