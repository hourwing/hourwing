// Copyright 2022 The Go Authors. All rights reserved.
// Adapted from Go 1.27.3 slices.SortFunc. See GO-MATH-LICENSE.
//
// Prometheus's natural label comparator is not a strict weak order for some
// valid labels. Its comparison order is observable through instant queries.
// Keep the pinned partitioning sequence, without assuming comparator laws.
pub(super) fn sort<T>(data: &mut [T], less: impl Fn(&T, &T) -> bool) {
    let len = data.len();
    pdqsort(data, 0, len, usize::BITS - len.leading_zeros(), &less);
}

fn pdqsort<T>(
    data: &mut [T],
    mut lo: usize,
    mut hi: usize,
    mut limit: u32,
    less: &impl Fn(&T, &T) -> bool,
) {
    let (mut balanced, mut partitioned) = (true, true);
    loop {
        let len = hi - lo;
        if len <= 12 {
            for i in lo + 1..hi {
                shift_left(data, lo, i, less);
            }
            return;
        }
        if limit == 0 {
            heap_sort(&mut data[lo..hi], less);
            return;
        }
        if !balanced {
            break_patterns(&mut data[lo..hi]);
            limit -= 1;
        }

        let (mut pivot, swaps) = choose_pivot(data, lo, hi, less);
        if swaps == 12 {
            data[lo..hi].reverse();
            pivot = hi - 1 - (pivot - lo);
        }
        if balanced
            && partitioned
            && (swaps == 0 || swaps == 12)
            && nearly_sorted(data, lo, hi, less)
        {
            return;
        }
        if lo > 0 && !less(&data[lo - 1], &data[pivot]) {
            // The preceding pivot bounds this range from below. Skip the
            // equal partition and continue with the greater side.
            data.swap(lo, pivot);
            let (next, _) = split(data, lo, hi, |value, pivot| !less(pivot, value));
            lo = next;
            continue;
        }
        data.swap(lo, pivot);
        let (next, in_order) = split(data, lo, hi, less);
        let mid = next - 1;
        data.swap(lo, mid);
        partitioned = in_order;
        let (left, right) = (mid - lo, hi - mid);
        balanced = left.min(right) >= len / 8;
        if left < right {
            pdqsort(data, lo, mid, limit, less);
            lo = mid + 1;
        } else {
            pdqsort(data, mid + 1, hi, limit, less);
            hi = mid;
        }
    }
}

// Partition the half-open range after the pivot at lo. Return the first
// position of the right half, and whether the range was already partitioned.
fn split<T>(
    data: &mut [T],
    lo: usize,
    hi: usize,
    goes_left: impl Fn(&T, &T) -> bool,
) -> (usize, bool) {
    let (mut left, mut right) = (lo + 1, hi);
    let mut in_order = true;
    loop {
        while left < right && goes_left(&data[left], &data[lo]) {
            left += 1;
        }
        while left < right && !goes_left(&data[right - 1], &data[lo]) {
            right -= 1;
        }
        if left >= right {
            return (left, in_order);
        }
        data.swap(left, right - 1);
        in_order = false;
        left += 1;
        right -= 1;
    }
}

fn choose_pivot<T>(
    data: &[T],
    lo: usize,
    hi: usize,
    less: &impl Fn(&T, &T) -> bool,
) -> (usize, usize) {
    let mut swaps = 0;
    let mut median = |mut a: usize, mut b: usize, c: usize| {
        if less(&data[b], &data[a]) {
            std::mem::swap(&mut a, &mut b);
            swaps += 1;
        }
        if less(&data[c], &data[b]) {
            b = c;
            swaps += 1;
        }
        if less(&data[b], &data[a]) {
            swaps += 1;
            a
        } else {
            b
        }
    };
    let quarter = (hi - lo) / 4;
    let mut pivots = [lo + quarter, lo + 2 * quarter, lo + 3 * quarter];
    if hi - lo >= 50 {
        pivots = pivots.map(|i| median(i - 1, i, i + 1));
    }
    (median(pivots[0], pivots[1], pivots[2]), swaps)
}

fn shift_left<T>(data: &mut [T], lo: usize, mut i: usize, less: &impl Fn(&T, &T) -> bool) {
    while i > lo && less(&data[i], &data[i - 1]) {
        data.swap(i, i - 1);
        i -= 1;
    }
}

fn nearly_sorted<T>(data: &mut [T], lo: usize, hi: usize, less: &impl Fn(&T, &T) -> bool) -> bool {
    let mut i = lo + 1;
    for _ in 0..5 {
        while i < hi && !less(&data[i], &data[i - 1]) {
            i += 1;
        }
        if i == hi {
            return true;
        }
        if hi - lo < 50 {
            return false;
        }
        data.swap(i, i - 1);
        if i >= lo + 2 {
            shift_left(data, 0, i - 1, less);
        }
        for j in i + 1..hi {
            if !less(&data[j], &data[j - 1]) {
                break;
            }
            data.swap(j, j - 1);
        }
    }
    false
}

fn break_patterns<T>(data: &mut [T]) {
    let len = data.len();
    let mut random = len as u64;
    let mask = (1usize << (usize::BITS - len.leading_zeros())) - 1;
    let center = 2 * (len / 4);
    for i in center - 1..=center + 1 {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        let offset = random as usize & mask;
        data.swap(i, if offset >= len { offset - len } else { offset });
    }
}

fn heap_sort<T>(data: &mut [T], less: &impl Fn(&T, &T) -> bool) {
    fn sift<T>(data: &mut [T], mut root: usize, less: &impl Fn(&T, &T) -> bool) {
        while 2 * root + 1 < data.len() {
            let mut child = 2 * root + 1;
            if child + 1 < data.len() && less(&data[child], &data[child + 1]) {
                child += 1;
            }
            if !less(&data[root], &data[child]) {
                break;
            }
            data.swap(root, child);
            root = child;
        }
    }
    for root in (0..data.len() / 2).rev() {
        sift(data, root, less);
    }
    for end in (1..data.len()).rev() {
        data.swap(0, end);
        sift(&mut data[..end], 0, less);
    }
}
