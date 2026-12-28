// SPDX-License-Identifier: Apache-2.0
//! Immutable, in-memory dictionary for a single history. A successful build
//! pins every page. There is no backing store, eviction or lazy reconstruction.

use super::{reserve, EntityError, EntityHistory, EntityScope, PodPlacement, Result, Symbol};
use std::mem::{size_of, size_of_val};

/// Byte counts for one paged history. Capacities include unused slots.
/// Borrowed input, allocator bookkeeping, thread stacks, directory caches and
/// query buffers are outside the history budget. These are not RSS readings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntityPageStats {
    /// Namespace, optional cluster and six words per placement before deduplication.
    pub input_words: usize,
    /// Sum of input word lengths, counting repeated external references each time.
    pub borrowed_text_bytes: usize,
    pub symbols: usize,
    /// UTF-8 bytes copied once per distinct symbol.
    pub text_bytes: usize,
    pub string_pages: usize,
    pub page_bytes: usize,
    /// Unused space up to the requested size, including the final page.
    pub tail_bytes: usize,
    /// Allocated payload capacities, including tails and any extra capacity.
    pub page_capacity_bytes: usize,
    pub page_table_bytes: usize,
    pub offset_bytes: usize,
    pub path_bytes: usize,
    pub entry_bytes: usize,
    /// Number of sorted reference pages and capacity of their maximum timestamps.
    pub reference_pages: usize,
    pub page_max_bytes: usize,
    /// Temporary vector of borrowed words, released before building the index.
    pub sort_bytes: usize,
    /// Inline history, dictionary and path/reference index.
    pub retained_bytes: usize,
    /// Larger of the dictionary build and the fully indexed history.
    pub build_peak_bytes: usize,
}

pub(super) enum Dictionary {
    Boxed(Vec<Box<str>>),
    Paged(PagedStrings),
}

// IDs follow the same lexical order in both layouts. Every span describes a
// complete UTF-8 word on one page, so reverse lookup can always return &str.
struct Span {
    page: u32,
    start: u32,
    end: u32,
}

pub(super) struct PagedStrings {
    pages: Vec<String>,
    spans: Vec<Span>,
    page_bytes: usize,
    page_capacity_bytes: usize,
    borrowed_text_bytes: usize,
    text_bytes: usize,
    sort_bytes: usize,
}

impl EntityHistory {
    /// Build one read-only history across borrowed batches of the same issuer.
    /// Pass `&[records]` for a single batch. No input is retained. All batches
    /// share the dictionary and the usual cross-interval conflict checks.
    ///
    /// `page_bytes` is a hard limit (1..=u32::MAX) including for a single word.
    /// `max_bytes` covers the build peak described by [EntityPageStats]. No
    /// history is published on a short budget. The returned history works with
    /// the same selections, bitmaps and committed readers as [Self::build].
    pub fn build_paged(
        owner: EntityScope<'_>,
        batches: &[&[PodPlacement<'_>]],
        page_bytes: usize,
        max_bytes: usize,
    ) -> Result<Self> {
        if page_bytes == 0 {
            return Err(EntityError::InvalidInput);
        }
        // Even an empty history has a namespace.
        if page_bytes > u32::MAX as usize || page_bytes > max_bytes {
            return Err(EntityError::Budget);
        }
        let remaining = max_bytes
            .checked_sub(size_of::<Self>() + size_of::<Vec<&str>>())
            .ok_or(EntityError::Budget)?;
        Self::build_index(owner, batches, Some(page_bytes), remaining)
    }

    /// None for the ordinary boxed dictionary. No page or record scan.
    pub fn page_stats(&self) -> Option<EntityPageStats> {
        let Dictionary::Paged(dict) = &self.strings else {
            return None;
        };
        let page_table_bytes = capacity_bytes(&dict.pages);
        let offset_bytes = capacity_bytes(&dict.spans);
        let path_bytes = capacity_bytes(&self.paths);
        let entry_bytes = capacity_bytes(&self.entries);
        let page_max_bytes = capacity_bytes(&self.page_max);
        // Each sum was admitted by subtraction before the history escaped.
        let base = size_of::<Self>() + page_table_bytes + offset_bytes + dict.page_capacity_bytes;
        let index = path_bytes + entry_bytes + page_max_bytes;
        Some(EntityPageStats {
            input_words: self.entries.len() + 1 + usize::from(self.cluster.is_some()),
            borrowed_text_bytes: dict.borrowed_text_bytes,
            symbols: dict.spans.len(),
            text_bytes: dict.text_bytes,
            string_pages: dict.pages.len(),
            page_bytes: dict.page_bytes,
            tail_bytes: dict.pages.len() * dict.page_bytes - dict.text_bytes,
            page_capacity_bytes: dict.page_capacity_bytes,
            page_table_bytes,
            offset_bytes,
            path_bytes,
            entry_bytes,
            reference_pages: self.page_max.len(),
            page_max_bytes,
            sort_bytes: dict.sort_bytes,
            retained_bytes: base + index,
            build_peak_bytes: base + index.max(dict.sort_bytes),
        })
    }

    /// Borrow one zero-based page in symbol order without allocating. The
    /// access allowance covers its full payload capacity, header and offsets.
    /// This storage is already charged to the history. An absent page (also
    /// on a boxed history) is an error, never an empty sequence.
    pub fn string_page(
        &self,
        index: usize,
        max_bytes: usize,
    ) -> Result<impl ExactSizeIterator<Item = &str> + '_> {
        let Dictionary::Paged(dict) = &self.strings else {
            return Err(EntityError::PostingUnavailable);
        };
        let page = dict
            .pages
            .get(index)
            .ok_or(EntityError::PostingUnavailable)?;
        let start = dict.spans.partition_point(|s| (s.page as usize) < index);
        let end = dict.spans.partition_point(|s| s.page as usize <= index);
        let spans = &dict.spans[start..end];
        if page.capacity() + size_of::<String>() + size_of_val(spans) > max_bytes {
            return Err(EntityError::Budget);
        }
        Ok(spans
            .iter()
            .map(move |s| &page[s.start as usize..s.end as usize]))
    }
}

fn capacity_bytes<T>(values: &Vec<T>) -> usize {
    values.capacity() * size_of::<T>()
}

impl Dictionary {
    pub(super) fn build(
        mut words: Vec<&str>,
        page_bytes: Option<usize>,
        remaining: &mut usize,
    ) -> Result<Self> {
        let mut borrowed_text_bytes = 0usize;
        if let Some(limit) = page_bytes {
            for word in &words {
                if word.is_empty() {
                    return Err(EntityError::InvalidInput);
                }
                if word.len() > limit {
                    return Err(EntityError::Budget);
                }
                borrowed_text_bytes = borrowed_text_bytes
                    .checked_add(word.len())
                    .ok_or(EntityError::Budget)?;
            }
        }
        words.sort_unstable();
        words.dedup();
        let Some(page_bytes) = page_bytes else {
            // Preserve the original admission order and conservative charge
            // for the sort workspace on the default path.
            let mut strings = reserve(words.len(), remaining)?;
            for word in words {
                if word.is_empty() {
                    return Err(EntityError::InvalidInput);
                }
                *remaining = remaining
                    .checked_sub(word.len())
                    .ok_or(EntityError::Budget)?;
                strings.push(Box::<str>::from(word));
            }
            return Ok(Self::Boxed(strings));
        };

        let sort_bytes = size_of_val(&words) + capacity_bytes(&words);
        let dict = PagedStrings::pack(
            &words,
            page_bytes,
            remaining,
            borrowed_text_bytes,
            sort_bytes,
        )?;
        drop(words);
        *remaining += sort_bytes;
        Ok(Self::Paged(dict))
    }

    pub(super) fn symbol(&self, text: &str) -> Option<Symbol> {
        let found = match self {
            Self::Boxed(words) => words.binary_search_by(|word| word.as_ref().cmp(text)),
            Self::Paged(dict) => dict
                .spans
                .binary_search_by(|span| dict.slice(span).cmp(text)),
        };
        found.ok().map(|id| id as Symbol)
    }

    pub(super) fn text(&self, id: Symbol) -> &str {
        match self {
            Self::Boxed(words) => &words[id as usize],
            Self::Paged(dict) => dict.slice(&dict.spans[id as usize]),
        }
    }
}

impl PagedStrings {
    fn pack(
        words: &[&str],
        page_bytes: usize,
        remaining: &mut usize,
        borrowed_text_bytes: usize,
        sort_bytes: usize,
    ) -> Result<Self> {
        // Count page breaks before allocating. Each validated word fits even
        // on an empty page. Never use allocator surplus to change the layout.
        let mut count = 0;
        let mut free = 0;
        for word in words {
            if word.len() > free {
                count += 1;
                free = page_bytes;
            }
            free -= word.len();
        }
        let mut pages = reserve::<String>(count, remaining)?;
        let mut spans = reserve(words.len(), remaining)?;
        if count > *remaining / page_bytes {
            return Err(EntityError::Budget);
        }
        let before = *remaining;
        let mut text_bytes = 0;
        for word in words {
            if pages
                .last()
                .is_none_or(|p| word.len() > page_bytes - p.len())
            {
                // reserve checks the requested size and actual Vec capacity.
                // Conversion transfers the empty buffer without another copy.
                let buffer = reserve(page_bytes, remaining)?;
                pages.push(String::from_utf8(buffer).map_err(|_| EntityError::InvalidInput)?);
            }
            let index = pages.len() - 1;
            let page = &mut pages[index];
            let start = page.len();
            page.push_str(word);
            text_bytes += word.len();
            spans.push(Span {
                page: index as u32,
                start: start as u32,
                end: page.len() as u32,
            });
        }
        Ok(Self {
            pages,
            spans,
            page_bytes,
            page_capacity_bytes: before - *remaining,
            borrowed_text_bytes,
            text_bytes,
            sort_bytes,
        })
    }

    fn slice(&self, span: &Span) -> &str {
        &self.pages[span.page as usize][span.start as usize..span.end as usize]
    }
}
