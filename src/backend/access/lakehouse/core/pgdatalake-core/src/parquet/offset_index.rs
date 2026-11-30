//! Optional page-sized read-ahead for the sequential Parquet decoder.

use super::{projected_chunks, PARQUET_READ_AHEAD};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::index_reader::decode_offset_index;
use std::io;
use std::ops::Range;
use std::sync::Mutex;

const MAX_INDEX_REQUESTS: usize = 8;
const MAX_INDEX_BYTES: u64 = 64 * 1024;
const MAX_PAGE_WINDOW: u64 = 256 * 1024;
const MIN_CHUNK_BYTES: u64 = 4 * PARQUET_READ_AHEAD;

pub(super) struct OffsetIndexHint {
    pub chunk: Range<u64>,
    data_start: u64,
    index: Range<u64>,
    windows: Mutex<Option<Vec<Range<u64>>>>,
}

pub(super) fn plan(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    kept_groups: Option<&[usize]>,
    file_len: u64,
) -> Vec<OffsetIndexHint> {
    let chunks = projected_chunks(metadata, &ProjectionMask::all(), file_len);
    let Some(data_end) = chunks.last().map(|chunk| chunk.end) else {
        return Vec::new();
    };
    let mut remaining_bytes = MAX_INDEX_BYTES;
    let mut hints = Vec::new();
    for (group_index, group) in metadata.row_groups().iter().enumerate() {
        if kept_groups.is_some_and(|groups| groups.binary_search(&group_index).is_err()) {
            continue;
        }
        for (col_index, column) in group.columns().iter().enumerate() {
            if !projection.leaf_included(col_index) || column.column_descr().max_rep_level() != 0 {
                continue;
            }
            // projected_chunks validated same-file, non-overlapping data
            // extents before byte_range's signed-to-unsigned conversions.
            let (start, size) = column.byte_range();
            let Some(index) = column.offset_index_range() else {
                continue;
            };
            let bytes = index.end - index.start;
            if size < MIN_CHUNK_BYTES
                || index.start < data_end
                || index.end > file_len.saturating_sub(8)
                || bytes == 0
                || bytes > remaining_bytes
            {
                continue;
            }
            let Ok(data_start) = u64::try_from(column.data_page_offset()) else {
                continue;
            };
            let end = start + size;
            if !(start..end).contains(&data_start) {
                continue;
            }
            hints.push(OffsetIndexHint {
                chunk: start..end,
                data_start,
                index,
                windows: Mutex::default(),
            });
            remaining_bytes -= bytes;
            if hints.len() == MAX_INDEX_REQUESTS {
                hints.sort_unstable_by_key(|hint| hint.chunk.start);
                return hints;
            }
        }
    }
    hints.sort_unstable_by_key(|hint| hint.chunk.start);
    hints
}

impl OffsetIndexHint {
    pub(super) fn window_end(
        &self,
        start: u64,
        fetch: impl FnOnce(Range<u64>) -> io::Result<Vec<u8>>,
    ) -> io::Result<Option<u64>> {
        let mut windows = self.windows.lock().unwrap();
        if windows.is_none() {
            let data = fetch(self.index.clone())?;
            *windows = Some(self.windows(&data).unwrap_or_default());
        }
        let windows = windows.as_ref().expect("loaded above");
        Ok(windows
            .binary_search_by_key(&start, |window| window.start)
            .ok()
            .map(|index| windows[index].end))
    }

    fn windows(&self, data: &[u8]) -> Option<Vec<Range<u64>>> {
        if !bounded_page_list(data) {
            return None;
        }
        let offset_index = decode_offset_index(data).ok()?;
        let mut windows = Vec::new();
        let mut add = |start, end| {
            let size = end - start;
            if size > PARQUET_READ_AHEAD && size <= MAX_PAGE_WINDOW {
                windows.push(start..end);
            }
        };
        add(self.chunk.start, self.data_start);
        let mut start = self.data_start;
        for page in offset_index.page_locations() {
            // A window is advice only. Decline gaps, overlaps and foreign
            // extents. Headers and the original chunk bound still decide
            // what the decoder actually consumes.
            let size = u64::try_from(page.compressed_page_size).ok()?;
            let end = start.checked_add(size)?;
            if u64::try_from(page.offset).ok()? != start || size == 0 || end > self.chunk.end {
                return None;
            }
            add(start, end);
            start = end;
        }
        (start == self.chunk.end && windows.len() > 1).then_some(windows)
    }
}

fn bounded_page_list(data: &[u8]) -> bool {
    // Only accept the canonical compact Thrift prefix: field 1 (list),
    // list element type STRUCT. The upstream fast parser reserves the
    // declared page count before checking that each advertised entry fits.
    let [0x19, header, tail @ ..] = data else {
        return false;
    };
    if header & 0x0f != 0x0c {
        return false;
    }
    let count = u64::from(header >> 4);
    let count = if count < 15 {
        count
    } else {
        let Some(last) = tail.iter().take(5).position(|byte| byte & 0x80 == 0) else {
            return false;
        };
        tail[..=last]
            .iter()
            .enumerate()
            .fold(0, |count, (i, byte)| {
                count | (u64::from(byte & 0x7f) << (7 * i))
            })
    };
    // Each PageLocation needs three field headers, three one-byte values,
    // and a STOP at minimum.
    count > 0 && count <= (data.len() / 7) as u64
}

#[cfg(test)]
mod tests {
    use super::{bounded_page_list, OffsetIndexHint};
    use std::io;
    use std::sync::Mutex;

    #[test]
    fn malformed_page_list_is_refused_before_allocating() {
        assert!(!bounded_page_list(&[]));
        assert!(!bounded_page_list(&[0x19, 0xfc, 0x80]));
        assert!(!bounded_page_list(&[
            0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07
        ]));
        assert!(bounded_page_list(&[
            0x19, 0x1c, 0x16, 8, 0x15, 2, 0x16, 0, 0, 0
        ]));
    }

    #[test]
    fn origin_error_surfaces_and_invalid_advice_falls_back_once() {
        let hint = OffsetIndexHint {
            chunk: 4..65_540,
            data_start: 4,
            index: 65_540..65_548,
            windows: Mutex::default(),
        };
        let error = hint.window_end(4, |_| Err(io::Error::from(io::ErrorKind::PermissionDenied)));
        assert_eq!(error.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(hint.window_end(4, |_| Ok(vec![0; 8])).unwrap(), None);
        assert_eq!(
            hint.window_end(4, |_| panic!("index already read"))
                .unwrap(),
            None
        );
    }
}
