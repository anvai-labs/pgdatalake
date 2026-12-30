//! Dictionary and page reads with tracked execution credit (21a M2).
use super::pos_delete_applicability_tests::{funded_reader, RangeFixture};
use crate::read_profile;
use parquet::file::reader::ChunkReader;
use std::io::Read;
use std::sync::Arc;

#[test]
fn funded_header_covers_dictionary_and_the_next_page_in_the_same_chunk() {
    // W1: dictionary at byte 4, data page at 1621, next column at 1889.
    let data: Vec<u8> = (0..=250).cycle().take(1897).collect();
    let fixture = RangeFixture::new(data.clone());
    let reader = funded_reader(&fixture.io, 1897, 8192);
    let budget = Arc::clone(reader.read_budget.as_ref().unwrap());
    let header = |offset| {
        let mut stream = reader.get_read(offset).unwrap();
        let mut bytes = [0; 17];
        stream.read_exact(&mut bytes).unwrap();
        let start = usize::try_from(offset).unwrap();
        assert_eq!(bytes, data[start..start + 17]);
    };
    read_profile::set_enabled(true);
    header(4);
    let dictionary = reader.get_bytes(21, 1600).unwrap();
    header(1621);
    let page = reader.get_bytes(1638, 251).unwrap();
    read_profile::set_enabled(false);
    assert_eq!(&dictionary[..], &data[21..1621]);
    assert_eq!(&page[..], &data[1638..1889]);
    assert_eq!(fixture.ranges(), std::slice::from_ref(&(4..1889)));
    let profile = read_profile::parquet_ranges(true);
    assert_eq!(profile.exact_reused_bytes, 1851);
    assert_eq!(profile.exact_reread_bytes, 0);
    assert_eq!(budget.free(), 8192 - 1601 - 252);
    drop((page, dictionary));
    assert_eq!(budget.free(), 8192);
}

#[test]
fn funded_header_tail_uses_only_local_room_and_keeps_a_compact_debit() {
    // A hit needs 268 bytes plus one for the tier tag. One byte short
    // must release the old slot before the ordinary demand is funded.
    for spare in [0, 268, 269] {
        let fixture = RangeFixture::new(vec![57; 1897]);
        let credit = 1886 + 1601 + spare;
        let reader = funded_reader(&fixture.io, 1897, credit);
        let budget = Arc::clone(reader.read_budget.as_ref().unwrap());
        reader
            .get_read(4)
            .unwrap()
            .read_exact(&mut [0; 17])
            .unwrap();
        let dictionary = reader.get_bytes(21, 1600).unwrap();
        assert_eq!(budget.free(), spare);
        let mut stream = reader.get_read(1621).unwrap();
        let mut header = [0; 17];
        stream.read_exact(&mut header).unwrap();
        assert_eq!(header, [57; 17]);
        if spare == 269 {
            assert_eq!(fixture.ranges(), std::slice::from_ref(&(4..1889)));
        } else {
            assert_eq!(fixture.ranges(), [4..1889, 1621..1889]);
        }
        drop((dictionary, reader));
        assert_eq!(budget.free(), credit - 269);
        drop(stream);
        assert_eq!(budget.free(), credit);
    }
}

#[test]
fn funded_header_tail_expires_on_an_unrelated_request() {
    let fixture = RangeFixture::new(vec![33; 1897]);
    let reader = funded_reader(&fixture.io, 1897, 8192);
    reader
        .get_read(4)
        .unwrap()
        .read_exact(&mut [0; 17])
        .unwrap();
    reader.get_bytes(21, 1600).unwrap();
    // The intervening demand skips the exact continuation point.
    reader
        .get_read(1700)
        .unwrap()
        .read_exact(&mut [0; 7])
        .unwrap();
    reader
        .get_read(1621)
        .unwrap()
        .read_exact(&mut [0; 7])
        .unwrap();
    assert_eq!(fixture.ranges(), [4..1889, 1700..1889, 1621..1889]);
}

#[test]
fn funded_header_tail_does_not_cross_opens_or_survive_cancellation() {
    let fixture = RangeFixture::new(vec![62; 1897]);
    let cancel = crate::storage::ReadCancellation::default();
    let io = fixture.io.clone().with_cancellation(cancel.clone());
    let reader = funded_reader(&io, 1897, 8192);
    let budget = Arc::clone(reader.read_budget.as_ref().unwrap());
    reader
        .get_read(4)
        .unwrap()
        .read_exact(&mut [0; 17])
        .unwrap();
    reader.get_bytes(21, 1600).unwrap();
    let other = funded_reader(&fixture.io, 1897, 8192);
    other
        .get_read(1621)
        .unwrap()
        .read_exact(&mut [0; 17])
        .unwrap();
    cancel.cancel();
    assert!(reader
        .get_read(1621)
        .unwrap()
        .read_exact(&mut [0; 17])
        .is_err());
    assert_eq!(fixture.ranges(), [4..1889, 1621..1889]);
    drop(reader);
    assert_eq!(budget.free(), 8192);
}
