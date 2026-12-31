//! The bytes that the inventory digest covers.
use super::ScanUnitRefusal;
use uuid::Uuid;

const LABEL: &[u8] = b"anvai-lake-io/scan-inventory/v1\0";

/// One data task. `sequence_number` is the effective one, and `size` is what
/// the manifest says.
#[derive(Clone, Copy, Debug)]
pub struct InventoryFile<'a> {
    pub path: &'a str,
    pub size: Option<i64>,
    pub sequence_number: i64,
}

/// One delete file of the plan.
#[derive(Clone, Copy, Debug)]
pub struct InventoryDelete<'a> {
    pub file: InventoryFile<'a>,
    pub content_offset: Option<i64>,
    pub content_length: Option<i64>,
}

/// Feed the inventory to `sink` in small parts, so that a host can hash it
/// without holding it. Both lists are in plan order. After a refusal the sink
/// has seen a part of the bytes, so throw its digest away.
///
/// # Errors
///
/// Returns [`ScanUnitRefusal::InvalidInventory`] when a file size, content
/// offset or content length is negative, or when a list yields fewer or more
/// entries than the length it reported.
pub fn write_inventory<'a, D, E>(
    table_uuid: Uuid,
    snapshot_id: i64,
    schema_id: i32,
    data: D,
    deletes: E,
    mut sink: impl FnMut(&[u8]),
) -> Result<(), ScanUnitRefusal>
where
    D: IntoIterator<Item = InventoryFile<'a>, IntoIter: ExactSizeIterator>,
    E: IntoIterator<Item = InventoryDelete<'a>, IntoIter: ExactSizeIterator>,
{
    sink(LABEL);
    sink(table_uuid.as_bytes());
    number(snapshot_id, &mut sink);
    number(schema_id.into(), &mut sink);
    write_list(data.into_iter(), &mut sink, file)?;
    // An eager IntoIterator can inspect entries during conversion.
    write_list(deletes.into_iter(), &mut sink, |delete, sink| {
        file(delete.file, sink)?;
        optional(delete.content_offset, sink)?;
        optional(delete.content_length, sink)
    })
}

/// The count precedes the entries. Check exhaustion even though the
/// iterator promises an exact length, and never emit an excess entry.
fn write_list<I: ExactSizeIterator, S: FnMut(&[u8])>(
    mut items: I,
    sink: &mut S,
    mut emit: impl FnMut(I::Item, &mut S) -> Result<(), ScanUnitRefusal>,
) -> Result<(), ScanUnitRefusal> {
    let count = i64::try_from(items.len()).map_err(|_| ScanUnitRefusal::InvalidInventory)?;
    number(count, sink);
    for _ in 0..count {
        let item = items.next().ok_or(ScanUnitRefusal::InvalidInventory)?;
        emit(item, sink)?;
    }
    if items.next().is_some() {
        return Err(ScanUnitRefusal::InvalidInventory);
    }
    Ok(())
}

fn number(value: i64, sink: &mut impl FnMut(&[u8])) {
    sink(&value.to_be_bytes());
}

/// Absent is -1, so a real negative number would pass for an absent one.
fn optional(value: Option<i64>, sink: &mut impl FnMut(&[u8])) -> Result<(), ScanUnitRefusal> {
    if value.is_some_and(|value| value < 0) {
        return Err(ScanUnitRefusal::InvalidInventory);
    }
    number(value.unwrap_or(-1), sink);
    Ok(())
}

fn file(file: InventoryFile<'_>, sink: &mut impl FnMut(&[u8])) -> Result<(), ScanUnitRefusal> {
    let length = i64::try_from(file.path.len()).map_err(|_| ScanUnitRefusal::InvalidInventory)?;
    number(length, sink);
    sink(file.path.as_bytes());
    optional(file.size, sink)?;
    number(file.sequence_number, sink);
    Ok(())
}
