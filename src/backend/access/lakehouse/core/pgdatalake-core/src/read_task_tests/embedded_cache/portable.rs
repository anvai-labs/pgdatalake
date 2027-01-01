//! The table of `scan-unit-table-v1.json`. `scan_unit_table.py` writes it
//! without this crate. The F2 handoff, the recorded F5 and F6 cases and the
//! F6 probe read it.
use super::*;

/// A table and its units, as another implementation wrote them.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Table {
    version: u8,
    catalog: Catalog,
    location: String,
    objects: BTreeMap<String, Object>,
    units: [String; 2],
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Catalog {
    path: String,
    metadata_location: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Object {
    sha256: String,
    hex: String,
}

pub(in crate::read_task_tests) fn portable_table() -> (BTreeMap<&'static str, Vec<u8>>, [String; 2])
{
    let table: Table = serde_json::from_str(include_str!(
        "../../../tests/fixtures/scan-unit-table-v1.json"
    ))
    .unwrap();
    assert_eq!(table.version, 1);
    // The fixture server answers this route with this location.
    assert_eq!(table.catalog.path, CATALOG);
    assert_eq!(
        table.catalog.metadata_location,
        format!("{ROOT}/metadata.json")
    );
    assert_eq!(table.location, ROOT);
    let names = [
        "metadata.json",
        "list.avro",
        "data.avro",
        "deletes.avro",
        DELETE,
        FIRST,
        LATER,
    ];
    assert_eq!(table.objects.len(), names.len());
    let objects = names.map(|name| {
        let object = &table.objects[name];
        let bytes: Vec<u8> = (0..object.hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&object.hex[at..at + 2], 16).unwrap())
            .collect();
        assert_eq!(hex_digest(sha256(&bytes)), object.sha256, "{name}");
        (name, bytes)
    });
    (BTreeMap::from(objects), table.units)
}
