//! Canonical v1 JSON. Part identities are derived, never parsed as URLs.
use super::{
    DirectFilePin, DirectInventory, DirectLimits, DirectPart, Generation, SchemaRef, StorageError,
    MAX_MANIFEST,
};
use arrow::datatypes::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    version: u8,
    prefix: String,
    generation: Uuid,
    columns: Vec<Column>,
    metadata: BTreeMap<String, String>,
    parts: Vec<Receipt>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    nullable: bool,
    field_id: Option<i32>,
    kind: Kind,
}

#[derive(Deserialize, Serialize)]
enum Kind {
    Boolean,
    Int32,
    Int64,
    Date32,
    Utf8,
    Decimal128(u8, i8),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    rows: u64,
    length: u64,
    sha256: [u8; 32],
}

fn invalid() -> StorageError {
    StorageError::Decode("invalid direct manifest".into())
}

impl Column {
    fn field(self) -> Result<Field, StorageError> {
        let ty = match self.kind {
            Kind::Boolean => DataType::Boolean,
            Kind::Int32 => DataType::Int32,
            Kind::Int64 => DataType::Int64,
            Kind::Date32 => DataType::Date32,
            Kind::Utf8 => DataType::Utf8,
            Kind::Decimal128(p, s) if (1..=38).contains(&p) && s >= 0 && s.unsigned_abs() <= p => {
                DataType::Decimal128(p, s)
            }
            Kind::Decimal128(..) => return Err(invalid()),
        };
        let mut field = Field::new(self.name, ty, self.nullable);
        if let Some(id) = self.field_id {
            field = field.with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".into(),
                id.to_string(),
            )]));
        }
        Ok(field)
    }
}

#[cfg(feature = "host-integration")]
impl Manifest {
    pub(super) fn new(dest: &Generation, schema: &SchemaRef) -> Result<Self, StorageError> {
        let columns = schema
            .fields()
            .iter()
            .map(|f| {
                let kind = match f.data_type() {
                    DataType::Boolean => Kind::Boolean,
                    DataType::Int32 => Kind::Int32,
                    DataType::Int64 => Kind::Int64,
                    DataType::Utf8 => Kind::Utf8,
                    DataType::Date32 => Kind::Date32,
                    DataType::Decimal128(p, s) => Kind::Decimal128(*p, *s),
                    _ => {
                        return Err(StorageError::Config(
                            "unsupported direct manifest type".into(),
                        ))
                    }
                };
                let field_id = match f.metadata().get("PARQUET:field_id") {
                    Some(s) if f.metadata().len() == 1 => {
                        let id: i32 = s.parse().map_err(|_| invalid())?;
                        if id.to_string() != *s {
                            return Err(invalid());
                        }
                        Some(id)
                    }
                    None if f.metadata().is_empty() => None,
                    _ => {
                        return Err(StorageError::Config(
                            "unsupported direct field metadata".into(),
                        ))
                    }
                };
                Ok(Column {
                    name: f.name().clone(),
                    nullable: f.is_nullable(),
                    field_id,
                    kind,
                })
            })
            .collect::<Result<_, _>>()?;
        let manifest = Self {
            version: 1,
            prefix: dest.prefix.clone(),
            generation: dest.id,
            columns,
            metadata: schema.metadata().clone().into_iter().collect(),
            parts: vec![],
        };
        manifest.encode()?;
        Ok(manifest)
    }

    pub(super) fn finish(&mut self, inventory: &DirectInventory) -> Result<Vec<u8>, StorageError> {
        self.parts = inventory
            .parts()
            .iter()
            .map(|p| Receipt {
                rows: p.rows,
                length: p.pin.length,
                sha256: p.pin.sha256,
            })
            .collect();
        self.encode()
    }
}

impl Manifest {
    fn encode(&self) -> Result<Vec<u8>, StorageError> {
        // A fixed-size slice refuses overflow without growing a serialized buffer.
        let mut bytes = vec![0; MAX_MANIFEST];
        let mut writer = std::io::Cursor::new(bytes.as_mut_slice());
        serde_json::to_writer(&mut writer, self).map_err(|_| invalid())?;
        let size = usize::try_from(writer.position()).map_err(|_| invalid())?;
        bytes.truncate(size);
        Ok(bytes)
    }
}

pub(super) fn decode(
    dest: &Generation,
    bytes: &[u8],
    limits: DirectLimits,
) -> Result<(SchemaRef, DirectInventory), StorageError> {
    let m: Manifest = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if m.version != 1
        || m.generation != dest.id
        || m.prefix != dest.prefix
        || m.parts.len() > limits.max_files
        || !(1..=32768).contains(&m.columns.len())
        || m.encode()? != bytes
    {
        return Err(invalid());
    }
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for column in &m.columns {
        if column.name.is_empty() || !names.insert(&column.name) {
            return Err(invalid());
        }
        if let Some(id) = column.field_id {
            if id <= 0 || !ids.insert(id) {
                return Err(invalid());
            }
        }
    }
    if !ids.is_empty() && ids.len() != m.columns.len() {
        return Err(invalid());
    }
    let fields = m
        .columns
        .into_iter()
        .map(Column::field)
        .collect::<Result<Vec<_>, _>>()?;
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        m.metadata
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>(),
    ));
    let parts = m
        .parts
        .into_iter()
        .enumerate()
        .map(|(i, p)| DirectPart {
            object: dest.key(i),
            rows: p.rows,
            pin: DirectFilePin {
                length: p.length,
                sha256: p.sha256,
            },
        })
        .collect();
    Ok((
        schema,
        DirectInventory::new(parts, limits).map_err(StorageError::Decode)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::{Column, DataType, Kind};

    /// A decimal's scale lies between zero and its precision, which lies
    /// between 1 and 38.
    #[test]
    fn a_decimal_column_needs_a_scale_within_its_precision() {
        let field = |precision, scale| {
            Column {
                name: "amount".into(),
                nullable: true,
                field_id: None,
                kind: Kind::Decimal128(precision, scale),
            }
            .field()
        };
        for (precision, scale) in [(1, 0), (1, 1), (5, 5), (9, 2), (38, 0), (38, 38)] {
            assert_eq!(
                field(precision, scale).unwrap().data_type(),
                &DataType::Decimal128(precision, scale)
            );
        }
        for (precision, scale) in [
            (0, 0),
            (39, 0),
            (5, 6),
            (5, -1),
            (5, i8::MIN),
            (38, 39),
            (38, i8::MAX),
            (200, -56),
        ] {
            let error = field(precision, scale).unwrap_err().to_string();
            assert!(error.contains("invalid direct manifest"), "{error}");
        }
    }
}
