//! Disposable host for the shared physical reader fixture. Its only core
//! dependency is the public published-reader interface.

use std::io;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Int64Type};
use arrow::record_batch::RecordBatch;
use pgdatalake_core::published_reader::{
    PublishedTable, PublishedTableConfig, StorageCredentials, VisibleScanRequest,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct FixtureRequest {
    table_uuid: String,
    storage_root: String,
    catalog_endpoint: String,
    catalog_prefix: String,
    object_endpoint: String,
    namespace: String,
    snapshot_id: i64,
    transport_projection: Vec<i64>,
    projection: Vec<i64>,
    residual: Option<Residual>,
    #[serde(default)]
    telemetry: bool,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Residual {
    Ge { field_id: i64, value: i64 },
    Eq { field_id: i64, value: String },
}

impl Residual {
    fn field_id(&self) -> i64 {
        match self {
            Self::Ge { field_id, .. } | Self::Eq { field_id, .. } => *field_id,
        }
    }

    fn matches(&self, column: &dyn Array, row: usize) -> bool {
        column.is_valid(row)
            && match self {
                Self::Ge { value, .. } => column.as_primitive::<Int64Type>().value(row) >= *value,
                Self::Eq { value, .. } => column.as_string::<i32>().value(row) == value,
            }
    }
}

#[derive(Serialize)]
struct TransportField<'a> {
    id: i64,
    name: &'a str,
    #[serde(rename = "type")]
    data_type: &'static str,
    required: bool,
}

struct ResultRows {
    row_count: usize,
    rows: Vec<Vec<serde_json::Value>>,
}

impl ResultRows {
    fn consume(
        &mut self,
        batch: &RecordBatch,
        projection: &[usize],
        filter: Option<(&Residual, usize)>,
    ) {
        for row in 0..batch.num_rows() {
            if filter.is_some_and(|(residual, index)| {
                !residual.matches(batch.column(index).as_ref(), row)
            }) {
                continue;
            }
            self.row_count += 1;
            if !projection.is_empty() {
                self.rows.push(
                    projection
                        .iter()
                        .map(|&index| {
                            let column = batch.column(index);
                            if column.is_null(row) {
                                return serde_json::Value::Null;
                            }
                            match column.data_type() {
                                DataType::Int64 => {
                                    column.as_primitive::<Int64Type>().value(row).into()
                                }
                                DataType::Utf8 => column.as_string::<i32>().value(row).into(),
                                _ => unreachable!("transport schema validated"),
                            }
                        })
                        .collect(),
                );
            }
        }
    }
}

/// The fields of the transport schema as the harness compares them.
fn transport_fields(
    schema: &arrow::datatypes::Schema,
) -> Result<Vec<TransportField<'_>>, &'static str> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let id = field
                .metadata()
                .get("PARQUET:field_id")
                .and_then(|id| id.parse().ok())
                .ok_or("transport field ID is missing")?;
            let data_type = match field.data_type() {
                DataType::Int64 => "long",
                DataType::Utf8 => "string",
                _ => return Err("unexpected fixture transport type"),
            };
            Ok(TransportField {
                id,
                name: field.name(),
                data_type,
                required: !field.is_nullable(),
            })
        })
        .collect::<Result<Vec<_>, _>>()
}

/// The transport column of each projected field ID; a repeated ID takes the
/// next column that carries it.
fn projection_columns(
    fields: &[TransportField<'_>],
    projection: Vec<i64>,
) -> Result<Vec<usize>, &'static str> {
    let mut projected = vec![false; fields.len()];
    projection
        .into_iter()
        .map(|id| -> Result<_, &'static str> {
            let index = fields
                .iter()
                .enumerate()
                .position(|(index, field)| field.id == id && !projected[index])
                .ok_or("fixture projection occurrence absent from transport schema")?;
            projected[index] = true;
            Ok(index)
        })
        .collect::<Result<Vec<_>, _>>()
}

fn run_fixture(request: FixtureRequest) -> Result<(), &'static str> {
    let binding = PublishedTable::new(
        PublishedTableConfig {
            table_uuid: request.table_uuid,
            storage_root: request.storage_root,
            catalog_prefix: request.catalog_prefix,
            signing_region: "us-east-1".into(),
            catalog_endpoint: request.catalog_endpoint,
            storage_endpoint: request.object_endpoint,
        },
        String::new(),
    )
    .map_err(|_| "could not construct fixture table binding")?;
    let credentials = StorageCredentials {
        access_key_id: "lakehouse-test".into(),
        secret_access_key: "lakehouse-test-password".into(),
    };
    let max_bytes = if request.transport_projection.is_empty() {
        0
    } else {
        1024 * 1024
    };
    let mut stream = binding
        .open(
            &[&request.namespace],
            "events",
            credentials,
            VisibleScanRequest::new(
                request.snapshot_id,
                &request.transport_projection,
                2,
                max_bytes,
            ),
        )
        .map_err(|_| "could not open exact fixture pin")?;
    let format_version = stream.format_version();
    let schema = stream.schema().clone();
    let fields = transport_fields(&schema)?;
    let field_index = |id| {
        fields
            .iter()
            .position(|field| field.id == id)
            .ok_or("fixture field absent from transport schema")
    };
    let projection = projection_columns(&fields, request.projection)?;
    let filter = request
        .residual
        .as_ref()
        .map(|residual| field_index(residual.field_id()).map(|index| (residual, index)))
        .transpose()?;
    // Consume the first batch only after draining and dropping the stream.
    let first = stream
        .next_batch()
        .map_err(|_| "could not pull first visible fixture batch")?
        .ok_or("expected a nonempty physical fixture")?;
    if first.record_batch().schema_ref() != &schema {
        return Err("first fixture batch schema differs from stream schema");
    }
    let mut result = ResultRows {
        row_count: 0,
        rows: Vec::new(),
    };
    while let Some(batch) = stream
        .next_batch()
        .map_err(|_| "could not advance visible fixture stream")?
    {
        if batch.record_batch().schema_ref() != &schema {
            return Err("fixture batch schema changed while advancing");
        }
        result.consume(batch.record_batch(), &projection, filter);
    }
    let observation = request.telemetry.then(|| stream.observation());
    drop(stream);
    result.consume(first.record_batch(), &projection, filter);

    let projected_ids: Vec<_> = projection.iter().map(|&index| fields[index].id).collect();
    serde_json::to_writer(
        io::stdout().lock(),
        &serde_json::json!({
            "reader_observation": observation,
            "format_version": format_version,
            "transport_fields": fields,
            "projected_ids": projected_ids,
            "row_count": result.row_count,
            "rows": result.rows,
        }),
    )
    .map_err(|_| "could not write fixture results")
}

fn main() -> Result<(), &'static str> {
    let request =
        serde_json::from_reader(io::stdin().lock()).map_err(|_| "invalid fixture request")?;
    run_fixture(request)
}
