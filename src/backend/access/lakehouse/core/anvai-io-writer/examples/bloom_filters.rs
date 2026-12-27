//! Files of our own writer for `scripts/qualification/bloom_filters`, which
//! compares each Bloom filter with the values of its row group (spec 02g):
//!
//!     cargo run --locked -p anvai-io-writer --example bloom_filters -- DIR
//!     bloom_filters.py check DIR
use anvai_io_writer::{emit_parquet, WritePolicy};
use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use std::collections::BTreeMap;
use std::sync::Arc;

const ROWS: i32 = 24576;
const ENDS: [&str; 6] = ["", "a", "\u{e9}", "\u{20ac}", "\u{1f600}", "dddddddddddd"];

fn values(kind: &str, distinct: i32, nulls: bool) -> ArrayRef {
    let numbers = (0..ROWS)
        .map(|n| (!nulls || n % 7 != 0).then(|| n.wrapping_mul(7919) % distinct * 2 - distinct));
    match kind {
        "int" => Arc::new(Int32Array::from_iter(numbers)),
        "long" => {
            Arc::new(Int64Array::from_iter(numbers.map(|n| {
                n.map(|n| i64::from(n).wrapping_mul(0x1_0000_0001_0001))
            })))
        }
        _ => Arc::new(StringArray::from_iter(numbers.map(|n| {
            n.map(|n| match n {
                0 => String::new(),
                _ => format!("{n}{}", ENDS[n.unsigned_abs() as usize / 2 % ENDS.len()]),
            })
        }))),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = std::env::args().nth(1).ok_or("name a directory")?;
    let mut number = 0;
    for kind in ["int", "long", "text"] {
        for distinct in [50, 3000, ROWS] {
            for nulls in [false, true] {
                for codec in ["zstd", "snappy", "uncompressed"] {
                    for (fpp, bytes) in [("0.01", "1048576"), ("0.1", "4096"), ("0.0001", "32")] {
                        for step in [1000, ROWS as usize] {
                            let options = [("enabled.column.v", "true"), ("fpp.column.v", fpp)];
                            let mut properties: BTreeMap<String, String> = options
                                .map(|(k, v)| (format!("write.parquet.bloom-filter-{k}"), v.into()))
                                .into();
                            properties.insert(
                                "write.parquet.bloom-filter-max-bytes".into(),
                                bytes.into(),
                            );
                            let json = format!(
                                r#"{{"parquet_row_group_rows":12288,"parquet_compression":"{codec}"}}"#
                            );
                            let policy = WritePolicy::resolve(&json, &properties)?;
                            let batch =
                                RecordBatch::try_from_iter([("v", values(kind, distinct, nulls))])?;
                            let parts = (0..ROWS as usize).step_by(step).map(|start| {
                                Ok(batch.slice(start, step.min(ROWS as usize - start)))
                            });
                            emit_parquet(batch.schema(), policy, parts, |mut file| {
                                let path = format!("{directory}/{number}.parquet");
                                number += 1;
                                let mut out =
                                    std::fs::File::create(path).map_err(|e| e.to_string())?;
                                std::io::copy(&mut file.spool, &mut out)
                                    .map_err(|e| e.to_string())?;
                                Ok(())
                            })?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
