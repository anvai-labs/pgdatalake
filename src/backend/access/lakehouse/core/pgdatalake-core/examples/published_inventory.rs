//! Single-process loopback Garage measurement for recorded inventory reuse.
//! See `scripts/perf/published_inventory/README.md` for setup and boundaries.
use arrow::array::{Array, Int64Array};
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        run::{RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions, RunStream},
        s3_run::S3PublishedTable,
        ReadCancellation, StorageCredentials,
    },
    storage::{origin_reset, origin_snapshot, S3RequestMeter, S3RequestMetrics},
    InventoryCache, ReaderCache, ValidationProbe,
};
use ring::digest::{Context, SHA256};
use serde::Deserialize;
use serde_json::json;
use std::{fmt::Write, fs, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize)]
struct Client {
    endpoint: String,
    key: String,
    secret: String,
}

#[derive(Deserialize)]
struct Fixture {
    table_uuid: uuid::Uuid,
    metadata: String,
    root: String,
    metadata_bytes: u64,
    rows: u64,
    digest: String,
    field: i32,
    files: usize,
    layouts: Vec<Layout>,
}

#[derive(Deserialize)]
struct Layout {
    pin: i64,
    width: usize,
    manifests: u64,
    list_sha256: String,
    list_bytes: u64,
    child_bytes: u64,
}

fn verified_gets(stats: S3RequestMetrics) -> Result<u64> {
    if stats.head.attempts() + stats.list.attempts() + stats.other.attempts() != 0
        || stats.range_get.attempts() != stats.range_get.http_2xx
        || stats.whole_get.attempts() != stats.whole_get.http_2xx
    {
        return Err(format!("incomplete, failed or unexpected S3 requests: {stats:?}").into());
    }
    Ok(stats.range_get.http_2xx + stats.whole_get.http_2xx)
}

/// The request for one pin of the fixture and the record that admits it
/// for this pass.
fn recorded_run(f: &Fixture, layout: &Layout, round: usize) -> Result<(RunRequest, RunRecord)> {
    let mut target = json!({
        "resolved_by": "catalog", "authority": "local", "profile": "direct-s3",
        "binding_id": "sales", "generation": 1, "table_uuid": f.table_uuid,
        "ref": "main", "field_ids": [f.field], "snapshot_id": layout.pin.to_string()
    });
    let selection = json!({"kind": "exact"});
    let request = RunRequest::decode(&serde_json::to_vec(&json!({
        "version":1,"selection":selection,"inputs":{"sales":target}
    }))?)?;
    target["schema_id"] = json!(0);
    target["metadata_identity"] = json!({"kind":"manifest_list_sha256","value":layout.list_sha256});
    let record = RunRecord::decode(&serde_json::to_vec(&json!({
        "version":1,"installation":"trial","run_id":format!("read-{round}"),
        "intent_sha256":request.intent_sha256(),"selection":selection,"inputs":{"sales":target}
    }))?)?;
    Ok((request, record))
}

fn enrollment(f: &Fixture) -> RunEnrollment<'static> {
    RunEnrollment {
        installation: "trial",
        authority: "local",
        profile: "direct-s3",
        binding_id: "sales",
        generation: 1,
        reference: "main",
        table_uuid: f.table_uuid,
    }
}

/// Reads the stream to its end; returns the unfinished digest of its one
/// projected column, nulls included, and the rows read.
fn digest_rows(stream: &mut RunStream<'_>) -> Result<(Context, u64)> {
    let mut digest = Context::new(&SHA256);
    let mut rows = 0u64;
    let mut block = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        let column = batch
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64")?;
        block.clear();
        for value in column {
            block.push(u8::from(value.is_some()));
            block.extend_from_slice(&value.unwrap_or_default().to_le_bytes());
        }
        digest.update(&block);
        rows += column.len() as u64;
    }
    Ok((digest, rows))
}

/// Finishes the digest and writes it in hexadecimal.
fn hex(digest: Context) -> Result<String> {
    let mut observed = String::new();
    for byte in digest.finish().as_ref() {
        write!(observed, "{byte:02x}")?;
    }
    Ok(observed)
}

struct Arm {
    concurrency: std::num::NonZeroUsize,
    prefix: bool,
    inventory: Option<InventoryCache>,
    data: Option<ReaderCache>,
}

impl Arm {
    /// The limits of one read, with the caches this arm measures.
    fn options(&self) -> RunReadOptions {
        let mut options = RunReadOptions::from(RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: 128 << 20,
            cancellation: ReadCancellation::default(),
        });
        if let Some(cache) = &self.inventory {
            options = options.with_inventory_cache(cache);
        }
        if let Some(cache) = &self.data {
            options = options.with_reader_cache(cache);
        }
        options
    }

    fn run(&self, f: &Fixture, layout: &Layout, client: &Client, round: usize) -> Result<()> {
        let (request, record) = recorded_run(f, layout, round)?;
        let run_id = format!("read-{round}");
        let run = RecordedRun {
            request: &request,
            record: &record,
            run_id: &run_id,
            alias: "sales",
        };
        let enrollment = enrollment(f);
        let options = self.options();
        let meter = S3RequestMeter::default();
        let table = S3PublishedTable::new(f.root.clone(), &client.endpoint, "garage".to_string())?
            .with_catalog_identity(&["fixture", "sales"])
            .with_request_meter(meter.clone());
        let credential = StorageCredentials {
            access_key_id: client.key.clone(),
            secret_access_key: client.secret.clone(),
        };
        let mut grants = 0usize;
        let mut resolutions = 0usize;
        origin_reset();
        let now = Instant::now();
        let mut stream = table.open(
            &enrollment,
            run,
            credential,
            options,
            || {
                grants += 1;
                Ok(RunAccess::Direct { generation: 1 })
            },
            || {
                resolutions += 1;
                Ok(f.metadata.clone())
            },
        )?;
        let open = now.elapsed();
        let before = meter.snapshot();
        let metadata = origin_snapshot();
        let metadata_bytes = metadata.whole_bytes + metadata.range_bytes + metadata.stream_bytes;
        let (digest, rows) = digest_rows(&mut stream)?;
        drop(stream);
        let elapsed = now.elapsed();
        let total = meter.snapshot();
        let origin = origin_snapshot();
        let observed = hex(digest)?;
        if observed != f.digest || rows != f.rows || resolutions != 1 || grants < 2 {
            return Err(
                "incorrect projected values, missing resolution or missing grant checks".into(),
            );
        }
        let stats = self
            .inventory
            .as_ref()
            .map_or_else(Default::default, InventoryCache::stats);
        let warm = self.inventory.is_some() && round > 0;
        let expected = f.metadata_bytes
            + layout.list_bytes
            + if warm {
                layout.manifests * if self.prefix { 2048 } else { 1 }
            } else {
                layout.child_bytes
            };
        let metadata_requests = verified_gets(before)?;
        let data_requests = verified_gets(total)? - metadata_requests;
        let data_bytes =
            origin.whole_bytes + origin.range_bytes + origin.stream_bytes - metadata_bytes;
        if metadata_requests != layout.manifests + 2
            || expected != metadata_bytes
            || stats.hits != if warm { round as u64 } else { 0 }
            || stats.fills != u64::from(self.inventory.is_some())
        {
            return Err(format!(
                "unexpected metadata at pin {} pass {round}: {metadata_requests} requests, \
                 {metadata_bytes} bytes (expected {expected}), stats {stats:?}",
                layout.pin
            )
            .into());
        }
        println!(
            "{}",
            json!({
                "pin": layout.pin, "width": layout.width, "files": f.files,
                "manifests": layout.manifests, "round": round,
                "inventory": self.inventory.is_some(), "data_cache": self.data.is_some(),
                "validation_concurrency": self.concurrency.get(),
                "validation_bytes": if self.prefix { 2048 } else { 1 },
                "rows": rows, "digest": observed, "resolutions": resolutions, "grants": grants,
                "open_us": open.as_micros(), "total_us": elapsed.as_micros(),
                "metadata_requests": metadata_requests, "metadata_bytes": metadata_bytes,
                "metadata_whole": before.whole_get.attempts(),
                "metadata_ranges": before.range_get.attempts(),
                "data_requests": data_requests, "data_bytes": data_bytes,
                "inventory_bytes": stats.bytes, "hits": stats.hits, "fills": stats.fills
            })
        );
        Ok(())
    }
}

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [fixture, client, passes, mode, width] = args.as_slice() else {
        return Err(
            "usage: published_inventory fixture.json client.json passes remote|data-cache[-prefix] concurrency"
                .into(),
        );
    };
    let fixture: Fixture = serde_json::from_slice(&fs::read(fixture)?)?;
    let client: Client = serde_json::from_slice(&fs::read(client)?)?;
    let port = client
        .endpoint
        .strip_prefix("http://127.0.0.1:")
        .ok_or("loopback only")?
        .parse::<u16>()?;
    let passes: usize = passes.parse()?;
    let concurrency: std::num::NonZeroUsize = width.parse()?;
    if port == 0
        || concurrency.get() > 8
        || !(2..=100).contains(&passes)
        || fixture.layouts.is_empty()
        || !fixture.root.starts_with("s3://published-inventory/")
    {
        return Err("invalid local experiment".into());
    }
    let prefix = mode.ends_with("-prefix");
    let probe = ValidationProbe::from_prefix(prefix);
    let data = match mode.strip_suffix("-prefix").unwrap_or(mode) {
        "remote" => false,
        "data-cache" => true,
        _ => return Err("choose remote or data-cache".into()),
    };
    for layout in &fixture.layouts {
        let arms = [false, true].map(|reuse| Arm {
            prefix,
            concurrency,
            inventory: reuse.then(|| {
                InventoryCache::new_with_probe(32 << 20, probe)
                    .with_validation_concurrency(concurrency)
            }),
            data: data.then(|| ReaderCache::new_with_probe(256 << 20, 0, probe)),
        });
        for round in 0..passes {
            // Alternate order within each layout. Keep cold fills in the evidence.
            for i in 0..2 {
                arms[(i + round) % 2].run(&fixture, layout, &client, round)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_or_unexpected_operation_invalidates_the_trial() {
        let mut sample = S3RequestMetrics::default();
        sample.range_get.http_2xx = 3;
        sample.whole_get.http_2xx = 1;
        assert_eq!(verified_gets(sample).unwrap(), 4);
        for index in 0..5 {
            let mut changed = sample;
            match index {
                0 => changed.range_get.unknown += 1,
                1 => changed.range_get.http_5xx += 1,
                2 => changed.whole_get.in_flight += 1,
                3 => changed.head.http_2xx += 1,
                _ => changed.list.http_2xx += 1,
            }
            assert!(verified_gets(changed).is_err());
        }
    }
}
