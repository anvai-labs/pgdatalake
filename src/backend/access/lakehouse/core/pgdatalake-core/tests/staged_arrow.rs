use arrow::array::{Array, BooleanArray, Int64Array, StringArray};
use pgdatalake_core::staged::StagedScan;

fn scan(bytes: usize, projection: &[bool]) -> StagedScan {
    StagedScan::new(serde_json::from_str(r#"[{"name":"id","type":"long","field_id":1},{"name":"flag","type":"boolean"},{"name":"s","type":"string"}]"#).unwrap(), projection, bytes).unwrap()
}

#[test]
fn typed_prefix_and_ordered_overflow() {
    let mut store = scan(65536, &[true, true, true]);
    let mut overflow = vec![];
    let mut spill = |batch: &arrow::record_batch::RecordBatch| {
        overflow.push(batch.clone());
        Ok(())
    };
    store
        .append(
            br#"[[-9223372036854775808,false,""],[null,true]]"#,
            &mut spill,
            || Ok(()),
        )
        .unwrap();
    let batch = &store.retained()[0];
    assert_eq!(batch.schema().field(0).metadata()["PARQUET:field_id"], "1");
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), i64::MIN);
    assert!(ids.is_null(1));
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(false), Some(true)]
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(""), None]
    );
    store
        .append(
            format!(r#"[[2,true,"{}"]]"#, "x".repeat(300_000)).as_bytes(),
            &mut spill,
            || Ok(()),
        )
        .unwrap();
    store.append(b"[[3]]", &mut spill, || Ok(())).unwrap();
    assert_eq!(store.retained().len(), 1);
    assert_eq!(overflow.len(), 2);
    assert_eq!(store.rows(), 4);
    store.clear();
    assert_eq!(store.rows(), 0);
    store.append(b"[[4]]", |_| panic!(), || Ok(())).unwrap();
    assert_eq!(store.retained().len(), 1);
}

#[test]
fn projection_still_checks_every_cell_and_document_end() {
    for bad in [
        r#"[[1,true,"bad\u0000text"]]"#,
        "[[1],[2]] extra",
        "[[1],[false]]",
        "[[1,false,4]]",
        "[[1,true,null,0]]",
    ] {
        assert!(
            scan(10000, &[true, false, false])
                .append(bad.as_bytes(), |_| Ok(()), || Ok(()))
                .is_err(),
            "{bad}"
        );
    }
    let mut count = scan(0, &[false; 3]);
    let mut batches = vec![];
    let rows = format!("[{}]", vec!["[1]"; 2050].join(","));
    count
        .append(
            rows.as_bytes(),
            |batch| {
                assert_eq!(batch.num_columns(), 0);
                batches.push(batch.num_rows());
                Ok(())
            },
            || Ok(()),
        )
        .unwrap();
    assert_eq!(batches, [1024, 1024, 2]);
    assert_eq!(count.retained(), []);
    assert!(count
        .append(b"[[1]]", |_| Err("refused".into()), || Ok(()))
        .is_err());
    assert!(scan(10000, &[true; 3])
        .append(b"[[1]]", |_| Ok(()), || Err("cancel".into()))
        .is_err());
}

#[test]
fn wire_types_keep_precision_and_logical_identity() {
    use arrow::array::{BinaryArray, Float64Array, TimestampMicrosecondArray};
    let columns=serde_json::from_str(r#"[{"name":"i","type":"int"},{"name":"f","type":"float"},{"name":"d","type":"date"},{"name":"t","type":"time"},{"name":"ts","type":"timestamptz"},{"name":"b","type":"binary"}]"#).unwrap();
    let mut store = StagedScan::new(columns, &[true; 6], 65536).unwrap();
    store.append(br#"[[2147483648,1.234567890123,{"d":-1},{"t":123456},{"ts":-123456},{"b":"\\x00ff"}]]"#, |_|panic!(),||Ok(())).unwrap();
    let b = &store.retained()[0];
    let int = |i| {
        b.column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    assert_eq!(int(0), 2_147_483_648);
    assert_eq!(
        b.column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
            .to_bits(),
        1.234_567_890_123_f64.to_bits()
    );
    assert_eq!(int(2), -1);
    assert_eq!(b.schema().field(2).metadata()["iceberg:type"], r#""date""#);
    assert_eq!(int(3), 123_456);
    let timestamp = b
        .column(4)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(timestamp.value(0), -123_456);
    assert_eq!(timestamp.timezone(), Some("UTC"));
    assert_eq!(
        b.column(5)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        [0, 255]
    );
    assert!(store
        .append(
            r#"[[null,null,null,null,null,{"b":"\\x0é0"}]]"#.as_bytes(),
            |_| Ok(()),
            || Ok(())
        )
        .is_err());
}

#[test]
fn signed_hex_is_invalid_even_in_an_omitted_column() {
    for keep in [false, true] {
        for bad in ["+1", "00+1", "a", "0é0", " g", "-0"] {
            let columns = serde_json::from_str(
                r#"[{"name":"id","type":"long"},{"name":"b","type":"binary"}]"#,
            )
            .unwrap();
            let mut store = StagedScan::new(columns, &[true, keep], 65536).unwrap();
            let input = format!(r#"[[1,{{"b":"\\x4F"}}],[2,{{"b":"\\x{bad}"}}]]"#);
            let error = store
                .append(input.as_bytes(), |_| panic!(), || Ok(()))
                .unwrap_err();
            assert!(
                error.contains("row 1:") && error.contains("bad binary hex"),
                "{error}"
            );
        }
    }
}

#[test]
fn projected_text_and_binary_validate_without_output() {
    let columns = serde_json::from_str(r#"[{"name":"id","type":"long"},{"name":"s","type":"string"},{"name":"b","type":"binary"}]"#).unwrap();
    let mut store = StagedScan::new(columns, &[true, false, false], 65536).unwrap();
    store
        .append(
            br#"[[1,"a\nb",{"b":"\\x11ff"}],[2,null],[3]]"#,
            |_| panic!(),
            || Ok(()),
        )
        .unwrap();
    assert_eq!(store.rows(), 3);
    for bad in [
        r#"[[4,"\u0000"]]"#,
        r#"[[4,"ok",{"b":"\\x123Z"}]]"#,
        "[[4,[]]]",
    ] {
        store.clear();
        assert!(store
            .append(bad.as_bytes(), |_| panic!(), || Ok(()))
            .is_err());
    }
}

fn metered(limit: usize) -> StagedScan {
    let columns = serde_json::from_str(r#"[{"name":"s","type":"string"}]"#).unwrap();
    StagedScan::metered(columns, &[true], limit).unwrap()
}

#[test]
fn growth_follows_batches_and_reuses_grants_across_claims() {
    let mut store = metered(16 << 20);
    let mut asks = vec![];
    let payload = format!(r#"[["{}"]]"#, "x".repeat(65536));
    for _ in 0..24 {
        store
            .append_with_credit(
                payload.as_bytes(),
                |min, want| {
                    assert!(min > 0 && min <= want);
                    asks.push(want);
                    want
                },
                |_| panic!("unexpected spill"),
                || Ok(()),
            )
            .unwrap();
    }
    assert_eq!(asks, [1 << 20, 1 << 20]);
    assert_eq!(store.retained().len(), 24);
    store.clear();
    store
        .append_with_credit(b"[[null]]", |_, _| panic!(), |_| panic!(), || Ok(()))
        .unwrap();
    assert_eq!(store.retained().len(), 1);
}

#[test]
fn a_smaller_grant_covers_one_whole_batch_then_the_suffix_spills_in_order() {
    let mut store = metered(4096);
    let mut asks = 0;
    let mut spilled = vec![];
    for text in ["a", "b", "c"] {
        let payload = format!(r#"[["{text}"]]"#);
        store
            .append_with_credit(
                payload.as_bytes(),
                |min, want| {
                    assert_eq!(want, 4096);
                    asks += 1;
                    min
                },
                |batch| {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    spilled.push(col.value(0).to_owned());
                    Ok(())
                },
                || Ok(()),
            )
            .unwrap();
    }
    assert_eq!(asks, 1);
    assert_eq!(store.retained().len(), 1);
    assert_eq!(spilled, ["b", "c"]);
}

#[test]
fn an_oversized_first_batch_spills_without_a_grant_request() {
    let mut store = metered(1);
    let mut writes = 0;
    store
        .append_with_credit(
            br#"[["a"]]"#,
            |_, _| panic!(),
            |_| {
                writes += 1;
                Ok(())
            },
            || Ok(()),
        )
        .unwrap();
    assert_eq!(writes, 1);
    assert_eq!(store.retained(), []);
}
