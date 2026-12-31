//! Standalone five-table Q99 semantics. The fixture owns all physical rows.
//! The host computes the final joins and amounts in integer cents.
use super::adaptive::reduce_simd;
use crate::memory::read::ReadBudget;
use crate::parquet::{DecodeBatchRows, DirectFilePin, DirectParquet};
use crate::storage::ReadCancellation;
use arrow::array::{Array, ArrayRef, AsArray, Date32Array, Int64Array, StringArray};
use arrow::datatypes::{Date32Type, Int64Type};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn file<'a>(columns: impl IntoIterator<Item = (&'a str, ArrayRef)>) -> RecordBatch {
    let input = RecordBatch::try_from_iter(columns).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), input.schema(), None).unwrap();
    writer.write(&input).unwrap();
    let bytes = writer.into_inner().unwrap();
    let pin = DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    let mut reader = DirectParquet::open(
        bytes,
        pin,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    )
    .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), input.num_rows());
    assert!(reader.next().is_none());
    batch
}

type Sale = [Option<i64>; 7];

fn sales(rows: &[Sale]) -> RecordBatch {
    let names = [
        "ws_order_number",
        "ws_warehouse_sk",
        "ws_ship_date_sk",
        "ws_ship_addr_sk",
        "ws_web_site_sk",
        "ws_ext_ship_cost",
        "ws_net_profit",
    ];
    file(names.into_iter().enumerate().map(|(i, name)| {
        let column = Int64Array::from_iter(rows.iter().map(|r| r[i]));
        (name, Arc::new(column) as ArrayRef)
    }))
}

fn web_sales() -> [RecordBatch; 2] {
    // Order 10 acquires its second warehouse only in the next file.
    let mut east = vec![[10, 1, 1, 1, 1, 100, -5].map(Some); 128];
    east.extend((0_i64..128).map(|i| [20, 1 + ((i % 2) << 32), 2, 3, 1, 25, 10].map(Some)));

    let in_range = |order, warehouse, cost, profit| {
        [order, warehouse, Some(2), Some(3), Some(1), cost, profit]
    };
    let west = [
        [10, 2, 3, 3, 1, 999, 999].map(Some), // after the interval
        [10, 1, 4, 3, 1, 999, 999].map(Some), // before the interval
        [10, 1, 1, 2, 1, 999, 999].map(Some), // wrong state
        [10, 1, 1, 3, 2, 999, 999].map(Some), // wrong company
        // A null warehouse can still contribute to the outer sums.
        in_range(Some(10), None, Some(30), None),
        in_range(Some(20), Some(1), None, Some(-27)),
        [30, 1, 1, 3, 1, 999, 999].map(Some),
        in_range(Some(30), None, Some(999), Some(999)),
        [40, 1, 1, 3, 1, 999, 999].map(Some), // no matching return
        [40, 2, 1, 3, 1, 999, 999].map(Some),
        in_range(None, Some(1), Some(999), Some(999)),
        in_range(None, Some(2), Some(999), Some(999)),
    ];
    [sales(&east), sales(&west)]
}

fn number(batch: &RecordBatch, column: usize, row: usize) -> Option<i64> {
    let array = batch.column(column).as_primitive::<Int64Type>();
    array.is_valid(row).then(|| array.value(row))
}

fn membership(files: &[RecordBatch], simd: bool) -> BTreeSet<i64> {
    let budget = ReadBudget::for_test(4 * 256);
    let mut groups = BTreeMap::<i64, BTreeSet<i64>>::new();
    for (part, batch) in files.iter().enumerate() {
        let selection = if simd {
            reduce_simd(batch, 0, 1, None, &budget, &ReadCancellation::default()).unwrap()
        } else {
            None
        };
        let mut visit = |row| {
            if let (Some(key), Some(value)) = (number(batch, 0, row), number(batch, 1, row)) {
                groups.entry(key).or_default().insert(value);
            }
        };
        if simd && part == 0 {
            let selected = selection.unwrap();
            assert_eq!(selected.indices(), [0, 128, 129]);
            for &i in selected.indices() {
                visit(i as usize);
            }
        } else {
            assert!(selection.is_none());
            (0..batch.num_rows()).for_each(visit);
        }
        assert_eq!(budget.free(), 4 * 256);
    }
    groups
        .into_iter()
        .filter_map(|(key, values)| (values.len() > 1).then_some(key))
        .collect()
}

fn dimensions(batch: &RecordBatch, matches: impl Fn(usize) -> bool) -> Vec<i64> {
    (0..batch.num_rows())
        .filter(|&i| matches(i))
        .filter_map(|i| number(batch, 0, i))
        .collect()
}

#[test]
fn five_table_membership_and_totals_agree_across_direct_files() {
    let files = web_sales();
    let returns = file([(
        "wr_order_number",
        Arc::new(Int64Array::from(vec![
            Some(10),
            Some(10),
            Some(20),
            Some(30),
            None,
        ])) as ArrayRef,
    )]);
    let dates = file([
        (
            "d_date_sk",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        ),
        (
            "d_date",
            Arc::new(Date32Array::from(vec![11_413, 11_473, 11_474, 11_412])) as ArrayRef,
        ),
    ]);
    let addresses = file([
        (
            "ca_address_sk",
            Arc::new(Int64Array::from(vec![1, 1, 2, 3])) as ArrayRef,
        ),
        (
            "ca_state",
            Arc::new(StringArray::from(vec!["VA", "VA", "CA", "VA"])) as ArrayRef,
        ),
    ]);
    let sites = file([
        (
            "web_site_sk",
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
        ),
        (
            "web_company_name",
            Arc::new(StringArray::from(vec!["pri", "other"])) as ArrayRef,
        ),
    ]);
    // IN ignores duplicates. The dimension joins preserve them.
    let returned: BTreeSet<_> = dimensions(&returns, |_| true).into_iter().collect();
    let days = dates.column(1).as_primitive::<Date32Type>();
    // 2001-04-01 through 2001-05-31 inclusive.
    let dates = dimensions(&dates, |i| (11_413..=11_473).contains(&days.value(i)));
    let addresses = dimensions(&addresses, |i| {
        addresses.column(1).as_string::<i32>().value(i) == "VA"
    });
    let sites = dimensions(&sites, |i| {
        sites.column(1).as_string::<i32>().value(i) == "pri"
    });
    for simd in [false, true] {
        let keys = membership(&files, simd);
        assert_eq!(keys, BTreeSet::from([10, 20, 40]));
        let mut orders = BTreeSet::new();
        let mut shipping = 0;
        let mut profit = 0;
        for batch in &files {
            for i in 0..batch.num_rows() {
                let [Some(order), _, Some(day), Some(address), Some(site), cost, net]: Sale =
                    std::array::from_fn(|j| number(batch, j, i))
                else {
                    continue;
                };
                if !keys.contains(&order) || !returned.contains(&order) {
                    continue;
                }
                let copies = |ids: &[i64], key| {
                    i64::try_from(ids.iter().filter(|&&id| id == key).count()).unwrap()
                };
                let n = copies(&dates, day) * copies(&addresses, address) * copies(&sites, site);
                if n > 0 {
                    orders.insert(order);
                    shipping += n * cost.unwrap_or_default();
                    profit += n * net.unwrap_or_default();
                }
            }
        }
        // 128 sales twice at (100,-5), 128 at (25,10), plus 30 and -27.
        assert_eq!(orders, BTreeSet::from([10, 20]));
        assert_eq!((orders.len(), shipping, profit), (2, 28_830, -27));
    }
}
