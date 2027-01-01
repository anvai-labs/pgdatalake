//! What a Python caller tells a scan about the rows that still matter to it.
//! This checks types and the moment of a call, and passes the values on in the
//! order of the calls. The shared reader alone decides what they leave out.
use std::{
    sync::{Mutex, MutexGuard, PoisonError},
    thread::ThreadId,
};

use arrow::{
    array::{make_array, Array, ArrayData, AsArray},
    compute::{cast_with_options, CastOptions},
    datatypes::{DataType, Int64Type},
};
use arrow_pyarrow::FromPyArrow;
use pgdatalake_core::published_reader::{run::RunStream, KeyOrder, TOP_KEYS_MAX};
use pyo3::{
    exceptions::{PyOverflowError, PyRuntimeError, PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyByteArray, PyBytes, PyMemoryView},
};

enum Told {
    Range {
        field_id: i64,
        lo: i64,
        hi: i64,
    },
    Keys {
        field_id: i64,
        keys: Vec<i64>,
    },
    Top {
        field_id: i64,
        bound: usize,
        order: KeyOrder,
    },
    Offer {
        keys: Vec<i64>,
        nulls: usize,
    },
    Reduce {
        key: i64,
        value: i64,
    },
}

impl Told {
    fn field_ids(&self) -> [Option<i64>; 2] {
        match self {
            Self::Range { field_id, .. }
            | Self::Keys { field_id, .. }
            | Self::Top { field_id, .. } => [Some(*field_id), None],
            Self::Offer { .. } => [None, None],
            Self::Reduce { key, value } => [Some(*key), Some(*value)],
        }
    }

    /// Whether the reader took it.
    fn tell(&self, stream: &mut RunStream<'_>) -> bool {
        match self {
            Self::Range { field_id, lo, hi } => stream.narrow_to_range(*field_id, *lo, *hi),
            Self::Keys { field_id, keys } => stream.narrow_to_keys(*field_id, keys),
            Self::Top {
                field_id,
                bound,
                order,
            } => stream.start_top(*field_id, *bound, *order),
            Self::Offer { keys, nulls } => stream.offer_top(keys, *nulls),
            // Refused, it leaves an ordinary read with the same answer. The
            // report says which of both it was.
            Self::Reduce { key, value } => {
                stream.reduce_membership(*key, *value);
                true
            }
        }
    }

    fn refusal(&self, offered: bool) -> PyErr {
        let (field_id, takes) = match self {
            // Not reached: `tell` leaves a refusal to the report.
            Self::Reduce { .. } => {
                return PyRuntimeError::new_err("the reader refused the reduction")
            }
            Self::Offer { .. } => {
                return PyValueError::new_err(
                    "the reader has given up the top N: a key of offer_top does not fit its field",
                )
            }
            _ if offered => {
                return PyRuntimeError::new_err(
                    "a late filter came after the first offer_top, which counted rows without it: \
                     rows of the result may be missing, so discard the output and scan again",
                )
            }
            Self::Range { field_id, .. } => (
                field_id,
                "range: it has to be an int or long field, or a date field with days in 32 bits",
            ),
            Self::Keys { field_id, .. } => (field_id, "keys: it has to be an int or long field"),
            Self::Top { field_id, .. } => {
                (field_id, "top N: it has to be an int, long or date field")
            }
        };
        PyValueError::new_err(format!("field {field_id} takes no such {takes}"))
    }
}

enum Phase {
    New,
    Scanning {
        thread: ThreadId,
        fields: Vec<i32>,
        in_batch: bool,
    },
    Ended,
}

struct State {
    phase: Phase,
    /// Not yet passed on to the reader.
    told: Vec<Told>,
    has_top: bool,
    /// The reader counted a row.
    offered: bool,
}

impl State {
    fn admit(&mut self, told: Told) -> PyResult<()> {
        let is_offer = matches!(told, Told::Offer { .. });
        let is_top = matches!(told, Told::Top { .. });
        let is_reduce = matches!(told, Told::Reduce { .. });
        let wrong = match &self.phase {
            Phase::Ended => Some("the scan of these late filters has ended: create new ones"),
            Phase::New if is_offer => Some("offer_top belongs in on_batch, for rows of the scan"),
            Phase::Scanning { thread, .. } if *thread != std::thread::current().id() => {
                Some("late filters take calls only on the thread of their scan")
            }
            Phase::Scanning {
                in_batch: false, ..
            } => Some("a running scan takes late filters only inside on_batch"),
            Phase::Scanning { .. } if is_top => Some("call start_top before the scan starts"),
            Phase::Scanning { .. } if is_reduce => {
                Some("call reduce_membership before the scan starts")
            }
            Phase::Scanning { .. } if is_offer && !self.has_top => {
                Some("offer_top needs start_top before the scan starts")
            }
            Phase::New | Phase::Scanning { .. } => None,
        };
        if let Some(wrong) = wrong {
            return Err(PyRuntimeError::new_err(wrong));
        }
        if let Phase::Scanning { fields, .. } = &self.phase {
            check_field(&told, fields)?;
        }
        self.has_top |= is_top;
        self.told.push(told);
        Ok(())
    }
}

/// The caller decides each row by these fields, so the scan has to return them.
fn check_field(told: &Told, fields: &[i32]) -> PyResult<()> {
    let missing = |id: &i64| !fields.iter().any(|&field| i64::from(field) == *id);
    match told.field_ids().into_iter().flatten().find(missing) {
        Some(id) => Err(PyValueError::new_err(format!(
            "field {id} is not among the fields of this run"
        ))),
        None => Ok(()),
    }
}

/// Tell one scan which rows still matter, so that it can leave out files, row
/// groups, pages and rows. Create one object for one scan, and pass it as
/// `late_filters`. A retry needs a new one.
///
/// Call `narrow_to_keys`, `narrow_to_range`, `start_top` and `reduce_membership`
/// before the scan: they hold from its start. Inside `on_batch`, call the first two
/// with what you have learned, and `offer_top` with the rows you keep. That holds
/// from the next batch on. Keys, ranges and the top N add up (AND).
///
/// The scan still returns rows that do not match. Keep your own filter, join
/// and sort over every batch. A row that is left out raises no error either,
/// for example one about its value: do not use this where you have to see one.
///
/// `TypeError` names a wrong type, `ValueError` a value or field that cannot be
/// used, and `RuntimeError` a call at the wrong moment or on another thread. If
/// the reader refuses a condition, the scan raises: then discard what `on_batch`
/// has received.
#[pyclass(frozen, module = "pgdatalake_embedded")]
pub(super) struct LateFilters(Mutex<State>);

#[pymethods]
impl LateFilters {
    #[new]
    fn new() -> Self {
        Self(Mutex::new(State {
            phase: Phase::New,
            told: Vec::new(),
            has_top: false,
            offered: false,
        }))
    }

    /// Only rows whose int or long field equals one of these keys matter: all
    /// keys of a finished join build, without NULL. Takes a `PyArrow` integer
    /// array or any iterable of int, but no raw bytes. An empty set raises
    /// `ValueError`, because then no row matters and there is nothing to scan.
    /// The reader tests a short set key by key and a long one by its smallest
    /// and largest key.
    ///
    /// Not after `offer_top`: see there.
    fn narrow_to_keys(&self, field_id: &Bound<'_, PyAny>, keys: &Bound<'_, PyAny>) -> PyResult<()> {
        let field_id = field(field_id)?;
        let (keys, nulls) = read_keys(keys, false)?;
        if nulls > 0 {
            return Err(PyValueError::new_err(
                "a join key is NULL: it equals no row, so leave it out",
            ));
        }
        if keys.is_empty() {
            return Err(PyValueError::new_err(
                "no join keys: no row can match, so skip the scan",
            ));
        }
        self.lock().admit(Told::Keys { field_id, keys })
    }

    /// Only rows whose int, long or date field lies from `lo` to `hi` matter, both
    /// included. A date counts in days since 1970-01-01.
    ///
    /// Not after `offer_top`: see there.
    fn narrow_to_range(
        &self,
        field_id: &Bound<'_, PyAny>,
        lo: &Bound<'_, PyAny>,
        hi: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let (field_id, lo, hi) = (field(field_id)?, integer(lo)?, integer(hi)?);
        if lo > hi {
            return Err(PyValueError::new_err(
                "an empty range: no row can match, so skip the scan",
            ));
        }
        self.lock().admit(Told::Range { field_id, lo, hi })
    }

    /// You want the `count` best rows by an int, long or date field, from 1 to
    /// 10000, and will offer the rows you keep with `offer_top`. Call this before
    /// the scan. Files with the best keys come first, so the order of the
    /// batches changes. Another call before the scan replaces this one.
    ///
    /// State the direction and the place of NULL as your own sort has them.
    /// There are no defaults: a wrong one loses rows.
    #[pyo3(signature = (field_id, count, *, descending, nulls_first))]
    fn start_top(
        &self,
        field_id: &Bound<'_, PyAny>,
        count: &Bound<'_, PyAny>,
        descending: bool,
        nulls_first: bool,
    ) -> PyResult<()> {
        let field_id = field(field_id)?;
        let bound = usize::try_from(integer(count)?)
            .ok()
            .filter(|bound| (1..=TOP_KEYS_MAX).contains(bound))
            .ok_or_else(|| {
                PyValueError::new_err(format!("expected a top N of 1 to {TOP_KEYS_MAX} rows"))
            })?;
        self.lock().admit(Told::Top {
            field_id,
            bound,
            order: KeyOrder {
                descending,
                nulls_first,
            },
        })
    }

    /// Inside `on_batch`: the sort keys of the rows that you keep from this
    /// batch, one value for each row. A row whose key is NULL is a NULL in the
    /// `PyArrow` array or a None in the iterable, and has to be there.
    ///
    /// A wrong offer loses rows of the result without an error:
    /// - Offer a row only if it passed every condition of your query, joins
    ///   and range conditions included. So finish each join build first.
    /// - Offer a row only once. A retry starts with a new object and no offers.
    /// - Do not narrow after an offer. The scan then raises, because the offered
    ///   rows were counted without that condition. Discard its output.
    ///
    /// Leaving out an offer is safe. The scan then only reads more.
    fn offer_top(&self, keys: &Bound<'_, PyAny>) -> PyResult<()> {
        let (keys, nulls) = read_keys(keys, true)?;
        self.lock().admit(Told::Offer { keys, nulls })
    }

    /// You only ask which keys have more than one distinct value, as in
    /// `GROUP BY key HAVING count(DISTINCT value) > 1`. The scan may then leave out
    /// rows that repeat a value of their key. Call this before the scan, which
    /// has to return exactly these two int or long fields.
    ///
    /// The keys with two values stay the same. Anything else that you compute
    /// from the rows goes wrong without an error: a count of rows, a sum, or how
    /// many values a key has. So you answer for this:
    /// - You leave out NULL values, as count(DISTINCT) does.
    /// - You filter and join on nothing but the key, and hide or add no rows of
    ///   your own, such as your own deletes. Tell the scan about a filter on the
    ///   value, in `integer_pruning` or here. Before the scan it switches the
    ///   reduction off. Inside `on_batch` it is too late, and the scan raises
    ///   `ValueError`. The scan cannot know of a filter that you keep to yourself,
    ///   or of one whose call raised.
    ///
    /// One scan answers one question. If you ask for both directions, neither is
    /// reduced. Scan once for each instead.
    ///
    /// Nothing is returned here, because only the open table shows whether the
    /// reader accepts. If it refuses, it leaves out no row for this. With `observe=True`
    /// `report["membership"]["refused"]` says why, or is None.
    fn reduce_membership(
        &self,
        key_field: &Bound<'_, PyAny>,
        value_field: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let (key, value) = (field(key_field)?, field(value_field)?);
        self.lock().admit(Told::Reduce { key, value })
    }
}

impl LateFilters {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Bind this object to a scan of `fields` on the current thread.
    pub(super) fn claim(&self, fields: &[i32]) -> PyResult<LateScan<'_>> {
        let mut state = self.lock();
        if !matches!(state.phase, Phase::New) {
            return Err(PyRuntimeError::new_err(
                "late filters serve one scan: create new ones for another scan or a retry",
            ));
        }
        for told in &state.told {
            check_field(told, fields)?;
        }
        state.phase = Phase::Scanning {
            thread: std::thread::current().id(),
            fields: fields.to_vec(),
            in_batch: false,
        };
        Ok(LateScan(self))
    }
}

/// The one scan of a `LateFilters`, until it ends in any way.
pub(super) struct LateScan<'a>(&'a LateFilters);

impl LateScan<'_> {
    /// Pass on what was told since the last pull.
    pub(super) fn tell(&self, stream: &mut RunStream<'_>) -> PyResult<()> {
        let mut state = self.0.lock();
        for told in std::mem::take(&mut state.told) {
            if !told.tell(stream) {
                if let Some(failure) = stream.failure() {
                    return Err(super::scan_error(failure));
                }
                return Err(told.refusal(state.offered));
            }
            state.offered |= matches!(&told, Told::Offer { keys, nulls }
                if !keys.is_empty() || *nulls > 0);
        }
        Ok(())
    }

    /// Run `on_batch`. Only meanwhile the scan takes calls.
    pub(super) fn during_batch<T>(&self, on_batch: impl FnOnce() -> T) -> T {
        self.set_in_batch(true);
        let result = on_batch();
        self.set_in_batch(false);
        result
    }

    fn set_in_batch(&self, now: bool) {
        if let Phase::Scanning { in_batch, .. } = &mut self.0.lock().phase {
            *in_batch = now;
        }
    }
}

impl Drop for LateScan<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.phase = Phase::Ended;
        state.told = Vec::new();
    }
}

fn integer(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    if value.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err("expected an integer, not a bool"));
    }
    value.extract().map_err(|error: PyErr| {
        if error.is_instance_of::<PyOverflowError>(value.py()) {
            PyValueError::new_err("expected a signed 64-bit integer")
        } else {
            error
        }
    })
}

fn field(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    let id = integer(value)?;
    if id <= 0 || i32::try_from(id).is_err() {
        return Err(PyValueError::new_err(
            "expected a positive Iceberg field ID",
        ));
    }
    Ok(id)
}

/// The keys that are not NULL, and how many are. A `PyArrow` array comes over
/// in one piece.
fn read_keys(keys: &Bound<'_, PyAny>, dates: bool) -> PyResult<(Vec<i64>, usize)> {
    // Python iterates over these as small integers. They are seldom meant so.
    if keys.is_instance_of::<PyBytes>()
        || keys.is_instance_of::<PyByteArray>()
        || keys.is_instance_of::<PyMemoryView>()
        // A buffer of `PyArrow`.
        || keys.hasattr("to_pybytes")?
    {
        return Err(PyTypeError::new_err(
            "expected an array or an iterable of integers, not raw bytes",
        ));
    }
    let keys = if keys.hasattr("combine_chunks")? {
        keys.call_method0("combine_chunks")?
    } else {
        keys.clone()
    };
    if !keys.hasattr("__arrow_c_array__")? {
        let (mut known, mut nulls) = (Vec::new(), 0);
        for key in keys.try_iter()? {
            let key = key?;
            if key.is_none() {
                nulls += 1;
            } else {
                known.push(integer(&key)?);
            }
        }
        return Ok((known, nulls));
    }
    let keys = make_array(ArrayData::from_pyarrow_bound(&keys)?);
    let ty = keys.data_type();
    if !(ty.is_integer() || dates && *ty == DataType::Date32) {
        return Err(PyTypeError::new_err(format!(
            "expected an array of integers, not {ty}"
        )));
    }
    let strict = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let keys = cast_with_options(&keys, &DataType::Int64, &strict)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let known = keys.as_primitive::<Int64Type>().iter().flatten().collect();
    Ok((known, keys.null_count()))
}
