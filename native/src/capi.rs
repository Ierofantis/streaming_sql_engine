//! The file query for programs that are not Python: a plain C interface.
//!
//! Built with `cargo build --release --no-default-features --features capi`,
//! the library carries no Python at all. The engine is the one `FileQuery`
//! uses: the first table is streamed in ranges on several threads, every
//! joined table is found through an index of its key, and finished ranges are
//! handed over in file order.
//!
//! A query is described by one block of bytes (little-endian):
//!
//! ```text
//! u32 tables     then per table: text path, u8 delimiter, i32 key column (-1 for the first)
//!                then per joined table: u32 left table, u32 left column, u8 keep unmatched
//! u32 filters    then per filter: u32 tables in hand, expression
//! u32 outputs    then per output cell: u32 table, u32 column
//!
//! text:       u32 length, UTF-8 bytes
//! expression: u8 kind, then
//!   0 column   u32 table, u32 column        5 and   expression, expression
//!   1 text     text                         6 or    expression, expression
//!   2 whole    text of digits               7 not   expression
//!   3 float    f64                          8 null  u32 table, u32 column
//!   4 compare  u8 (= != < > <= >=), expression, expression
//!   9 in       expression, u32 count, expressions
//!   10 like    u32 table, u32 column, text
//! ```
//!
//! Columns are given by position in the file's header, counted from 0.

use super::*;
use std::sync::atomic::AtomicI32;

/// A running query. Made by `ssq_open`, released by `ssq_close`.
pub struct Query {
    shared: Arc<QueryShared>,
    workers: Vec<JoinHandle<()>>,
    position: usize,
    ranges: usize,
    threads: usize,
    index_bytes: usize,
    /// Set to non-zero by the caller to stop; may be null.
    cancel: *const AtomicI32,
    /// The batch last handed out; its memory is lent to the caller until the next call.
    current: Batch,
}

/// Rows of one range. The pointers are good until the next call on the query.
#[repr(C)]
pub struct SsqBatch {
    pub rows: u64,
    /// Number of cells: rows times the output width.
    pub cells: u64,
    /// The cells' bytes, end to end.
    pub bytes: *const u8,
    pub bytes_len: u64,
    /// Where each cell ends in `bytes`.
    pub ends: *const usize,
    /// Per cell: 0 text, 1 empty (NULL), 2 its table had no match (LEFT JOIN).
    pub kinds: *const u8,
}

/// What `ssq_open` settled on.
#[repr(C)]
pub struct SsqInfo {
    pub threads: u32,
    pub ranges: u64,
    pub index_bytes: u64,
}

struct Spec<'s> {
    bytes: &'s [u8],
    at: usize,
}

impl Spec<'_> {
    fn take(&mut self, count: usize) -> Result<&[u8], String> {
        let end = self.at.checked_add(count).filter(|end| *end <= self.bytes.len());
        let end = end.ok_or_else(|| "The query description is cut short".to_string())?;
        let slice = &self.bytes[self.at..end];
        self.at = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<usize, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }

    fn i32(&mut self) -> Result<i32, String> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn f64(&mut self) -> Result<f64, String> {
        Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn text(&mut self) -> Result<String, String> {
        let length = self.u32()?;
        String::from_utf8(self.take(length)?.to_vec()).map_err(|_| "The query description holds text that is not UTF-8".to_string())
    }

    fn column(&mut self, tables: &[Layout], paths: &[String]) -> Result<(usize, usize), String> {
        let (table, column) = (self.u32()?, self.u32()?);
        let layout = tables.get(table).ok_or_else(|| format!("No table number {table} in this query"))?;
        if column >= layout.columns.len() {
            return Err(format!("{} has no column number {column}", paths[table]));
        }
        Ok((table, column))
    }

    fn expr(&mut self, tables: &[Layout], paths: &[String], depth: usize) -> Result<Expr, String> {
        if depth > 200 {
            return Err("The condition is nested too deeply".to_string());
        }
        let child = |spec: &mut Spec| -> Result<Box<Expr>, String> { Ok(Box::new(spec.expr(tables, paths, depth + 1)?)) };
        Ok(match self.u8()? {
            0 => {
                let (table, column) = self.column(tables, paths)?;
                Expr::Col(table, column)
            }
            1 => Expr::Text(self.text()?.into_bytes()),
            2 => {
                let digits = self.text()?;
                match digits.parse::<i128>() {
                    Ok(value) => Expr::Int(value),
                    Err(_) => Expr::Float(digits.parse::<f64>().map_err(|_| format!("Not a whole number: {digits}"))?),
                }
            }
            3 => Expr::Float(self.f64()?),
            4 => {
                let op = match self.u8()? {
                    0 => CmpOp::Eq,
                    1 => CmpOp::Ne,
                    2 => CmpOp::Lt,
                    3 => CmpOp::Gt,
                    4 => CmpOp::Le,
                    5 => CmpOp::Ge,
                    other => return Err(format!("Unknown comparison: {other}")),
                };
                Expr::Cmp(op, child(self)?, child(self)?)
            }
            5 => Expr::And(child(self)?, child(self)?),
            6 => Expr::Or(child(self)?, child(self)?),
            7 => Expr::Not(child(self)?),
            8 => {
                let (table, column) = self.column(tables, paths)?;
                Expr::IsNull(table, column)
            }
            9 => {
                let needle = child(self)?;
                let count = self.u32()?;
                let mut options = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    options.push(self.expr(tables, paths, depth + 1)?);
                }
                Expr::In(needle, options)
            }
            10 => {
                let (table, column) = self.column(tables, paths)?;
                Expr::Like(table, column, self.text()?.into_bytes())
            }
            other => return Err(format!("Unknown expression: {other}")),
        })
    }
}

fn stopped(cancel: *const AtomicI32) -> bool {
    // SAFETY: the caller keeps the flag alive for as long as the query.
    !cancel.is_null() && unsafe { (*cancel).load(AtomicOrdering::Relaxed) } != 0
}

const CANCELLED: &str = "cancelled";

fn open(spec: &[u8], threads: usize, cancel: *const AtomicI32) -> Result<Query, String> {
    let mut spec = Spec { bytes: spec, at: 0 };
    let count = spec.u32()?;
    if count == 0 {
        return Err("A query needs one table plus one per join".to_string());
    }
    let threads = if threads == 0 { default_threads() } else { threads };

    let mut described = Vec::with_capacity(count);
    for _ in 0..count {
        described.push((spec.text()?, spec.u8()?, spec.i32()?));
    }
    let paths: Vec<String> = described.iter().map(|(path, _, _)| path.clone()).collect();

    let mut layouts = Vec::with_capacity(count);
    let mut indexes = Vec::with_capacity(count);
    for (number, (path, delimiter, key)) in described.iter().enumerate() {
        let mut layout = Layout::open_keyed(path, None, *delimiter, threads)?;
        layout.exact = true;
        let index = if number == 0 {
            None
        } else {
            let key = usize::try_from(*key).ok().filter(|key| *key < layout.columns.len());
            layout.key_index = key.ok_or_else(|| format!("The joined table {path} has no such key column"))?;
            let built = build_index(&layout, threads, |_, _| {
                if stopped(cancel) {
                    Err(Failure::Message(CANCELLED.to_string()))
                } else {
                    Ok(())
                }
            });
            match built {
                Ok(index) => Some(index),
                Err(Failure::Message(message)) => return Err(message),
                #[cfg(feature = "python")]
                Err(Failure::Python(error)) => return Err(error.to_string()),
            }
        };
        layouts.push(layout);
        indexes.push(index);
    }

    let mut steps = Vec::with_capacity(count - 1);
    for number in 0..count - 1 {
        let (left_table, left_column) = spec.column(&layouts, &paths)?;
        if left_table > number {
            return Err("A join key must come from an earlier table".to_string());
        }
        steps.push(JoinStep { left_table, left_column, keep_unmatched: spec.u8()? != 0, merge: false });
    }
    let mut by_depth: Vec<Vec<Expr>> = (0..count).map(|_| Vec::new()).collect();
    for _ in 0..spec.u32()? {
        let depth = spec.u32()?;
        let filter = spec.expr(&layouts, &paths, 0)?;
        by_depth.get_mut(depth).ok_or_else(|| "A filter is placed after the last table".to_string())?.push(filter);
    }
    let mut output = Vec::new();
    for _ in 0..spec.u32()? {
        output.push(spec.column(&layouts, &paths)?);
    }

    let root = &layouts[0];
    let bounds = if root.unsplittable.is_some() { scanned_bounds(root, RANGE_BYTES) } else { chunk_bounds(root, RANGE_BYTES, true) };
    let ranges = bounds.len() - 1;
    let index_bytes = indexes.iter().flatten().map(KeyIndex::bytes).sum();
    let workers = threads.min(ranges).max(1);

    let shared = Arc::new(QueryShared {
        plan: QueryPlan { tables: layouts, paths, indexes, joins: steps, filters: by_depth, output, first_match_only: false, bounds },
        flow: Mutex::new(Flow { finished: BTreeMap::new(), consumed: 0, stop: false }),
        wake: Condvar::new(),
        next: AtomicUsize::new(0),
        window: workers * 2,
    });
    let handles = (0..workers)
        .map(|_| {
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || query_worker(shared))
        })
        .collect();
    Ok(Query { shared, workers: handles, position: 0, ranges, threads: workers, index_bytes, cancel, current: Batch::default() })
}

impl Query {
    fn shutdown(&mut self) {
        self.shared.flow.lock().unwrap().stop = true;
        self.shared.wake.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        self.position = self.ranges;
    }

    /// The next range that has rows; Ok(false) at the end.
    fn next(&mut self) -> Result<bool, String> {
        while self.position < self.ranges {
            if stopped(self.cancel) {
                self.shutdown();
                return Err(CANCELLED.to_string());
            }
            let range = self.position;
            let outcome = {
                let mut flow = self.shared.flow.lock().unwrap();
                loop {
                    if let Some(outcome) = flow.finished.remove(&range) {
                        flow.consumed = range + 1;
                        self.shared.wake.notify_all();
                        break outcome;
                    }
                    if stopped(self.cancel) {
                        break Err(CANCELLED.to_string());
                    }
                    flow = self.shared.wake.wait_timeout(flow, Duration::from_millis(100)).unwrap().0;
                }
            };
            self.position += 1;
            match outcome {
                Err(message) => {
                    self.shutdown();
                    return Err(message);
                }
                Ok(batch) if batch.rows == 0 => continue,
                Ok(batch) => {
                    self.current = batch;
                    return Ok(true);
                }
            }
        }
        self.shutdown();
        Ok(false)
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Copy a message into the caller's buffer, cut to fit, ending in a zero byte.
unsafe fn say(message: &str, error: *mut u8, capacity: usize) {
    if error.is_null() || capacity == 0 {
        return;
    }
    let mut length = message.len().min(capacity - 1);
    while !message.is_char_boundary(length) {
        length -= 1;
    }
    std::ptr::copy_nonoverlapping(message.as_ptr(), error, length);
    *error.add(length) = 0;
}

/// Version of this interface; it changes when the description of a query does.
#[no_mangle]
pub extern "C" fn ssq_version() -> u32 {
    2
}

/// Cores this computer offers.
#[no_mangle]
pub extern "C" fn ssq_cores() -> u32 {
    default_threads() as u32
}

/// Open the files, index the joined ones and start the workers.
/// `threads`: 0 uses every core. `cancel`: null, or a flag the caller sets to stop.
/// Returns null on failure, with the reason in `error`; "cancelled" when stopped.
///
/// # Safety
/// `spec` points to `spec_len` bytes, `error` to `error_capacity` writable bytes,
/// and `cancel`, if not null, stays valid until `ssq_close`.
#[no_mangle]
pub unsafe extern "C" fn ssq_open(
    spec: *const u8,
    spec_len: usize,
    threads: u32,
    cancel: *const i32,
    info: *mut SsqInfo,
    error: *mut u8,
    error_capacity: usize,
) -> *mut Query {
    let bytes = if spec.is_null() { &[][..] } else { std::slice::from_raw_parts(spec, spec_len) };
    let cancel = cancel as *const AtomicI32;
    let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(bytes, threads as usize, cancel)))
        .unwrap_or_else(|_| Err("The native query stopped on an internal error".to_string()));
    match opened {
        Ok(query) => {
            if !info.is_null() {
                *info = SsqInfo { threads: query.threads as u32, ranges: query.ranges as u64, index_bytes: query.index_bytes as u64 };
            }
            Box::into_raw(Box::new(query))
        }
        Err(message) => {
            say(&message, error, error_capacity);
            std::ptr::null_mut()
        }
    }
}

/// The next rows, in the order of the first table.
/// Returns 1 with `batch` filled, 0 at the end, -1 on failure (reason in `error`), -2 when stopped.
///
/// # Safety
/// `query` came from `ssq_open` and is used from one thread at a time.
#[no_mangle]
pub unsafe extern "C" fn ssq_next(query: *mut Query, batch: *mut SsqBatch, error: *mut u8, error_capacity: usize) -> i32 {
    let Some(query) = query.as_mut() else { return 0 };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| query.next()))
        .unwrap_or_else(|_| Err("The native query stopped on an internal error".to_string()));
    match outcome {
        Ok(false) => 0,
        Ok(true) => {
            let current = &query.current;
            if !batch.is_null() {
                *batch = SsqBatch {
                    rows: current.rows as u64,
                    cells: current.kinds.len() as u64,
                    bytes: current.cells.as_ptr(),
                    bytes_len: current.cells.len() as u64,
                    ends: current.ends.as_ptr(),
                    kinds: current.kinds.as_ptr(),
                };
            }
            1
        }
        Err(message) if message == CANCELLED => -2,
        Err(message) => {
            say(&message, error, error_capacity);
            -1
        }
    }
}

/// Stop the workers and release the files.
///
/// # Safety
/// `query` came from `ssq_open` and is not used again.
#[no_mangle]
pub unsafe extern "C" fn ssq_close(query: *mut Query) {
    if !query.is_null() {
        drop(Box::from_raw(query));
    }
}
