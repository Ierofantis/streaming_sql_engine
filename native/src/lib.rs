//! Native join kernels for streaming-sql-engine.
//!
//! `merge_join` joins two delimited files that are both sorted by their key
//! (as text) and writes the result as CSV.
//!
//! One thread: the files are streamed once; memory is one record per file
//! plus the current group of equal keys.
//!
//! Several threads: both files are memory-mapped and cut at the same keys
//! into small ranges. Each range is merged on its own thread into a buffer,
//! and the buffers are written in key order, so the result is byte-for-byte
//! the same as with one thread. A bounded window of ranges is in flight at a
//! time, so memory still does not grow with file size.
//!
//! `index_join` joins two files in any order through an index of one of them.
//!
//! `sort_file` writes a copy of a file ordered by one column, for `merge_join`
//! and the engine's merge join.
//!
//! `FileQuery` runs the scan, filter and join part of a SQL query over
//! delimited files and hands the result rows to Python in batches.
//!
//! Features: `python` (the default) builds the Python module. `capi` adds a
//! plain C interface to the file query, see `capi.rs`; built without `python`
//! the library needs no Python at all.

#![cfg_attr(not(feature = "python"), allow(dead_code, unused_imports))]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Read, Write};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use csv::{ByteRecord, ReaderBuilder, Terminator, WriterBuilder};
use memmap2::Mmap;
#[cfg(feature = "python")]
use pyo3::exceptions::{PyIOError, PyValueError};
#[cfg(feature = "python")]
use pyo3::prelude::*;
#[cfg(feature = "python")]
use pyo3::types::{PyDict, PyList, PyNone, PyString};

#[cfg(feature = "capi")]
mod capi;

const IO_BUFFER: usize = 1 << 20;
const SAMPLE_CELL_CHARS: usize = 160;
const TICK: Duration = Duration::from_millis(200);
/// Input bytes of the larger file per range.
const RANGE_BYTES: usize = 1 << 20;
/// Granularity of the quote-state table used to find record starts.
const QUOTE_BLOCK: usize = 1 << 16;
/// Below this total size the single-thread path is used.
const PARALLEL_MIN_BYTES: u64 = 8 << 20;

type Sample = Vec<(Vec<String>, Vec<usize>)>;
type KeyRange = (Option<Vec<u8>>, Option<Vec<u8>>);

enum Failure {
    Message(String),
    #[cfg(feature = "python")]
    Python(PyErr),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Failure::Message(message)
    }
}

#[cfg(feature = "python")]
impl From<PyErr> for Failure {
    fn from(error: PyErr) -> Self {
        Failure::Python(error)
    }
}

#[cfg(feature = "python")]
impl From<Failure> for PyErr {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Message(message) => PyValueError::new_err(message),
            Failure::Python(error) => error,
        }
    }
}

// ------------------------------------------------------------------ inputs

fn csv_reader<R: Read>(source: R, delimiter: u8, headers: bool, capacity: usize) -> csv::Reader<R> {
    ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(headers)
        .flexible(true)
        .buffer_capacity(capacity)
        .from_reader(source)
}

fn header_columns<R: Read>(reader: &mut csv::Reader<R>, path: &str) -> Result<Vec<String>, String> {
    let header = reader
        .byte_headers()
        .map_err(|e| format!("Cannot read the header of {path}: {e}"))?;
    Ok(header
        .iter()
        .map(|f| {
            String::from_utf8_lossy(f)
                .trim_start_matches('\u{feff}')
                .trim()
                .to_string()
        })
        .collect())
}

fn key_position(columns: &[String], key_name: &str, path: &str) -> Result<usize, String> {
    columns.iter().position(|c| c == key_name).ok_or_else(|| {
        format!(
            "Column '{key_name}' not found in {path}. Available columns: {}",
            columns.join(", ")
        )
    })
}

/// The parser's position between two records. After a record that ends in
/// "\r\n" it rests on the "\n", which it only consumes with the next read;
/// step over it so the offset names the record's first byte.
#[inline]
fn record_start(data: &[u8], position: usize) -> usize {
    if data.get(position) == Some(&b'\n') {
        position + 1
    } else {
        position
    }
}

/// One input, positioned on its current keyed record.
struct Side<'n, R> {
    label: &'static str,
    key_name: &'n str,
    reader: csv::Reader<R>,
    record: ByteRecord,
    key: Vec<u8>,
    first_key: Option<Vec<u8>>,
    key_index: usize,
    has_key: bool,
    rows: u64,
    done: bool,
}

impl<'n, R: Read> Side<'n, R> {
    fn new(reader: csv::Reader<R>, key_index: usize, key_name: &'n str, label: &'static str) -> Self {
        Side {
            label,
            key_name,
            reader,
            record: ByteRecord::new(),
            key: Vec::new(),
            first_key: None,
            key_index,
            has_key: false,
            rows: 0,
            done: false,
        }
    }

    /// Move to the next record that has a key. Records without one are skipped:
    /// a merge join cannot place them.
    fn advance(&mut self) -> Result<(), String> {
        loop {
            match self.reader.read_byte_record(&mut self.record) {
                Ok(true) => {}
                Ok(false) => {
                    self.done = true;
                    return Ok(());
                }
                Err(e) => return Err(format!("{}: {e}", self.label)),
            }
            self.rows += 1;
            let key = self.record.get(self.key_index).unwrap_or(b"").trim_ascii();
            if key.is_empty() {
                continue;
            }
            if self.has_key {
                if key < self.key.as_slice() {
                    return Err(format!(
                        "{} is not sorted by '{}': row {} has '{}' after '{}'. Merge join needs \
                         both files sorted by the key as text. Use the file index join instead.",
                        self.label,
                        self.key_name,
                        self.rows,
                        String::from_utf8_lossy(key),
                        String::from_utf8_lossy(&self.key)
                    ));
                }
            } else {
                self.first_key = Some(key.to_vec());
            }
            self.key.clear();
            self.key.extend_from_slice(key);
            self.has_key = true;
            return Ok(());
        }
    }

    fn bytes(&self) -> u64 {
        self.reader.position().byte()
    }

    fn last_key(&self) -> Option<Vec<u8>> {
        self.has_key.then(|| self.key.clone())
    }
}

// ------------------------------------------------------------------ output

fn parse_number(value: &[u8]) -> Option<f64> {
    std::str::from_utf8(value).ok()?.parse::<f64>().ok()
}

/// Compare two cells: as numbers when both are numeric, as trimmed text otherwise.
fn values_equal(left: &[u8], right: &[u8]) -> bool {
    let (left, right) = (left.trim_ascii(), right.trim_ascii());
    if left == right {
        return true;
    }
    match (parse_number(left), parse_number(right)) {
        (Some(l), Some(r)) => (l - r).abs() <= 1e-9,
        _ => false,
    }
}

fn sample_cell(value: &[u8]) -> String {
    let text = String::from_utf8_lossy(value);
    if text.chars().count() <= SAMPLE_CELL_CHARS {
        text.into_owned()
    } else {
        let mut cut: String = text.chars().take(SAMPLE_CELL_CHARS).collect();
        cut.push('…');
        cut
    }
}

/// What to write: resolved once from the two headers.
struct Plan {
    /// (comes from file A, column index in that file, is that file's key).
    /// Key columns are written trimmed, the way they are compared.
    columns: Vec<(bool, Option<usize>, bool)>,
    /// Pairs of output slots to compare; empty unless the mode is "differ".
    pairs: Vec<(usize, usize)>,
    only_a: bool,
    only_b: bool,
    sample_rows: usize,
}

impl Plan {
    fn new(
        mode: &str,
        columns_a: &[String],
        columns_b: &[String],
        out_columns: &[(String, String)],
        pairs: &[(usize, usize)],
        sample_rows: usize,
        key_a: &str,
        key_b: &str,
    ) -> Result<Plan, String> {
        let (only_a, only_b) = match mode {
            "matches" | "differ" => (false, false),
            "only_a" => (true, false),
            "only_b" => (false, true),
            other => return Err(format!("Unknown comparison: {other}")),
        };
        if mode == "differ" && pairs.is_empty() {
            return Err("The differ mode needs column pairs".to_string());
        }
        let columns: Vec<(bool, Option<usize>, bool)> = out_columns
            .iter()
            .map(|(side, name)| {
                let from_a = side.eq_ignore_ascii_case("a");
                let source = if from_a { columns_a } else { columns_b };
                let is_key = name == if from_a { key_a } else { key_b };
                (from_a, source.iter().position(|c| c == name), is_key)
            })
            .collect();
        if pairs.iter().any(|&(l, r)| l >= columns.len() || r >= columns.len()) {
            return Err("A column pair points outside the output".to_string());
        }
        Ok(Plan {
            columns,
            pairs: if mode == "differ" { pairs.to_vec() } else { Vec::new() },
            only_a,
            only_b,
            sample_rows,
        })
    }
}

/// A CSV sink plus the counters and the row sample shown while running.
struct Output<'p, W: Write> {
    writer: csv::Writer<W>,
    plan: &'p Plan,
    joined: u64,
    out: u64,
    sample: Sample,
}

impl<'p, W: Write> Output<'p, W> {
    fn new(sink: W, plan: &'p Plan) -> Self {
        Output {
            writer: WriterBuilder::new().terminator(Terminator::CRLF).from_writer(sink),
            plan,
            joined: 0,
            out: 0,
            sample: Vec::new(),
        }
    }

    #[inline]
    fn field<'r>(&self, slot: usize, a: &'r ByteRecord, b: &'r ByteRecord) -> &'r [u8] {
        let (from_a, index, is_key) = self.plan.columns[slot];
        let record = if from_a { a } else { b };
        let value = index.and_then(|i| record.get(i)).unwrap_or(b"");
        if is_key {
            value.trim_ascii()
        } else {
            value
        }
    }

    /// Write one joined row. For the one-sided modes pass the same record twice.
    fn row(&mut self, a: &ByteRecord, b: &ByteRecord) -> Result<(), String> {
        self.joined += 1;
        let mut differing: Vec<usize> = Vec::new();
        if !self.plan.pairs.is_empty() {
            for &(left, right) in &self.plan.pairs {
                if !values_equal(self.field(left, a, b), self.field(right, a, b)) {
                    differing.push(left);
                    differing.push(right);
                }
            }
            if differing.is_empty() {
                return Ok(());
            }
        }
        for slot in 0..self.plan.columns.len() {
            let value = self.field(slot, a, b);
            self.writer.write_field(value).map_err(|e| e.to_string())?;
        }
        self.writer
            .write_record(None::<&[u8]>)
            .map_err(|e| e.to_string())?;
        self.out += 1;
        if self.sample.len() < self.plan.sample_rows {
            let values = (0..self.plan.columns.len())
                .map(|slot| sample_cell(self.field(slot, a, b)))
                .collect();
            self.sample.push((values, differing));
        }
        Ok(())
    }
}

// -------------------------------------------------------------- merge loop

/// Merge two sorted inputs into `output`. `tick` runs every so often and may stop the join.
fn merge_loop<RA: Read, RB: Read, W: Write>(
    a: &mut Side<RA>,
    b: &mut Side<RB>,
    output: &mut Output<W>,
    mut tick: impl FnMut(&Side<RA>, &Side<RB>, &mut Output<W>) -> Result<(), Failure>,
) -> Result<(), Failure> {
    let (only_a, only_b) = (output.plan.only_a, output.plan.only_b);
    let mut group: Vec<ByteRecord> = Vec::new();
    let mut group_key: Vec<u8> = Vec::new();
    let mut steps: u32 = 0;

    a.advance()?;
    b.advance()?;

    while !a.done && !b.done {
        match a.key.cmp(&b.key) {
            Ordering::Less => {
                if only_a {
                    output.row(&a.record, &a.record)?;
                }
                a.advance()?;
            }
            Ordering::Greater => {
                if only_b {
                    output.row(&b.record, &b.record)?;
                }
                b.advance()?;
            }
            Ordering::Equal => {
                group_key.clear();
                group_key.extend_from_slice(&a.key);
                if only_a || only_b {
                    while !a.done && a.key == group_key {
                        a.advance()?;
                    }
                    while !b.done && b.key == group_key {
                        b.advance()?;
                    }
                } else {
                    // Hold every B record with this key, then pair each A record with them.
                    let mut held = 0;
                    while !b.done && b.key == group_key {
                        if held == group.len() {
                            group.push(ByteRecord::new());
                        }
                        std::mem::swap(&mut group[held], &mut b.record);
                        held += 1;
                        b.advance()?;
                    }
                    while !a.done && a.key == group_key {
                        for record in &group[..held] {
                            output.row(&a.record, record)?;
                        }
                        a.advance()?;
                    }
                }
            }
        }
        steps = steps.wrapping_add(1);
        if steps & 1023 == 0 {
            tick(a, b, output)?;
        }
    }

    // Whatever is left on one side has no partner on the other.
    if only_a {
        while !a.done {
            output.row(&a.record, &a.record)?;
            a.advance()?;
        }
    }
    if only_b {
        while !b.done {
            output.row(&b.record, &b.record)?;
            b.advance()?;
        }
    }
    Ok(())
}

struct Totals {
    a_rows: u64,
    b_rows: u64,
    joined: u64,
    out: u64,
}

#[cfg(feature = "python")]
struct Job<'j, 'py> {
    path_a: &'j str,
    path_b: &'j str,
    key_a: &'j str,
    key_b: &'j str,
    mode: &'j str,
    out_path: &'j str,
    header: &'j [String],
    out_columns: &'j [(String, String)],
    pairs: &'j [(usize, usize)],
    delimiter_a: u8,
    delimiter_b: u8,
    progress: Option<&'j Bound<'py, PyAny>>,
    sample_rows: usize,
}

#[cfg(feature = "python")]
impl Job<'_, '_> {
    #[allow(clippy::too_many_arguments)]
    fn report(
        &self,
        a_rows: u64,
        a_bytes: u64,
        b_rows: u64,
        b_bytes: u64,
        joined: u64,
        out: u64,
        sample: Sample,
    ) -> Result<(), Failure> {
        if let Some(callback) = self.progress {
            callback.call1((a_rows, a_bytes, b_rows, b_bytes, joined, out, sample))?;
        }
        Ok(())
    }

    fn create_output(&self) -> Result<BufWriter<File>, Failure> {
        let file = File::create(self.out_path).map_err(|e| {
            Failure::Python(PyIOError::new_err(format!("Cannot write {}: {e}", self.out_path)))
        })?;
        Ok(BufWriter::with_capacity(IO_BUFFER, file))
    }
}

// ------------------------------------------------------------- one thread

#[cfg(feature = "python")]
fn run_sequential(job: &Job) -> Result<Totals, Failure> {
    let open = |path: &str, delimiter: u8| -> Result<csv::Reader<File>, String> {
        let file = File::open(path).map_err(|e| format!("Cannot open {path}: {e}"))?;
        Ok(csv_reader(file, delimiter, true, IO_BUFFER))
    };
    let mut reader_a = open(job.path_a, job.delimiter_a)?;
    let mut reader_b = open(job.path_b, job.delimiter_b)?;
    let columns_a = header_columns(&mut reader_a, job.path_a)?;
    let columns_b = header_columns(&mut reader_b, job.path_b)?;
    let key_index_a = key_position(&columns_a, job.key_a, job.path_a)?;
    let key_index_b = key_position(&columns_b, job.key_b, job.path_b)?;
    let plan = Plan::new(job.mode, &columns_a, &columns_b, job.out_columns, job.pairs, job.sample_rows,
                         job.key_a, job.key_b)?;

    let mut a = Side::new(reader_a, key_index_a, job.key_a, "File A");
    let mut b = Side::new(reader_b, key_index_b, job.key_b, "File B");
    let mut output = Output::new(job.create_output()?, &plan);
    output
        .writer
        .write_record(job.header)
        .map_err(|e| e.to_string())?;

    let mut last_report = Instant::now();
    merge_loop(&mut a, &mut b, &mut output, |a, b, output| {
        if last_report.elapsed() >= TICK {
            let sample = std::mem::take(&mut output.sample);
            job.report(a.rows, a.bytes(), b.rows, b.bytes(), output.joined, output.out, sample)?;
            last_report = Instant::now();
        }
        Ok(())
    })?;

    output.writer.flush().map_err(|e| e.to_string())?;
    let sample = std::mem::take(&mut output.sample);
    job.report(a.rows, a.bytes(), b.rows, b.bytes(), output.joined, output.out, sample)?;
    Ok(Totals { a_rows: a.rows, b_rows: b.rows, joined: output.joined, out: output.out })
}

// --------------------------------------------------------- several threads

/// A memory-mapped input with what is needed to find record starts in it.
struct Layout {
    data: Mmap,
    columns: Vec<String>,
    key_index: usize,
    delimiter: u8,
    /// Offset of the first data record.
    data_start: usize,
    has_quotes: bool,
    /// Whether each QUOTE_BLOCK (counted from data_start) begins inside a quoted field.
    inside: Vec<bool>,
    /// Why record starts cannot be found from an arbitrary offset, if they cannot.
    /// Such a file is still read correctly front to back.
    unsplittable: Option<String>,
    /// Compare keys byte for byte instead of trimmed. Set for SQL queries,
    /// where a join matches exactly what the engine's Python join matches.
    exact: bool,
}

impl Layout {
    /// Map the file and check that record starts can be found from any offset.
    /// Err carries the reason the parallel path cannot be used.
    fn open(path: &str, key_name: &str, delimiter: u8, threads: usize) -> Result<Layout, String> {
        Layout::open_keyed(path, Some(key_name), delimiter, threads)
    }

    /// As `open`; a file that is only streamed needs no key column.
    fn open_keyed(path: &str, key_name: Option<&str>, delimiter: u8, threads: usize) -> Result<Layout, String> {
        let file = File::open(path).map_err(|e| format!("Cannot open {path}: {e}"))?;
        // SAFETY: the file is opened read-only and only read through the map.
        let data = unsafe { Mmap::map(&file) }.map_err(|e| format!("Cannot map {path}: {e}"))?;
        let (columns, data_start) = {
            let mut reader = csv_reader(&data[..], delimiter, true, 1 << 16);
            let columns = header_columns(&mut reader, path)?;
            (columns, reader.position().byte() as usize)
        };
        let key_index = match key_name {
            Some(name) => key_position(&columns, name, path)?,
            None => 0,
        };

        let mut layout = Layout {
            data,
            columns,
            key_index,
            delimiter,
            data_start,
            has_quotes: false,
            inside: Vec::new(),
            unsplittable: None,
            exact: false,
        };
        layout.scan_quotes(threads)?;
        Ok(layout)
    }

    /// Per block: does it flip the quote state, and is every quote in it placed
    /// as standard CSV places them, assuming the block starts outside / inside
    /// a quoted field. Resolved front to back, this proves that quote parity
    /// equals the parser's state, so record starts can be found without
    /// parsing from the top.
    fn scan_quotes(&mut self, threads: usize) -> Result<(), String> {
        let data = &self.data[..];
        let (start, end, delimiter) = (self.data_start, data.len(), self.delimiter);
        let blocks = (end - start).div_ceil(QUOTE_BLOCK);
        let per_thread = blocks.div_ceil(threads.max(1)).max(1);

        // (has quotes, flips the state, valid if entered outside, valid if entered inside)
        let scan = |range: Range<usize>| -> Vec<(bool, bool, bool, bool)> {
            range
                .map(|block| {
                    let from = start + block * QUOTE_BLOCK;
                    let to = (from + QUOTE_BLOCK).min(end);
                    let (mut any, mut flips, mut ok_outside, mut ok_inside) = (false, false, true, true);
                    for hit in memchr::memchr_iter(b'"', &data[from..to]) {
                        any = true;
                        let at = from + hit;
                        let previous = if at == start { b'\n' } else { data[at - 1] };
                        let opens = previous == delimiter || previous == b'\n' || previous == b'"';
                        let closes = match data.get(at + 1) {
                            None => true,
                            Some(&next) => {
                                next == delimiter || next == b'\n' || next == b'\r' || next == b'"'
                            }
                        };
                        // `flips` is the state relative to the block's start.
                        if flips {
                            ok_outside &= closes;
                            ok_inside &= opens;
                        } else {
                            ok_outside &= opens;
                            ok_inside &= closes;
                        }
                        flips = !flips;
                    }
                    (any, flips, ok_outside, ok_inside)
                })
                .collect()
        };

        let results: Vec<(bool, bool, bool, bool)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..blocks)
                .step_by(per_thread)
                .map(|first| {
                    let scan = &scan;
                    scope.spawn(move || scan(first..(first + per_thread).min(blocks)))
                })
                .collect();
            handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
        });

        let mut state = false;
        let mut has_quotes = false;
        let mut inside = Vec::with_capacity(blocks);
        let mut problem = None;
        for &(any, flips, ok_outside, ok_inside) in &results {
            inside.push(state);
            if !(if state { ok_inside } else { ok_outside }) {
                problem = Some("quotes are not placed as standard CSV places them");
            }
            has_quotes |= any;
            state ^= flips;
        }
        if state && problem.is_none() {
            problem = Some("a quoted field is not closed");
        }
        self.has_quotes = has_quotes;
        self.inside = inside;
        self.unsplittable = problem.map(str::to_string);
        Ok(())
    }

    /// The key of a record of this file, as it is compared.
    #[inline]
    fn key_of<'r>(&self, record: &'r ByteRecord) -> &'r [u8] {
        let value = record.get(self.key_index).unwrap_or(b"");
        if self.exact {
            value
        } else {
            value.trim_ascii()
        }
    }

    /// The first record start at or after `offset`.
    fn align(&self, offset: usize) -> usize {
        let data = &self.data[..];
        if offset <= self.data_start {
            return self.data_start;
        }
        if offset >= data.len() {
            return data.len();
        }
        let from = offset - 1; // a newline here ends the previous record
        if !self.has_quotes {
            return match memchr::memchr(b'\n', &data[from..]) {
                Some(hit) => from + hit + 1,
                None => data.len(),
            };
        }
        let block = (from - self.data_start) / QUOTE_BLOCK;
        let mut inside = self.inside[block];
        let mut at = self.data_start + block * QUOTE_BLOCK;
        while let Some(hit) = memchr::memchr2(b'"', b'\n', &data[at..]) {
            let found = at + hit;
            if data[found] == b'"' {
                inside = !inside;
            } else if !inside && found >= from {
                return found + 1;
            }
            at = found + 1;
        }
        data.len()
    }

    /// Start offset and key of the first keyed record at or after the record start `offset`,
    /// skipping keys below `at_least` when that is given.
    fn seek_key(&self, offset: usize, at_least: Option<&[u8]>) -> Option<(usize, Vec<u8>)> {
        let mut reader = csv_reader(&self.data[offset..], self.delimiter, false, 1 << 14);
        let mut record = ByteRecord::new();
        loop {
            let start = record_start(&self.data, offset + reader.position().byte() as usize);
            match reader.read_byte_record(&mut record) {
                Ok(true) => {}
                _ => return None,
            }
            let key = self.key_of(&record);
            if key.is_empty() {
                continue;
            }
            match at_least {
                Some(bound) if key < bound => continue,
                _ => return Some((start, key.to_vec())),
            }
        }
    }

    /// Offset of the first keyed record whose key is not below `key`, searching from `from`.
    fn lower_bound(&self, key: &[u8], from: usize) -> usize {
        let end = self.data.len();
        let (mut low, mut high) = (from, end);
        while high - low > QUOTE_BLOCK {
            let start = self.align(low + (high - low) / 2);
            if start >= high {
                break;
            }
            match self.seek_key(start, None) {
                Some((at, found)) if found.as_slice() < key => low = at,
                _ => high = start,
            }
        }
        match self.seek_key(low, Some(key)) {
            Some((at, _)) => at,
            None => end,
        }
    }
}

/// What one range produced.
struct Part {
    bytes: Vec<u8>,
    totals: Totals,
    sample: Sample,
    a_keys: KeyRange,
    b_keys: KeyRange,
    error: Option<String>,
}

fn run_part(
    plan: &Plan,
    a: &Layout,
    b: &Layout,
    key_a: &str,
    key_b: &str,
    range_a: Range<usize>,
    range_b: Range<usize>,
) -> Part {
    let mut side_a = Side::new(
        csv_reader(&a.data[range_a], a.delimiter, false, 1 << 16),
        a.key_index,
        key_a,
        "File A",
    );
    let mut side_b = Side::new(
        csv_reader(&b.data[range_b], b.delimiter, false, 1 << 16),
        b.key_index,
        key_b,
        "File B",
    );
    let mut output = Output::new(Vec::with_capacity(RANGE_BYTES), plan);

    let outcome = (|| -> Result<(), Failure> {
        merge_loop(&mut side_a, &mut side_b, &mut output, |_, _, _| Ok(()))?;
        // Read both ranges to their end so every record is counted and checked for order.
        while !side_a.done {
            side_a.advance()?;
        }
        while !side_b.done {
            side_b.advance()?;
        }
        output.writer.flush().map_err(|e| e.to_string())?;
        Ok(())
    })();

    let error = match outcome {
        Ok(()) => None,
        Err(Failure::Message(message)) => Some(message),
        #[cfg(feature = "python")]
        Err(Failure::Python(error)) => Some(error.to_string()),
    };
    let totals = Totals {
        a_rows: side_a.rows,
        b_rows: side_b.rows,
        joined: output.joined,
        out: output.out,
    };
    let sample = std::mem::take(&mut output.sample);
    Part {
        bytes: output.writer.into_inner().unwrap_or_default(),
        totals,
        sample,
        a_keys: (side_a.first_key.take(), side_a.last_key()),
        b_keys: (side_b.first_key.take(), side_b.last_key()),
        error,
    }
}

enum Parallel {
    /// The parallel path does not apply or could not vouch for its result;
    /// the single-thread path decides (and words any error).
    Fallback(String),
    Fail(Failure),
}

impl<T: Into<Failure>> From<T> for Parallel {
    fn from(failure: T) -> Self {
        Parallel::Fail(failure.into())
    }
}

struct Shared {
    finished: BTreeMap<usize, Part>,
    written: usize,
    stop: bool,
}

/// Keys must not go down from one range to the next either.
fn in_order(last: &mut Option<Vec<u8>>, keys: KeyRange) -> bool {
    let ok = match (&*last, &keys.0) {
        (Some(previous), Some(first)) => previous <= first,
        _ => true,
    };
    if keys.1.is_some() {
        *last = keys.1;
    }
    ok
}

#[cfg(feature = "python")]
fn run_parallel(job: &Job, threads: usize) -> Result<Totals, Parallel> {
    let a = Layout::open(job.path_a, job.key_a, job.delimiter_a, threads).map_err(Parallel::Fallback)?;
    let b = Layout::open(job.path_b, job.key_b, job.delimiter_b, threads).map_err(Parallel::Fallback)?;
    if let Some(reason) = a.unsplittable.clone().or_else(|| b.unsplittable.clone()) {
        return Err(Parallel::Fallback(reason));
    }
    let plan = Plan::new(job.mode, &a.columns, &b.columns, job.out_columns, job.pairs, job.sample_rows,
                         job.key_a, job.key_b)?;
    let (key_a, key_b) = (job.key_a, job.key_b);

    // Cut points: keys taken at even steps through the larger file.
    let larger = if a.data.len() >= b.data.len() { &a } else { &b };
    let mut pivots: Vec<Vec<u8>> = Vec::new();
    let mut at = larger.data_start + RANGE_BYTES;
    while at < larger.data.len() {
        if let Some((_, key)) = larger.seek_key(larger.align(at), None) {
            if pivots.last().is_none_or(|last| *last < key) {
                pivots.push(key);
            }
        }
        at += RANGE_BYTES;
    }
    let bounds = |layout: &Layout| -> Vec<usize> {
        let mut offsets = vec![layout.data_start];
        for pivot in &pivots {
            let previous = *offsets.last().unwrap();
            offsets.push(layout.lower_bound(pivot, previous).max(previous));
        }
        offsets.push(layout.data.len());
        offsets
    };
    let (bounds_a, bounds_b) = (bounds(&a), bounds(&b));
    let ranges = pivots.len() + 1;
    let window = threads * 2;

    let mut sink = job.create_output()?;
    {
        let mut header = WriterBuilder::new().terminator(Terminator::CRLF).from_writer(Vec::new());
        header.write_record(job.header).map_err(|e| e.to_string())?;
        let bytes = header.into_inner().map_err(|e| e.to_string())?;
        sink.write_all(&bytes).map_err(|e| e.to_string())?;
    }

    let shared = Mutex::new(Shared { finished: BTreeMap::new(), written: 0, stop: false });
    let wake = Condvar::new();
    let next = AtomicUsize::new(0);

    // Workers never touch Python; the progress callback stays on this thread.
    let worker = || loop {
        let index = next.fetch_add(1, AtomicOrdering::Relaxed);
        if index >= ranges {
            break;
        }
        {
            // Do not run far ahead of the writer: finished ranges wait in memory.
            let mut guard = shared.lock().unwrap();
            while !guard.stop && index >= guard.written + window {
                guard = wake.wait(guard).unwrap();
            }
            if guard.stop {
                break;
            }
        }
        let part = run_part(
            &plan,
            &a,
            &b,
            key_a,
            key_b,
            bounds_a[index]..bounds_a[index + 1],
            bounds_b[index]..bounds_b[index + 1],
        );
        shared.lock().unwrap().finished.insert(index, part);
        wake.notify_all();
    };

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(&worker);
        }

        let mut write_all = || -> Result<Totals, Parallel> {
            let mut totals = Totals { a_rows: 0, b_rows: 0, joined: 0, out: 0 };
            let (mut last_a, mut last_b) = (None, None);
            let mut sample: Sample = Vec::new();
            let mut last_report = Instant::now();
            for index in 0..ranges {
                let part = {
                    let mut guard = shared.lock().unwrap();
                    loop {
                        if let Some(part) = guard.finished.remove(&index) {
                            break part;
                        }
                        guard = wake.wait(guard).unwrap();
                    }
                };
                if let Some(message) = part.error {
                    return Err(Parallel::Fallback(message));
                }
                if !in_order(&mut last_a, part.a_keys) || !in_order(&mut last_b, part.b_keys) {
                    return Err(Parallel::Fallback("keys go down between ranges".to_string()));
                }
                sink.write_all(&part.bytes).map_err(|e| e.to_string())?;
                totals.a_rows += part.totals.a_rows;
                totals.b_rows += part.totals.b_rows;
                totals.joined += part.totals.joined;
                totals.out += part.totals.out;
                if sample.len() < job.sample_rows {
                    let room = job.sample_rows - sample.len();
                    sample.extend(part.sample.into_iter().take(room));
                }
                shared.lock().unwrap().written = index + 1;
                wake.notify_all();

                let last = index + 1 == ranges;
                if last {
                    sink.flush().map_err(|e| e.to_string())?;
                }
                if last || last_report.elapsed() >= TICK {
                    job.report(
                        totals.a_rows,
                        bounds_a[index + 1] as u64,
                        totals.b_rows,
                        bounds_b[index + 1] as u64,
                        totals.joined,
                        totals.out,
                        std::mem::take(&mut sample),
                    )?;
                    last_report = Instant::now();
                }
            }
            Ok(totals)
        };

        let outcome = write_all();
        shared.lock().unwrap().stop = true;
        wake.notify_all();
        outcome
    })
}

// ------------------------------------------------------- file index join
//
// For files in any order. One file (the build side) is indexed: a flat table
// of 8-byte slots, each holding the byte offset of a record and a few bits of
// its key's hash, about 10 bytes per row. The other file (the probe side) is
// streamed; each of its keys is looked up, candidate records are read back
// from the mapped file and their real key is compared. Output keeps the probe
// file's order, with several matches in the build file's order.

const TAG_BITS: u32 = 24;
const TAG_MASK: u64 = (1 << TAG_BITS) - 1;
/// Offsets are stored plus one in the remaining 40 bits; zero marks a free slot.
const MAX_INDEXED_BYTES: usize = (1 << (64 - TAG_BITS)) - 2;
/// Bytes of the build file handed to a thread at a time while indexing.
const INDEX_CHUNK_BYTES: usize = 4 << 20;

fn hash_key(key: &[u8]) -> u64 {
    // FNV-1a, then a finishing mix so that both ends of the word are usable.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash >> 32;
    hash = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    hash ^ (hash >> 29)
}

/// Open-addressing table filled by several threads at once.
struct KeyIndex {
    slots: Vec<std::sync::atomic::AtomicU64>,
    rows: std::sync::atomic::AtomicU64,
}

impl KeyIndex {
    fn new(most_rows: usize) -> Self {
        let capacity = most_rows + most_rows / 4 + 16;
        KeyIndex {
            slots: (0..capacity).map(|_| std::sync::atomic::AtomicU64::new(0)).collect(),
            rows: std::sync::atomic::AtomicU64::new(0),
        }
    }

    #[inline]
    fn home(&self, hash: u64) -> usize {
        (((hash >> 32) * self.slots.len() as u64) >> 32) as usize
    }

    fn insert(&self, hash: u64, offset: usize) {
        let value = ((offset as u64 + 1) << TAG_BITS) | (hash & TAG_MASK);
        let mut at = self.home(hash);
        loop {
            let slot = &self.slots[at];
            if slot.load(AtomicOrdering::Relaxed) == 0
                && slot
                    .compare_exchange(0, value, AtomicOrdering::Relaxed, AtomicOrdering::Relaxed)
                    .is_ok()
            {
                return;
            }
            at += 1;
            if at == self.slots.len() {
                at = 0;
            }
        }
    }

    /// Offsets of records whose key may equal the hashed one, in file order.
    fn candidates(&self, hash: u64, found: &mut Vec<usize>) {
        found.clear();
        let tag = hash & TAG_MASK;
        let mut at = self.home(hash);
        loop {
            let value = self.slots[at].load(AtomicOrdering::Relaxed);
            if value == 0 {
                break;
            }
            if value & TAG_MASK == tag {
                found.push((value >> TAG_BITS) as usize - 1);
            }
            at += 1;
            if at == self.slots.len() {
                at = 0;
            }
        }
        if found.len() > 1 {
            found.sort_unstable();
        }
    }

    fn bytes(&self) -> usize {
        self.slots.len() * 8
    }
}

/// Record-aligned cut points through a file's data, about `step` bytes apart.
fn chunk_bounds(layout: &Layout, step: usize, split: bool) -> Vec<usize> {
    let end = layout.data.len();
    let mut bounds = vec![layout.data_start];
    if split && layout.unsplittable.is_none() {
        let mut at = layout.data_start + step;
        while at < end {
            let start = layout.align(at);
            if start >= end {
                break;
            }
            if start > *bounds.last().unwrap() {
                bounds.push(start);
            }
            at = start.max(at) + step;
        }
    }
    bounds.push(end);
    bounds
}

/// Index every keyed record of `layout`. `report(rows, bytes)` runs on this thread.
fn build_index(
    layout: &Layout,
    threads: usize,
    mut report: impl FnMut(u64, u64) -> Result<(), Failure>,
) -> Result<KeyIndex, Failure> {
    let data = &layout.data[..];
    if data.len() > MAX_INDEXED_BYTES {
        return Err(Failure::Message(
            "The file to index is larger than this index can address (1 TB)".to_string(),
        ));
    }
    // Every record ends with a newline (the last one may not), so this bounds the row count.
    let most_rows = memchr::memchr_iter(b'\n', &data[layout.data_start..]).count() + 1;
    let index = KeyIndex::new(most_rows);
    let bounds = chunk_bounds(layout, INDEX_CHUNK_BYTES, threads > 1);
    let chunks = bounds.len() - 1;
    let next = AtomicUsize::new(0);
    let done_bytes = std::sync::atomic::AtomicU64::new(layout.data_start as u64);

    let worker = || {
        let mut record = ByteRecord::new();
        loop {
            let chunk = next.fetch_add(1, AtomicOrdering::Relaxed);
            if chunk >= chunks {
                break;
            }
            let (from, to) = (bounds[chunk], bounds[chunk + 1]);
            let mut reader = csv_reader(&data[from..to], layout.delimiter, false, 1 << 16);
            let (mut rows, mut reported) = (0u64, 0u64);
            loop {
                let position = reader.position().byte();
                match reader.read_byte_record(&mut record) {
                    Ok(true) => {}
                    _ => break,
                }
                let key = layout.key_of(&record);
                if key.is_empty() {
                    continue;
                }
                index.insert(hash_key(key), record_start(data, from + position as usize));
                rows += 1;
                if rows & 8191 == 0 {
                    index.rows.fetch_add(8192, AtomicOrdering::Relaxed);
                    done_bytes.fetch_add(position - reported, AtomicOrdering::Relaxed);
                    reported = position;
                }
            }
            index.rows.fetch_add(rows & 8191, AtomicOrdering::Relaxed);
            done_bytes.fetch_add((to - from) as u64 - reported, AtomicOrdering::Relaxed);
        }
    };

    std::thread::scope(|scope| -> Result<(), Failure> {
        let handles: Vec<_> = (0..threads.max(1)).map(|_| scope.spawn(&worker)).collect();
        let mut last_report = Instant::now();
        while !handles.iter().all(|h| h.is_finished()) {
            std::thread::sleep(Duration::from_millis(10));
            if last_report.elapsed() >= TICK {
                report(
                    index.rows.load(AtomicOrdering::Relaxed),
                    done_bytes.load(AtomicOrdering::Relaxed),
                )?;
                last_report = Instant::now();
            }
        }
        Ok(())
    })?;
    report(index.rows.load(AtomicOrdering::Relaxed), data.len() as u64)?;
    Ok(index)
}

/// Reads records of the indexed file back by offset. One per thread.
struct Lookup<'x> {
    layout: &'x Layout,
    index: Option<&'x KeyIndex>,
    core: csv_core::Reader,
    fields: Vec<u8>,
    ends: Vec<usize>,
    found: Vec<usize>,
    record: ByteRecord,
}

impl<'x> Lookup<'x> {
    fn new(layout: &'x Layout, index: Option<&'x KeyIndex>) -> Self {
        Lookup {
            layout,
            index,
            core: csv_core::ReaderBuilder::new().delimiter(layout.delimiter).build(),
            fields: vec![0; 4096],
            ends: vec![0; 64],
            found: Vec::new(),
            record: ByteRecord::new(),
        }
    }

    /// Load the record that starts at `offset` into `self.record`.
    fn read_at(&mut self, offset: usize) -> bool {
        self.read_record(offset).is_some()
    }

    /// As `read_at`; returns where the record after it starts, or None at the end of the file.
    fn read_record(&mut self, offset: usize) -> Option<usize> {
        let all = &self.layout.data[..];
        if offset >= all.len() {
            return None;
        }
        let data = &all[offset..];
        let (line, after) = match memchr::memchr(b'\n', data) {
            Some(end) => (&data[..end], offset + end + 1),
            None => (data, all.len()),
        };
        self.record.clear();
        if !self.layout.has_quotes || memchr::memchr(b'"', line).is_none() {
            // No quoting on this line: fields are the bytes between delimiters.
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let mut start = 0;
            for hit in memchr::memchr_iter(self.layout.delimiter, line) {
                self.record.push_field(&line[start..hit]);
                start = hit + 1;
            }
            self.record.push_field(&line[start..]);
            return Some(after);
        }

        // Quoted: the record may run past the line, so parse from here.
        use csv_core::ReadRecordResult as Step;
        self.core.reset();
        let (mut input, mut used, mut count, mut consumed) = (data, 0, 0, 0);
        loop {
            let (step, read, wrote, ended) =
                self.core
                    .read_record(input, &mut self.fields[used..], &mut self.ends[count..]);
            input = &input[read..];
            consumed += read;
            used += wrote;
            count += ended;
            match step {
                Step::InputEmpty => {}
                Step::OutputFull => {
                    let grown = self.fields.len() * 2;
                    self.fields.resize(grown, 0);
                }
                Step::OutputEndsFull => {
                    let grown = self.ends.len() * 2;
                    self.ends.resize(grown, 0);
                }
                Step::Record => break,
                Step::End => return None,
            }
        }
        let mut start = 0;
        for &end in &self.ends[..count] {
            self.record.push_field(&self.fields[start..end]);
            start = end;
        }
        Some(record_start(all, offset + consumed))
    }

    fn key(&self) -> &[u8] {
        self.layout.key_of(&self.record)
    }
}

/// Stream one stretch of the probe file against the index.
/// `tick(rows, bytes, output)` runs every so often. Returns the rows read.
fn probe_range<W: Write>(
    probe: &Layout,
    range: Range<usize>,
    lookup: &mut Lookup,
    output: &mut Output<W>,
    mut tick: impl FnMut(u64, u64, &mut Output<W>) -> Result<(), Failure>,
) -> Result<u64, Failure> {
    let unmatched_only = output.plan.only_a || output.plan.only_b;
    let from = range.start;
    let mut reader = csv_reader(&probe.data[range], probe.delimiter, false, 1 << 16);
    let mut record = ByteRecord::new();
    let mut found: Vec<usize> = std::mem::take(&mut lookup.found);
    let mut rows = 0u64;

    loop {
        match reader.read_byte_record(&mut record) {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => return Err(Failure::Message(e.to_string())),
        }
        rows += 1;
        let key = record.get(probe.key_index).unwrap_or(b"").trim_ascii();
        if key.is_empty() {
            // No key, so no partner: it counts as unmatched.
            if unmatched_only {
                output.row(&record, &record)?;
            }
        } else {
            lookup.index.expect("an index join has an index").candidates(hash_key(key), &mut found);
            if unmatched_only {
                let mut matched = false;
                for &offset in &found {
                    if lookup.read_at(offset) && lookup.key() == key {
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    output.row(&record, &record)?;
                }
            } else {
                for &offset in &found {
                    // A slot only says the hash matched; compare the real key.
                    if lookup.read_at(offset) && lookup.key() == key {
                        output.row(&record, &lookup.record)?;
                    }
                }
            }
        }
        if rows & 1023 == 0 {
            tick(rows, from as u64 + reader.position().byte(), output)?;
        }
    }
    lookup.found = found;
    Ok(rows)
}

/// Run `work` for every index on `threads` threads and hand the results to
/// `consume` on this thread in index order. Workers stay at most a small
/// window ahead of the consumer, so finished results do not pile up.
fn run_ordered<P: Send>(
    count: usize,
    threads: usize,
    work: impl Fn(usize) -> P + Sync,
    mut consume: impl FnMut(usize, P) -> Result<(), Failure>,
) -> Result<(), Failure> {
    struct Queue<P> {
        finished: BTreeMap<usize, P>,
        consumed: usize,
        stop: bool,
    }
    let window = threads * 2;
    let queue = Mutex::new(Queue { finished: BTreeMap::new(), consumed: 0, stop: false });
    let wake = Condvar::new();
    let next = AtomicUsize::new(0);

    let worker = || loop {
        let index = next.fetch_add(1, AtomicOrdering::Relaxed);
        if index >= count {
            break;
        }
        {
            let mut guard = queue.lock().unwrap();
            while !guard.stop && index >= guard.consumed + window {
                guard = wake.wait(guard).unwrap();
            }
            if guard.stop {
                break;
            }
        }
        let part = work(index);
        queue.lock().unwrap().finished.insert(index, part);
        wake.notify_all();
    };

    std::thread::scope(|scope| {
        for _ in 0..threads.max(1) {
            scope.spawn(&worker);
        }
        let mut drain = || -> Result<(), Failure> {
            for index in 0..count {
                let part = {
                    let mut guard = queue.lock().unwrap();
                    loop {
                        if let Some(part) = guard.finished.remove(&index) {
                            break part;
                        }
                        guard = wake.wait(guard).unwrap();
                    }
                };
                consume(index, part)?;
                queue.lock().unwrap().consumed = index + 1;
                wake.notify_all();
            }
            Ok(())
        };
        let outcome = drain();
        queue.lock().unwrap().stop = true;
        wake.notify_all();
        outcome
    })
}

struct IndexTotals {
    probe_rows: u64,
    build_rows: u64,
    joined: u64,
    out: u64,
    index_bytes: usize,
}

#[cfg(feature = "python")]
fn run_index_join(job: &Job, threads: usize) -> Result<IndexTotals, Failure> {
    let a = Layout::open(job.path_a, job.key_a, job.delimiter_a, threads)?;
    let b = Layout::open(job.path_b, job.key_b, job.delimiter_b, threads)?;
    let plan = Plan::new(job.mode, &a.columns, &b.columns, job.out_columns, job.pairs, job.sample_rows,
                         job.key_a, job.key_b)?;
    // "Only in B" streams B against an index of A; everything else streams A against B.
    let (probe, build) = if plan.only_b { (&b, &a) } else { (&a, &b) };

    let phase = |name: &str, build_rows: u64, build_bytes: u64, probe_rows: u64, probe_bytes: u64,
                 joined: u64, out: u64, sample: Sample|
     -> Result<(), Failure> {
        if let Some(callback) = job.progress {
            callback.call1((name, build_rows, build_bytes, probe_rows, probe_bytes, joined, out, sample))?;
        }
        Ok(())
    };

    let index = build_index(build, threads, |rows, bytes| {
        phase("indexing", rows, bytes, 0, 0, 0, 0, Vec::new())
    })?;
    let build_rows = index.rows.load(AtomicOrdering::Relaxed);
    let build_bytes = build.data.len() as u64;

    let mut sink = job.create_output()?;
    let mut totals = IndexTotals { probe_rows: 0, build_rows, joined: 0, out: 0, index_bytes: index.bytes() };

    if let Some(_reason) = &probe.unsplittable {
        // Cannot be cut into ranges: stream it front to back on this thread.
        let mut output = Output::new(sink, &plan);
        output.writer.write_record(job.header).map_err(|e| e.to_string())?;
        let mut lookup = Lookup::new(build, Some(&index));
        let mut last_report = Instant::now();
        let range = probe.data_start..probe.data.len();
        totals.probe_rows = probe_range(probe, range, &mut lookup, &mut output, |rows, bytes, output| {
            if last_report.elapsed() >= TICK {
                let sample = std::mem::take(&mut output.sample);
                phase("joining", build_rows, build_bytes, rows, bytes, output.joined, output.out, sample)?;
                last_report = Instant::now();
            }
            Ok(())
        })?;
        output.writer.flush().map_err(|e| e.to_string())?;
        totals.joined = output.joined;
        totals.out = output.out;
        let sample = std::mem::take(&mut output.sample);
        phase("joining", build_rows, build_bytes, totals.probe_rows, probe.data.len() as u64,
              totals.joined, totals.out, sample)?;
        return Ok(totals);
    }

    {
        let mut header = WriterBuilder::new().terminator(Terminator::CRLF).from_writer(Vec::new());
        header.write_record(job.header).map_err(|e| e.to_string())?;
        let bytes = header.into_inner().map_err(|e| e.to_string())?;
        sink.write_all(&bytes).map_err(|e| e.to_string())?;
    }
    let bounds = chunk_bounds(probe, RANGE_BYTES, true);
    let ranges = bounds.len() - 1;
    let mut sample: Sample = Vec::new();
    let mut last_report = Instant::now();

    run_ordered(
        ranges,
        threads,
        |range| {
            let mut lookup = Lookup::new(build, Some(&index));
            let mut output = Output::new(Vec::with_capacity(RANGE_BYTES), &plan);
            let outcome = probe_range(probe, bounds[range]..bounds[range + 1], &mut lookup, &mut output,
                                      |_, _, _| Ok(()))
                .and_then(|rows| {
                    output.writer.flush().map_err(|e| e.to_string())?;
                    Ok(rows)
                });
            let (rows, error) = match outcome {
                Ok(rows) => (rows, None),
                Err(Failure::Message(message)) => (0, Some(message)),
                Err(Failure::Python(error)) => (0, Some(error.to_string())),
            };
            let (joined, out) = (output.joined, output.out);
            let rows_sample = std::mem::take(&mut output.sample);
            Part {
                bytes: output.writer.into_inner().unwrap_or_default(),
                totals: Totals { a_rows: rows, b_rows: 0, joined, out },
                sample: rows_sample,
                a_keys: (None, None),
                b_keys: (None, None),
                error,
            }
        },
        |range, part| {
            if let Some(message) = part.error {
                return Err(Failure::Message(message));
            }
            sink.write_all(&part.bytes).map_err(|e| e.to_string())?;
            totals.probe_rows += part.totals.a_rows;
            totals.joined += part.totals.joined;
            totals.out += part.totals.out;
            if sample.len() < job.sample_rows {
                let room = job.sample_rows - sample.len();
                sample.extend(part.sample.into_iter().take(room));
            }
            let last = range + 1 == ranges;
            if last {
                sink.flush().map_err(|e| e.to_string())?;
            }
            if last || last_report.elapsed() >= TICK {
                phase("joining", build_rows, build_bytes, totals.probe_rows, bounds[range + 1] as u64,
                      totals.joined, totals.out, std::mem::take(&mut sample))?;
                last_report = Instant::now();
            }
            Ok(())
        },
    )?;
    Ok(totals)
}

// -------------------------------------------------------------- file query
//
// The scan, filter and join part of a SQL query, for tables that are
// delimited files. The first table is streamed in ranges on several threads;
// every joined table is indexed by its key. A row of the first table walks
// the joins one after the other, and each filter runs as soon as the tables
// it mentions are in hand. Finished ranges are handed to Python in file
// order as lists of dictionaries.
//
// Values follow the engine's Python operators exactly: a cell is text, an
// empty cell is NULL, and a comparison with a number literal reads the cell
// the way Python's int() and float() do.

#[derive(Clone, Copy)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
}

enum Expr {
    /// (table, column)
    Col(usize, usize),
    Text(Vec<u8>),
    Int(i128),
    Float(f64),
    Cmp(CmpOp, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    /// (table, column): true for an empty cell and for a table with no match.
    IsNull(usize, usize),
    In(Box<Expr>, Vec<Expr>),
    /// (table, column), pattern: false for an empty cell.
    Like(usize, usize, Vec<u8>),
}

#[derive(Clone, Copy)]
enum Val<'a> {
    Null,
    Text(&'a [u8]),
    Int(i128),
    Float(f64),
    Bool(bool),
}

/// Raised where the Python evaluator raises: the row is dropped.
struct Reject;

/// What Python's str.strip() removes, within ASCII.
fn python_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c | 0x1c..=0x1f)
}

/// Read a cell as the number Python would make of it: float() when it has a
/// '.', 'e' or 'E', int() otherwise. None when Python would refuse it.
fn python_number(text: &[u8]) -> Option<Val<'static>> {
    if !text.is_ascii() {
        return None;
    }
    let floaty = text.iter().any(|&b| matches!(b, b'.' | b'e' | b'E'));
    let mut from = 0;
    let mut to = text.len();
    while from < to && python_space(text[from]) {
        from += 1;
    }
    while to > from && python_space(text[to - 1]) {
        to -= 1;
    }
    let text = &text[from..to];

    // An underscore may sit between two digits and nowhere else.
    let mut cleaned: Vec<u8> = Vec::new();
    let digits: &[u8] = if text.contains(&b'_') {
        for (at, &byte) in text.iter().enumerate() {
            if byte == b'_' {
                let before = at > 0 && text[at - 1].is_ascii_digit();
                let after = text.get(at + 1).is_some_and(|b| b.is_ascii_digit());
                if !(before && after) {
                    return None;
                }
            } else {
                cleaned.push(byte);
            }
        }
        &cleaned
    } else {
        text
    };
    let digits = std::str::from_utf8(digits).ok()?;

    if floaty {
        // Words such as "inf" and "nan" have none of '.', 'e', 'E' on their
        // own; refuse them here so that "1e5" style values are all that pass.
        if digits.bytes().any(|b| b.is_ascii_alphabetic() && !matches!(b, b'e' | b'E')) {
            return None;
        }
        return digits.parse::<f64>().ok().map(Val::Float);
    }
    let unsigned = digits.strip_prefix(['+', '-']).unwrap_or(digits);
    if unsigned.is_empty() || !unsigned.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match digits.parse::<i128>() {
        Ok(value) => Some(Val::Int(value)),
        // Longer than 128 bits: keep the size, lose the last digits.
        Err(_) => digits.parse::<f64>().ok().map(Val::Float),
    }
}

/// When one side is a number and the other text, read the text as a number.
fn coerce<'a>(left: Val<'a>, right: Val<'a>) -> (Val<'a>, Val<'a>) {
    match (left, right) {
        (Val::Text(text), Val::Int(_) | Val::Float(_)) => (python_number(text).unwrap_or(left), right),
        (Val::Int(_) | Val::Float(_), Val::Text(text)) => (left, python_number(text).unwrap_or(right)),
        other => other,
    }
}

/// Python's `==` between two values.
fn equal(left: Val, right: Val) -> bool {
    match (left, right) {
        (Val::Null, Val::Null) => true,
        (Val::Text(a), Val::Text(b)) => a == b,
        (Val::Bool(a), Val::Bool(b)) => a == b,
        (Val::Int(a), Val::Int(b)) => a == b,
        (Val::Int(a), Val::Float(b)) => (a as f64) == b,
        (Val::Float(a), Val::Int(b)) => a == (b as f64),
        (Val::Float(a), Val::Float(b)) => a == b,
        _ => false,
    }
}

/// Python's ordering between two values; it raises for NULL and for text against a number.
fn order(left: Val, right: Val) -> Result<Option<Ordering>, Reject> {
    match (left, right) {
        (Val::Text(a), Val::Text(b)) => Ok(Some(a.cmp(b))),
        (Val::Int(a), Val::Int(b)) => Ok(Some(a.cmp(&b))),
        (Val::Int(a), Val::Float(b)) => Ok((a as f64).partial_cmp(&b)),
        (Val::Float(a), Val::Int(b)) => Ok(a.partial_cmp(&(b as f64))),
        (Val::Float(a), Val::Float(b)) => Ok(a.partial_cmp(&b)),
        _ => Err(Reject),
    }
}

fn truthy(value: Val) -> bool {
    match value {
        Val::Null => false,
        Val::Text(text) => !text.is_empty(),
        Val::Int(number) => number != 0,
        Val::Float(number) => number != 0.0,
        Val::Bool(flag) => flag,
    }
}

/// Where the character that starts at `at` ends. A byte that is not UTF-8 counts as one.
fn next_char(text: &[u8], at: usize) -> usize {
    let length = match text[at] {
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => 1,
    };
    let mut end = at + 1;
    while end < text.len() && end < at + length && text[end] & 0xC0 == 0x80 {
        end += 1;
    }
    end
}

/// SQL's LIKE: % stands for any text, also none, and _ for one character.
/// The whole cell must fit, and upper and lower case differ.
fn like(text: &[u8], pattern: &[u8]) -> bool {
    let (mut at, mut p) = (0, 0);
    // After the last %: where the pattern goes on, and where in the text that was last tried.
    let mut retry: Option<(usize, usize)> = None;
    loop {
        match pattern.get(p) {
            Some(b'%') => {
                p += 1;
                if p == pattern.len() {
                    return true;
                }
                retry = Some((p, at));
                continue;
            }
            Some(b'_') if at < text.len() => {
                at = next_char(text, at);
                p += 1;
                continue;
            }
            Some(&byte) if byte != b'_' && text.get(at) == Some(&byte) => {
                at += 1;
                p += 1;
                continue;
            }
            None if at == text.len() => return true,
            _ => {}
        }
        // It does not fit here: let the last % take one character more.
        let Some((after, tried)) = retry else { return false };
        if tried >= text.len() {
            return false;
        }
        let mut from = next_char(text, tried);
        if !matches!(pattern[after], b'%' | b'_') {
            match memchr::memchr(pattern[after], &text[from..]) {
                Some(skip) => from += skip,
                None => return false,
            }
        }
        retry = Some((after, from));
        (at, p) = (from, after);
    }
}

/// The records in hand for one row: the streamed one plus one per joined table.
struct RowView<'r, 'x> {
    root: &'r ByteRecord,
    /// Whether each table has a record; false for the missing side of a LEFT JOIN.
    bound: &'r [bool],
    lookups: &'r [Lookup<'x>],
}

impl<'r> RowView<'r, '_> {
    /// A cell, or None when its table has no record for this row.
    #[inline]
    fn cell(&self, table: usize, column: usize) -> Option<&'r [u8]> {
        if table == 0 {
            Some(self.root.get(column).unwrap_or(b""))
        } else if self.bound[table] {
            Some(self.lookups[table - 1].record.get(column).unwrap_or(b""))
        } else {
            None
        }
    }
}

fn eval<'r>(expr: &'r Expr, row: &RowView<'r, '_>) -> Result<Val<'r>, Reject> {
    Ok(match expr {
        Expr::Col(table, column) => match row.cell(*table, *column) {
            None => return Err(Reject),
            Some([]) => Val::Null,
            Some(text) => Val::Text(text),
        },
        Expr::Text(text) => Val::Text(text),
        Expr::Int(number) => Val::Int(*number),
        Expr::Float(number) => Val::Float(*number),
        Expr::Cmp(op, left, right) => {
            let (left, right) = coerce(eval(left, row)?, eval(right, row)?);
            Val::Bool(match op {
                CmpOp::Eq => equal(left, right),
                CmpOp::Ne => !equal(left, right),
                CmpOp::Lt => order(left, right)? == Some(Ordering::Less),
                CmpOp::Gt => order(left, right)? == Some(Ordering::Greater),
                CmpOp::Le => matches!(order(left, right)?, Some(Ordering::Less | Ordering::Equal)),
                CmpOp::Ge => matches!(order(left, right)?, Some(Ordering::Greater | Ordering::Equal)),
            })
        }
        Expr::And(left, right) => Val::Bool(truthy(eval(left, row)?) && truthy(eval(right, row)?)),
        Expr::Or(left, right) => Val::Bool(truthy(eval(left, row)?) || truthy(eval(right, row)?)),
        Expr::Not(inner) => Val::Bool(!truthy(eval(inner, row)?)),
        Expr::IsNull(table, column) => Val::Bool(row.cell(*table, *column).is_none_or(|cell| cell.is_empty())),
        Expr::In(needle, options) => {
            let needle = eval(needle, row)?;
            let mut hit = false;
            for option in options {
                let (left, right) = coerce(needle, eval(option, row)?);
                if equal(left, right) {
                    hit = true;
                    break;
                }
            }
            Val::Bool(hit)
        }
        Expr::Like(table, column, pattern) => match row.cell(*table, *column) {
            None => return Err(Reject),
            Some(text) => Val::Bool(!text.is_empty() && like(text, pattern)),
        },
    })
}

/// Rows produced by one range, packed: cell bytes end to end.
#[derive(Default)]
struct Batch {
    cells: Vec<u8>,
    /// Where each cell ends in `cells`.
    ends: Vec<usize>,
    /// Per cell: CELL_TEXT, CELL_NULL or CELL_MISSING.
    kinds: Vec<u8>,
    rows: usize,
}

const CELL_TEXT: u8 = 0;
const CELL_NULL: u8 = 1;
/// The cell's table had no match (LEFT JOIN).
const CELL_MISSING: u8 = 2;

struct JoinStep {
    left_table: usize,
    left_column: usize,
    /// LEFT JOIN: a row without a match goes on.
    keep_unmatched: bool,
    /// Both files are sorted by the join key: walk the joined file alongside
    /// the streamed one instead of looking keys up in an index.
    merge: bool,
}

struct QueryPlan {
    /// The streamed table first, then one per join.
    tables: Vec<Layout>,
    paths: Vec<String>,
    /// The index of each joined table; None for the streamed one.
    indexes: Vec<Option<KeyIndex>>,
    joins: Vec<JoinStep>,
    /// filters[n] run once the first n + 1 tables are in hand.
    filters: Vec<Vec<Expr>>,
    /// (table, column) of each output cell.
    output: Vec<(usize, usize)>,
    first_match_only: bool,
    /// Record-aligned cut points through the streamed table.
    bounds: Vec<usize>,
}

impl QueryPlan {
    /// Take the row through join `step` and on, writing what comes out the far end.
    fn descend(&self, step: usize, root: &ByteRecord, lookups: &mut [Lookup], state: &mut WorkerState, batch: &mut Batch) {
        {
            let row = RowView { root, bound: &state.bound, lookups };
            for filter in &self.filters[step] {
                match eval(filter, &row) {
                    Ok(value) if truthy(value) => {}
                    _ => return,
                }
            }
            if step == self.joins.len() {
                for &(table, column) in &self.output {
                    match row.cell(table, column) {
                        None => batch.kinds.push(CELL_MISSING),
                        Some([]) => batch.kinds.push(CELL_NULL),
                        Some(text) => {
                            batch.cells.extend_from_slice(text);
                            batch.kinds.push(CELL_TEXT);
                        }
                    }
                    batch.ends.push(batch.cells.len());
                }
                batch.rows += 1;
                return;
            }
        }

        let join = &self.joins[step];
        let mut key = std::mem::take(&mut state.keys[step]);
        key.clear();
        let has_table = {
            let row = RowView { root, bound: &state.bound, lookups };
            match row.cell(join.left_table, join.left_column) {
                Some(cell) => {
                    key.extend_from_slice(cell);
                    true
                }
                None => false,
            }
        };
        // A key from a table that had no match is NULL: it matches nothing, and a
        // LEFT JOIN keeps the row.
        let _ = has_table;
        let mut matched = false;
        if !key.is_empty() && join.merge {
            let mut group = std::mem::take(&mut state.merges[step].group);
            let cursor = &mut state.merges[step];
            if !cursor.have_group || cursor.group_key != key {
                // Move the joined file up to this key and note its records.
                let layout = lookups[step].layout;
                if cursor.have_group && key.as_slice() < cursor.group_key.as_slice() {
                    state.error = Some(format!(
                        "{} is not sorted by its join column: '{}' comes after '{}'. A merge join needs sorted files.",
                        self.paths[join.left_table],
                        String::from_utf8_lossy(&key),
                        String::from_utf8_lossy(&cursor.group_key)
                    ));
                }
                let mut at = match cursor.at {
                    Some(at) => at,
                    None => layout.lower_bound(&key, layout.data_start),
                };
                group.clear();
                while state.error.is_none() {
                    let Some(next) = lookups[step].read_record(at) else { break };
                    let found = lookups[step].key();
                    if !found.is_empty() {
                        if found < cursor.last_right.as_slice() {
                            state.error = Some(format!(
                                "{} is not sorted by its join column: '{}' comes after '{}'. A merge join needs sorted files.",
                                self.paths[step + 1],
                                String::from_utf8_lossy(found),
                                String::from_utf8_lossy(&cursor.last_right)
                            ));
                            break;
                        }
                        match found.cmp(key.as_slice()) {
                            Ordering::Less => {}
                            Ordering::Equal => group.push(at),
                            Ordering::Greater => break,
                        }
                        cursor.last_right.clear();
                        cursor.last_right.extend_from_slice(found);
                    }
                    at = next;
                }
                cursor.at = Some(at);
                cursor.group_key.clear();
                cursor.group_key.extend_from_slice(&key);
                cursor.have_group = true;
            }
            if state.error.is_none() {
                for &offset in &group {
                    if lookups[step].read_at(offset) {
                        matched = true;
                        state.bound[step + 1] = true;
                        self.descend(step + 1, root, lookups, state, batch);
                        if self.first_match_only {
                            break;
                        }
                    }
                }
            }
            state.merges[step].group = group;
        } else if !key.is_empty() {
            let mut found = std::mem::take(&mut lookups[step].found);
            lookups[step].index.expect("a hash join has an index").candidates(hash_key(&key), &mut found);
            for &offset in &found {
                // A slot only says the hash matched; compare the real key.
                if lookups[step].read_at(offset) && lookups[step].key() == key.as_slice() {
                    matched = true;
                    state.bound[step + 1] = true;
                    self.descend(step + 1, root, lookups, state, batch);
                    if self.first_match_only {
                        break;
                    }
                }
            }
            lookups[step].found = found;
        }
        if !matched && join.keep_unmatched && state.error.is_none() {
            state.bound[step + 1] = false;
            self.descend(step + 1, root, lookups, state, batch);
        }
        state.keys[step] = key;
    }

    fn run_range(&self, range: usize, lookups: &mut [Lookup], state: &mut WorkerState) -> Result<Batch, String> {
        let root = &self.tables[0];
        let slice = &root.data[self.bounds[range]..self.bounds[range + 1]];
        let mut reader = csv_reader(slice, root.delimiter, false, 1 << 16);
        let mut record = ByteRecord::new();
        let mut batch = Batch::default();
        // Each range finds its own place in the merge-joined files.
        state.error = None;
        for cursor in &mut state.merges {
            cursor.at = None;
            cursor.have_group = false;
            cursor.group.clear();
            cursor.last_right.clear();
        }
        loop {
            match reader.read_byte_record(&mut record) {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => return Err(e.to_string()),
            }
            self.descend(0, &record, lookups, state, &mut batch);
            if let Some(error) = state.error.take() {
                return Err(error);
            }
        }
        Ok(batch)
    }
}

/// Scratch space of one worker thread.
struct WorkerState {
    bound: Vec<bool>,
    /// The key being looked up at each join.
    keys: Vec<Vec<u8>>,
    /// Where each merge join stands in its file; unused by the hash joins.
    merges: Vec<MergeCursor>,
    /// Set when a merge join meets keys out of order.
    error: Option<String>,
}

/// The place of one merge join in its joined file, within one range.
#[derive(Default)]
struct MergeCursor {
    /// Offset of the next record to read; None until the range's first key is searched for.
    at: Option<usize>,
    /// Offsets of the records whose key is `group_key`.
    group: Vec<usize>,
    group_key: Vec<u8>,
    have_group: bool,
    /// The last key read from the joined file, to notice a file that is not sorted.
    last_right: Vec<u8>,
}

/// Record-aligned cut points for a file whose quoting rules out finding
/// record starts from the middle: read it once, front to back.
fn scanned_bounds(layout: &Layout, step: usize) -> Vec<usize> {
    let data = &layout.data[..];
    let mut bounds = vec![layout.data_start];
    let mut reader = csv_reader(&data[layout.data_start..], layout.delimiter, false, 1 << 16);
    let mut record = ByteRecord::new();
    let mut next = layout.data_start + step;
    loop {
        let start = record_start(data, layout.data_start + reader.position().byte() as usize);
        if start >= next && start < data.len() {
            bounds.push(start);
            next = start + step;
        }
        if !matches!(reader.read_byte_record(&mut record), Ok(true)) {
            break;
        }
    }
    bounds.push(data.len());
    bounds
}

struct Flow {
    finished: BTreeMap<usize, Result<Batch, String>>,
    /// Ranges already handed to Python.
    consumed: usize,
    stop: bool,
}

struct QueryShared {
    plan: QueryPlan,
    flow: Mutex<Flow>,
    wake: Condvar,
    next: AtomicUsize,
    /// How far ahead of Python the workers may run.
    window: usize,
}

fn query_worker(shared: Arc<QueryShared>) {
    let plan = &shared.plan;
    let ranges = plan.bounds.len() - 1;
    let mut lookups: Vec<Lookup> = (1..plan.tables.len())
        .map(|table| Lookup::new(&plan.tables[table], plan.indexes[table].as_ref()))
        .collect();
    let mut state = WorkerState {
        bound: vec![true; plan.tables.len()],
        keys: vec![Vec::new(); plan.joins.len()],
        merges: (0..plan.joins.len()).map(|_| MergeCursor::default()).collect(),
        error: None,
    };
    loop {
        let range = shared.next.fetch_add(1, AtomicOrdering::Relaxed);
        if range >= ranges {
            break;
        }
        {
            let mut flow = shared.flow.lock().unwrap();
            while !flow.stop && range >= flow.consumed + shared.window {
                flow = shared.wake.wait(flow).unwrap();
            }
            if flow.stop {
                break;
            }
        }
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            plan.run_range(range, &mut lookups, &mut state)
        }))
        .unwrap_or_else(|_| Err("The native query stopped on an internal error".to_string()));
        let failed = outcome.is_err();
        shared.flow.lock().unwrap().finished.insert(range, outcome);
        shared.wake.notify_all();
        if failed {
            break;
        }
    }
}

#[cfg(feature = "python")]
fn item<'py>(spec: &Bound<'py, PyAny>, at: usize) -> PyResult<Bound<'py, PyAny>> {
    spec.get_item(at)
}

#[cfg(feature = "python")]
fn column_index(tables: &[Layout], paths: &[String], table: usize, name: &str) -> PyResult<usize> {
    let layout = tables
        .get(table)
        .ok_or_else(|| PyValueError::new_err(format!("No table number {table} in this query")))?;
    key_position(&layout.columns, name, &paths[table]).map_err(PyValueError::new_err)
}

/// Build an expression from nested tuples:
/// ("col", table, name), ("text", value), ("int", digits), ("float", value),
/// ("cmp", op, left, right), ("and", left, right), ("or", left, right),
/// ("not", inner), ("isnull", table, name), ("in", needle, [options]),
/// ("like", table, name, pattern).
#[cfg(feature = "python")]
fn parse_expr(spec: &Bound<'_, PyAny>, tables: &[Layout], paths: &[String]) -> PyResult<Expr> {
    let kind: String = item(spec, 0)?.extract()?;
    let child = |at: usize| -> PyResult<Box<Expr>> { Ok(Box::new(parse_expr(&item(spec, at)?, tables, paths)?)) };
    Ok(match kind.as_str() {
        "col" | "isnull" => {
            let table: usize = item(spec, 1)?.extract()?;
            let name: String = item(spec, 2)?.extract()?;
            let column = column_index(tables, paths, table, &name)?;
            if kind == "col" {
                Expr::Col(table, column)
            } else {
                Expr::IsNull(table, column)
            }
        }
        "like" => {
            let table: usize = item(spec, 1)?.extract()?;
            let name: String = item(spec, 2)?.extract()?;
            let column = column_index(tables, paths, table, &name)?;
            Expr::Like(table, column, item(spec, 3)?.extract::<String>()?.into_bytes())
        }
        "text" => Expr::Text(item(spec, 1)?.extract::<String>()?.into_bytes()),
        "int" => {
            let digits: String = item(spec, 1)?.extract()?;
            match digits.parse::<i128>() {
                Ok(value) => Expr::Int(value),
                Err(_) => Expr::Float(
                    digits
                        .parse::<f64>()
                        .map_err(|_| PyValueError::new_err(format!("Not a whole number: {digits}")))?,
                ),
            }
        }
        "float" => Expr::Float(item(spec, 1)?.extract()?),
        "cmp" => {
            let op: String = item(spec, 1)?.extract()?;
            let op = match op.as_str() {
                "=" => CmpOp::Eq,
                "!=" => CmpOp::Ne,
                "<" => CmpOp::Lt,
                ">" => CmpOp::Gt,
                "<=" => CmpOp::Le,
                ">=" => CmpOp::Ge,
                other => return Err(PyValueError::new_err(format!("Unknown comparison: {other}"))),
            };
            Expr::Cmp(op, child(2)?, child(3)?)
        }
        "and" => Expr::And(child(1)?, child(2)?),
        "or" => Expr::Or(child(1)?, child(2)?),
        "not" => Expr::Not(child(1)?),
        "in" => {
            let options: Vec<Bound<'_, PyAny>> = item(spec, 2)?.extract()?;
            let options = options
                .iter()
                .map(|option| parse_expr(option, tables, paths))
                .collect::<PyResult<Vec<Expr>>>()?;
            Expr::In(child(1)?, options)
        }
        other => return Err(PyValueError::new_err(format!("Unknown expression: {other}"))),
    })
}

/// The scan, filter and join part of a SQL query over delimited files.
///
/// tables: (path, delimiter, key column) per table. The first is streamed and
///   needs no key; each later one is joined on its key column.
/// joins: (left table, left column, keep unmatched) per joined table, in order.
/// filters: (tables in hand, expression); the expression runs once that many
///   tables are joined. Expressions are nested tuples, see `parse_expr`.
/// output: (name, table, column) per cell of a result row.
/// first_match_only: at most one match per row at each join.
/// omit_missing: leave the cells of an unmatched LEFT JOIN table out of the
///   row instead of setting them to None.
/// threads: 0 uses every core.
///
/// `next_batch()` returns the next list of row dictionaries, in the order of
/// the first table, or None at the end. Values are text; an empty cell is None.
#[cfg(feature = "python")]
#[pyclass]
struct FileQuery {
    shared: Arc<QueryShared>,
    workers: Vec<JoinHandle<()>>,
    names: Vec<Py<PyString>>,
    omit_missing: bool,
    position: usize,
    ranges: usize,
    threads: usize,
    index_bytes: usize,
    merge_joins: usize,
}

#[cfg(feature = "python")]
impl FileQuery {
    fn shutdown(&mut self) {
        self.shared.flow.lock().unwrap().stop = true;
        self.shared.wake.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        self.position = self.ranges;
    }

    fn rows<'py>(&self, py: Python<'py>, batch: &Batch) -> PyResult<Bound<'py, PyList>> {
        let mut rows = Vec::with_capacity(batch.rows);
        let (mut cell, mut start) = (0, 0);
        for _ in 0..batch.rows {
            let row = PyDict::new(py);
            for name in &self.names {
                let end = batch.ends[cell];
                match batch.kinds[cell] {
                    CELL_TEXT => {
                        let bytes = &batch.cells[start..end];
                        let value = match std::str::from_utf8(bytes) {
                            Ok(text) => PyString::new(py, text),
                            Err(_) => PyString::new(py, &String::from_utf8_lossy(bytes)),
                        };
                        row.set_item(name.bind(py), value)?;
                    }
                    CELL_MISSING if self.omit_missing => {}
                    _ => row.set_item(name.bind(py), PyNone::get(py))?,
                }
                start = end;
                cell += 1;
            }
            rows.push(row);
        }
        PyList::new(py, rows)
    }
}

#[cfg(feature = "python")]
impl Drop for FileQuery {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl FileQuery {
    #[new]
    #[pyo3(signature = (tables, joins, filters, output, first_match_only=false, omit_missing=false, threads=0, merge=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        tables: Vec<(String, String, Option<String>)>,
        joins: Vec<(usize, String, bool)>,
        filters: Vec<(usize, Bound<'_, PyAny>)>,
        output: Vec<(String, usize, String)>,
        first_match_only: bool,
        omit_missing: bool,
        threads: usize,
        merge: Option<Vec<bool>>,
    ) -> PyResult<FileQuery> {
        if tables.is_empty() || joins.len() + 1 != tables.len() {
            return Err(PyValueError::new_err("A query needs one table plus one per join"));
        }
        // merge[n]: join n reads two files sorted by its key, so it needs no index.
        let merge = merge.unwrap_or_default();
        let wants_merge: Vec<bool> = (0..joins.len()).map(|n| merge.get(n).copied().unwrap_or(false)).collect();
        for (number, (left_table, _, _)) in joins.iter().enumerate() {
            if wants_merge[number] && *left_table != 0 {
                return Err(PyValueError::new_err("A merge join takes its key from the first table"));
            }
        }
        let merge_tables = wants_merge.clone();
        let threads = if threads == 0 { default_threads() } else { threads };
        let mut specs = Vec::with_capacity(tables.len());
        for (path, delimiter, key) in &tables {
            specs.push((path.clone(), delimiter_byte(delimiter)?, key.clone()));
        }
        let paths: Vec<String> = tables.iter().map(|(path, _, _)| path.clone()).collect();

        // Mapping and indexing touch no Python object; let other threads run.
        let opened = py.detach(move || -> Result<(Vec<Layout>, Vec<Option<KeyIndex>>), String> {
            let mut layouts = Vec::with_capacity(specs.len());
            let mut indexes = Vec::with_capacity(specs.len());
            for (number, (path, delimiter, key)) in specs.iter().enumerate() {
                if number > 0 && key.is_none() {
                    return Err(format!("The joined table {path} has no key column"));
                }
                let mut layout = Layout::open_keyed(path, key.as_deref(), *delimiter, threads)?;
                layout.exact = true;
                // A file whose quoting hides its record starts cannot be searched
                // by key, so it is joined through an index after all.
                let index = if number == 0 || (merge_tables[number - 1] && layout.unsplittable.is_none()) {
                    None
                } else {
                    match build_index(&layout, threads, |_, _| Ok(())) {
                        Ok(index) => Some(index),
                        Err(Failure::Message(message)) => return Err(message),
                        Err(Failure::Python(error)) => return Err(error.to_string()),
                    }
                };
                layouts.push(layout);
                indexes.push(index);
            }
            Ok((layouts, indexes))
        });
        let (layouts, indexes) = opened.map_err(PyValueError::new_err)?;

        let mut steps = Vec::with_capacity(joins.len());
        for (number, (left_table, left_column, keep_unmatched)) in joins.iter().enumerate() {
            if *left_table > number {
                return Err(PyValueError::new_err("A join key must come from an earlier table"));
            }
            steps.push(JoinStep {
                left_table: *left_table,
                left_column: column_index(&layouts, &paths, *left_table, left_column)?,
                keep_unmatched: *keep_unmatched,
                merge: wants_merge[number] && indexes[number + 1].is_none(),
            });
        }
        let mut by_depth: Vec<Vec<Expr>> = (0..layouts.len()).map(|_| Vec::new()).collect();
        for (depth, spec) in &filters {
            let slot = by_depth
                .get_mut(*depth)
                .ok_or_else(|| PyValueError::new_err("A filter is placed after the last table"))?;
            slot.push(parse_expr(spec, &layouts, &paths)?);
        }
        let mut cells = Vec::with_capacity(output.len());
        let mut names = Vec::with_capacity(output.len());
        for (name, table, column) in &output {
            cells.push((*table, column_index(&layouts, &paths, *table, column)?));
            names.push(PyString::new(py, name).unbind());
        }

        let root = &layouts[0];
        let bounds = if root.unsplittable.is_some() {
            scanned_bounds(root, RANGE_BYTES)
        } else {
            chunk_bounds(root, RANGE_BYTES, true)
        };
        let ranges = bounds.len() - 1;
        let index_bytes = indexes.iter().flatten().map(KeyIndex::bytes).sum();
        let workers = threads.min(ranges).max(1);
        let merge_joins = steps.iter().filter(|step| step.merge).count();

        let shared = Arc::new(QueryShared {
            plan: QueryPlan {
                tables: layouts,
                paths,
                indexes,
                joins: steps,
                filters: by_depth,
                output: cells,
                first_match_only,
                bounds,
            },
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

        Ok(FileQuery {
            shared,
            workers: handles,
            names,
            omit_missing,
            position: 0,
            ranges,
            threads: workers,
            index_bytes,
            merge_joins,
        })
    }

    /// The next rows as a list of dictionaries, or None when there are no more.
    fn next_batch<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyList>>> {
        while self.position < self.ranges {
            let range = self.position;
            let shared = Arc::clone(&self.shared);
            let outcome = py.detach(move || {
                let mut flow = shared.flow.lock().unwrap();
                loop {
                    if let Some(outcome) = flow.finished.remove(&range) {
                        flow.consumed = range + 1;
                        shared.wake.notify_all();
                        break outcome;
                    }
                    flow = shared.wake.wait(flow).unwrap();
                }
            });
            self.position += 1;
            match outcome {
                Err(message) => {
                    self.shutdown();
                    return Err(PyValueError::new_err(message));
                }
                Ok(batch) if batch.rows == 0 => continue,
                Ok(batch) => return Ok(Some(self.rows(py, &batch)?)),
            }
        }
        self.shutdown();
        Ok(None)
    }

    /// Stop the workers. The files stay mapped until this object is released.
    fn close(&mut self) {
        self.shutdown();
    }

    /// Worker threads in use.
    #[getter]
    fn threads(&self) -> usize {
        self.threads
    }

    /// Bytes held by the indexes of the joined tables.
    #[getter]
    fn index_bytes(&self) -> usize {
        self.index_bytes
    }

    /// How many of the joins run as merge joins.
    #[getter]
    fn merge_joins(&self) -> usize {
        self.merge_joins
    }
}

// ----------------------------------------------------------------- Python

#[cfg(feature = "python")]
fn delimiter_byte(delimiter: &str) -> PyResult<u8> {
    match delimiter.as_bytes() {
        [byte] => Ok(*byte),
        _ => Err(PyValueError::new_err(format!(
            "The delimiter must be a single byte, got {delimiter:?}"
        ))),
    }
}

/// Number of threads `merge_join` uses when `threads` is 0.
#[cfg_attr(feature = "python", pyfunction)]
fn default_threads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Join two files sorted by key and write the result as CSV.
///
/// mode: "matches", "only_a", "only_b" or "differ".
/// out_columns: (side, column) per output column, side being "A" or "B".
/// pairs: output slots to compare, for "differ".
/// progress: called about five times a second with
///   (a_rows, a_bytes, b_rows, b_bytes, joined, out, sample)
///   where sample is a list of (values, differing_slots) for new output rows.
/// threads: 1 streams the files on one thread; 0 uses every core.
///
/// Returns a dict with a_rows, b_rows, joined, out, threads and, when the
/// parallel path handed over to one thread, the reason in "fallback".
#[cfg(feature = "python")]
#[pyfunction]
#[pyo3(signature = (path_a, path_b, key_a, key_b, mode, out_path, header, out_columns, pairs,
                    delimiter_a=",", delimiter_b=",", progress=None, sample_rows=40, threads=1))]
#[allow(clippy::too_many_arguments)]
fn merge_join<'py>(
    py: Python<'py>,
    path_a: &str,
    path_b: &str,
    key_a: &str,
    key_b: &str,
    mode: &str,
    out_path: &str,
    header: Vec<String>,
    out_columns: Vec<(String, String)>,
    pairs: Vec<(usize, usize)>,
    delimiter_a: &str,
    delimiter_b: &str,
    progress: Option<Bound<'py, PyAny>>,
    sample_rows: usize,
    threads: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let job = Job {
        path_a,
        path_b,
        key_a,
        key_b,
        mode,
        out_path,
        header: &header,
        out_columns: &out_columns,
        pairs: &pairs,
        delimiter_a: delimiter_byte(delimiter_a)?,
        delimiter_b: delimiter_byte(delimiter_b)?,
        progress: progress.as_ref(),
        sample_rows,
    };

    let mut threads = if threads == 0 { default_threads() } else { threads };
    let mut fallback: Option<String> = None;
    let size = |path: &str| std::fs::metadata(path).map_or(0, |m| m.len());
    if threads > 1 && size(path_a) + size(path_b) < PARALLEL_MIN_BYTES {
        threads = 1;
    }

    let totals = if threads > 1 {
        match run_parallel(&job, threads) {
            Ok(totals) => totals,
            Err(Parallel::Fail(failure)) => return Err(failure.into()),
            Err(Parallel::Fallback(reason)) => {
                fallback = Some(reason);
                threads = 1;
                run_sequential(&job)?
            }
        }
    } else {
        run_sequential(&job)?
    };

    let result = PyDict::new(py);
    result.set_item("a_rows", totals.a_rows)?;
    result.set_item("b_rows", totals.b_rows)?;
    result.set_item("joined", totals.joined)?;
    result.set_item("out", totals.out)?;
    result.set_item("threads", threads)?;
    result.set_item("fallback", fallback)?;
    Ok(result)
}

/// Join two files in any order and write the result as CSV.
///
/// One file is indexed by key (file B, or file A for the "only_b" mode) and
/// the other is streamed against it. Arguments are as for `merge_join`.
///
/// progress: called about five times a second with
///   (phase, build_rows, build_bytes, probe_rows, probe_bytes, joined, out, sample)
///   where phase is "indexing" or "joining".
/// threads: 0 uses every core.
///
/// Returns a dict with probe_rows, build_rows, joined, out, threads, index_bytes.
#[cfg(feature = "python")]
#[pyfunction]
#[pyo3(signature = (path_a, path_b, key_a, key_b, mode, out_path, header, out_columns, pairs,
                    delimiter_a=",", delimiter_b=",", progress=None, sample_rows=40, threads=0))]
#[allow(clippy::too_many_arguments)]
fn index_join<'py>(
    py: Python<'py>,
    path_a: &str,
    path_b: &str,
    key_a: &str,
    key_b: &str,
    mode: &str,
    out_path: &str,
    header: Vec<String>,
    out_columns: Vec<(String, String)>,
    pairs: Vec<(usize, usize)>,
    delimiter_a: &str,
    delimiter_b: &str,
    progress: Option<Bound<'py, PyAny>>,
    sample_rows: usize,
    threads: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let job = Job {
        path_a,
        path_b,
        key_a,
        key_b,
        mode,
        out_path,
        header: &header,
        out_columns: &out_columns,
        pairs: &pairs,
        delimiter_a: delimiter_byte(delimiter_a)?,
        delimiter_b: delimiter_byte(delimiter_b)?,
        progress: progress.as_ref(),
        sample_rows,
    };
    let threads = if threads == 0 { default_threads() } else { threads };
    let totals = run_index_join(&job, threads)?;

    let result = PyDict::new(py);
    result.set_item("probe_rows", totals.probe_rows)?;
    result.set_item("build_rows", totals.build_rows)?;
    result.set_item("joined", totals.joined)?;
    result.set_item("out", totals.out)?;
    result.set_item("threads", threads)?;
    result.set_item("index_bytes", totals.index_bytes)?;
    Ok(result)
}

// -------------------------------------------------------------------- sort

/// Input bytes handed to a sort worker at a time.
const SORT_CHUNK_BYTES: usize = 4 << 20;

/// One record of the file being sorted.
struct SortEntry {
    /// The first eight bytes of the key, big-endian: most comparisons end here.
    prefix: u64,
    /// The key in the run's arena.
    key_at: usize,
    key_len: u32,
    /// The record in the file, with its line ending.
    len: u32,
    start: usize,
}

/// The records one thread read, sorted by key.
struct SortRun {
    entries: Vec<SortEntry>,
    keys: Vec<u8>,
}

impl SortRun {
    #[inline]
    fn key(&self, entry: &SortEntry) -> &[u8] {
        &self.keys[entry.key_at..entry.key_at + entry.key_len as usize]
    }

    /// Keys as text, byte by byte (which is code point order for UTF-8);
    /// records with the same key keep their order in the file.
    #[inline]
    fn compare(&self, left: &SortEntry, right: &SortEntry) -> Ordering {
        left.prefix
            .cmp(&right.prefix)
            .then_with(|| self.key(left).cmp(self.key(right)))
            .then_with(|| left.start.cmp(&right.start))
    }
}

#[inline]
fn key_prefix(key: &[u8]) -> u64 {
    let mut head = [0u8; 8];
    let take = key.len().min(8);
    head[..take].copy_from_slice(&key[..take]);
    u64::from_be_bytes(head)
}

/// Write the records of `layout` to `out_path` ordered by its key column.
/// Returns the number of records written.
fn sort_layout(layout: &Layout, out_path: &str, threads: usize) -> Result<u64, String> {
    let data = &layout.data[..];
    let bounds = chunk_bounds(layout, SORT_CHUNK_BYTES, threads > 1);
    let chunks = bounds.len() - 1;
    let next = AtomicUsize::new(0);

    let worker = || -> Result<SortRun, String> {
        let mut run = SortRun { entries: Vec::new(), keys: Vec::new() };
        let mut record = ByteRecord::new();
        loop {
            let chunk = next.fetch_add(1, AtomicOrdering::Relaxed);
            if chunk >= chunks {
                break;
            }
            let (from, to) = (bounds[chunk], bounds[chunk + 1]);
            let mut reader = csv_reader(&data[from..to], layout.delimiter, false, 1 << 16);
            loop {
                let before = reader.position().byte() as usize;
                match reader.read_byte_record(&mut record) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => return Err(format!("Cannot read a record: {error}")),
                }
                let start = record_start(data, from + before);
                let end = from + reader.position().byte() as usize;
                let length = end - start;
                if length > u32::MAX as usize {
                    return Err("A record is larger than 4 GB".to_string());
                }
                let key = record.get(layout.key_index).unwrap_or(b"");
                run.entries.push(SortEntry {
                    prefix: key_prefix(key),
                    key_at: run.keys.len(),
                    key_len: key.len() as u32,
                    len: length as u32,
                    start,
                });
                run.keys.extend_from_slice(key);
            }
        }
        let SortRun { mut entries, keys } = run;
        let view = SortRun { entries: Vec::new(), keys };
        entries.sort_unstable_by(|left, right| view.compare(left, right));
        Ok(SortRun { entries, keys: view.keys })
    };

    let runs: Vec<SortRun> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads.max(1)).map(|_| scope.spawn(&worker)).collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap_or_else(|_| Err("A sort thread stopped unexpectedly".to_string())))
            .collect::<Result<Vec<_>, String>>()
    })?;

    let file = File::create(out_path).map_err(|e| format!("Cannot write {out_path}: {e}"))?;
    let mut out = BufWriter::with_capacity(IO_BUFFER, file);
    let failed = |e: std::io::Error| format!("Cannot write {out_path}: {e}");
    let header = &data[..layout.data_start];
    out.write_all(header).map_err(failed)?;
    if !header.is_empty() && !header.ends_with(b"\n") {
        out.write_all(b"\n").map_err(failed)?;
    }

    // Merge the runs: with a handful of them, looking at each head is enough.
    let mut heads = vec![0usize; runs.len()];
    let mut written = 0u64;
    loop {
        let mut best: Option<usize> = None;
        for (number, run) in runs.iter().enumerate() {
            let Some(entry) = run.entries.get(heads[number]) else { continue };
            best = match best {
                None => Some(number),
                Some(leader) => {
                    let ahead = &runs[leader].entries[heads[leader]];
                    let order = ahead
                        .prefix
                        .cmp(&entry.prefix)
                        .then_with(|| runs[leader].key(ahead).cmp(run.key(entry)))
                        .then_with(|| ahead.start.cmp(&entry.start));
                    Some(if order == Ordering::Greater { number } else { leader })
                }
            };
        }
        let Some(number) = best else { break };
        let entry = &runs[number].entries[heads[number]];
        heads[number] += 1;
        let bytes = &data[entry.start..entry.start + entry.len as usize];
        out.write_all(bytes).map_err(failed)?;
        if !bytes.ends_with(b"\n") {
            out.write_all(b"\n").map_err(failed)?; // the file's last record had no line ending
        }
        written += 1;
    }
    out.flush().map_err(failed)?;
    Ok(written)
}

/// Sort a delimited file by one column and write the result to `out_path`.
///
/// Rows are ordered by the key as text, byte by byte, which is the order the
/// engine's merge join expects; rows with the same key keep their order.
/// Records are copied as they stand in the file, quoting included.
/// The file is memory-mapped and the keys are held in memory (the key plus
/// 32 bytes per row); the rows themselves are not.
///
/// threads: 0 uses every core.
/// Returns a dict with rows and threads.
#[cfg(feature = "python")]
#[pyfunction]
#[pyo3(signature = (path, key, out_path, delimiter=",", threads=0))]
fn sort_file<'py>(
    py: Python<'py>,
    path: &str,
    key: &str,
    out_path: &str,
    delimiter: &str,
    threads: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let delimiter = delimiter_byte(delimiter)?;
    let threads = if threads == 0 { default_threads() } else { threads };
    let (path, key, out_path) = (path.to_string(), key.to_string(), out_path.to_string());
    let rows = py
        .detach(move || -> Result<u64, String> {
            let layout = Layout::open_keyed(&path, Some(&key), delimiter, threads)?;
            sort_layout(&layout, &out_path, threads)
        })
        .map_err(PyValueError::new_err)?;

    let result = PyDict::new(py);
    result.set_item("rows", rows)?;
    result.set_item("threads", threads)?;
    Ok(result)
}

// ---------------------------------------------------------------------------
// Excel: a sheet of a workbook written out as CSV
// ---------------------------------------------------------------------------

/// The text of one cell, the same text the Python reader (openpyxl) gives:
/// whole numbers without a decimal point, dates as ISO text, booleans as
/// TRUE / FALSE, an empty cell as nothing.
fn excel_cell_text(cell: &calamine::Data, out: &mut String) {
    use calamine::Data;
    use std::fmt::Write as _;
    out.clear();
    match cell {
        Data::Empty => {}
        Data::String(text) => out.push_str(text),
        Data::Int(number) => {
            let _ = write!(out, "{}", number);
        }
        Data::Float(number) => {
            let _ = write!(out, "{}", number);
        }
        Data::Bool(value) => out.push_str(if *value { "TRUE" } else { "FALSE" }),
        Data::DateTime(moment) => {
            if moment.is_duration() {
                if let Some(length) = moment.as_duration() {
                    let seconds = length.num_seconds();
                    let sign = if seconds < 0 { "-" } else { "" };
                    let seconds = seconds.abs();
                    let _ = write!(out, "{}{}:{:02}:{:02}", sign, seconds / 3600, seconds / 60 % 60, seconds % 60);
                    return;
                }
            }
            match moment.as_datetime() {
                Some(when) => {
                    // Displayed as "2024-01-31 13:45:00" plus any fraction of a second.
                    let shown = when.to_string();
                    let (date, rest) = shown.split_once(' ').unwrap_or((shown.as_str(), "00:00:00"));
                    let time = rest.get(..8).unwrap_or(rest);
                    if moment.as_f64() < 1.0 {
                        out.push_str(time);
                    } else if time == "00:00:00" {
                        out.push_str(date);
                    } else {
                        let _ = write!(out, "{} {}", date, time);
                    }
                }
                None => {
                    let _ = write!(out, "{}", moment.as_f64());
                }
            }
        }
        Data::DateTimeIso(text) | Data::DurationIso(text) => out.push_str(text),
        Data::Error(error) => {
            let _ = write!(out, "{}", error);
        }
    }
}

/// The names of the sheets of a workbook, in order.
#[cfg(feature = "python")]
#[pyfunction]
fn excel_sheets(path: &str) -> PyResult<Vec<String>> {
    use calamine::Reader;
    let workbook = calamine::open_workbook_auto(path)
        .map_err(|error| PyValueError::new_err(format!("Cannot read {}: {}", path, error)))?;
    Ok(workbook.sheet_names())
}

/// Write one sheet of a workbook (.xlsx, .xlsm, .xlsb, .xls, .ods) as a CSV file.
///
/// The first row that is not empty is the header; its width is the width
/// of the table. Rows that are empty across that width are left out.
#[cfg(feature = "python")]
#[pyfunction]
#[pyo3(signature = (path, out_path, sheet=None))]
fn excel_to_csv<'py>(
    py: Python<'py>,
    path: &str,
    out_path: &str,
    sheet: Option<&str>,
) -> PyResult<Bound<'py, PyDict>> {
    use calamine::Reader;
    let path_owned = path.to_string();
    let out_owned = out_path.to_string();
    let sheet_owned = sheet.map(|name| name.to_string());

    let done = py.detach(move || -> Result<(String, usize, usize), String> {
        let mut workbook = calamine::open_workbook_auto(&path_owned)
            .map_err(|error| format!("Cannot read {}: {}", path_owned, error))?;
        let names = workbook.sheet_names();
        let name = match sheet_owned {
            Some(name) => {
                if !names.contains(&name) {
                    return Err(format!("Sheet '{}' not found in {}. Sheets: {}", name, path_owned, names.join(", ")));
                }
                name
            }
            None => names.first().cloned().ok_or_else(|| format!("{} has no sheets", path_owned))?,
        };
        let range = workbook
            .worksheet_range(&name)
            .map_err(|error| format!("Cannot read sheet '{}' of {}: {}", name, path_owned, error))?;
        // The range starts at the first used cell; a table is read from column A.
        let offset = range.start().map(|(_, column)| column as usize).unwrap_or(0);

        let file = File::create(&out_owned).map_err(|error| format!("Cannot write {}: {}", out_owned, error))?;
        let mut writer = WriterBuilder::new()
            .terminator(Terminator::CRLF)
            .from_writer(BufWriter::with_capacity(1 << 20, file));
        let mut text = String::new();
        let mut record: Vec<String> = Vec::new();
        let mut width = 0usize;
        let mut rows = 0usize;
        for cells in range.rows() {
            if width == 0 {
                // Header: up to its last cell that is not empty.
                let last = match cells.iter().rposition(|cell| !matches!(cell, calamine::Data::Empty)) {
                    Some(last) => last,
                    None => continue,
                };
                record.clear();
                record.resize(offset, String::new());
                for cell in &cells[..=last] {
                    excel_cell_text(cell, &mut text);
                    record.push(text.clone());
                }
                while record.last().map_or(false, |value| value.is_empty()) {
                    record.pop();
                }
                if record.is_empty() {
                    continue;
                }
                width = record.len();
                writer.write_record(&record).map_err(|error| error.to_string())?;
                continue;
            }
            record.clear();
            record.resize(offset.min(width), String::new());
            let mut filled = false;
            for cell in cells.iter().take(width.saturating_sub(offset)) {
                excel_cell_text(cell, &mut text);
                filled |= !text.is_empty();
                record.push(text.clone());
            }
            if !filled {
                continue;
            }
            record.resize(width, String::new());
            writer.write_record(&record).map_err(|error| error.to_string())?;
            rows += 1;
        }
        if width == 0 {
            return Err(format!("Sheet '{}' of {} is empty", name, path_owned));
        }
        writer.flush().map_err(|error| error.to_string())?;
        Ok((name, rows, width))
    });
    let (name, rows, width) = done.map_err(PyValueError::new_err)?;
    let result = PyDict::new(py);
    result.set_item("sheet", name)?;
    result.set_item("rows", rows)?;
    result.set_item("columns", width)?;
    Ok(result)
}

#[cfg(feature = "python")]
#[pymodule]
fn sse_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(merge_join, module)?)?;
    module.add_function(wrap_pyfunction!(index_join, module)?)?;
    module.add_function(wrap_pyfunction!(default_threads, module)?)?;
    module.add_function(wrap_pyfunction!(sort_file, module)?)?;
    module.add_function(wrap_pyfunction!(excel_sheets, module)?)?;
    module.add_function(wrap_pyfunction!(excel_to_csv, module)?)?;
    module.add_class::<FileQuery>()?;
    module.add("HAS_LIKE", true)?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
