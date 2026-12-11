//! Binary decoding for Time Stream and Series Array TSDB files.

use serde::Serialize;
use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

/// On-disk TSDB magic followed by little-endian format version 1.
const HEADER: &[u8] = b"TSDB\0\0\0\0\x01\0\0\0";

/// Decoded scalar for the wire response. Integer variants preserve exact raw values and strings
/// share their allocation.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum Scalar {
    /// Floating-point or scaled fixed-point payload.
    Float(f64),
    /// Unscaled signed integer payload.
    Signed(i64),
    /// Unscaled unsigned integer payload.
    Unsigned(u64),
    /// UTF-8 string payload.
    Text(Arc<str>),
}

impl Scalar {
    /// Returns this scalar as an f64 for calculations, or `None` for a string.
    pub fn number(&self) -> Option<f64> {
        match self {
            Self::Float(value) => Some(*value),
            Self::Signed(value) => Some(*value as f64),
            Self::Unsigned(value) => Some(*value as f64),
            Self::Text(_) => None,
        }
    }

    /// Returns this scalar's borrowed text, or `None` for a number.
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }
}

/// Minimum, arithmetic mean, and maximum represented by a bucket.
#[derive(Clone, Debug, Serialize)]
pub struct Aggregate {
    /// Lowest observed value.
    pub min: f64,
    /// Arithmetic mean of the values.
    pub avg: f64,
    /// Highest observed value.
    pub max: f64,
}

/// An API event serialized as either a scalar value or a time bucket with aggregate statistics.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum Point {
    /// One event or a scalar bucket value.
    Scalar {
        /// Unix millisecond timestamp of the sample or bucket center.
        timestamp: i64,
        /// Typed sample value.
        value: Scalar,
    },
    /// A time bucket with aggregate statistics.
    Bucket {
        /// Unix millisecond timestamp of the sample or bucket center.
        timestamp: i64,
        /// Inclusive bucket start in Unix milliseconds.
        start: i64,
        /// Inclusive bucket end in Unix milliseconds.
        end: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        /// Sample count when available. Compact arrays do not store it.
        count: Option<u64>,
        #[serde(flatten)]
        /// Bucket minimum, mean, and maximum.
        values: Aggregate,
    },
}

impl Point {
    /// Returns this point's event or bucket-center timestamp in Unix milliseconds.
    pub fn timestamp(&self) -> i64 {
        match self {
            Self::Scalar { timestamp, .. } | Self::Bucket { timestamp, .. } => *timestamp,
        }
    }

    /// Reports whether this point carries a scalar number or numeric aggregate.
    pub fn is_numeric(&self) -> bool {
        !matches!(
            self,
            Self::Scalar {
                value: Scalar::Text(_),
                ..
            }
        )
    }
}

/// Time Stream value and its Unix millisecond timestamp stored in the decoded file snapshot.
struct RawEvent {
    /// Sample time in Unix milliseconds.
    timestamp: i64,
    /// Typed payload read from the raw channel.
    value: Scalar,
}

/// Timestamp-ordered events for a raw channel and its optional numeric precision hint.
struct RawSeries {
    /// Display precision for numeric channels. Text channels have no precision.
    decimals: Option<u8>,
    /// Decoded events in timestamp order.
    events: Vec<RawEvent>,
}

/// Decoded Time Stream and the parser state needed to resume after an append.
pub struct RawFile {
    /// Channel ID to (format ID, series vector index).
    definitions: Vec<Option<(u8, usize)>>,
    /// Stored channel name to series vector index.
    names: HashMap<String, usize>,
    /// Individual series with stable indices for the lifetime of this file.
    series: Vec<RawSeries>,
    /// Current stream time set by absolute and relative records.
    timestamp: Option<i64>,
    /// Byte offset of the next record to parse.
    consumed: u64,
    /// Estimated retained string allocations for cache accounting.
    text_bytes: usize,
}

/// Index entry for one Series Array or daily string. Byte ranges refer to the enclosing file
/// buffer.
#[derive(Clone)]
enum CompactSeries {
    /// A delta-encoded numeric array.
    Numeric {
        /// Number of time slots covered by the array.
        slots: usize,
        /// Slot width in milliseconds.
        width: i64,
        /// Milliseconds from UTC midnight to the first slot start.
        offset: i64,
        /// Decimal scale of stored integers.
        decimals: u8,
        /// Number of scalar tokens per slot.
        elements: usize,
        /// Token representing a numeric delta of -64.
        escape: i128,
        /// Byte range of the encoded delta chunks.
        chunks: Range<usize>,
    },
    /// The byte range of a daily UTF-8 string.
    Text(Range<usize>),
}

/// Loaded TSDB file in its raw decoded or indexed compact representation.
pub enum Tsdb {
    /// Decoded Time Stream file.
    Raw(RawFile),
    /// Indexed Series Array file.
    Compact(CompactFile),
}

/// Compact file bytes and a channel index. Numeric arrays are decoded when requested.
pub struct CompactFile {
    /// Original binary contents including the header.
    bytes: Vec<u8>,
    /// Record index keyed by stored channel name.
    series: HashMap<String, CompactSeries>,
    /// Timestamp offsets of the first and last non-void values, computed on demand.
    coverage: OnceLock<Option<(i64, i64)>>,
}

/// Creates an invalid-data error describing malformed TSDB data with `message`.
fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message.into())
}

/// Checked cursor over a borrowed slice of binary input.
#[derive(Clone, Copy)]
struct Reader<'a> {
    /// Input slice for this cursor.
    bytes: &'a [u8],
    /// Offset of the next unread byte.
    position: usize,
}

impl<'a> Reader<'a> {
    /// Starts a cursor at the beginning of `bytes`.
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    /// Returns the unread tail without advancing the cursor.
    fn rest(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }

    /// Returns and consumes `len` bytes, or reports unexpected EOF if the slice is too short.
    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let bytes = self.rest().get(..len).ok_or(ErrorKind::UnexpectedEof)?;
        self.position += len;
        Ok(bytes)
    }

    /// Consumes and returns one byte, or reports unexpected EOF.
    fn byte(&mut self) -> io::Result<u8> {
        let byte = *self
            .bytes
            .get(self.position)
            .ok_or(ErrorKind::UnexpectedEof)?;
        self.position += 1;
        Ok(byte)
    }

    /// Consumes `width` bytes (at most eight) as a little-endian unsigned integer, or reports
    /// unexpected EOF.
    fn uint(&mut self, width: usize) -> io::Result<u64> {
        let mut bytes = [0; 8];
        bytes[..width].copy_from_slice(self.take(width)?);
        Ok(u64::from_le_bytes(bytes))
    }

    /// Consumes `len` bytes and returns a borrowed UTF-8 string, or reports a short or invalid
    /// string.
    fn text(&mut self, len: usize) -> io::Result<&'a str> {
        std::str::from_utf8(self.take(len)?).map_err(|_| invalid("invalid UTF-8"))
    }

    /// Consumes an unsigned LEB128 integer and returns it or a decoding error.
    fn uleb(&mut self) -> io::Result<u128> {
        for_first_varint_byte(self)
    }

    /// Consumes an unsigned LEB128 integer converted to the requested type T. Returns an error on
    /// invalid encoding or overflow.
    fn natural<T: TryFrom<u128>>(&mut self) -> io::Result<T> {
        T::try_from(self.uleb()?).map_err(|_| invalid("integer out of range"))
    }

    /// Consumes a ZigZag-encoded LEB128 integer and returns the signed value or a decoding error.
    fn zigzag(&mut self) -> io::Result<i128> {
        let n = self.uleb()?;
        Ok(((n >> 1) as i128) ^ -((n & 1) as i128))
    }
}

/// Decodes an unsigned LEB128 integer from `reader`, using a fast path for one-byte values.
/// Returns an error on truncation or excessive length.
fn for_first_varint_byte(reader: &mut Reader<'_>) -> io::Result<u128> {
    let first = reader.byte()?;
    if first < 128 {
        return Ok(first.into());
    }
    let mut result = u128::from(first & 127);
    for shift in (7..=70).step_by(7) {
        let byte = reader.byte()?;
        result |= u128::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(result);
        }
    }
    Err(invalid("ULEB128 too large"))
}

/// Returns the display precision for numeric channel `format`, or `None` for string formats.
fn format_decimals(format: u8) -> Option<u8> {
    match format {
        0 => Some(3),
        1..=7 => Some(format - 1),
        8..=11 => None,
        _ => Some(format & 15),
    }
}

/// Decodes one payload with channel `format` from `reader`. Returns the typed value or a format,
/// encoding, or truncation error.
fn scalar(reader: &mut Reader<'_>, format: u8) -> io::Result<Scalar> {
    let value = match format {
        0 => Scalar::Float(f32::from_bits(reader.uint(4)? as u32) as f64),
        1..=7 => Scalar::Float(f64::from_bits(reader.uint(8)?)),
        8..=11 => {
            let len = usize::try_from(reader.uint(1 << (format - 8))?)
                .map_err(|_| invalid("string too large"))?;
            Scalar::Text(Arc::from(reader.text(len)?))
        }
        _ => {
            let group = format >> 4;
            let decimals = format & 15;
            let width = match group {
                1..=4 => group,
                5 => 8,
                9..=12 => group - 8,
                13 => 8,
                _ => return Err(invalid("unknown scalar format")),
            };
            if decimals > 3 {
                return Err(invalid("unknown fixed-point precision"));
            }
            let raw = reader.uint(width.into())?;
            let shift = 64 - width * 8;
            let value = if group < 8 {
                Scalar::Signed(((raw << shift) as i64) >> shift)
            } else {
                Scalar::Unsigned(raw)
            };
            if decimals == 0 {
                value
            } else {
                Scalar::Float(value.number().unwrap() / 10u32.pow(decimals.into()) as f64)
            }
        }
    };
    Ok(value)
}

impl RawFile {
    /// Creates empty raw parser state positioned immediately after the validated TSDB header.
    fn new() -> Self {
        Self {
            definitions: Vec::new(),
            names: HashMap::new(),
            series: Vec::new(),
            timestamp: None,
            consumed: HEADER.len() as u64,
            text_bytes: 0,
        }
    }

    /// Returns the absolute byte offset immediately after the last complete record.
    pub fn consumed(&self) -> u64 {
        self.consumed
    }

    /// Parses `bytes` beginning at the consumed offset. Returns success at EOF, leaving a partial
    /// record to be replayed, or an error for malformed data.
    pub fn read(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut reader = Reader::new(bytes);
        let mut sort = false;
        while !reader.rest().is_empty() {
            let start = reader.position;
            match self.read_record(&mut reader) {
                Ok(backwards) => sort |= backwards,
                Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                    reader.position = start;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        self.consumed += reader.position as u64;
        if sort {
            for series in &mut self.series {
                series.events.sort_by_key(|event| event.timestamp);
            }
        }
        Ok(())
    }

    /// Consumes one Time Stream record from `reader` and updates raw state. Returns whether the
    /// new timestamp can require reordering, or a decoding error.
    fn read_record(&mut self, reader: &mut Reader<'_>) -> io::Result<bool> {
        let tag = reader.byte()?;
        match tag {
            0xf0 => {
                let timestamp = i64::try_from(reader.uint(8)?)
                    .map_err(|_| invalid("timestamp out of range"))?;
                let backwards = self
                    .timestamp
                    .replace(timestamp)
                    .is_some_and(|old| timestamp < old);
                return Ok(backwards);
            }
            0xf1..=0xf4 => {
                let delta = reader.uint((tag - 0xf0).into())? as i64;
                self.timestamp = Some(
                    self.timestamp
                        .and_then(|ts| ts.checked_add(delta))
                        .ok_or_else(|| invalid("invalid relative timestamp"))?,
                );
            }
            0xf5 | 0xf6 => {
                let id = reader.uint(if tag == 0xf5 { 1 } else { 2 })? as usize;
                let format = reader.byte()?;
                let len = usize::from(reader.byte()?);
                let name = reader.text(len)?;
                let index = if let Some(&index) = self.names.get(name) {
                    index
                } else {
                    let index = self.series.len();
                    self.series.push(RawSeries {
                        decimals: format_decimals(format),
                        events: Vec::new(),
                    });
                    self.names.insert(name.to_owned(), index);
                    index
                };
                if id >= self.definitions.len() {
                    self.definitions.resize(id + 1, None);
                }
                self.definitions[id] = Some((format, index));
            }
            0x00..=0xef | 0xff => {
                let id = if tag == 0xff {
                    reader.uint(2)? as usize
                } else {
                    tag as usize
                };
                let (format, index) = self
                    .definitions
                    .get(id)
                    .copied()
                    .flatten()
                    .ok_or_else(|| invalid("undefined channel"))?;
                let timestamp = self
                    .timestamp
                    .ok_or_else(|| invalid("value before timestamp"))?;
                let value = scalar(reader, format)?;
                if let Scalar::Text(text) = &value {
                    self.text_bytes += text.len() + 24;
                }
                let events = &mut self.series[index].events;
                let backwards = events.last().is_some_and(|last| timestamp < last.timestamp);
                events.push(RawEvent { timestamp, value });
                return Ok(backwards);
            }
            _ => return Err(invalid(format!("unsupported record type 0x{tag:02x}"))),
        }
        Ok(false)
    }

    /// Finds the decoded raw series with stored channel `name`, if present.
    fn series(&self, name: &str) -> Option<&RawSeries> {
        self.names.get(name).map(|&index| &self.series[index])
    }

    /// Estimates retained storage in bytes, including text allocations and vector capacity.
    fn memory(&self) -> usize {
        self.definitions.capacity() * size_of::<Option<(u8, usize)>>()
            + self.names.capacity() * 64
            + self.names.keys().map(String::capacity).sum::<usize>()
            + self.series.capacity() * size_of::<RawSeries>()
            + self
                .series
                .iter()
                .map(|series| series.events.capacity() * size_of::<RawEvent>())
                .sum::<usize>()
            + self.text_bytes
    }
}

/// Indexes the compact records in file `bytes`, including the header. Returns a channel map or an
/// error for invalid framing or metadata.
fn index_compact(bytes: &[u8]) -> io::Result<HashMap<String, CompactSeries>> {
    let mut series = HashMap::new();
    let mut reader = Reader::new(bytes);
    reader.take(HEADER.len())?;
    while !reader.rest().is_empty() {
        let start = reader.position;
        let tag = reader.byte()?;
        let size: usize = reader.natural()?;
        // The stored size includes the tag and the variable-length size itself.
        let payload_start = reader.position;
        let len = size
            .checked_sub(payload_start - start)
            .ok_or_else(|| invalid("invalid record size"))?;
        let mut entry = Reader::new(reader.take(len)?);
        if entry.uleb()? != 0 {
            return Err(invalid("unsupported compact record version"));
        }
        let name_len = entry.natural()?;
        let name = entry.text(name_len)?;
        let record = match tag {
            0xf8 => {
                let slots: usize = entry.natural()?;
                let width: i64 = entry.natural()?;
                let offset = entry.natural()?;
                let decimals = entry.natural()?;
                let elements = entry.natural()?;
                let escape = entry.zigzag()?;
                if slots == 0 || width <= 0 || !matches!(elements, 1 | 3) || escape == -64 {
                    return Err(invalid("invalid series array header"));
                }
                CompactSeries::Numeric {
                    slots,
                    width,
                    offset,
                    decimals,
                    elements,
                    escape,
                    chunks: payload_start + entry.position..reader.position,
                }
            }
            0xf9 => {
                let text_len = entry.natural()?;
                let text_start = payload_start + entry.position;
                entry.text(text_len)?;
                if !entry.rest().is_empty() {
                    return Err(invalid("invalid string record size"));
                }
                CompactSeries::Text(text_start..text_start + text_len)
            }
            _ => return Err(invalid("unexpected record in compact file")),
        };
        series.entry(name.to_owned()).or_insert(record);
    }
    Ok(series)
}

impl Tsdb {
    /// Validates and opens complete file `bytes`. Returns a raw snapshot or a compact index, or a
    /// decoder error.
    pub fn decode(bytes: Vec<u8>) -> io::Result<Self> {
        let records = bytes
            .strip_prefix(HEADER)
            .ok_or_else(|| invalid("invalid TSDB header"))?;
        if matches!(records.first(), Some(0xf8 | 0xf9)) {
            let series = index_compact(&bytes)?;
            Ok(Self::Compact(CompactFile {
                bytes,
                series,
                coverage: OnceLock::new(),
            }))
        } else {
            let mut file = RawFile::new();
            file.read(records)?;
            Ok(Self::Raw(file))
        }
    }

    /// Estimates the loaded file's retained bytes for cache accounting.
    pub fn memory(&self) -> usize {
        match self {
            Self::Raw(file) => file.memory(),
            Self::Compact(file) => {
                file.bytes.capacity()
                    + file.series.capacity() * 160
                    + file.series.keys().map(String::capacity).sum::<usize>()
            }
        }
    }

    /// Returns the oldest and newest actual sample, using UTC midnight `day` for compact files.
    /// Empty files and undated compact files have no reported data bounds.
    pub fn data_bounds(&self, day: Option<i64>) -> Option<(i64, i64)> {
        match self {
            Self::Raw(file) => file
                .series
                .iter()
                .filter_map(|series| {
                    Some((
                        series.events.first()?.timestamp,
                        series.events.last()?.timestamp,
                    ))
                })
                .reduce(merge_bounds),
            Self::Compact(file) => {
                let day = day?;
                let (first, last) = (*file.coverage.get_or_init(|| file.sample_offsets()))?;
                Some((day.checked_add(first)?, day.checked_add(last)?))
            }
        }
    }

    /// Returns the most recently decoded Time Stream timestamp, including timestamp-only records.
    /// Compact files have no stream cursor.
    pub fn latest_timestamp(&self) -> Option<i64> {
        match self {
            Self::Raw(file) => file.timestamp,
            Self::Compact(_) => None,
        }
    }

    /// Returns numeric display precision for stored channel `name`, if available.
    pub fn decimals(&self, name: &str) -> Option<u8> {
        match self {
            Self::Raw(file) => file.series(name)?.decimals,
            Self::Compact(file) => match file.series.get(name)? {
                CompactSeries::Numeric { decimals, .. } => Some((*decimals).min(6)),
                CompactSeries::Text(_) => None,
            },
        }
    }

    /// Returns points for stored channel `name` within inclusive Unix millisecond bounds `start`
    /// and `end`. `day` is UTC midnight for compact timestamps. A decoding failure is returned as
    /// an error.
    pub fn points(&self, name: &str, day: i64, start: i64, end: i64) -> io::Result<Vec<Point>> {
        match self {
            Self::Raw(file) => Ok(file.series(name).map_or_else(Vec::new, |data| {
                let first = data.events.partition_point(|event| event.timestamp < start);
                let last = data.events.partition_point(|event| event.timestamp <= end);
                data.events[first..last]
                    .iter()
                    .map(|event| Point::Scalar {
                        timestamp: event.timestamp,
                        value: event.value.clone(),
                    })
                    .collect()
            })),
            Self::Compact(file) => file.points(name, day, start, end),
        }
    }

    /// Calls `visit` for channels with values, passing the stored name and any text samples the
    /// catalog can inspect. Produces no separate return value.
    pub fn catalog(&self, mut visit: impl FnMut(&str, Option<&str>)) {
        match self {
            Self::Raw(file) => {
                for (name, &index) in &file.names {
                    let events = &file.series[index].events;
                    if let Some(last) = events.last() {
                        visit(name, None);
                        if last.value.text().is_some() {
                            for text in events.iter().rev().filter_map(|event| event.value.text()) {
                                visit(name, Some(text));
                            }
                        }
                    }
                }
            }
            Self::Compact(file) => {
                for (name, record) in &file.series {
                    match record {
                        CompactSeries::Text(range) => {
                            visit(name, std::str::from_utf8(&file.bytes[range.clone()]).ok())
                        }
                        CompactSeries::Numeric {
                            chunks, elements, ..
                        } => {
                            if array_has_values(&file.bytes[chunks.clone()], *elements)
                                .unwrap_or(false)
                            {
                                visit(name, None);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Checks compact chunk `bytes` with `elements` scalars per slot. Returns whether it finds a
/// non-void token or an error encountered during the scan.
fn array_has_values(bytes: &[u8], elements: usize) -> io::Result<bool> {
    let mut reader = Reader::new(bytes);
    while !reader.rest().is_empty() {
        let count = reader.zigzag()?;
        let tokens = if count >= 1 {
            usize::try_from(count)
                .ok()
                .and_then(|n| n.checked_mul(elements))
                .ok_or_else(|| invalid("chunk out of range"))?
        } else if count <= -3 {
            1
        } else {
            return Err(invalid("invalid array chunk size"));
        };
        for _ in 0..tokens {
            if reader.zigzag()? != -64 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Finds the first and last occupied slot within `slots` in compact chunk `bytes`.
/// Literal slots contain `elements` tokens. Repeated chunks share one token.
fn occupied_slots(bytes: &[u8], slots: usize, elements: usize) -> io::Result<Option<(i64, i64)>> {
    let mut reader = Reader::new(bytes);
    let mut next = 0usize;
    let mut bounds = None;
    while !reader.rest().is_empty() {
        let count = reader.zigzag()?;
        if (-2..=0).contains(&count) {
            return Err(invalid("invalid array chunk size"));
        }
        let count_abs =
            usize::try_from(count.unsigned_abs()).map_err(|_| invalid("chunk out of range"))?;
        let end = next
            .checked_add(count_abs)
            .filter(|end| *end <= slots)
            .ok_or_else(|| invalid("too many array time slots"))?;
        let mut include = |first: usize, last: usize| {
            let range = (first as i64, last as i64);
            bounds = Some(bounds.map_or(range, |previous| merge_bounds(previous, range)));
        };
        if count < 0 {
            if reader.zigzag()? != -64 {
                include(next, end - 1);
            }
        } else {
            for index in next..end {
                let mut occupied = false;
                for _ in 0..elements {
                    occupied |= reader.zigzag()? != -64;
                }
                if occupied {
                    include(index, index);
                }
            }
        }
        next = end;
    }
    Ok(bounds)
}

/// Merges two inclusive time ranges.
fn merge_bounds(left: (i64, i64), right: (i64, i64)) -> (i64, i64) {
    (left.0.min(right.0), left.1.max(right.1))
}

impl CompactFile {
    /// Locates non-void time slots without reconstructing the delta-encoded values.
    fn sample_offsets(&self) -> Option<(i64, i64)> {
        self.series
            .values()
            .filter_map(|series| match series {
                CompactSeries::Text(_) => Some((0, 0)),
                CompactSeries::Numeric {
                    slots,
                    width,
                    offset,
                    elements,
                    chunks,
                    ..
                } => {
                    let (first, last) =
                        occupied_slots(&self.bytes[chunks.clone()], *slots, *elements).ok()??;
                    let center = offset.checked_add(width / 2)?;
                    Some((
                        first.checked_mul(*width)?.checked_add(center)?,
                        last.checked_mul(*width)?.checked_add(center)?,
                    ))
                }
            })
            .reduce(merge_bounds)
    }

    /// Decodes channel `name` from a compact file. Anchors timestamps at UTC midnight `day` and
    /// emits points within inclusive millisecond bounds `start` and `end`. Returns a decoding
    /// error for malformed data encountered in the scan.
    fn points(&self, name: &str, day: i64, start: i64, end: i64) -> io::Result<Vec<Point>> {
        let Some(record) = self.series.get(name) else {
            return Ok(Vec::new());
        };
        let CompactSeries::Numeric {
            slots,
            width,
            offset,
            decimals,
            elements,
            escape,
            chunks,
        } = record
        else {
            if let CompactSeries::Text(range) = record {
                if (start..=end).contains(&day) {
                    let text = std::str::from_utf8(&self.bytes[range.clone()])
                        .map_err(|_| invalid("invalid text"))?;
                    return Ok(vec![Point::Scalar {
                        timestamp: day,
                        value: Scalar::Text(Arc::from(text)),
                    }]);
                }
            }
            return Ok(Vec::new());
        };
        let (slots, width, elements) = (*slots, *width, *elements);
        let first = day
            .checked_add(*offset)
            .and_then(|t| t.checked_add(width / 2))
            .ok_or_else(|| invalid("array time out of range"))?;
        let last = i64::try_from(slots - 1)
            .ok()
            .and_then(|i| i.checked_mul(width))
            .and_then(|span| first.checked_add(span))
            .ok_or_else(|| invalid("array time out of range"))?;
        if end < first || start > last {
            return Ok(Vec::new());
        }
        let wanted_start =
            (start.saturating_sub(first).max(0) as u64).div_ceil(width as u64) as usize;
        let wanted_end = ((end.min(last) - first) / width) as usize + 1;
        let scale = 10f64.powi(i32::from(*decimals));
        let mut reader = Reader::new(&self.bytes[chunks.clone()]);
        let mut result = Vec::new();
        let mut index = 0;
        let mut previous = 0i128;
        while index < wanted_end {
            let count = reader.zigzag()?;
            if (-2..=0).contains(&count) {
                return Err(invalid("invalid array chunk size"));
            }
            let run =
                usize::try_from(count.unsigned_abs()).map_err(|_| invalid("chunk out of range"))?;
            let chunk_end = index
                .checked_add(run)
                .filter(|n| *n <= slots)
                .ok_or_else(|| invalid("too many array time slots"))?;
            let repeated = if count < 0 {
                Some(reader.zigzag()?)
            } else {
                None
            };
            if let Some(token) = repeated {
                // A repeated void skips all slots without advancing the delta accumulator.
                if token == -64 {
                    index = chunk_end;
                    continue;
                }
                let delta = if token == *escape { -64 } else { token };
                // Advance repeated deltas before the requested range in one step.
                let skip = chunk_end.min(wanted_start).saturating_sub(index);
                previous = add_delta(previous, delta, skip * elements)?;
                index += skip;
            }
            // The accumulator is shared by all scalar positions, including
            // min, average, and max within a triplet.
            while index < chunk_end.min(wanted_end) {
                let mut values = [0.0; 3];
                let mut voids = 0;
                for value in &mut values[..elements] {
                    let token = match repeated {
                        Some(token) => token,
                        None => reader.zigzag()?,
                    };
                    if token == -64 {
                        voids += 1;
                    } else {
                        let delta = if token == *escape { -64 } else { token };
                        previous = add_delta(previous, delta, 1)?;
                        *value = previous as f64 / scale;
                    }
                }
                if voids != 0 && voids != elements {
                    return Err(invalid("partly void array slot"));
                }
                if voids == 0 && index >= wanted_start {
                    let timestamp = first + index as i64 * width;
                    let point = if elements == 1 {
                        Point::Scalar {
                            timestamp,
                            value: Scalar::Float(values[0]),
                        }
                    } else {
                        let start = day + (timestamp - day).div_euclid(width) * width;
                        Point::Bucket {
                            timestamp,
                            start,
                            end: start + width - 1,
                            count: None,
                            values: Aggregate {
                                min: values[0],
                                avg: values[1],
                                max: values[2],
                            },
                        }
                    };
                    result.push(point);
                }
                index += 1;
            }
        }
        Ok(result)
    }
}

/// Returns `previous + delta * count` for a run of `count` scalar deltas, or an overflow error.
fn add_delta(previous: i128, delta: i128, count: usize) -> io::Result<i128> {
    delta
        .checked_mul(count as i128)
        .and_then(|delta| previous.checked_add(delta))
        .ok_or_else(|| invalid("array delta overflow"))
}

#[cfg(test)]
mod tests {
    use super::{occupied_slots, Point, Scalar, Tsdb, HEADER};

    /// Void runs at either end do not contribute to a compact file's data age.
    #[test]
    fn coverage_skips_void_slots() {
        let chunks = [
            5, 127, // Three repeated void slots.
            6, 127, 0, 127, // Three literal slots with only the middle one occupied.
            5, 2, // Three repeated numeric slots.
            5, 127, // Three repeated void slots.
        ];
        assert_eq!(occupied_slots(&chunks, 12, 1).unwrap(), Some((4, 8)));
        assert_eq!(occupied_slots(&[5, 127], 3, 1).unwrap(), None);
    }

    /// Checks that a partial raw value is replayed from its record boundary and signed 24-bit
    /// values decode correctly.
    #[test]
    fn replays_partial_record_after_append() {
        let mut bytes = HEADER.to_vec();
        bytes.extend([0xf5, 0, 0x30, 1, b'x', 0xf0]);
        bytes.extend(1000u64.to_le_bytes());
        bytes.extend([0, 0xfe, 0xff, 0xff, 0xf1, 5]);
        let complete = bytes.len() as u64;
        bytes.extend([0, 0x01]);
        let Tsdb::Raw(mut file) = Tsdb::decode(bytes).unwrap() else {
            panic!("expected Time Stream")
        };
        assert_eq!(file.consumed(), complete);

        file.read(&[0, 0x01, 0x01, 0x00]).unwrap();
        let data = Tsdb::Raw(file);
        let points = data.points("x", 0, 1000, 1005).unwrap();
        assert_eq!(points.len(), 2);
        assert!(matches!(
            points[0],
            Point::Scalar {
                timestamp: 1000,
                value: Scalar::Signed(-2)
            }
        ));
        assert!(matches!(
            points[1],
            Point::Scalar {
                timestamp: 1005,
                value: Scalar::Signed(257)
            }
        ));
    }
}
