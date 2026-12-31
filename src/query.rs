//! Dashboard query parsing, time-series retrieval, downsampling, and stats.

use crate::cache::{Activity, Cache, CacheRow};
use crate::config::{self, VirtualConfig};
use crate::energy::{self, EnergyBin, EnergyRequest, MAX_HOLD_MS};
use crate::storage::{basename, label, Family, FileView, Storage, DAY, LEVELS};
use crate::tsdb::{Aggregate, Point, Scalar};
use crate::virtual_series::Evaluator;
use crate::{ApiError, ApiResult};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;

/// JSON field names exposed as synthetic numeric MQTT series.
const MQTT_FIELDS: [&str; 3] = ["temperature_C", "humidity", "rssi"];

/// Decoded query parameters with repeated values in input order.
pub type Params = HashMap<String, Vec<String>>;

/// Returns the first value for `name` in `params`, if present.
pub fn param<'a>(params: &'a Params, name: &str) -> Option<&'a str> {
    params.get(name)?.first().map(String::as_str)
}

/// Returns the first value for `name` in `params`, or an API error identifying the missing
/// parameter.
fn required<'a>(params: &'a Params, name: &str) -> ApiResult<&'a str> {
    param(params, name)
        .ok_or_else(|| ApiError::bad(format!("Missing required query parameter: {name}")))
}

/// Parses `text` as epoch seconds, epoch milliseconds, or an ISO date/time. Returns Unix
/// milliseconds or a bad-request error.
fn timestamp(text: &str) -> ApiResult<i64> {
    let text = text.trim();
    let int = text
        .as_bytes()
        .iter()
        .skip(usize::from(text.starts_with('-')))
        .all(u8::is_ascii_digit);
    let value = if int {
        text.parse::<i64>().ok().map(|n| {
            if n.unsigned_abs() < 10_000_000_000 {
                n * 1000
            } else {
                n
            }
        })
    } else {
        let iso = text.replace(',', ".");
        DateTime::parse_from_rfc3339(&iso)
            .ok()
            .map(|date| date.timestamp_millis())
            .or_else(|| {
                let mut iso = iso;
                if iso.len() >= 11 && iso.is_char_boundary(10) && iso.is_char_boundary(11) {
                    iso.replace_range(10..11, "T");
                }
                [
                    "%Y-%m-%dT%H:%M:%S%.f%#z",
                    "%Y-%m-%dT%H:%M%#z",
                    "%Y-%m-%dT%H%#z",
                ]
                .into_iter()
                .find_map(|fmt| {
                    DateTime::parse_from_str(&iso, fmt)
                        .ok()
                        .map(|d| d.timestamp_millis())
                })
                .or_else(|| {
                    ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M", "%Y-%m-%dT%H"]
                        .into_iter()
                        .find_map(|fmt| {
                            NaiveDateTime::parse_from_str(&iso, fmt)
                                .ok()
                                .map(|date| date.and_utc().timestamp_millis())
                        })
                })
            })
            .or_else(|| {
                NaiveDate::parse_from_str(text, "%Y-%m-%d")
                    .ok()
                    .map(|date| {
                        date.and_hms_opt(0, 0, 0)
                            .unwrap()
                            .and_utc()
                            .timestamp_millis()
                    })
            })
    };
    value
        .filter(|ts| {
            DateTime::from_timestamp_millis(*ts)
                .is_some_and(|date| (1..=9999).contains(&chrono::Datelike::year(&date)))
        })
        .ok_or_else(|| ApiError::bad(format!("Invalid timestamp: {text}")))
}

/// Returns inclusive Unix millisecond bounds from `params`. When `optional` is true, missing
/// bounds default to the epoch and now. Invalid or reversed bounds produce an error.
fn range(params: &Params, optional: bool) -> ApiResult<(i64, i64)> {
    let read = |name, default| {
        if optional {
            param(params, name).map(timestamp).unwrap_or(Ok(default))
        } else {
            timestamp(required(params, name)?)
        }
    };
    let start = read("start", 0)?;
    let end = read("end", Utc::now().timestamp_millis())?;
    if end < start {
        return Err(ApiError::bad("end must be >= start"));
    }
    Ok((start, end))
}

/// Validated event or stats request options with inclusive Unix millisecond bounds.
#[derive(Clone, Copy)]
pub struct Query {
    /// Inclusive Unix millisecond lower bound.
    pub start: i64,
    /// Inclusive Unix millisecond upper bound.
    pub end: i64,
    /// Desired minimum resolution used to select automatic granularity.
    min_points: i64,
    /// Explicit bucket width in milliseconds. Zero requests raw and None requests auto.
    override_width: Option<i64>,
}

impl Query {
    /// Builds a query from `params`. `stats` enables the stats default for minPoints and automatic
    /// granularity. Returns an error for invalid options.
    fn new(params: &Params, stats: bool) -> ApiResult<Self> {
        let (start, end) = range(params, false)?;
        let min_points = if stats {
            param(params, "minPoints").unwrap_or("10")
        } else {
            required(params, "minPoints")?
        };
        let min_points: i64 = min_points
            .trim()
            .parse()
            .map_err(|_| ApiError::bad("minPoints must be an integer"))?;
        if min_points <= 0 {
            return Err(ApiError::bad("minPoints must be > 0"));
        }
        let override_width = if stats {
            None
        } else {
            match param(params, "granularity")
                .unwrap_or("auto")
                .trim()
                .to_ascii_lowercase()
                .as_str()
            {
                "" | "auto" => None,
                "raw" => Some(0),
                text => Some(
                    LEVELS
                        .iter()
                        .find(|(_, label)| *label == text)
                        .ok_or_else(|| ApiError::bad(format!("Unsupported granularity: {text}")))?
                        .0,
                ),
            }
        };
        Ok(Self {
            start,
            end,
            min_points,
            override_width,
        })
    }

    /// Returns the selected bucket width in milliseconds, or zero for raw mode.
    fn width(self) -> i64 {
        self.override_width.unwrap_or_else(|| {
            let span = self.end - self.start + 1;
            LEVELS
                .iter()
                .rev()
                .find(|(width, _)| (span + width - 1) / width >= self.min_points)
                .map_or(0, |(width, _)| *width)
        })
    }

    /// Returns the API label for the requested granularity, including `auto` for automatic
    /// selection.
    fn granularity(self) -> &'static str {
        self.override_width.map_or("auto", label)
    }
}

/// Returns the requested names from `params` in input order, or an error when none are specified.
fn requested_series(params: &Params) -> ApiResult<&[String]> {
    params
        .get("series")
        .filter(|names| !names.is_empty())
        .map(Vec::as_slice)
        .ok_or_else(|| ApiError::bad("Missing required query parameter: series"))
}

/// One UTC day's intersection with the request range and its live-day status.
pub struct DayWindow {
    /// UTC midnight timestamp in milliseconds.
    day: i64,
    /// ISO date string used in filenames.
    date: String,
    /// Inclusive lower bound clipped to the UTC day.
    start: i64,
    /// Inclusive upper bound clipped to the UTC day.
    end: i64,
    /// Whether to apply live-day aggregation rules.
    current: bool,
}

impl DayWindow {
    /// Creates a window for UTC midnight `day`, intersecting inclusive millisecond bounds `start`
    /// and `end`. `today` is the UTC midnight used to identify live data.
    pub fn new(day: i64, start: i64, end: i64, today: i64) -> Self {
        Self {
            day,
            date: date_name(day),
            start: start.max(day),
            end: end.min(day + DAY - 1),
            current: day == today,
        }
    }

    /// Returns the inclusive raw-event bounds for closed buckets of `width` milliseconds whose
    /// centers lie in the window. `latest` is the most recent stream timestamp. Returns `None` if
    /// no eligible bucket is closed.
    fn closed_bounds(&self, width: i64, latest: i64) -> Option<(i64, i64)> {
        let first_center = self.day + width / 2;
        let first = (self.start - first_center + width - 1).div_euclid(width);
        let last = (self.end - first_center).div_euclid(width);
        let open = (latest - self.day).div_euclid(width).min((DAY - 1) / width);
        let last = last.min(open - 1);
        (first <= last).then(|| (self.day + first * width, self.day + (last + 1) * width - 1))
    }
}

/// Internal points, provenance, precision, and downsampled state for a series or part of one.
#[derive(Default)]
pub struct SeriesData {
    /// Scalar and bucket points.
    pub points: Vec<Point>,
    /// Basenames of files consulted.
    pub files: Vec<String>,
    /// Numeric display precision when known.
    pub decimals: Option<u8>,
    /// Whether the points represent bucketed data.
    pub downsampled: bool,
}

impl SeriesData {
    /// Reports whether all points are numeric. Empty data qualifies.
    pub fn all_numeric(&self) -> bool {
        self.points.iter().all(Point::is_numeric)
    }

    /// Appends a day of `data` to this result, using requested bucket `width` to merge flags and
    /// `seen` to deduplicate source basenames.
    fn attach(&mut self, data: Self, width: i64, seen: &mut HashSet<String>) {
        if !data.points.is_empty() {
            if width > 0 && !data.downsampled {
                self.downsampled = false;
            }
            if width == 0 && data.downsampled {
                self.downsampled = true;
            }
        }
        self.decimals = self.decimals.max(data.decimals);
        self.points.extend(data.points);
        self.files.extend(
            data.files
                .into_iter()
                .filter(|name| seen.insert(name.clone())),
        );
    }
}

/// Dashboard event response for one requested series.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EventResult {
    /// Series name echoed from the request.
    series: String,
    /// Inclusive lower bound in Unix milliseconds.
    start: i64,
    /// Inclusive upper bound in Unix milliseconds.
    end: i64,
    /// Resolution target echoed from the request.
    requested_min_points: i64,
    /// User-supplied granularity label or auto.
    requested_granularity: &'static str,
    /// Number of points in this response.
    returned_points: usize,
    /// Whether the result is reported as bucketed.
    downsampled: bool,
    /// Source basenames in first-use order.
    files: Vec<String>,
    /// Events ordered by timestamp.
    points: Vec<Point>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Optional numeric display precision.
    decimal_places: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Effective bucket width when downsampled.
    granularity_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Optional explanation when text values prevented aggregation.
    note: Option<&'static str>,
}

/// Dashboard event response for repeated series parameters, preserving request order.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventBatch<'a> {
    /// Inclusive lower bound in Unix milliseconds.
    start: i64,
    /// Inclusive upper bound in Unix milliseconds.
    end: i64,
    /// Resolution target echoed from the request.
    requested_min_points: i64,
    /// Granularity label echoed from the request.
    requested_granularity: &'static str,
    /// Requested names in input order.
    requested_series: &'a [String],
    /// One result per requested name in the same order.
    events: Vec<EventResult>,
}

/// Current and maximum values cached for a series and exact request bounds.
#[derive(Clone, Copy)]
struct Summary {
    /// Inclusive lower bound used as part of the cache match.
    start: i64,
    /// Inclusive upper bound used as part of the cache match.
    end: i64,
    /// Latest raw value or bucket average.
    current: f64,
    /// Maximum raw value or bucket maximum.
    max: f64,
    /// Precision hint returned with the stats item.
    decimals: u8,
    /// Timestamp of the first data point in the summary.
    oldest_timestamp_ms: i64,
    /// Timestamp of the last data point in the summary.
    newest_timestamp_ms: i64,
}

impl Summary {
    /// Builds a stats summary from event `result`, or returns `None` for empty data or points
    /// without suitable numeric values.
    fn from_events(result: &EventResult) -> Option<Self> {
        let mut current = None;
        let mut max = f64::NEG_INFINITY;
        for point in &result.points {
            let (last, high) = match point {
                Point::Scalar { value, .. } => {
                    let value = value.number()?;
                    (value, value)
                }
                Point::Bucket { values, .. } if result.downsampled => (values.avg, values.max),
                _ => return None,
            };
            current = Some(last);
            max = max.max(high);
        }
        Some(Self {
            start: result.start,
            end: result.end,
            oldest_timestamp_ms: result.points.first()?.timestamp(),
            newest_timestamp_ms: result.points.last()?.timestamp(),
            current: current?,
            max,
            decimals: result.decimal_places.filter(|dp| *dp != 0).unwrap_or(3),
        })
    }

    /// Serializes this summary as a stats item for series `name`.
    fn json(self, name: &str) -> Value {
        json!({"series":name,"currentValue":self.current,"maxValue":self.max,"decimalPlaces":self.decimals})
    }
}

/// JSON row for one of the shared file cache's resolution classes.
#[derive(Serialize)]
struct FileClass {
    /// Filename resolution, or `raw` for timestamped streams.
    class: &'static str,
    /// Occupancy and counters for this resolution.
    #[serde(flatten)]
    row: CacheRow,
}

/// Query service sharing file snapshots and a bounded stats cache.
pub struct Queries {
    /// Data directories and bounded snapshot cache.
    pub storage: Storage,
    /// Latest exact-range summary per series, indexed by API name.
    stats: Mutex<Cache<String, Summary>>,
}

impl Queries {
    /// Creates a query service for `primary` and optional fallback `secondary`. Divides the
    /// `limit` byte budget between file and stats caches.
    pub fn new(primary: PathBuf, secondary: Option<PathBuf>, limit: usize) -> Self {
        let stats_budget = (limit / 16).min(4 * 1024 * 1024);
        Self {
            storage: Storage::new(primary, secondary, limit - stats_budget),
            stats: Mutex::new(Cache::new(stats_budget)),
        }
    }

    /// Discards stats summaries when virtual-series configuration changes.
    pub fn clear_stats(&self) {
        self.stats.lock().unwrap().clear(false);
    }

    /// Returns a snapshot of both retained caches. An explicit clear resets their entries
    /// and counters and returns the freshly cleared snapshot.
    pub fn cache_stats(&self, clear: bool) -> Value {
        let (summary_budget, summary) = {
            let mut stats = self.stats.lock().unwrap();
            if clear {
                stats.clear(true);
            }
            let mut row = CacheRow {
                activity: stats.activity("summaries"),
                ..CacheRow::default()
            };
            for (_, entry, info) in stats.entries() {
                row.include(
                    info,
                    Some((entry.oldest_timestamp_ms, entry.newest_timestamp_ms)),
                );
            }
            (stats.limit(), row)
        };
        let (file_budget, files) = self.storage.cache_stats(clear);
        let mut activity = Activity::default();
        let mut entries = 0;
        let mut used_bytes = 0;
        let mut oldest_filled_at_ms = None;
        let mut newest_filled_at_ms = None;
        for row in files
            .iter()
            .map(|(_, row)| row)
            .chain(std::iter::once(&summary))
        {
            activity.add(row.activity);
            entries += row.entries;
            used_bytes += row.used_bytes;
            if let Some(oldest) = row.oldest_filled_at_ms {
                oldest_filled_at_ms =
                    Some(oldest_filled_at_ms.map_or(oldest, |t: i64| t.min(oldest)));
            }
            newest_filled_at_ms = newest_filled_at_ms.max(row.newest_filled_at_ms);
        }
        let classes: Vec<_> = files
            .into_iter()
            .map(|(class, row)| FileClass { class, row })
            .collect();
        json!({
            "sampledAtMs": Utc::now().timestamp_millis(),
            "budgetBytes": file_budget + summary_budget,
            "fileBudgetBytes": file_budget,
            "summaryBudgetBytes": summary_budget,
            "usedBytes": used_bytes,
            "entries": entries,
            "activity": activity,
            "oldestFilledAtMs": oldest_filled_at_ms,
            "newestFilledAtMs": newest_filled_at_ms,
            "classes": classes,
            "summaries": summary,
        })
    }

    /// Returns normalized virtual-series settings from the primary directory, or a read or JSON
    /// parsing error.
    pub fn virtual_config(&self) -> ApiResult<VirtualConfig> {
        VirtualConfig::parse(
            config::read(&self.storage.primary, "virtual_series.json")?,
            false,
        )
    }

    /// Builds the catalog JSON for `params`, including file provenance and matching virtual and
    /// MQTT series. Returns errors for invalid filters or configuration.
    pub fn series(&self, params: &Params) -> ApiResult<Value> {
        let (start, end) = range(params, true)?;
        let prefix = param(params, "prefix").unwrap_or("").trim();
        let only_mqtt = prefix.trim_end_matches('/') == "mqttlog";
        let mut names = BTreeSet::new();
        let mut files = Vec::new();
        for family in [Family::Main, Family::Mqtt] {
            if only_mqtt && family == Family::Main {
                continue;
            }
            for path in self.storage.catalog(family, start, end) {
                files.push(basename(&path));
                let Ok(file) = self.storage.load(&path) else {
                    continue;
                };
                file.catalog(|name, payload| {
                    let name = family.api_name(name);
                    if !name.starts_with(prefix) {
                        return;
                    }
                    if family == Family::Mqtt {
                        if let Some(payload) = payload {
                            let fields = MQTT_FIELDS.map(|field| format!("{name}/{field}"));
                            if fields.iter().any(|field| !names.contains(field)) {
                                if let Ok(value) = serde_json::from_str::<Value>(payload) {
                                    for (key, field) in MQTT_FIELDS.into_iter().zip(fields) {
                                        if value.get(key).is_some_and(Value::is_number) {
                                            names.insert(field);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    names.insert(name);
                });
            }
        }
        if !only_mqtt {
            names.extend(
                self.virtual_config()?
                    .virtual_series
                    .into_iter()
                    .map(|d| d.name)
                    .filter(|name| name.starts_with(prefix)),
            );
        }
        Ok(json!({"start": start, "end": end, "files": files, "series": names}))
    }

    /// Queries event `params` and returns UTF-8 JSON bytes in single-series or batch form.
    /// Successful calculations also update the stats cache.
    pub fn events(&self, params: &Params) -> ApiResult<Vec<u8>> {
        let query = Query::new(params, false)?;
        let names = requested_series(params)?;
        let generation = self.stats.lock().unwrap().generation();
        let mut events = self.event_items(query, names)?;
        let summaries: Vec<_> = events.iter().map(Summary::from_events).collect();
        {
            let mut stats = self.stats.lock().unwrap();
            if stats.generation() == generation {
                for (event, summary) in events.iter().zip(summaries) {
                    if let Some(summary) = summary {
                        let key = event.series.clone();
                        let bytes = 256 + key.len() * 2;
                        stats.put(key, summary, bytes, "summaries");
                    } else {
                        stats.remove(&event.series);
                    }
                }
            }
        }
        if names.len() == 1 {
            crate::json_bytes(&events.pop().unwrap())
        } else {
            crate::json_bytes(&EventBatch {
                start: query.start,
                end: query.end,
                requested_min_points: query.min_points,
                requested_granularity: query.granularity(),
                requested_series: names,
                events,
            })
        }
    }

    /// Returns stats response JSON for `params`. Reuses exact-range summaries and computes missing
    /// ones from events. Invalid queries and read failures propagate.
    pub fn stats(&self, params: &Params) -> ApiResult<Value> {
        let query = Query::new(params, true)?;
        let names = requested_series(params)?;
        let mut hits = 0;
        let mut missing = Vec::new();
        let mut summaries = HashMap::new();
        let generation = {
            let mut stats = self.stats.lock().unwrap();
            for name in names {
                match stats.get(name, "summaries", |s| {
                    s.start == query.start && s.end == query.end
                }) {
                    Some(summary) => {
                        hits += 1;
                        summaries.insert(name.as_str(), *summary);
                    }
                    None => missing.push(name.clone()),
                }
            }
            stats.generation()
        };
        if !missing.is_empty() {
            let computed: Vec<_> = self
                .event_items(query, &missing)?
                .iter()
                .map(Summary::from_events)
                .collect();
            let mut stats = self.stats.lock().unwrap();
            for (name, summary) in missing.iter().zip(computed) {
                if let Some(summary) = summary {
                    if summaries.insert(name.as_str(), summary).is_some() {
                        hits += 1;
                    }
                    if stats.generation() == generation {
                        stats.put(name.clone(), summary, 256 + name.len() * 2, "summaries");
                    }
                } else if stats.generation() == generation {
                    stats.remove(name);
                }
            }
        }
        let items: Vec<_> = names
            .iter()
            .filter_map(|name| summaries.get(name.as_str()).map(|s| s.json(name)))
            .collect();
        Ok(stats_payload(query, names, hits, items))
    }

    /// Executes validated `query` for `names` and returns one result per name in that order, or an
    /// error reading or processing data.
    fn event_items(&self, query: Query, names: &[String]) -> ApiResult<Vec<EventResult>> {
        let width = query.width();
        let today = Utc::now().timestamp_millis().div_euclid(DAY) * DAY;
        let virtual_config = self.virtual_config()?;
        let mut series: Vec<_> = names
            .iter()
            .map(|_| SeriesData {
                downsampled: width > 0,
                ..SeriesData::default()
            })
            .collect();
        let mut seen: Vec<_> = names.iter().map(|_| HashSet::new()).collect();
        // Walk days first so all series in a batch can share the same
        // file snapshots and derived operands for that day.
        for index in query.start.div_euclid(DAY)..=query.end.div_euclid(DAY) {
            let day = index * DAY;
            let start = query.start.max(day);
            let end = query.end.min(day + DAY - 1);
            let window = DayWindow::new(day, start, end, today);
            let files = self.storage.view();
            let mut evaluator = Evaluator::new(
                self,
                &files,
                &virtual_config,
                day,
                start..=end,
                width,
                today,
            );
            for ((name, result), seen) in names.iter().zip(&mut series).zip(&mut seen) {
                let data = self.day_series(name, &files, &window, width, &mut evaluator)?;
                result.attach(data, width, seen);
            }
        }
        Ok(names
            .iter()
            .zip(series)
            .map(|(name, mut result)| {
                if !result.points.is_sorted_by_key(Point::timestamp) {
                    result.points.sort_by_key(Point::timestamp);
                }
                let note = (width > 0 && !result.all_numeric()).then_some(
                    "Series is non-numeric; returned raw values without min/avg/max aggregation.",
                );
                EventResult {
                    series: name.clone(),
                    start: query.start,
                    end: query.end,
                    requested_min_points: query.min_points,
                    requested_granularity: query.granularity(),
                    returned_points: result.points.len(),
                    downsampled: result.downsampled,
                    files: result.files,
                    points: result.points,
                    decimal_places: result.decimals,
                    granularity_ms: result.downsampled.then_some(if width == 0 {
                        1000
                    } else {
                        width
                    }),
                    note,
                }
            })
            .collect())
    }

    /// Reads a real, virtual, or extracted MQTT series for one day's query window.
    fn day_series(
        &self,
        name: &str,
        files: &FileView<'_>,
        window: &DayWindow,
        width: i64,
        evaluator: &mut Evaluator<'_>,
    ) -> ApiResult<SeriesData> {
        let (family, storage_name) = Family::from_series(name);
        if let Some((topic, field)) = synthetic(name) {
            let raw = self.real_day(files, Family::Mqtt, topic, window, 0, false)?;
            return Ok(SeriesData {
                points: synthetic_points(raw.points, field, window.day, width),
                files: raw.files,
                decimals: Some(3),
                downsampled: width > 0,
            });
        }
        if family == Family::Main {
            if let Some(data) = evaluator.get(storage_name)? {
                return Ok(data);
            }
        }
        self.real_day(files, family, storage_name, window, width, false)
    }

    /// Selects the coarsest available archive for a file family and UTC date
    /// up to the requested width. Raw-only days use the requested width.
    fn archive_width(&self, family: Family, date: &str, width: i64) -> i64 {
        LEVELS
            .iter()
            .rev()
            .map(|&(level, _)| level)
            .filter(|&level| level <= width)
            .find(|&level| self.storage.compact(family, date, level).is_some())
            .unwrap_or(width)
    }

    /// Folds numeric archive buckets into a typical local day for each requested series.
    /// The browser supplies UTC offset changes so historical wall times follow its zone.
    /// Only a single storage day and the per-slot sums and counts are held at once.
    pub fn daily_profile(&self, params: &Params) -> ApiResult<Value> {
        let (start, end) = range(params, false)?;
        let names = requested_series(params)?;
        let resolution = required(params, "granularity")?;
        let annual = resolution == "day";
        let width = match resolution {
            "day" | "1h" => 3_600_000,
            "15m" => 900_000,
            _ => return Err(ApiError::bad("Profiles require 15m, 1h or day")),
        };
        let mut offsets = Vec::new();
        for entry in params.get("offset").into_iter().flatten() {
            let (time, minutes) = entry
                .split_once(':')
                .ok_or_else(|| ApiError::bad("Expected offset=time:minutes"))?;
            let time = timestamp(time)?;
            let minutes = minutes
                .parse::<i64>()
                .ok()
                .filter(|n| (-1440..=1440).contains(n))
                .ok_or_else(|| ApiError::bad("Invalid UTC offset in minutes"))?;
            offsets.push((time, minutes * 60_000));
        }
        offsets.sort_unstable();
        let today = Utc::now().timestamp_millis().div_euclid(DAY) * DAY;
        let virtual_config = self.virtual_config()?;
        let slots = if annual { 365 } else { (DAY / width) as usize };
        let mut bins = vec![vec![(0.0, 0u64); slots]; names.len()];
        let mut local_days = vec![HashMap::<i64, (f64, u64)>::new(); names.len()];
        let mut decimals: Vec<Option<u8>> = vec![None; names.len()];
        for day in self.storage.available_days(start, end + 1) {
            let window = DayWindow::new(day, start, end, today);
            let files = self.storage.view();
            let main_width = self.archive_width(Family::Main, &window.date, width);
            let mqtt_width = self.archive_width(Family::Mqtt, &window.date, width);
            let mut evaluator = Evaluator::new(
                self,
                &files,
                &virtual_config,
                day,
                window.start..=window.end,
                main_width,
                today,
            );
            for (i, name) in names.iter().enumerate() {
                let input_width = match Family::from_series(name).0 {
                    Family::Main => main_width,
                    Family::Mqtt => mqtt_width,
                };
                let data = self.day_series(name, &files, &window, input_width, &mut evaluator)?;
                decimals[i] = decimals[i].max(data.decimals);
                // Give each observed interval equal weight even when an older
                // archive has more (or fewer) source points per interval.
                for group in data.points.chunk_by(|a, b| {
                    a.timestamp().div_euclid(width) == b.timestamp().div_euclid(width)
                }) {
                    let time = group[0].timestamp().div_euclid(width) * width + width / 2;
                    if time < start || time > end {
                        continue;
                    }
                    let mut total = 0.0;
                    let mut readings = 0;
                    for point in group {
                        let value = match point {
                            Point::Scalar { value, .. } => value.number(),
                            Point::Bucket { values, .. } => Some(values.avg),
                        };
                        if let Some(value) = value.filter(|v| v.is_finite()) {
                            total += value;
                            readings += 1;
                        }
                    }
                    if readings == 0 {
                        continue;
                    }
                    let value = total / f64::from(readings);
                    let next = offsets.partition_point(|&(from, _)| from <= time);
                    let offset = if next == 0 { 0 } else { offsets[next - 1].1 };
                    let slot = (time + offset).rem_euclid(DAY) / width;
                    let (sum, count) = if annual {
                        local_days[i]
                            .entry((time + offset).div_euclid(DAY))
                            .or_default()
                    } else {
                        &mut bins[i][slot as usize]
                    };
                    *sum += value;
                    *count += 1;
                }
            }
        }
        // A sparse day and a complete day each contribute one daily mean.
        // Map by month and day so leap years never shift the March–December slots.
        for (slots, days) in bins.iter_mut().zip(local_days) {
            for (day, (sum, count)) in days {
                let date = DateTime::from_timestamp_millis(day * DAY).unwrap();
                if let Some(key) = date.with_year(2001) {
                    let bin = &mut slots[key.ordinal0() as usize];
                    bin.0 += sum / count as f64;
                    bin.1 += 1;
                }
            }
        }
        let profiles: Vec<_> = names
            .iter()
            .zip(bins)
            .zip(decimals)
            .map(|((name, slots), precision)| {
                let averages: Vec<_> = slots
                    .into_iter()
                    .map(|(sum, count)| (count > 0).then(|| sum / count as f64))
                    .collect();
                json!({"series": name, "decimalPlaces": precision, "averages": averages})
            })
            .collect();
        Ok(json!({"profiles": profiles}))
    }

    /// Computes signed power integrals in every requested interval. One day's
    /// snapshots are retained at a time even for queries spanning many years.
    pub fn energy_balance(&self, request: EnergyRequest) -> ApiResult<Value> {
        let EnergyRequest {
            series,
            boundaries,
            source_resolution,
        } = request;
        let width = source_resolution.width();
        let start = boundaries[0];
        let now = Utc::now().timestamp_millis();
        let today = now.div_euclid(DAY) * DAY;
        let end = (*boundaries.last().unwrap()).min(now);
        let mut bins = vec![vec![EnergyBin::default(); boundaries.len() - 1]; series.len()];
        let virtual_config = self.virtual_config()?;
        if start < end {
            for day in self.storage.available_days(start, end) {
                let clip = start.max(day)..end.min(day + DAY);
                // Include every slot of partial source buckets at either edge.
                let read_start = day.max(clip.start - MAX_HOLD_MS).div_euclid(width) * width;
                let read_end = ((clip.end - 1).div_euclid(width) * width + width - 1).min(now);
                let window = DayWindow::new(day, read_start, read_end, today);
                let files = self.storage.view();
                let main_width = self.archive_width(Family::Main, &window.date, width);
                let mqtt_width = self.archive_width(Family::Mqtt, &window.date, width);
                let mut evaluator = Evaluator::new(
                    self,
                    &files,
                    &virtual_config,
                    day,
                    read_start..=read_end,
                    main_width,
                    today,
                );
                for (name, bins) in series.iter().zip(&mut bins) {
                    let (family, _) = Family::from_series(name);
                    let input_width = match family {
                        Family::Main => main_width,
                        Family::Mqtt => mqtt_width,
                    };
                    let mut data =
                        self.day_series(name, &files, &window, input_width, &mut evaluator)?;
                    if input_width < width {
                        energy::average_archive(&mut data.points, width);
                    }
                    let archived_seconds = !data.files.is_empty()
                        && data.files.iter().all(|file| file.ends_with(".1s.tsdb"));
                    energy::integrate(
                        &data.points,
                        archived_seconds,
                        clip.clone(),
                        &boundaries,
                        bins,
                    );
                }
            }
        }
        let items: Vec<_> = series
            .into_iter()
            .zip(bins)
            .map(|(name, bins)| json!({"series": name, "bins": bins}))
            .collect();
        Ok(json!({"series": items, "sourceResolution": source_resolution}))
    }

    /// Reads stored series `name` in `family` for `window`, reusing the `files` snapshot view.
    /// `width` is the bucket width in milliseconds or zero for raw. `operand` selects
    /// virtual-operand fallback rules. Returns daily points and provenance, or a read or format
    /// error.
    pub fn real_day(
        &self,
        files: &FileView<'_>,
        family: Family,
        name: &str,
        window: &DayWindow,
        width: i64,
        operand: bool,
    ) -> ApiResult<SeriesData> {
        let DayWindow {
            day,
            start,
            end,
            current,
            date,
        } = window;
        let (day, start, end) = (*day, *start, *end);
        if width > 0 && (!operand || family == Family::Main) {
            if let Some(path) = self.storage.compact(family, date, width) {
                return Self::stored_day(files, path, name, day, start, end);
            }
        }
        let daily = self.storage.daily_raw(family, date);
        let full_day = daily.is_some() && *current && width > 0;
        let raw = if daily.is_some() || (operand && width > 0) {
            daily
        } else {
            self.storage.legacy_raw(family)
        };
        let mut result = SeriesData {
            downsampled: width > 0,
            ..SeriesData::default()
        };
        if let Some(path) = raw {
            let file = files.load(&path)?;
            result.files.push(basename(&path));
            result.decimals = file.decimals(name);
            // For live data, include whole closed buckets whose centers are
            // inside the query. The latest stream bucket is still open.
            if full_day {
                let Some((first, last)) = file
                    .latest_timestamp()
                    .and_then(|latest| window.closed_bounds(width, latest))
                else {
                    return Ok(result);
                };
                let points = file.points(name, day, first, last)?;
                if result.decimals.is_some() {
                    result.points = aggregate(points, day, width, result.decimals.unwrap_or(3));
                } else if !points.is_empty() {
                    result.points = if operand {
                        bucket_strings(points, day, width)
                    } else {
                        file.points(name, day, start, end)?
                    };
                    result.downsampled = false;
                }
                return Ok(result);
            }
            result.points = file.points(name, day, start, end)?;
            if width > 0 {
                if result.all_numeric() {
                    result.points =
                        aggregate(result.points, day, width, result.decimals.unwrap_or(3));
                } else {
                    result.downsampled = false;
                }
            }
        }
        // Archive-only days can satisfy a raw collector request with
        // the finest stored level.
        if width == 0 && result.points.is_empty() && family == Family::Main {
            if let Some(path) = self.storage.compact(family, date, 1000) {
                return Self::stored_day(files, path, name, day, start, end);
            }
        }
        Ok(result)
    }

    /// Returns raw data for a virtual operand `name` in `family` within inclusive millisecond
    /// bounds `start` and `end`, via snapshot `view`. Uses archived one-second data for missing
    /// main-stream readings.
    pub fn raw_operand(
        &self,
        view: &FileView<'_>,
        family: Family,
        name: &str,
        start: i64,
        end: i64,
    ) -> ApiResult<SeriesData> {
        let days = start.div_euclid(DAY)..=end.div_euclid(DAY);
        let mut files: Vec<_> = days
            .clone()
            .filter_map(|index| self.storage.daily_raw(family, &date_name(index * DAY)))
            .collect();
        if files.is_empty() {
            files.extend(self.storage.legacy_raw(family));
        }
        let mut result = SeriesData::default();
        for path in files {
            let file = view.load(&path)?;
            result.files.push(basename(&path));
            result.decimals = result.decimals.max(file.decimals(name));
            result.points.extend(file.points(name, 0, start, end)?);
        }
        if !result.points.is_empty() {
            if !result.points.is_sorted_by_key(Point::timestamp) {
                result.points.sort_by_key(Point::timestamp);
            }
            return Ok(result);
        }
        result.files.clear();
        if family == Family::Main {
            for index in days {
                let day = index * DAY;
                if let Some(path) = self.storage.compact(family, &date_name(day), 1000) {
                    let stored = Self::stored_day(view, path, name, day, start, end)?;
                    result.files.extend(stored.files);
                    result.points.extend(stored.points);
                    result.decimals = result.decimals.max(stored.decimals);
                }
            }
        }
        Ok(result)
    }

    /// Reads `name` from compact `path` via `view`. UTC midnight `day` anchors timestamps and
    /// `start` and `end` are inclusive millisecond bounds. Returns points with file provenance or
    /// a decoding or read error.
    fn stored_day(
        view: &FileView<'_>,
        path: PathBuf,
        name: &str,
        day: i64,
        start: i64,
        end: i64,
    ) -> ApiResult<SeriesData> {
        let file = view.load(&path)?;
        let points = file.points(name, day, start, end)?;
        let downsampled = points.iter().all(Point::is_numeric);
        Ok(SeriesData {
            points,
            downsampled,
            files: vec![basename(&path)],
            decimals: file.decimals(name),
        })
    }
}

/// Builds the stats JSON envelope from `query`, requested `names`, per-series cache `hits`, and
/// computed `items`.
fn stats_payload(query: Query, names: &[String], hits: usize, items: Vec<Value>) -> Value {
    json!({"start": query.start, "end": query.end, "requestedMinPoints": query.min_points,
        "requestedSeries": names, "requestedValues": names.len() * 2, "cachedValues": hits * 2, "stats": items})
}

/// Formats UTC midnight timestamp `day` as the ISO date used in TSDB filenames.
fn date_name(day: i64) -> String {
    DateTime::from_timestamp_millis(day)
        .unwrap()
        .format("%Y-%m-%d")
        .to_string()
}

/// Recognizes a synthetic MQTT series `name` and returns its topic and JSON field, or `None` for
/// an ordinary name.
fn synthetic(name: &str) -> Option<(&str, &'static str)> {
    let (topic, field) = name.strip_prefix("mqttlog/")?.rsplit_once('/')?;
    if topic.is_empty() {
        return None;
    }
    MQTT_FIELDS
        .into_iter()
        .find(|key| *key == field)
        .map(|key| (topic, key))
}

/// Extracts numeric JSON `field` values from `raw` MQTT points. Returns scalars for zero `width`,
/// or buckets of `width` milliseconds anchored at UTC midnight `day`.
fn synthetic_points(raw: Vec<Point>, field: &str, day: i64, width: i64) -> Vec<Point> {
    let points: Vec<Point> = raw
        .into_iter()
        .filter_map(|p| {
            let Point::Scalar { timestamp, value } = p else {
                return None;
            };
            let object: Value = serde_json::from_str(value.text()?).ok()?;
            let value = object.get(field)?.as_f64()?;
            Some(Point::Scalar {
                timestamp,
                value: Scalar::Float(if width == 0 { round(value, 3) } else { value }),
            })
        })
        .collect();
    if width == 0 {
        points
    } else {
        aggregate(points, day, width, 3)
    }
}

/// Returns `value` rounded to `decimals` fractional digits using ties-to-even behavior.
pub fn round(value: f64, decimals: u8) -> f64 {
    let factor = 10f64.powi(i32::from(decimals));
    let scaled = value * factor;
    if !scaled.is_finite() {
        value
    } else if scaled.fract().abs() == 0.5 {
        // At binary half ties, decimal formatting rounds the original value.
        format!("{value:.decimals$}", decimals = usize::from(decimals))
            .parse()
            .unwrap_or(value)
    } else {
        scaled.round_ties_even() / factor
    }
}

/// Returns the last string point in each bucket of `width` milliseconds, timestamped at the bucket
/// center. `points` are time-ordered and `day` is the UTC midnight anchor.
fn bucket_strings(points: Vec<Point>, day: i64, width: i64) -> Vec<Point> {
    let mut result: Vec<Point> = Vec::new();
    for point in points {
        let Point::Scalar { timestamp, value } = point else {
            continue;
        };
        let timestamp = day + (timestamp - day).div_euclid(width) * width + width / 2;
        if let Some(last) = result
            .last_mut()
            .filter(|last| last.timestamp() == timestamp)
        {
            *last = Point::Scalar { timestamp, value };
        } else {
            result.push(Point::Scalar { timestamp, value });
        }
    }
    result
}

/// Combines time-ordered raw numeric `points` into buckets of `width` milliseconds anchored at UTC
/// midnight `day`. Returns counts, extrema, and means rounded to `decimals` places.
fn aggregate(points: Vec<Point>, day: i64, width: i64, decimals: u8) -> Vec<Point> {
    let mut result = Vec::new();
    let mut current = None::<(i64, u64, f64, f64, f64)>;
    let finish = |(start, count, sum, min, max): (i64, u64, f64, f64, f64)| Point::Bucket {
        timestamp: start + width / 2,
        start,
        end: (start + width - 1).min(day + DAY - 1),
        count: Some(count),
        values: Aggregate {
            min: round(min, decimals),
            avg: round(sum / count as f64, decimals),
            max: round(max, decimals),
        },
    };
    for point in points {
        let Point::Scalar { timestamp, value } = point else {
            continue;
        };
        let Some(value) = value.number() else {
            continue;
        };
        let start = day + (timestamp - day).div_euclid(width) * width;
        if let Some((bucket, count, sum, min, max)) = &mut current {
            if *bucket == start {
                *count += 1;
                *sum += value;
                *min = min.min(value);
                *max = max.max(value);
                continue;
            }
        }
        if let Some(previous) = current.replace((start, 1, value, value, value)) {
            result.push(finish(previous));
        }
    }
    if let Some(previous) = current {
        result.push(finish(previous));
    }
    result
}
