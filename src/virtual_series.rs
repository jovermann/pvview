//! Virtual-series operand resolution, alignment, and arithmetic.

use crate::config::{Definition, VirtualConfig};
use crate::query::{round, DayWindow, Queries, SeriesData};
use crate::storage::{Family, FileView, DAY};
use crate::tsdb::{Aggregate, Point};
use crate::ApiResult;
use chrono::{DateTime, Local};
use std::collections::{BTreeSet, HashMap};
use std::ops::RangeInclusive;
use std::sync::Arc;

/// Evaluates virtual series for one UTC request day. Shares source reads and computed definitions
/// within that day only.
pub struct Evaluator<'a> {
    /// Provider of stored operand points.
    queries: &'a Queries,
    /// File view shared with the rest of the batch for this UTC day.
    files: &'a FileView<'a>,
    /// Ordered virtual definitions and alignment settings.
    config: &'a VirtualConfig,
    /// UTC midnight of the request slice.
    day: i64,
    /// Inclusive millisecond lower bound for output points.
    start: i64,
    /// Inclusive millisecond upper bound for output points.
    end: i64,
    /// Bucket width in milliseconds, or zero for raw data.
    width: i64,
    /// Current UTC midnight used when loading live data.
    today: i64,
    /// Already evaluated definitions keyed by their configuration index.
    results: HashMap<usize, Arc<SeriesData>>,
    /// Stored operands keyed by name and inclusive bounds.
    source: HashMap<(&'a str, i64, i64), Arc<SeriesData>>,
}

/// A finite numeric constant or a resolved series snapshot used by a formula.
enum Operand {
    /// Numeric literal from the formula.
    Constant(f64),
    /// Stored or derived series data.
    Series(Arc<SeriesData>),
}

impl Operand {
    /// Returns the operand's precision hint, defaulting to three decimals.
    fn decimals(&self) -> u8 {
        match self {
            Self::Series(series) => series.decimals.unwrap_or(3),
            Self::Constant(_) => 3,
        }
    }

    /// Returns basenames contributing to this operand. Constants have no sources.
    fn files(&self) -> &[String] {
        match self {
            Self::Series(series) => &series.files,
            Self::Constant(_) => &[],
        }
    }
}

/// A scalar or bucket normalized for virtual arithmetic, with inclusive bounds and a sample count.
#[derive(Clone)]
struct NumericPoint {
    /// Sample time or bucket center in Unix milliseconds.
    timestamp: i64,
    /// Inclusive lower time bound in Unix milliseconds.
    start: i64,
    /// Inclusive upper time bound in Unix milliseconds.
    end: i64,
    /// Sample count, treating an uncounted point as one.
    count: u64,
    /// Numeric stats used by the formula.
    values: Aggregate,
}

impl NumericPoint {
    /// Converts numeric `point` to common arithmetic form. Scalars become one-sample points and
    /// text returns `None`.
    fn get(point: &Point) -> Option<Self> {
        match point {
            Point::Scalar { timestamp, value } => Some(Self {
                timestamp: *timestamp,
                start: *timestamp,
                end: *timestamp,
                count: 1,
                values: constant(value.number()?),
            }),
            Point::Bucket {
                timestamp,
                start,
                end,
                count,
                values,
            } => Some(Self {
                timestamp: *timestamp,
                start: *start,
                end: *end,
                count: count.filter(|n| *n > 0).unwrap_or(1),
                values: values.clone(),
            }),
        }
    }

    /// Returns a bucket at this point's timestamp and bounds, with the supplied `count` and
    /// `values` rounded to `decimals` places.
    fn finish(&self, values: Aggregate, count: u64, decimals: u8) -> Point {
        Point::Bucket {
            timestamp: self.timestamp,
            start: self.start,
            end: self.end,
            count: Some(count),
            values: Aggregate {
                min: round(values.min, decimals),
                avg: round(values.avg, decimals),
                max: round(values.max, decimals),
            },
        }
    }
}

impl<'a> Evaluator<'a> {
    /// Creates a day evaluator using `queries`, the shared file view `files`, and formula
    /// `config`. `day` and `today` are UTC midnight timestamps, `range` has inclusive millisecond
    /// bounds, and `width` is the bucket width in milliseconds or zero for raw data.
    pub fn new(
        queries: &'a Queries,
        files: &'a FileView<'a>,
        config: &'a VirtualConfig,
        day: i64,
        range: RangeInclusive<i64>,
        width: i64,
        today: i64,
    ) -> Self {
        Self {
            queries,
            files,
            config,
            day,
            start: *range.start(),
            end: *range.end(),
            width,
            today,
            results: HashMap::new(),
            source: HashMap::new(),
        }
    }

    /// Returns the computed series named `name`, `None` when undefined, or a source-read error.
    pub fn get(&mut self, name: &str) -> ApiResult<Option<SeriesData>> {
        let Some(index) = self
            .config
            .virtual_series
            .iter()
            .position(|d| d.name == name)
        else {
            return Ok(None);
        };
        let result = self.evaluate(index)?;
        Ok(Some(SeriesData {
            points: result.points.clone(),
            files: result.files.clone(),
            decimals: result.decimals,
            downsampled: self.width > 0,
        }))
    }

    /// Computes or reuses the formula at configuration `index`. Returns shared series data or an
    /// error reading an operand.
    fn evaluate(&mut self, index: usize) -> ApiResult<Arc<SeriesData>> {
        if let Some(result) = self.results.get(&index) {
            return Ok(Arc::clone(result));
        }
        let definition = &self.config.virtual_series[index];
        let op = definition.op.as_str();
        let day_op = matches!(op, "today" | "yesterday");
        let (start, end) = if day_op {
            (
                self.day - if op == "yesterday" { DAY } else { 0 },
                self.day + DAY - 1,
            )
        } else {
            (self.start, self.end)
        };
        let left = self.operand(&definition.left, index, start, end)?;
        let result = if day_op {
            let decimals = left.decimals();
            let files = sorted_files(&left, None);
            let left = scaled_operand(left, definition);
            let points = calendar_points(&left, op, decimals, self.start, self.end);
            SeriesData {
                points,
                files,
                decimals: Some(decimals),
                downsampled: self.width > 0,
            }
        } else {
            let right = self.operand(&definition.right, index, self.start, self.end)?;
            let files = sorted_files(&left, Some(&right));
            let (left_dp, right_dp) = (left.decimals(), right.decimals());
            let decimals = if matches!(
                (&left, &right),
                (Operand::Constant(_), Operand::Constant(_))
            ) {
                3
            } else {
                match op {
                    "+" | "-" => left_dp.max(right_dp),
                    "*" => 6.min(3.max(left_dp + right_dp)),
                    "/" => 3.max(left_dp),
                    _ => 3,
                }
            };
            let left = scaled_operand(left, definition);
            let points = combine(&left, &right, op, decimals, self.config.align_window_ms);
            SeriesData {
                points,
                files,
                decimals: Some(decimals),
                downsampled: self.width > 0,
            }
        };
        let result = Arc::new(result);
        self.results.insert(index, Arc::clone(&result));
        Ok(result)
    }

    /// Resolves `name` as a constant, an earlier formula with index below `before`, or a stored
    /// series read within inclusive millisecond bounds `start` and `end`. Returns the operand or a
    /// read error.
    fn operand(
        &mut self,
        name: &'a str,
        before: usize,
        start: i64,
        end: i64,
    ) -> ApiResult<Operand> {
        if let Ok(value) = name.parse::<f64>() {
            if value.is_finite() {
                return Ok(Operand::Constant(value));
            }
        }
        // Only earlier definitions are visible, which prevents recursive cycles.
        if let Some(index) = self.config.virtual_series[..before]
            .iter()
            .position(|d| d.name == name)
        {
            return Ok(Operand::Series(self.evaluate(index)?));
        }
        let key = (name, start, end);
        if let Some(series) = self.source.get(&key) {
            return Ok(Operand::Series(Arc::clone(series)));
        }
        let (family, name) = Family::from_series(name);
        let data = if self.width == 0 {
            self.queries
                .raw_operand(self.files, family, name, start, end)?
        } else {
            let mut data = SeriesData::default();
            for index in start.div_euclid(DAY)..=end.div_euclid(DAY) {
                let day = index * DAY;
                let window = DayWindow::new(day, start, end, self.today);
                let source = self
                    .queries
                    .real_day(self.files, family, name, &window, self.width, true)?;
                data.points.extend(source.points);
                data.files.extend(source.files);
                data.decimals = data.decimals.max(source.decimals);
            }
            data
        };
        let data = Arc::new(data);
        self.source.insert(key, Arc::clone(&data));
        Ok(Operand::Series(data))
    }
}

/// Returns sorted unique source basenames for `left` and optional `right`.
fn sorted_files(left: &Operand, right: Option<&Operand>) -> Vec<String> {
    left.files()
        .iter()
        .chain(right.into_iter().flat_map(Operand::files))
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Returns `operand` after applying the left scaling from `definition`, rounding series values to
/// the operand precision and omitting non-finite points.
fn scaled_operand(operand: Operand, definition: &Definition) -> Operand {
    let decimals = operand.decimals();
    let scaling = &definition.left_scaling;
    if scaling == "*1" {
        return operand;
    }
    let factor = scaling[1..].parse::<f64>().unwrap();
    let scale = |value| {
        if scaling.starts_with('*') {
            value * factor
        } else {
            value / factor
        }
    };
    match operand {
        Operand::Constant(value) => Operand::Constant(scale(value)),
        Operand::Series(series) => {
            let points = series
                .points
                .iter()
                .filter_map(|point| {
                    let point = NumericPoint::get(point)?;
                    let min = scale(point.values.min);
                    let avg = scale(point.values.avg);
                    let max = scale(point.values.max);
                    if min.is_finite() && avg.is_finite() && max.is_finite() {
                        Some(point.finish(
                            Aggregate {
                                min: min.min(max),
                                avg,
                                max: min.max(max),
                            },
                            point.count,
                            decimals,
                        ))
                    } else {
                        None
                    }
                })
                .collect();
            Operand::Series(Arc::new(SeriesData {
                points,
                ..SeriesData::default()
            }))
        }
    }
}

/// Returns a triplet whose minimum, average, and maximum are all `value`.
fn constant(value: f64) -> Aggregate {
    Aggregate {
        min: value,
        avg: value,
        max: value,
    }
}

/// Applies arithmetic operator `op` to `left` and `right`. Returns the combined averages and
/// extrema, or `None` when the average is non-finite.
fn calculate(left: &Aggregate, right: &Aggregate, op: &str) -> Option<Aggregate> {
    let apply = |a: f64, b: f64| {
        let value = match op {
            "+" => a + b,
            "-" => a - b,
            "*" => a * b,
            "/" => a / b,
            _ => f64::NAN,
        };
        value.is_finite().then_some(value)
    };
    let avg = apply(left.avg, right.avg)?;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    for a in [left.min, left.max] {
        for b in [right.min, right.max] {
            if let Some(value) = apply(a, b) {
                min = min.min(value);
                max = max.max(value);
            }
        }
    }
    Some(if min.is_finite() {
        Aggregate { min, avg, max }
    } else {
        constant(avg)
    })
}

/// Combines `left` and `right` using arithmetic `op`. Aligns two series within `window`
/// milliseconds and returns points rounded to `decimals` places.
fn combine(left: &Operand, right: &Operand, op: &str, decimals: u8, window: i64) -> Vec<Point> {
    match (left, right) {
        (Operand::Constant(_), Operand::Constant(_)) => Vec::new(),
        (Operand::Constant(value), Operand::Series(series))
        | (Operand::Series(series), Operand::Constant(value)) => {
            let value = constant(*value);
            let constant_left = matches!(left, Operand::Constant(_));
            series
                .points
                .iter()
                .filter_map(|point| {
                    let point = NumericPoint::get(point)?;
                    let (left, right) = if constant_left {
                        (&value, &point.values)
                    } else {
                        (&point.values, &value)
                    };
                    Some(point.finish(calculate(left, right, op)?, point.count, decimals))
                })
                .collect()
        }
        (Operand::Series(left), Operand::Series(right)) => {
            let right: Vec<_> = right.points.iter().filter_map(NumericPoint::get).collect();
            let mut cursor = 0;
            left.points
                .iter()
                .filter_map(|point| {
                    let point = NumericPoint::get(point)?;
                    // Check the first right point at or after this timestamp
                    // and its predecessor. Sorted points let the cursor move only forward.
                    while right
                        .get(cursor)
                        .is_some_and(|p| p.timestamp < point.timestamp)
                    {
                        cursor += 1;
                    }
                    let match_point = [cursor.checked_sub(1), Some(cursor)]
                        .into_iter()
                        .flatten()
                        .filter_map(|idx| right.get(idx))
                        .filter(|candidate| {
                            candidate.timestamp.abs_diff(point.timestamp) <= window as u64
                        })
                        .min_by_key(|candidate| {
                            (
                                candidate.timestamp.abs_diff(point.timestamp),
                                candidate.timestamp,
                            )
                        });
                    let zero = constant(0.0);
                    let (values, count) = match match_point {
                        Some(other) => (&other.values, point.count.min(other.count)),
                        None => (&zero, point.count),
                    };
                    Some(point.finish(calculate(&point.values, values, op)?, count, decimals))
                })
                .collect()
        }
    }
}

/// Applies calendar operator `op` to a series `operand`, using local-day baselines. Returns points
/// inside inclusive millisecond bounds `start` and `end`, rounded to `decimals` places.
fn calendar_points(operand: &Operand, op: &str, decimals: u8, start: i64, end: i64) -> Vec<Point> {
    let Operand::Series(series) = operand else {
        return Vec::new();
    };
    let mut baselines = HashMap::new();
    let mut result = Vec::new();
    for point in &series.points {
        let Some(point) = NumericPoint::get(point) else {
            continue;
        };
        let Some(date) = DateTime::from_timestamp_millis(point.timestamp) else {
            continue;
        };
        let date = date.with_timezone(&Local).date_naive();
        let first = !baselines.contains_key(&date);
        let baseline = *baselines.entry(date).or_insert(point.values.min);
        if !(start..=end).contains(&point.timestamp) {
            continue;
        }
        let values = if op == "today" {
            if first {
                constant(0.0)
            } else {
                Aggregate {
                    min: (point.values.min - baseline).max(0.0),
                    avg: (point.values.avg - baseline).max(0.0),
                    max: (point.values.max - baseline).max(0.0),
                }
            }
        } else if let Some(previous) = date.pred_opt().and_then(|date| baselines.get(&date)) {
            constant(baseline - previous)
        } else {
            continue;
        };
        result.push(point.finish(values, point.count, decimals));
    }
    result
}
