//! Directional integration of sampled power for the energy balance.

use crate::tsdb::{Point, Scalar};
use crate::{ApiError, ApiResult};
use chrono::{DateTime, Datelike};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Limit the hold between sparse readings from the one-second live stream.
pub const MAX_HOLD_MS: i64 = 60_000;

/// Resolution of source data before measuring flow in each direction.
#[derive(Clone, Copy, Default, Deserialize, Serialize)]
pub enum SourceResolution {
    /// One-second averages are the finest energy inputs.
    #[default]
    #[serde(rename = "1s")]
    Second,
    /// Five-second averages.
    #[serde(rename = "5s")]
    FiveSeconds,
    /// Fifteen-second averages.
    #[serde(rename = "15s")]
    FifteenSeconds,
    /// Use one-minute averages when available.
    #[serde(rename = "1m")]
    Minute,
    /// Use five-minute averages when available.
    #[serde(rename = "5m")]
    FiveMinutes,
    /// Use fifteen-minute averages when available.
    #[serde(rename = "15m")]
    FifteenMinutes,
    /// Hourly averages.
    #[serde(rename = "1h")]
    Hour,
}

impl SourceResolution {
    /// Source averaging interval in milliseconds.
    pub fn width(self) -> i64 {
        match self {
            Self::Second => 1000,
            Self::FiveSeconds => 5000,
            Self::FifteenSeconds => 15000,
            Self::Minute => 60000,
            Self::FiveMinutes => 300000,
            Self::FifteenMinutes => 900000,
            Self::Hour => 3600000,
        }
    }
}

/// Request for a set of power series and adjacent half-open time intervals.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnergyRequest {
    /// Source series names, in response order.
    pub series: Vec<String>,
    /// Increasing UTC Unix millisecond boundaries specified by the dashboard.
    pub boundaries: Vec<i64>,
    /// Source averaging interval, defaulting to one second.
    #[serde(default)]
    pub source_resolution: SourceResolution,
}

impl EnergyRequest {
    /// Validates a JSON request before starting file reads.
    pub fn parse(body: Value) -> ApiResult<Self> {
        let request: Self =
            serde_json::from_value(body).map_err(|err| ApiError::bad(err.to_string()))?;
        if request.series.is_empty()
            || request.series.len() > 16
            || request.series.iter().any(|name| name.trim().is_empty())
        {
            return Err(ApiError::bad("Provide between 1 and 16 power series"));
        }
        if !(2..=4001).contains(&request.boundaries.len())
            || request.boundaries.windows(2).any(|pair| pair[0] >= pair[1])
            || [request.boundaries.first(), request.boundaries.last()]
                .into_iter()
                .flatten()
                .any(|&value| {
                    !DateTime::from_timestamp_millis(value)
                        .is_some_and(|date| (1..=9999).contains(&date.year()))
                })
        {
            return Err(ApiError::bad(
                "Provide 2 to 4001 strictly increasing Unix millisecond boundaries",
            ));
        }
        Ok(request)
    }
}

/// Directional integrals in source units times hours, and observed duration.
#[derive(Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnergyBin {
    /// Time integral of positive samples.
    positive: f64,
    /// Time integral of the magnitudes of negative samples.
    negative: f64,
    /// Time supported by source samples, in milliseconds.
    covered_ms: i64,
}

/// Averages finer, equal-duration archive slots into the requested power bins
/// before separating directions. Keep slot positions so gaps remain uncovered.
pub fn average_archive(points: &mut [Point], width: i64) {
    for group in points
        .chunk_by_mut(|a, b| a.timestamp().div_euclid(width) == b.timestamp().div_euclid(width))
    {
        let mut sum = 0.0;
        let mut count = 0;
        for point in group.iter() {
            let value = match point {
                Point::Scalar { value, .. } => value.number(),
                Point::Bucket { values, .. } => Some(values.avg),
            };
            if let Some(value) = value.filter(|v| v.is_finite()) {
                sum += value;
                count += 1;
            }
        }
        if count < 2 {
            continue;
        }
        let mean = sum / f64::from(count);
        for point in group {
            match point {
                Point::Scalar { value, .. } if value.number().is_some() => {
                    *value = Scalar::Float(mean)
                }
                Point::Bucket { values, .. } => values.avg = mean,
                _ => {}
            }
        }
    }
}

/// Integrates source points into `bins` after intersecting their spans with the
/// supplied boundaries and clipping range. Archived scalar slots have fixed
/// duration. One-second averages from sparse streams retain the bounded hold between readings.
pub fn integrate(
    points: &[Point],
    archived_seconds: bool,
    clip: std::ops::Range<i64>,
    boundaries: &[i64],
    bins: &mut [EnergyBin],
) {
    let mut bin = boundaries
        .partition_point(|&time| time <= clip.start)
        .saturating_sub(1);
    for (index, point) in points.iter().enumerate() {
        let (start, end, value) = match point {
            Point::Scalar { timestamp, value } if archived_seconds => {
                (timestamp - 500, timestamp + 500, value.number())
            }
            // Only a one-second archive can supply energy as scalar slots.
            Point::Scalar { .. } => continue,
            Point::Bucket {
                timestamp,
                start,
                end,
                values,
                ..
            } => {
                let span = end - start + 1;
                if archived_seconds && span == 1 {
                    // A virtual series can wrap an archived scalar in a point bucket.
                    (timestamp - 500, timestamp + 500, Some(values.avg))
                } else if !archived_seconds && span == 1000 {
                    // Hold a sparse live average until the next bucket or the timeout.
                    let limit = start + MAX_HOLD_MS;
                    let next = match points.get(index + 1) {
                        Some(Point::Bucket { start, .. }) => *start,
                        _ => limit,
                    };
                    (*start, next.min(limit), Some(values.avg))
                } else {
                    (*start, end + 1, Some(values.avg))
                }
            }
        };
        let Some(value) = value.filter(|value| value.is_finite()) else {
            continue;
        };
        let mut start = start.max(clip.start);
        let end = end.min(clip.end);
        if start >= end {
            continue;
        }
        while bin < bins.len() && boundaries[bin + 1] <= start {
            bin += 1;
        }
        while bin < bins.len() && start < end {
            let stop = end.min(boundaries[bin + 1]);
            let elapsed = stop - start;
            let target = &mut bins[bin];
            let integral = value.abs() * (elapsed as f64 / 3_600_000.0);
            if value < 0.0 {
                target.negative += integral;
            } else {
                target.positive += integral;
            }
            target.covered_ms += elapsed;
            start = stop;
            if stop == boundaries[bin + 1] {
                bin += 1;
            }
        }
    }
}
