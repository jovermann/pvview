//! Directional integration of sampled power for the energy balance.

use crate::tsdb::Point;
use crate::{ApiError, ApiResult};
use chrono::{DateTime, Datelike};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Long gaps in raw readings remain uncovered.
pub const MAX_HOLD_MS: i64 = 60_000;

/// Resolution of source data before measuring flow in each direction.
#[derive(Clone, Copy, Default, Deserialize, Serialize)]
pub enum SourceResolution {
    /// Use one-second archives or the raw stream.
    #[default]
    #[serde(rename = "detailed")]
    Detailed,
    /// Use one-minute averages when available.
    #[serde(rename = "1m")]
    Minute,
    /// Use five-minute averages when available.
    #[serde(rename = "5m")]
    FiveMinutes,
    /// Use fifteen-minute averages when available.
    #[serde(rename = "15m")]
    FifteenMinutes,
}

impl SourceResolution {
    /// Preferred source width in milliseconds. Zero selects detailed mode.
    pub fn width(self) -> i64 {
        match self {
            Self::Detailed => 0,
            Self::Minute => 60000,
            Self::FiveMinutes => 300000,
            Self::FifteenMinutes => 900000,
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
    /// Whether to estimate directions from coarser, pre-aggregated power.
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

/// Integrates source points into `bins` after intersecting their spans with the
/// supplied boundaries and clipping range. Archived scalar slots have fixed
/// duration. Raw samples are held until the next sample, with a bounded hold.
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
        let timestamp = point.timestamp();
        let (start, end, value) = match point {
            Point::Scalar { value, .. } if archived_seconds => {
                (timestamp - 500, timestamp + 500, value.number())
            }
            Point::Bucket {
                start, end, values, ..
            } if end > start => (*start, end + 1, Some(values.avg)),
            Point::Bucket { values, .. } if archived_seconds => {
                (timestamp - 500, timestamp + 500, Some(values.avg))
            }
            _ => {
                let limit = timestamp + MAX_HOLD_MS;
                let end = points
                    .get(index + 1)
                    .map_or(limit, |next| next.timestamp().min(limit));
                let value = match point {
                    Point::Scalar { value, .. } => value.number(),
                    Point::Bucket { values, .. } => Some(values.avg),
                };
                (timestamp, end, value)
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
