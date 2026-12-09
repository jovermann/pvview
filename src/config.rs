//! JSON configuration persistence and normalization for dashboard settings.

use crate::{ApiError, ApiResult};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-local sequence for unique temporary configuration filenames.
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Reads JSON file `name` under `root`. Returns JSON null when it is missing, or an error for
/// invalid JSON or a failed read.
pub fn read(root: &Path, name: &str) -> ApiResult<Value> {
    match fs::read(root.join(name)) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).map_err(|error| ApiError::bad(error.to_string()))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Value::Null),
        Err(error) => Err(error.into()),
    }
}

/// Serializes `value` to file `name` in `root`. Returns success once the temporary file has
/// replaced the target, or the write error.
pub fn save(root: &Path, name: &str, value: &impl Serialize) -> ApiResult<()> {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path = root.join(format!(".{name}.{}.{sequence}.tmp", std::process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let result = (|| {
        serde_json::to_writer_pretty(&mut file, value).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        // Publish only once readers can open a complete JSON document.
        fs::rename(&path, root.join(name))
    })();
    if result.is_err() {
        let _ = fs::remove_file(path);
    }
    Ok(result?)
}

/// Returns the JSON object in `value`, unwrapping property `key` if present. Returns `None` if the
/// selected value is not an object.
pub fn object_with_wrapper(value: Value, key: &str) -> Option<Map<String, Value>> {
    let Value::Object(mut object) = value else {
        return None;
    };
    match object.remove(key) {
        Some(Value::Object(inner)) => Some(inner),
        Some(_) => None,
        None => Some(object),
    }
}

/// Normalized formula for a named virtual series, serialized in the dashboard's configuration
/// format.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Definition {
    /// Dashboard name for the derived series.
    pub name: String,
    /// Stored series, earlier virtual definition, or numeric constant.
    pub left: String,
    /// Multiplication or division applied before the formula.
    pub left_scaling: String,
    /// Arithmetic or calendar operator.
    pub op: String,
    /// Second operand, unused by calendar operators.
    pub right: String,
}

/// Virtual series definitions and display overrides shared by the API and the configuration file.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VirtualConfig {
    /// Maximum distance for pairing source events in milliseconds.
    pub align_window_ms: i64,
    /// Definitions in dependency order.
    pub virtual_series: Vec<Definition>,
    /// Normalized JSON display rules written back to the dashboard.
    pub unit_overrides: Vec<Value>,
}

/// Converts an optional JSON `value` to trimmed text using the reference server's scalar
/// spellings. Returns `default` for a missing value.
fn text(value: Option<&Value>, default: &str) -> String {
    match value {
        Some(Value::String(value)) => value.trim().to_owned(),
        Some(Value::Null) => "None".to_owned(),
        Some(Value::Bool(value)) => if *value { "True" } else { "False" }.to_owned(),
        Some(value) => value.to_string(),
        None => default.to_owned(),
    }
}

/// Coerces JSON `value` to a signed integer where supported, or returns `None`.
fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::String(value) => value.trim().parse().ok(),
        Value::Number(value) => value.as_i64().or_else(|| {
            let n = value.as_f64()?;
            (n >= i64::MIN as f64 && n < -(i64::MIN as f64)).then_some(n as i64)
        }),
        Value::Bool(value) => Some(i64::from(*value)),
        _ => None,
    }
}

/// Validates and normalizes a virtual-series `item`. Returns `None` if its name, operands,
/// scaling, or operator are invalid.
fn parse_definition(item: &Value) -> Option<Definition> {
    let item = item.as_object()?;
    let name = text(item.get("name"), "");
    let left = text(item.get("left"), "");
    let op = text(item.get("op"), "");
    let right = text(item.get("right"), "");
    let mut left_scaling = text(
        item.get("leftScaling").or_else(|| item.get("scaling")),
        "*1",
    );
    if left_scaling.is_empty() {
        left_scaling = "*1".to_owned();
    }
    let valid_scaling = left_scaling == "*1"
        || (matches!(left_scaling.as_bytes().first(), Some(b'*' | b'/'))
            && matches!(
                &left_scaling[1..],
                "1000" | "3600" | "1000000" | "3600000" | "1000000000" | "3600000000"
            ));
    if name.is_empty()
        || left.is_empty()
        || !valid_scaling
        || !matches!(op.as_str(), "+" | "-" | "*" | "/" | "today" | "yesterday")
        || (right.is_empty() && !matches!(op.as_str(), "today" | "yesterday"))
    {
        return None;
    }
    Some(Definition {
        name,
        left,
        left_scaling,
        op,
        right,
    })
}

/// Normalizes a display override `item` into its canonical JSON object, or returns `None` when
/// invalid.
fn parse_override(item: &Value) -> Option<Value> {
    let item = item.as_object()?;
    let suffix = text(item.get("suffix"), "").trim_matches('/').to_owned();
    let unit = text(item.get("unit"), "");
    let axis = text(item.get("axisKey"), "");
    let scale_op = text(item.get("scaleOp").or_else(|| item.get("op")), "*");
    let scale = match item.get("scale") {
        None => 1.0,
        Some(Value::String(value)) => value.trim().parse().ok()?,
        Some(value) => value.as_f64()?,
    };
    let decimals = integer(item.get("decimals")?)?;
    if suffix.is_empty()
        || !scale.is_finite()
        || scale <= 0.0
        || !(0..=6).contains(&decimals)
        || !matches!(scale_op.as_str(), "*" | "/")
    {
        return None;
    }
    Some(
        json!({"suffix": suffix, "unit": unit, "axisKey": axis, "scale": scale,
        "decimals": decimals, "scaleOp": scale_op}),
    )
}

impl VirtualConfig {
    /// Builds a normalized configuration from JSON `value`. With `strict`, invalid entries and
    /// duplicates are errors. Otherwise malformed entries are skipped or defaulted for file reads.
    pub fn parse(value: Value, strict: bool) -> ApiResult<Self> {
        if strict && !value.is_object() {
            return Err(ApiError::bad("virtual-series payload must be an object"));
        }
        let mut align = 10000;
        if let Some(window) = value.get("alignWindowMs") {
            match integer(window) {
                Some(n) if n >= 0 => align = n,
                Some(_) if !strict => align = 0,
                Some(_) => return Err(ApiError::bad("alignWindowMs must be >= 0")),
                None if strict => return Err(ApiError::bad("alignWindowMs must be an integer")),
                None => {}
            }
        }
        let mut config = Self {
            align_window_ms: align,
            virtual_series: Vec::new(),
            unit_overrides: Vec::new(),
        };
        let definitions = value
            .get("virtualSeries")
            .or_else(|| value.is_array().then_some(&value));
        let overrides = value
            .get("unitOverrides")
            .or_else(|| value.get("decimalOverrides"));
        let mut names = HashSet::new();
        for item in entries(definitions, "virtualSeries", strict)? {
            if let Some(definition) = parse_definition(item) {
                if names.insert(definition.name.clone()) {
                    config.virtual_series.push(definition);
                    continue;
                }
                if strict {
                    return Err(ApiError::bad(format!(
                        "Duplicate virtual series name: {}",
                        definition.name
                    )));
                }
            } else if strict {
                return Err(ApiError::bad("Invalid virtual series definition"));
            }
        }
        names.clear();
        for item in entries(overrides, "unitOverrides", strict)? {
            if let Some(rule) = parse_override(item) {
                let suffix = rule["suffix"].as_str().unwrap();
                if names.insert(suffix.to_lowercase()) {
                    config.unit_overrides.push(rule);
                    continue;
                }
                if strict {
                    return Err(ApiError::bad(format!(
                        "Duplicate unit override suffix: {suffix}"
                    )));
                }
            } else if strict {
                return Err(ApiError::bad("Invalid unit override"));
            }
        }
        Ok(config)
    }
}

/// Returns the items in optional JSON `value`, or an empty slice when missing. A non-array
/// produces an error naming `name` when `strict` is enabled.
fn entries<'a>(value: Option<&'a Value>, name: &str, strict: bool) -> ApiResult<&'a [Value]> {
    match value {
        None => Ok(&[]),
        Some(Value::Array(items)) => Ok(items),
        Some(_) if strict => Err(ApiError::bad(format!("{name} payload must be a list"))),
        Some(_) => Ok(&[]),
    }
}
