//! HTTP integration tests for the shipped binary and TSDB reader.

use chrono::Utc;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const HEADER: &[u8] = b"TSDB\0\0\0\0\x01\0\0\0";
const FEB_20: i64 = 1_771_545_600_000;
const DAY: i64 = 86_400_000;
const TIMEOUT: Duration = Duration::from_secs(5);
static FIXTURE_ID: AtomicUsize = AtomicUsize::new(0);

/// Isolated server process with its own writable copy of the `example_data` layout.
struct Server {
    /// Temporary working directory containing the primary and archive fixtures.
    root: PathBuf,
    /// Server process, stopped before its working directory is removed.
    child: Child,
    /// Loopback address chosen by the OS.
    address: SocketAddr,
}

impl Server {
    /// Starts the compiled server on a free port and returns once its listener is bound.
    fn start() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "pvview-server-test-{}-{nonce}-{id}",
            std::process::id()
        ));
        fs::create_dir(&root).expect("create isolated test directory");
        fs::create_dir(root.join("example_data")).unwrap();
        fs::create_dir(root.join("archive")).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_tsdb_server"))
            .args([
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--data-dir",
                "example_data",
                "--data-dir2",
                "archive",
                "--mem-limit",
                "1",
            ])
            .env("TZ", "UTC")
            .current_dir(&root)
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the TSDB server");
        let stderr = child.stderr.take().unwrap();
        let mut server = Self {
            root,
            child,
            address: "127.0.0.1:0".parse().unwrap(),
        };
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let announcement = BufReader::new(stderr).lines().next().transpose();
            let _ = sender.send(announcement);
        });
        let announcement = receiver
            .recv_timeout(TIMEOUT)
            .expect("server startup timed out")
            .unwrap()
            .expect("server exited before announcing its address");
        server.address = announcement
            .strip_prefix("TSDB server listening on http://")
            .and_then(|line| line.split_whitespace().next())
            .and_then(|address| address.parse().ok())
            .unwrap_or_else(|| panic!("unexpected startup output: {announcement}"));
        server
    }

    /// Sends HTTP `method` to `path` with an optional JSON `body` and returns status and JSON.
    fn request(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut socket = TcpStream::connect_timeout(&self.address, TIMEOUT).unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        let body = body.map_or_else(Vec::new, |value| serde_json::to_vec(&value).unwrap());
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            self.address, body.len()
        ).unwrap();
        socket.write_all(&body).unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).unwrap();
        let boundary = response
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .unwrap();
        let headers = std::str::from_utf8(&response[..boundary]).unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        let json = serde_json::from_slice(&response[boundary + 4..]).unwrap();
        (status, json)
    }

    /// Reads `path` and returns its successful JSON response.
    fn get(&self, path: &str) -> Value {
        let (status, response) = self.request("GET", path, None);
        assert_eq!(status, 200, "{path}: {response}");
        response
    }

    /// Queries `series` from `day` through `day + span` in milliseconds at `granularity`.
    fn events(&self, series: &str, day: i64, span: i64, granularity: &str) -> Value {
        self.get(&format!(
            "/events?series={series}&start={day}&end={}&minPoints=1&granularity={granularity}",
            day + span
        ))
    }
}

impl Drop for Server {
    /// Stops the isolated process and removes its generated test files.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Encodes unsigned LEB128 `value` into `bytes` for compact fixture records.
fn uleb(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        bytes.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

/// Encodes signed `value` as ZigZag LEB128 into `bytes`.
fn zigzag(bytes: &mut Vec<u8>, value: i64) {
    uleb(bytes, ((value << 1) ^ (value >> 63)) as u64);
}

/// Writes compact arrays to `path` with one or three `elements` per slot of `width`
/// milliseconds. Each entry in `series` gives a name and a flattened list of values.
fn compact(path: &Path, width: u64, elements: usize, series: &[(&str, &[i64])]) {
    let mut file = HEADER.to_vec();
    for (name, values) in series {
        let slots = values.len() / elements;
        let mut record = vec![0, name.len().try_into().unwrap()];
        record.extend_from_slice(name.as_bytes());
        uleb(&mut record, slots.try_into().unwrap());
        uleb(&mut record, width);
        record.extend([0, 0, elements.try_into().unwrap()]);
        zigzag(&mut record, -63);
        zigzag(&mut record, slots.try_into().unwrap());
        let mut previous = 0;
        for &value in *values {
            let delta = value - previous;
            assert!(delta != -64 && delta != -63);
            zigzag(&mut record, delta);
            previous = value;
        }
        let size = record.len() + 2;
        assert!(size < 128, "fixture record size must fit in one byte");
        file.extend([0xf8, size as u8]);
        file.extend(record);
    }
    fs::write(path, file).unwrap();
}

/// Adds a raw channel-zero double `value` at UTC millisecond `timestamp` to `bytes`.
fn raw_event(bytes: &mut Vec<u8>, timestamp: i64, value: f64) {
    bytes.push(0xf0);
    bytes.extend(timestamp.to_le_bytes());
    bytes.push(0);
    bytes.extend(value.to_le_bytes());
}

/// Checks that an append closes the previous bucket and retains its exact summary.
#[test]
fn live_bucket_closes_after_append() {
    let server = Server::start();
    let date = Utc::now().date_naive();
    let day = date
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let name = format!("data_{date}.tsdb");
    let path = server.root.join("example_data").join(&name);
    let mut bytes = HEADER.to_vec();
    bytes.extend([0xf5, 0, 1, 5]);
    bytes.extend(b"power");
    for (offset, value) in [(1000, 10.0), (2000, 12.0), (4000, 14.0)] {
        raw_event(&mut bytes, day + offset, value);
    }
    fs::write(&path, bytes).unwrap();

    let open = server.events("power", day, 10_000, "5s");
    assert_eq!(open["files"], json!([name]));
    assert_eq!(open["points"], json!([]));
    let mut append = Vec::new();
    raw_event(&mut append, day + 6000, 20.0);
    OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(&append)
        .unwrap();

    let closed = server.events("power", day, 10_000, "5s");
    assert_eq!(
        closed["points"],
        json!([{
            "timestamp": day + 2500, "start": day, "end": day + 4999,
            "min": 10.0, "avg": 12.0, "max": 14.0, "count": 3
        }])
    );
}

/// A clock change moves the UTC slot for the same local time. Each available
/// interval contributes once, and absent times of day stay empty.
#[test]
fn daily_profile_groups_local_times_across_offset_changes() {
    let server = Server::start();
    for (date, values) in [
        ("2026-02-20", vec![8, 10, 12, 4, 6, 8]),
        ("2026-02-21", vec![20, 30, 40]),
    ] {
        compact(
            &server
                .root
                .join("archive")
                .join(format!("dsda_{date}.15m.tsdb")),
            900_000,
            3,
            &[("power", &values)],
        );
    }
    let query = format!(
        "/daily-profile?series=power&series=missing&start=0&end={}&granularity=15m&offset=0:15&offset={}:30",
        FEB_20 + 2 * DAY,
        FEB_20 + DAY
    );
    let response = server.get(&query);
    let slots = response["profiles"][0]["averages"].as_array().unwrap();
    assert_eq!(slots.len(), 96);
    assert_eq!(slots[1], 10.0);
    assert_eq!(slots[2], 18.0);
    assert!(slots[3..].iter().all(Value::is_null));
    assert!(response["profiles"][1]["averages"]
        .as_array()
        .unwrap()
        .iter()
        .all(Value::is_null));
    // A partial hour on the second day still contributes one hourly mean.
    let hourly = server.get(&format!(
        "/daily-profile?series=power&start=0&end={}&granularity=1h",
        FEB_20 + 2 * DAY
    ));
    let hours = hourly["profiles"][0]["averages"].as_array().unwrap();
    assert_eq!(hours.len(), 24);
    assert_eq!(hours[0], 19.0);
    assert!(hours[1..].iter().all(Value::is_null));
    assert_eq!(
        server.request("GET", &query.replace("15m", "1s"), None).0,
        400
    );
}

/// Calendar dates line up after leap day and partial days receive equal weight.
#[test]
fn annual_profile_averages_matching_dates() {
    let server = Server::start();
    for (date, values) in [
        ("2024-02-29", vec![99, 99, 99]),
        ("2024-03-01", vec![2, 2, 2, 6, 6, 6]),
        ("2025-03-01", vec![10, 10, 10]),
    ] {
        compact(
            &server
                .root
                .join("archive")
                .join(format!("dsda_{date}.1h.tsdb")),
            3_600_000,
            3,
            &[("power", &values)],
        );
    }
    let response = server.get(&format!(
        "/daily-profile?series=power&start=0&end={FEB_20}&granularity=day"
    ));
    let slots = response["profiles"][0]["averages"].as_array().unwrap();
    assert_eq!(slots.len(), 365);
    assert_eq!(slots[59], 7.0);
    assert_eq!(slots.iter().filter(|v| !v.is_null()).count(), 1);
}

/// Checks archive lookup, one-second raw fallback, and cached summaries from a chart request.
#[test]
fn archive_only_day_supplies_events_and_stats() {
    let server = Server::start();
    let name = "dsda_2026-02-20.1s.tsdb";
    compact(
        &server.root.join("archive").join(name),
        1000,
        1,
        &[("power", &[10, 12])],
    );
    let response = server.events("power", FEB_20, 2000, "raw");
    assert_eq!(response["files"], json!([name]));
    assert_eq!(response["granularityMs"], 1000);
    assert_eq!(
        response["points"],
        json!([
            {"timestamp": FEB_20 + 500, "value": 10.0},
            {"timestamp": FEB_20 + 1500, "value": 12.0}
        ])
    );
    let stats = server.get(&format!(
        "/stats?series=power&start={FEB_20}&end={}",
        FEB_20 + 2000
    ));
    assert_eq!(
        stats["stats"],
        json!([{"series": "power", "currentValue": 12.0, "maxValue": 12.0, "decimalPlaces": 3}])
    );
}

/// Checks virtual arithmetic against bucketed operands and the prior day's counter baseline.
#[test]
fn virtual_series_reads_bucketed_operands_and_previous_day() {
    let server = Server::start();
    let previous = "dsda_2026-02-20.5s.tsdb";
    let current = "dsda_2026-02-21.5s.tsdb";
    for (name, total) in [(previous, 100), (current, 125)] {
        compact(
            &server.root.join("archive").join(name),
            5000,
            3,
            &[
                ("left", &[10, 15, 20, 30, 35, 40]),
                ("right", &[1, 2, 3, 4, 5, 6]),
                ("total", &[total, total + 5, total + 10]),
            ],
        );
    }
    let (status, _) = server.request(
        "PUT",
        "/virtual-series",
        Some(json!({
            "alignWindowMs": 1000, "unitOverrides": [],
            "virtualSeries": [
                {"name": "sum", "left": "left", "op": "+", "right": "right"},
                {"name": "yday", "left": "total", "op": "yesterday"}
            ]
        })),
    );
    assert_eq!(status, 200);

    let day = FEB_20 + DAY;
    let sum = server.events("sum", day, 9_999, "5s");
    assert_eq!(sum["files"], json!([current]));
    assert_eq!(
        sum["points"],
        json!([
            {"timestamp": day + 2500, "start": day, "end": day + 4999, "min": 11.0, "avg": 17.0, "max": 23.0, "count": 1},
            {"timestamp": day + 7500, "start": day + 5000, "end": day + 9999, "min": 34.0, "avg": 40.0, "max": 46.0, "count": 1}
        ])
    );
    let yesterday = server.events("yday", day, 4999, "5s");
    assert_eq!(yesterday["files"], json!([previous, current]));
    assert_eq!(
        yesterday["points"],
        json!([{"timestamp": day + 2500, "start": day, "end": day + 4999,
            "min": 25.0, "avg": 25.0, "max": 25.0, "count": 1}])
    );
}

/// Checks resolution-specific telemetry and that a clear returns an empty snapshot
/// without requiring any follow-up chart requests.
#[test]
fn cache_stats_reports_coverage_activity_and_clear() {
    let server = Server::start();
    let archive = server.root.join("archive");
    compact(
        &archive.join("dsda_2026-02-20.1s.tsdb"),
        1000,
        1,
        &[("power", &[10, 12])],
    );
    compact(
        &archive.join("dsda_2026-02-20.5s.tsdb"),
        5000,
        3,
        &[("power", &[10, 11, 12])],
    );

    let initial = server.get("/cache-stats");
    assert_eq!(initial["budgetBytes"], 1024 * 1024);
    assert_eq!(initial["usedBytes"], 0);
    server.events("power", FEB_20, 2000, "1s");
    let first_load = server.get("/cache-stats");
    let first_file = &first_load["classes"][1];
    assert_eq!(first_file["class"], "1s");
    let filled_at = first_file["oldestFilledAtMs"].as_i64().unwrap();
    assert!(filled_at > FEB_20 + 1500);
    assert!(filled_at <= first_load["sampledAtMs"].as_i64().unwrap());
    server.events("power", FEB_20, 2000, "1s");
    server.events("power", FEB_20, 4999, "5s");
    server.get(&format!(
        "/stats?series=power&start={FEB_20}&end={}",
        FEB_20 + 4999
    ));

    let populated = server.get("/cache-stats");
    let classes = populated["classes"].as_array().unwrap();
    let row = |class: &str| classes.iter().find(|row| row["class"] == class).unwrap();
    assert_eq!(row("1s")["entries"], 1);
    assert_eq!(row("1s")["oldestTimestampMs"], FEB_20 + 500);
    assert_eq!(row("1s")["newestTimestampMs"], FEB_20 + 1500);
    assert_eq!(row("1s")["oldestFilledAtMs"], filled_at);
    assert_eq!(row("1s")["newestFilledAtMs"], filled_at);
    assert_eq!(row("1s")["hits"], 1);
    assert_eq!(row("1s")["misses"], 1);
    assert_eq!(row("5s")["entries"], 1);
    assert_eq!(row("5s")["newestTimestampMs"], FEB_20 + 2500);
    assert_eq!(row("15s")["entries"], 0);
    assert_eq!(populated["summaries"]["entries"], 1);
    assert_eq!(populated["summaries"]["oldestTimestampMs"], FEB_20 + 2500);
    assert_eq!(populated["summaries"]["hits"], 1);
    assert_eq!(populated["oldestFilledAtMs"], filled_at);
    let newest_fill = populated["newestFilledAtMs"].as_i64().unwrap();
    assert!(newest_fill >= filled_at);
    assert!(newest_fill <= populated["sampledAtMs"].as_i64().unwrap());
    assert_eq!(populated["summaries"]["newestFilledAtMs"], newest_fill);
    assert_eq!(populated["entries"], 3);
    let charged = row("1s")["usedBytes"].as_u64().unwrap()
        + row("5s")["usedBytes"].as_u64().unwrap()
        + populated["summaries"]["usedBytes"].as_u64().unwrap();
    assert!(charged > 0);
    assert_eq!(populated["usedBytes"], charged);

    let (status, cleared) = server.request("DELETE", "/cache-stats", None);
    assert_eq!(status, 200);
    for snapshot in [cleared, server.get("/cache-stats")] {
        assert_eq!(snapshot["usedBytes"], 0);
        assert_eq!(snapshot["entries"], 0);
        assert_eq!(snapshot["activity"]["hits"], 0);
        assert_eq!(snapshot["activity"]["misses"], 0);
        assert_eq!(snapshot["budgetBytes"], initial["budgetBytes"]);
        assert!(snapshot["oldestFilledAtMs"].is_null());
        assert!(snapshot["newestFilledAtMs"].is_null());
        assert!(snapshot["summaries"]["newestTimestampMs"].is_null());
        assert!(snapshot["summaries"]["oldestFilledAtMs"].is_null());
        assert!(snapshot["classes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["entries"] == 0
                && row["oldestTimestampMs"].is_null()
                && row["oldestFilledAtMs"].is_null()
                && row["newestFilledAtMs"].is_null()));
    }
}

/// Sign changes inside an interval remain separate, and missing time is reported.
#[test]
fn energy_balance_preserves_both_directions_and_reports_gaps() {
    let server = Server::start();
    let mut bytes = HEADER.to_vec();
    bytes.extend([0xf5, 0, 1, 4]);
    bytes.extend(b"grid");
    // 30 seconds in each direction, then a 65-second gap after the hold expires.
    for (offset, value) in [(0, 3600.0), (30_000, -1800.0), (155_000, 3600.0)] {
        raw_event(&mut bytes, FEB_20 + offset, value);
    }
    fs::write(server.root.join("example_data/data_2026-02-20.tsdb"), bytes).unwrap();

    let (status, response) = server.request(
        "POST",
        "/energy-balance",
        Some(json!({
            "series": ["grid", "missing"],
            "boundaries": [FEB_20, FEB_20 + 60_000, FEB_20 + 150_000, FEB_20 + 155_000]
        })),
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(
        response["series"][0]["bins"],
        json!([
            {"positive": 30.0, "negative": 15.0, "coveredMs": 60_000},
            {"positive": 0.0, "negative": 15.0, "coveredMs": 30_000},
            {"positive": 0.0, "negative": 0.0, "coveredMs": 0}
        ])
    );
    assert_eq!(response["series"][1]["bins"][0]["coveredMs"], 0);
}

/// Opposing readings inside the same second must be averaged before splitting directions.
#[test]
fn energy_balance_uses_at_least_one_second_averages() {
    let server = Server::start();
    let mut bytes = HEADER.to_vec();
    bytes.extend([0xf5, 0, 1, 4]);
    bytes.extend(b"grid");
    raw_event(&mut bytes, FEB_20, 3600.0);
    raw_event(&mut bytes, FEB_20 + 500, -3600.0);
    fs::write(server.root.join("example_data/data_2026-02-20.tsdb"), bytes).unwrap();

    let (status, response) = server.request(
        "POST",
        "/energy-balance",
        Some(json!({
            "series": ["grid"],
            "boundaries": [FEB_20, FEB_20 + 1000]
        })),
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["sourceResolution"], "1s");
    assert_eq!(
        response["series"][0]["bins"][0],
        json!({"positive": 0.0, "negative": 0.0, "coveredMs": 1000})
    );
}

/// Archived samples have fixed slots and contribute only their overlap to each interval.
#[test]
fn energy_balance_splits_archived_slots_at_interval_edges() {
    let server = Server::start();
    compact(
        &server.root.join("archive/dsda_2026-02-20.1s.tsdb"),
        1000,
        1,
        &[("battery", &[3600, -1800])],
    );
    let (status, response) = server.request(
        "POST",
        "/energy-balance",
        Some(json!({
            "series": ["battery"],
            "boundaries": [FEB_20 + 250, FEB_20 + 1_500, FEB_20 + 2_500]
        })),
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(
        response["series"][0]["bins"],
        json!([
            {"positive": 0.75, "negative": 0.25, "coveredMs": 1250},
            {"positive": 0.0, "negative": 0.25, "coveredMs": 500}
        ])
    );
}

/// Optional coarse inputs reuse the stored bucket averages, including for virtual series.
#[test]
fn energy_balance_can_use_coarse_archive_inputs() {
    let server = Server::start();
    let archive = server.root.join("archive");
    compact(
        &archive.join("dsda_2026-02-20.1s.tsdb"),
        1000,
        1,
        &[("grid", &[3600, -1800])],
    );
    compact(
        &archive.join("dsda_2026-02-20.15m.tsdb"),
        900_000,
        3,
        &[("grid", &[-1800, 900, 3600])],
    );
    let (status, _) = server.request(
        "PUT",
        "/virtual-series",
        Some(json!({
            "alignWindowMs": 1000,
            "unitOverrides": [],
            "virtualSeries": [{"name": "double", "left": "grid", "op": "*", "right": "2"}]
        })),
    );
    assert_eq!(status, 200);
    let (status, response) = server.request(
        "POST",
        "/energy-balance",
        Some(json!({
            "series": ["grid", "double"],
            "boundaries": [FEB_20, FEB_20 + 900_000],
            "sourceResolution": "15m",
        })),
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["sourceResolution"], "15m");
    assert_eq!(
        response["series"][0]["bins"][0],
        json!({
            "positive": 225.0, "negative": 0.0, "coveredMs": 900_000
        })
    );
    assert_eq!(
        response["series"][1]["bins"][0],
        json!({
            "positive": 450.0, "negative": 0.0, "coveredMs": 900_000
        })
    );
}

/// Recreate missing coarser bins from finer slots without reading individual events or filling gaps.
#[test]
fn energy_balance_averages_finer_archives_when_a_level_is_missing() {
    let server = Server::start();
    compact(
        &server.root.join("archive/dsda_2026-02-20.1s.tsdb"),
        1000,
        1,
        &[("grid", &[3600, -1800])],
    );
    for resolution in ["5s", "15s", "1m", "5m", "15m", "1h"] {
        let (status, response) = server.request(
            "POST",
            "/energy-balance",
            Some(json!({
                "series": ["grid"],
                "sourceResolution": resolution,
                "boundaries": [FEB_20, FEB_20 + 5000]
            })),
        );
        assert_eq!(status, 200, "{response}");
        assert_eq!(response["sourceResolution"], resolution);
        assert_eq!(
            response["series"][0]["bins"][0],
            json!({"positive": 0.5, "negative": 0.0, "coveredMs": 2000})
        );
    }
}
