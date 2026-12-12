//! TSDB file lookup, shared snapshots, and incremental loading of live files.

use crate::cache::{Cache, CacheRow};
use crate::tsdb::Tsdb;
use crate::{ApiError, ApiResult};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, Metadata};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

/// Length of a UTC storage day in milliseconds.
pub const DAY: i64 = 86_400_000;
/// Supported (bucket width in milliseconds, filename suffix) pairs, ordered from finest to
/// coarsest.
pub const LEVELS: [(i64, &str); 7] = [
    (1000, "1s"),
    (5000, "5s"),
    (15000, "15s"),
    (60000, "1m"),
    (300000, "5m"),
    (900000, "15m"),
    (3600000, "1h"),
];

/// Returns the bucket suffix for `width` milliseconds, or `raw` when no level matches.
pub fn label(width: i64) -> &'static str {
    LEVELS
        .iter()
        .find(|(ms, _)| *ms == width)
        .map_or("raw", |(_, label)| label)
}

/// Returns the final component of `path` for API reporting, or an empty string if absent.
pub fn basename(path: &Path) -> String {
    path.file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned()
}

/// Infers a retained file's resolution class from its filename suffix.
fn file_class(path: &Path) -> &'static str {
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let suffix = filename
        .strip_suffix(".tsdb")
        .and_then(|name| name.rsplit_once('.'));
    LEVELS
        .iter()
        .find(|(_, label)| suffix.is_some_and(|(_, ext)| *label == ext))
        .map_or("raw", |(_, label)| *label)
}

/// Returns UTC midnight from a dated TSDB path, when present.
fn file_day(path: &Path) -> Option<i64> {
    let (_, date) = path.file_name()?.to_str()?.split_once('_')?;
    let date = chrono::NaiveDate::parse_from_str(date.get(..10)?, "%Y-%m-%d").ok()?;
    Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis())
}

/// Distinguishes the collector and exploratory MQTT filename families.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// Ordinary collector readings.
    Main,
    /// Exploratory MQTT messages.
    Mqtt,
}

impl Family {
    /// Splits a dashboard `series` name into its file family and stored channel name, removing the
    /// MQTT namespace when present.
    pub fn from_series(series: &str) -> (Self, &str) {
        let series = series.trim();
        match series.strip_prefix("mqttlog/") {
            Some(topic) => (Self::Mqtt, topic),
            None => (Self::Main, series),
        }
    }

    /// Returns this family's Time Stream filename stem.
    fn raw_prefix(self) -> &'static str {
        match self {
            Self::Main => "data",
            Self::Mqtt => "mqttlog",
        }
    }

    /// Returns this family's Series Array filename stem.
    fn compact_prefix(self) -> &'static str {
        match self {
            Self::Main => "dsda",
            Self::Mqtt => "dsmq",
        }
    }

    /// Returns the dashboard name for a stored channel `name` in this family.
    pub fn api_name(self, name: &str) -> String {
        match self {
            Self::Main => name.to_owned(),
            Self::Mqtt => format!("mqttlog/{name}"),
        }
    }
}

/// File metadata used to detect changes and distinguish replacement from append.
#[derive(PartialEq, Eq)]
struct FileVersion {
    /// File length in bytes at the time of this snapshot.
    len: u64,
    /// Modification time when reported by the filesystem.
    modified: Option<SystemTime>,
    #[cfg(unix)]
    /// Unix device and inode pair.
    identity: (u64, u64),
}

impl FileVersion {
    /// Reports whether this version grew relative to `old` on the same Unix file identity. Other
    /// platforms always reload changed files.
    fn extends(&self, old: &Self) -> bool {
        #[cfg(unix)]
        {
            self.identity == old.identity && self.len > old.len
        }
        #[cfg(not(unix))]
        {
            let _ = old;
            false
        }
    }
}

impl From<&Metadata> for FileVersion {
    /// Builds a version stamp from filesystem metadata `m`.
    fn from(m: &Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            len: m.len(),
            modified: m.modified().ok(),
            #[cfg(unix)]
            identity: (m.dev(), m.ino()),
        }
    }
}

/// Resolves TSDB paths and shares decoded snapshots across requests within a byte budget.
pub struct Storage {
    /// Primary source directory and the location of configuration JSON.
    pub primary: PathBuf,
    /// Optional fallback searched after the primary directory.
    secondary: Option<PathBuf>,
    /// Shared file versions and decoded snapshots keyed by path.
    cache: Mutex<Cache<PathBuf, (FileVersion, Arc<Tsdb>)>>,
    /// Sharded locks that prevent concurrent refreshes of the same path.
    load_locks: [Mutex<()>; 32],
}

// A batch reads a consistent snapshot per file for each day, even when a
// large file cannot fit in the shared cache.
/// Per-day query view that shares a snapshot of each requested file across series in the batch.
pub struct FileView<'a> {
    /// Backing storage used for the first lookup of each path.
    storage: &'a Storage,
    /// Files already opened for this day within this query.
    snapshots: RefCell<HashMap<PathBuf, Arc<Tsdb>>>,
}

impl FileView<'_> {
    /// Returns the snapshot for `path` in this view. The first lookup can return an I/O or
    /// decoding error.
    pub fn load(&self, path: &PathBuf) -> ApiResult<Arc<Tsdb>> {
        if let Some(snapshot) = self.snapshots.borrow().get(path) {
            return Ok(Arc::clone(snapshot));
        }
        let snapshot = self.storage.load(path)?;
        self.snapshots
            .borrow_mut()
            .insert(path.clone(), Arc::clone(&snapshot));
        Ok(snapshot)
    }
}

impl Storage {
    /// Creates storage from the `primary` directory and optional `secondary` fallback, using
    /// `limit` bytes for shared snapshots.
    pub fn new(primary: PathBuf, secondary: Option<PathBuf>, limit: usize) -> Self {
        let primary = fs::canonicalize(&primary).unwrap_or(primary);
        let secondary = secondary
            .map(|path| fs::canonicalize(&path).unwrap_or(path))
            .filter(|path| *path != primary);
        Self {
            primary,
            secondary,
            cache: Mutex::new(Cache::new(limit)),
            load_locks: std::array::from_fn(|_| Mutex::new(())),
        }
    }

    /// Creates an empty per-day view borrowing this storage.
    pub fn view(&self) -> FileView<'_> {
        FileView {
            storage: self,
            snapshots: RefCell::new(HashMap::new()),
        }
    }

    /// Yields the configured data directories in lookup order.
    fn dirs(&self) -> impl Iterator<Item = &Path> {
        std::iter::once(self.primary.as_path()).chain(self.secondary.as_deref())
    }

    /// Returns the first regular file named `name` in the configured directories, if present.
    fn find(&self, name: &str) -> Option<PathBuf> {
        self.dirs()
            .map(|directory| directory.join(name))
            .find(|path| path.is_file())
    }

    /// Finds the dated Time Stream file for `family` and ISO UTC `date`, if present.
    pub fn daily_raw(&self, family: Family, date: &str) -> Option<PathBuf> {
        self.find(&format!("{}_{date}.tsdb", family.raw_prefix()))
    }

    /// Finds the undated Time Stream file for `family`, if present.
    pub fn legacy_raw(&self, family: Family) -> Option<PathBuf> {
        self.find(&format!("{}.tsdb", family.raw_prefix()))
    }

    /// Finds the Series Array file for `family`, ISO UTC `date`, and bucket `width` in
    /// milliseconds, if present.
    pub fn compact(&self, family: Family, date: &str, width: i64) -> Option<PathBuf> {
        self.find(&format!(
            "{}_{date}.{}.tsdb",
            family.compact_prefix(),
            label(width)
        ))
    }

    /// Finds UTC days worth considering for an energy query over `start..end`.
    /// For long ranges, avoid a filesystem probe for every empty day in the chart.
    pub fn energy_days(&self, start: i64, end: i64) -> Vec<i64> {
        let days = start.div_euclid(DAY)..=(end - 1).div_euclid(DAY);
        if days.end() - days.start() <= 30
            || [Family::Main, Family::Mqtt]
                .into_iter()
                .any(|family| self.legacy_raw(family).is_some())
        {
            return days.map(|index| index * DAY).collect();
        }
        let mut available = BTreeSet::new();
        for dir in self.dirs() {
            let Ok(entries) = fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if !name.ends_with(".tsdb")
                    || !["data_", "mqttlog_", "dsda_", "dsmq_"]
                        .into_iter()
                        .any(|prefix| name.starts_with(prefix))
                {
                    continue;
                }
                if let Some(day) = file_day(Path::new(name)) {
                    if days.contains(&day.div_euclid(DAY)) {
                        available.insert(day);
                    }
                }
            }
        }
        available.into_iter().collect()
    }

    /// Returns a version-matched snapshot of `path`, reporting I/O or format errors. On append, it
    /// resumes parsing when the old raw snapshot is exclusively owned.
    pub fn load(&self, path: &PathBuf) -> ApiResult<Arc<Tsdb>> {
        let mut hash = DefaultHasher::new();
        path.hash(&mut hash);
        let index = hash.finish() as usize % self.load_locks.len();
        let _load_guard = self.load_locks[index].lock().unwrap();
        let version = FileVersion::from(&fs::metadata(path)?);
        // The path lock serializes loads for this shard. Release the
        // cache lock before doing I/O or decoding.
        let class = file_class(path);
        let (cached, generation) = {
            let mut cache = self.cache.lock().unwrap();
            if let Some((_, file)) = cache.get(path, class, |(cached_version, _)| {
                *cached_version == version
            }) {
                return Ok(Arc::clone(file));
            }
            (cache.remove(path), cache.generation())
        };
        let mut handle = File::open(path)?;
        let version = FileVersion::from(&handle.metadata()?);
        let raw = cached.and_then(|(old_version, cached)| {
            if version.extends(&old_version) {
                if let Ok(Tsdb::Raw(raw)) = Arc::try_unwrap(cached) {
                    return Some(raw);
                }
            }
            None
        });
        let decode_error = |error| ApiError::bad(format!("{}: {error}", path.display()));
        let mut bytes = Vec::new();
        // Replay from the last complete record rather than the old file
        // length, which may have included part of the next record.
        let offset = raw.as_ref().map_or(0, |raw| raw.consumed());
        if offset != 0 {
            handle.seek(SeekFrom::Start(offset))?;
        }
        let length = version.len - offset;
        bytes
            .try_reserve_exact(
                usize::try_from(length).map_err(|_| io::Error::other("file too large"))?,
            )
            .map_err(io::Error::other)?;
        handle.take(length).read_to_end(&mut bytes)?;
        let file = if let Some(mut raw) = raw {
            raw.read(&bytes).map_err(decode_error)?;
            Tsdb::Raw(raw)
        } else {
            Tsdb::decode(bytes).map_err(decode_error)?
        };
        let file = Arc::new(file);
        let size = file
            .memory()
            .saturating_add(384 + 2 * path.as_os_str().len());
        let mut cache = self.cache.lock().unwrap();
        if cache.generation() == generation {
            cache.put(path.clone(), (version, Arc::clone(&file)), size, class);
        }
        Ok(file)
    }

    /// Reports file cache occupancy and activity by resolution. A clear also resets counters
    /// and prevents older reads from putting files back. Date scans run outside the cache lock.
    pub fn cache_stats(&self, clear: bool) -> (usize, Vec<(&'static str, CacheRow)>) {
        let (limit, mut rows, files) = {
            let mut cache = self.cache.lock().unwrap();
            if clear {
                cache.clear(true);
            }
            let rows = std::iter::once("raw")
                .chain(LEVELS.map(|(_, label)| label))
                .map(|class| {
                    (
                        class,
                        CacheRow {
                            activity: cache.activity(class),
                            ..CacheRow::default()
                        },
                    )
                })
                .collect::<Vec<_>>();
            let files = cache
                .entries()
                .map(|(path, (_, file), info)| (path.clone(), Arc::clone(file), info))
                .collect::<Vec<_>>();
            (cache.limit(), rows, files)
        };
        for (path, file, info) in files {
            if let Some((_, row)) = rows.iter_mut().find(|(label, _)| *label == info.class) {
                row.include(info, file.data_bounds(file_day(&path)));
            }
        }
        (limit, rows)
    }

    /// Returns candidate paths for `family` across inclusive Unix millisecond bounds `start` and
    /// `end`. Prefers hourly files per day and scans recognized names when the range has no
    /// candidates.
    pub fn catalog(&self, family: Family, start: i64, end: i64) -> Vec<PathBuf> {
        let mut days = BTreeMap::new();
        let mut fallback = Vec::new();
        let mut seen = HashSet::new();
        let raw_prefix = format!("{}_", family.raw_prefix());
        let compact_prefix = format!("{}_", family.compact_prefix());
        let legacy = format!("{}.tsdb", family.raw_prefix());
        for dir in self.dirs() {
            let Ok(entries) = fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let (raw, date) = if let Some(date) = name
                    .strip_prefix(&raw_prefix)
                    .and_then(|s| s.strip_suffix(".tsdb"))
                {
                    (true, date)
                } else if let Some(date) = name
                    .strip_prefix(&compact_prefix)
                    .and_then(|s| s.strip_suffix(".1h.tsdb"))
                {
                    (false, date)
                } else if name == legacy {
                    if entry.path().is_file() {
                        fallback.push(entry.path());
                    }
                    continue;
                } else {
                    continue;
                };
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                fallback.push(path.clone());
                if !seen.insert(name.to_owned()) || date.len() != 10 {
                    continue;
                }
                let Ok(date) = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") else {
                    continue;
                };
                let day = date
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
                    .and_utc()
                    .timestamp_millis();
                if !(start.div_euclid(DAY)..=end.div_euclid(DAY)).contains(&day.div_euclid(DAY)) {
                    continue;
                }
                let entry = days.entry(day).or_insert((raw, path.clone()));
                if entry.0 && !raw {
                    *entry = (false, path);
                }
            }
        }
        // The reference catalog falls back to all recognized names
        // when no files match the requested date range.
        if days.is_empty() {
            fallback.sort();
            fallback
        } else {
            days.into_values().map(|(_, path)| path).collect()
        }
    }
}
