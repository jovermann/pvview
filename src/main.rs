//! HTTP entry point and configuration routes for the TSDB dashboard server.

mod cache;
mod config;
mod energy;
mod query;
mod storage;
mod tsdb;
mod virtual_series;

use axum::body::{to_bytes, Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::response::Response;
use axum::Router;
use query::{Params, Queries};
use serde::Serialize;
use serde_json::{json, Value};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

/// Dashboard protocol version advertised by the health endpoint.
const API_VERSION: u32 = 24;
/// Maximum number of bytes accepted in a configuration request body.
const BODY_LIMIT: usize = 16 * 1024 * 1024;
/// Result type for request handling, carrying either a value of type T or a structured API error.
type ApiResult<T> = Result<T, ApiError>;

/// HTTP status, machine-readable code, and readable message for a failed API request.
#[derive(Debug)]
pub struct ApiError {
    /// HTTP status returned to the caller.
    status: StatusCode,
    /// Stable identifier in the JSON error envelope.
    code: &'static str,
    /// Human-readable failure detail.
    message: String,
}

impl ApiError {
    /// Creates an API error using HTTP `status`, stable `code`, and human-readable `message`.
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    /// Creates a 400 bad-request error with `message`.
    fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }

    /// Creates a 404 not-found error with `message`.
    fn missing(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message)
    }

    /// Creates a 500 internal-error response description with `message`.
    fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
    }

    /// Serializes this error into its JSON envelope and sets its HTTP status.
    fn response(self) -> Response {
        let body = json!({"error": {"code": self.code, "message": self.message}});
        let mut response = json_response(serde_json::to_vec(&body).unwrap());
        *response.status_mut() = self.status;
        response
    }
}

impl From<io::Error> for ApiError {
    /// Converts filesystem or decoder `error` into an API error. Invalid or incomplete input maps
    /// to 400 and other I/O failures map to 500.
    fn from(error: io::Error) -> Self {
        if matches!(
            error.kind(),
            io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
        ) {
            Self::bad(error.to_string())
        } else {
            Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "io_error",
                error.to_string(),
            )
        }
    }
}

/// Serializes `value` into UTF-8 JSON bytes or returns an internal error if serialization fails.
pub fn json_bytes(value: &impl Serialize) -> ApiResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| ApiError::internal(error.to_string()))
}

/// Builds a successful response with `body`, media type `mime`, content length, and no-store
/// caching.
fn response(body: Vec<u8>, mime: &'static str) -> Response {
    let len = body.len();
    let mut response = Response::new(Body::from(body));
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&len.to_string()).unwrap(),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// Adds the API's cross-origin permission headers to `response` in place.
fn cors(response: &mut Response) {
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, PUT, POST, DELETE, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Content-Type"),
    );
}

/// Wraps serialized JSON `body` bytes in an HTTP response with JSON and CORS headers.
fn json_response(body: Vec<u8>) -> Response {
    let mut result = response(body, "application/json; charset=utf-8");
    cors(&mut result);
    result
}

/// Serializes `value` and returns a JSON response, or a serialization error.
fn json_value(value: &impl Serialize) -> ApiResult<Response> {
    Ok(json_response(json_bytes(value)?))
}

/// Shared Axum state for queries, UI assets, configuration writes, and bounded blocking work.
struct App {
    /// Storage and time-series query service.
    queries: Queries,
    /// Root directory for static dashboard assets.
    ui: PathBuf,
    /// Serializes config read-modify-write transactions.
    writes: Mutex<()>,
    /// Limits the number of blocking request jobs.
    workers: Arc<Semaphore>,
}

impl App {
    /// Routes HTTP `method` and URL `path`, using the raw `query` string and buffered `body`.
    /// Returns an HTTP response or structured API error.
    fn dispatch(
        &self,
        method: Method,
        path: &str,
        query: &str,
        body: Bytes,
    ) -> ApiResult<Response> {
        match (method.clone(), path) {
            (Method::GET, "/" | "/index.html") => return self.asset("index.html"),
            (Method::GET, path) if path.starts_with("/static/") => return self.asset(&path[8..]),
            (Method::GET, "/series") => {
                return json_value(&self.queries.series(&parse_query(query))?)
            }
            (Method::GET, "/events") => {
                return Ok(json_response(self.queries.events(&parse_query(query))?))
            }
            (Method::GET, "/daily-profile") => {
                return json_value(&self.queries.daily_profile(&parse_query(query))?)
            }
            (Method::POST, "/energy-balance") => {
                let request = energy::EnergyRequest::parse(parse_body(&body)?)?;
                return json_value(&self.queries.energy_balance(request)?);
            }
            (Method::GET, "/stats") => {
                return json_value(&self.queries.stats(&parse_query(query))?)
            }
            (Method::GET, "/cache-stats") => return json_value(&self.queries.cache_stats(false)),
            (Method::DELETE, "/cache-stats") => return json_value(&self.queries.cache_stats(true)),
            (Method::GET, "/virtual-series") => return json_value(&self.queries.virtual_config()?),
            (Method::PUT, "/virtual-series") => {
                let virtual_config = config::VirtualConfig::parse(parse_body(&body)?, true)?;
                let _guard = self.writes.lock().unwrap();
                config::save(
                    &self.queries.storage.primary,
                    "virtual_series.json",
                    &virtual_config,
                )?;
                self.queries.clear_stats();
                return json_value(
                    &json!({"ok": true, "count": virtual_config.virtual_series.len(),
                    "unitOverrideCount": virtual_config.unit_overrides.len(), "alignWindowMs": virtual_config.align_window_ms}),
                );
            }
            (Method::GET, "/settings") => {
                let config = config::read(&self.queries.storage.primary, "settings.json")?;
                let settings = config::object_with_wrapper(config, "settings").unwrap_or_default();
                return json_value(&json!({"settings": settings}));
            }
            (Method::PUT, "/settings") => {
                let settings = config::object_with_wrapper(parse_body(&body)?, "settings")
                    .ok_or_else(|| ApiError::bad("Settings payload must be an object"))?;
                let _guard = self.writes.lock().unwrap();
                config::save(
                    &self.queries.storage.primary,
                    "settings.json",
                    &json!({"settings": settings}),
                )?;
                return json_value(&json!({"ok": true}));
            }
            (Method::GET, "/dashboards") => {
                let dashboards = self.dashboards()?;
                let mut names: Vec<_> = dashboards.keys().collect();
                names.sort_unstable();
                return json_value(&json!({"dashboards": names}));
            }
            (_, path) if path.starts_with("/dashboards/") => {
                return self.dashboard(method, &path[12..], &body);
            }
            _ => {}
        }
        Err(ApiError::missing(format!("Unknown endpoint: {path}")))
    }

    /// Returns the saved dashboard map, retaining object-valued definitions. Missing storage
    /// yields an empty map. Read and parsing failures propagate.
    fn dashboards(&self) -> ApiResult<serde_json::Map<String, Value>> {
        let data = config::read(&self.queries.storage.primary, "dashboards.json")?;
        let mut dashboards = config::object_with_wrapper(data, "dashboards").unwrap_or_default();
        dashboards.retain(|_, value| value.is_object());
        Ok(dashboards)
    }

    /// Handles a named dashboard operation for `method`. `path` is the encoded suffix after the
    /// dashboard collection prefix and `body` carries a write payload. Returns a response or API
    /// error.
    fn dashboard(&self, method: Method, path: &str, body: &[u8]) -> ApiResult<Response> {
        let rename = method == Method::POST && path.ends_with("/rename");
        if !matches!(method, Method::GET | Method::PUT | Method::DELETE) && !rename {
            return Err(ApiError::missing(format!(
                "Unknown endpoint: /dashboards/{path}"
            )));
        }
        let name = if rename {
            decode(path.strip_suffix("/rename").unwrap(), false)
                .trim()
                .trim_end_matches('/')
                .to_owned()
        } else {
            decode(path, false).trim().to_owned()
        };
        validate_name(&name)?;
        let not_found = || ApiError::missing(format!("Dashboard not found: {name}"));
        if method == Method::GET {
            let dashboards = self.dashboards()?;
            return json_value(
                &json!({"name": name, "dashboard": dashboards.get(&name).ok_or_else(not_found)?}),
            );
        }
        // Hold the write lock across load, edit, and replacement so two
        // requests cannot overwrite each other’s dashboard changes.
        let _guard = self.writes.lock().unwrap();
        let mut dashboards = self.dashboards()?;
        let result = if rename {
            let body = parse_body(body)?;
            let new = body
                .get("newName")
                .and_then(Value::as_str)
                .ok_or_else(|| ApiError::bad("Rename payload must include string newName"))?
                .trim();
            validate_name(new)?;
            let dashboard = dashboards.remove(&name).ok_or_else(not_found)?;
            if dashboards.contains_key(new) {
                return Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "conflict",
                    format!("Dashboard already exists: {new}"),
                ));
            }
            dashboards.insert(new.to_owned(), dashboard);
            json!({"ok": true, "oldName": name, "newName": new})
        } else if method == Method::PUT {
            let dashboard = config::object_with_wrapper(parse_body(body)?, "dashboard")
                .ok_or_else(|| ApiError::bad("Dashboard payload must be an object"))?;
            dashboards.insert(name.clone(), Value::Object(dashboard));
            json!({"ok": true, "name": name})
        } else {
            dashboards.remove(&name).ok_or_else(not_found)?;
            json!({"ok": true, "name": name, "deleted": true})
        };
        config::save(
            &self.queries.storage.primary,
            "dashboards.json",
            &json!({"dashboards": dashboards}),
        )?;
        json_value(&result)
    }

    /// Serves the encoded relative asset `path` from the UI directory. Returns file bytes with
    /// media headers or an API error.
    fn asset(&self, path: &str) -> ApiResult<Response> {
        let decoded = decode(path, false);
        let path = Path::new(decoded.trim_start_matches('/'));
        let mut relative = PathBuf::new();
        for part in path.components() {
            match part {
                Component::Normal(name) => relative.push(name),
                Component::CurDir => {}
                Component::ParentDir if relative.pop() => {}
                _ => return Err(ApiError::bad("Invalid static path")),
            }
        }
        let missing = || ApiError::missing(format!("Static file not found: {}", path.display()));
        let root = self.ui.canonicalize().map_err(|_| missing())?;
        let actual = root.join(&relative).canonicalize().map_err(|_| missing())?;
        if !actual.starts_with(&root) {
            return Err(ApiError::bad("Invalid static path"));
        }
        if !actual.is_file() {
            return Err(missing());
        }
        let mime = match actual.extension().and_then(|ext| ext.to_str()) {
            Some("html") => "text/html",
            Some("css") => "text/css",
            Some("js") => "text/javascript",
            Some("png") => "image/png",
            Some("jpg" | "jpeg") => "image/jpeg",
            Some("svg") => "image/svg+xml",
            Some("ico") => "image/x-icon",
            Some("json") => "application/json",
            Some("woff") => "font/woff",
            Some("woff2") => "font/woff2",
            _ => "application/octet-stream",
        };
        Ok(response(std::fs::read(actual)?, mime))
    }
}

/// Validates a decoded dashboard `name`. Returns success or a bad-request error for an empty,
/// reserved, or slash-containing name.
fn validate_name(name: &str) -> ApiResult<()> {
    if name.is_empty() {
        Err(ApiError::bad("Dashboard name must not be empty"))
    } else if name.contains('/') {
        Err(ApiError::bad("Dashboard name must not contain '/'"))
    } else if name == "Default" {
        Err(ApiError::bad(
            "'Default' is reserved and synthesized; save under a different name",
        ))
    } else {
        Ok(())
    }
}

/// Parses JSON request `body` bytes. Returns the decoded value or a bad-request error for empty or
/// malformed JSON.
fn parse_body(body: &[u8]) -> ApiResult<Value> {
    if body.is_empty() {
        return Err(ApiError::bad("Empty request body"));
    }
    serde_json::from_slice(body).map_err(|_| ApiError::bad("Invalid JSON body"))
}

/// Decodes query string `text`, omitting empty values and preserving the order of repeat values
/// for each parameter.
fn parse_query(text: &str) -> Params {
    let mut params = Params::new();
    for pair in text.split('&') {
        if let Some((key, value)) = pair.split_once('=') {
            if !value.is_empty() {
                params
                    .entry(decode(key, true))
                    .or_default()
                    .push(decode(value, true));
            }
        }
    }
    params
}

/// Percent-decodes `text` as UTF-8, replacing invalid UTF-8. When `plus_as_space` is true,
/// unescaped plus signs become spaces.
fn decode(text: &str, plus_as_space: bool) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(a), Some(b)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            ) {
                decoded.push((a * 16 + b) as u8);
                i += 3;
                continue;
            }
        }
        decoded.push(if plus_as_space && bytes[i] == b'+' {
            b' '
        } else {
            bytes[i]
        });
        i += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// Axum entry point for shared state `app` and incoming `request`. Returns the response,
/// converting application and worker errors to JSON.
async fn handle(State(app): State<Arc<App>>, request: Request) -> Response {
    if request.method() == Method::OPTIONS {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        cors(&mut response);
        response.headers_mut().insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from_static("600"),
        );
        return response;
    }
    if request.method() == Method::GET && request.uri().path() == "/health" {
        return json_value(&json!({"ok": true, "apiVersion": API_VERSION,
            "serverVersion": format!("tsdb_server api-v{API_VERSION}")}))
        .unwrap_or_else(ApiError::response);
    }
    let (parts, body) = request.into_parts();
    let body = if matches!(parts.method, Method::PUT | Method::POST) {
        if !parts.headers.contains_key(header::CONTENT_LENGTH) {
            return ApiError::bad("Missing Content-Length").response();
        }
        match to_bytes(body, BODY_LIMIT).await {
            Ok(body) => body,
            Err(error) => {
                return ApiError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "bad_request",
                    error.to_string(),
                )
                .response()
            }
        }
    } else {
        Bytes::new()
    };
    let permit = Arc::clone(&app.workers)
        .acquire_owned()
        .await
        .expect("worker semaphore stays open");
    let worker_app = Arc::clone(&app);
    // Move the permit into the blocking job. It must remain held even
    // if the HTTP client disconnects while the job is running.
    let response = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        worker_app.dispatch(
            parts.method,
            parts.uri.path(),
            parts.uri.query().unwrap_or(""),
            body,
        )
    })
    .await;
    match response {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => error.response(),
        Err(error) => ApiError::internal(error.to_string()).response(),
    }
}

/// Startup options after command-line values have been validated and defaults applied.
struct Args {
    /// Host or interface to bind.
    host: String,
    /// HTTP listen port.
    port: u16,
    /// Primary TSDB and configuration directory.
    data: PathBuf,
    /// Optional secondary TSDB directory.
    fallback: Option<PathBuf>,
    /// Static dashboard root.
    ui: PathBuf,
    /// Combined persistent cache budget in bytes.
    budget: usize,
}

impl Args {
    /// Parses the process arguments. Returns startup options, `None` after printing help, or an
    /// error message for invalid options.
    fn parse() -> Result<Option<Self>, String> {
        let mut args = Self {
            host: "127.0.0.1".to_owned(),
            port: 8080,
            data: PathBuf::from("data"),
            fallback: None,
            ui: Path::new(env!("CARGO_MANIFEST_DIR")).join("dashboard_ui"),
            budget: 256 * 1024 * 1024,
        };
        let mut options = std::env::args().skip(1);
        while let Some(option) = options.next() {
            if matches!(option.as_str(), "-h" | "--help") {
                println!("Usage: tsdb_server [--host HOST] [--port PORT] [--data-dir DIR] [--data-dir2 DIR] [--ui-dir DIR] [--mem-limit MB]");
                println!(
                    "Defaults: host 127.0.0.1, port 8080, data directory data, cache limit 256 MB"
                );
                return Ok(None);
            }
            let (flag, value) = match option.split_once('=') {
                Some((flag, value)) => (flag, value.to_owned()),
                None => (
                    option.as_str(),
                    options
                        .next()
                        .ok_or_else(|| format!("{option} requires a value"))?,
                ),
            };
            match flag {
                "--host" => args.host = value,
                "--port" => {
                    args.port = value
                        .parse()
                        .map_err(|_| "--port must be a valid port".to_owned())?
                }
                "--data-dir" => args.data = value.into(),
                "--data-dir2" => args.fallback = (!value.is_empty()).then(|| value.into()),
                "--ui-dir" => args.ui = value.into(),
                "--mem-limit" => {
                    let mib = value.parse::<usize>().map_err(|_| {
                        "--mem-limit must be a whole number of megabytes".to_owned()
                    })?;
                    args.budget = mib
                        .checked_mul(1024 * 1024)
                        .ok_or("--mem-limit is too large")?;
                }
                _ => return Err(format!("Unknown option: {flag}")),
            }
        }
        Ok(Some(args))
    }
}

/// Starts the configured listener and serves requests until the server exits. Returns startup or
/// serving errors to the process.
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Some(args) =
        Args::parse().map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?
    else {
        return Ok(());
    };
    let workers = std::thread::available_parallelism()
        .map_or(4, usize::from)
        .clamp(2, 8);
    let app = Arc::new(App {
        queries: Queries::new(args.data, args.fallback, args.budget),
        ui: args.ui,
        writes: Mutex::new(()),
        workers: Arc::new(Semaphore::new(workers)),
    });
    let listen = tokio::net::TcpListener::bind((args.host.as_str(), args.port)).await?;
    eprintln!(
        "TSDB server listening on http://{} (data: {})",
        listen.local_addr()?,
        app.queries.storage.primary.display()
    );
    axum::serve(listen, Router::new().fallback(handle).with_state(app)).await?;
    Ok(())
}
