//! Black-box v1 service checks using sanitized Claude Code and Codex captures.
#![allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]

use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    os::unix::{
        fs::{OpenOptionsExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const TOKEN: &str = "fixture-ingest-token-123456789012345";
const KEY: &str = "fixture-digest-key-1234567890123456";

/// Kill and reap the child before the test directory is removed, even on assertion failure.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Service {
    _child: ChildGuard,
    home: tempfile::TempDir,
    /// Kept alive with the service: the socket lives in this short directory.
    _socket_home: tempfile::TempDir,
    port: u16,
    socket: PathBuf,
}

/// Largest Unix socket path, the `sun_path` array without its terminator.
const MAX_SOCKET_PATH: usize = 107;

/// A private temp root whose service socket path fits the Unix limit. `AGENT_RUN_TEST_SOCKET_TMP`
/// selects one; otherwise the temp root is used when it is short enough, then the runtime dir.
fn socket_root() -> PathBuf {
    let fits = |root: &Path| {
        root.join(".tmpXXXXXX").join("read.sock").as_os_str().len() <= MAX_SOCKET_PATH
    };
    if let Some(set) = std::env::var_os("AGENT_RUN_TEST_SOCKET_TMP") {
        let root = fs::canonicalize(set).expect("AGENT_RUN_TEST_SOCKET_TMP exists");
        assert!(
            fits(&root),
            "AGENT_RUN_TEST_SOCKET_TMP is too long for a socket path: {}",
            root.display()
        );
        return root;
    }
    let temp = std::env::temp_dir();
    let temp = fs::canonicalize(&temp).unwrap_or(temp);
    if fits(&temp) {
        return temp;
    }
    let runtime = fs::canonicalize(
        std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .expect("temp root too long for a socket path and no XDG_RUNTIME_DIR"),
    )
    .expect("runtime dir");
    assert!(
        fits(&runtime),
        "no short directory for a socket: {}",
        runtime.display()
    );
    runtime
}

impl Service {
    /// Bootstrap an isolated listener, socket and private SQLite store.
    fn start() -> Self {
        Self::start_with_limits(4096, 2)
    }

    /// Admit a capture with custom body and record limits.
    fn start_with_limits(max_body_bytes: usize, max_records: usize) -> Self {
        Self::start_with(max_body_bytes, max_records, "")
    }

    /// Start with extra top-level TOML settings, such as `rating_uids`.
    fn start_with(max_body_bytes: usize, max_records: usize, extra: &str) -> Self {
        let home = tempfile::Builder::new()
            .prefix("st-")
            .permissions(fs::Permissions::from_mode(0o700))
            // SQLite NOFOLLOW rejects symlinked path components, as in some CI temp roots.
            .tempdir_in(std::env::temp_dir().canonicalize().expect("temp root"))
            .expect("test directory");
        let token = home.path().join("token");
        let key = home.path().join("key");
        secret(&token, TOKEN);
        secret(&key, KEY);
        let port = TcpListener::bind(("127.0.0.1", 0))
            .expect("available port")
            .local_addr()
            .expect("local address")
            .port();
        let socket_home = tempfile::Builder::new()
            .prefix(".tmp")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(socket_root())
            .expect("socket directory");
        let socket = socket_home.path().join("read.sock");
        let config = home.path().join("stats.toml");
        fs::write(
            &config,
            format!(
                "listen = '127.0.0.1:{port}'\nstate_dir = {:?}\nsocket = {:?}\ntoken_file = {:?}\ndigest_key_file = {:?}\nmax_body_bytes = {max_body_bytes}\nmax_records = {max_records}\nmax_requests = 1\n{extra}\n",
                home.path().join("db"), socket, token, key,
            ),
        )
        .expect("write config");
        let mut child = ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_agent-stats"))
                .args(["serve", "--config"])
                .arg(&config)
                .stdin(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn service"),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if UnixStream::connect(&socket).is_ok() {
                return Self {
                    _child: child,
                    home,
                    _socket_home: socket_home,
                    port,
                    socket,
                };
            }
            if let Some(status) = child.0.try_wait().expect("child status") {
                panic!(
                    "service exited before its socket was ready: {status}; {}",
                    stderr_of(&mut child)
                );
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "service socket did not become ready; {}",
            stderr_of(&mut child)
        );
    }

    /// Issue a one-shot raw HTTP request and return the response status.
    fn post(&self, token: &str, content_type: &str, body: &str) -> u16 {
        let mut client = TcpStream::connect(("127.0.0.1", self.port)).expect("connect HTTP");
        client
            .set_read_timeout(Some(Duration::from_secs(4)))
            .expect("HTTP timeout");
        write!(client, "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nx-stats-token: {token}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).expect("send HTTP");
        http_status(&mut client)
    }

    /// Send one raw request line and return the parsed reply envelope.
    fn raw(&self, request: &Value) -> Value {
        let mut stream = UnixStream::connect(&self.socket).expect("socket");
        stream
            .set_read_timeout(Some(Duration::from_secs(4)))
            .expect("socket timeout");
        writeln!(stream, "{request}").expect("write socket");
        let mut response = String::new();
        stream.read_to_string(&mut response).expect("read socket");
        serde_json::from_str(&response).expect("socket JSON")
    }

    /// Send one raw request frame, newline added, and return the parsed reply envelope.
    fn raw_text(&self, request: &str) -> Value {
        let mut stream = UnixStream::connect(&self.socket).expect("socket");
        stream
            .set_read_timeout(Some(Duration::from_secs(4)))
            .expect("socket timeout");
        // The service may answer an oversize frame and close before reading all of it, so a
        // reset after the reply is not an error here.
        let _ = writeln!(stream, "{request}");
        let mut response = Vec::new();
        let _ = stream.read_to_end(&mut response);
        serde_json::from_slice(&response).expect("socket JSON")
    }

    /// Exercise the same Unix socket CLI entry point the user runs.
    fn cli(&self, args: &[&str]) -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_agent-stats"))
            .args(args)
            .arg("--socket")
            .arg(&self.socket)
            .output()
            .expect("read CLI");
        assert!(
            output.status.success(),
            "CLI error: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).expect("versioned response");
        assert_eq!(value["version"], 1);
        assert_eq!(value["ok"], true);
        value["data"].clone()
    }
}

/// End a failed service, then read what it printed; the cause must reach the test output.
fn stderr_of(child: &mut ChildGuard) -> String {
    let _ = child.0.kill();
    let _ = child.0.wait();
    let mut stderr = String::new();
    let _ = child
        .0
        .stderr
        .take()
        .expect("piped stderr")
        .read_to_string(&mut stderr);
    stderr
}

/// Create a file with the same permissions expected for deployed credentials.
fn secret(path: &Path, value: &str) {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("create secret")
        .write_all(value.as_bytes())
        .expect("write secret");
}

/// Read just the first HTTP line so fast rejections need not consume the request body.
fn http_status(stream: &mut TcpStream) -> u16 {
    use std::io::BufRead;
    let mut line = String::new();
    std::io::BufReader::new(stream)
        .read_line(&mut line)
        .expect("read HTTP status");
    line.split_whitespace()
        .nth(1)
        .expect("status field")
        .parse()
        .expect("HTTP code")
}

/// Preserve the original fixture shape and replace its timestamp for rolling-window tests.
fn fixture() -> Value {
    let mut batch: Value =
        serde_json::from_str(include_str!("claude_api_request.json")).expect("load fixture");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock");
    batch["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]["timeUnixNano"] =
        json!((now.as_nanos() - 10_000_000_000).to_string());
    batch
}

/// Replay the capture through HTTP and inspect CLI JSON and the SQLite privacy boundary.
#[test]
fn sample_replay_and_exact_aggregates() {
    let service = Service::start();
    let batch = fixture();
    for _ in 0..2 {
        assert_eq!(
            service.post(TOKEN, "application/json", &batch.to_string()),
            200
        );
    }
    let mut other = batch;
    let records = other["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
        .as_array_mut()
        .expect("fixture records");
    records.pop();
    let attrs = records[0]["attributes"]
        .as_array_mut()
        .expect("fixture attributes");
    for attr in attrs.iter_mut() {
        match attr["key"].as_str() {
            Some("request_id") => attr["value"] = json!({"stringValue":"fixture-second"}),
            Some("duration_ms") => attr["value"] = json!({"intValue":"600"}),
            Some("ttft_ms") => attr["value"] = json!({"intValue":594}),
            _ => (),
        }
    }
    assert_eq!(
        service.post(TOKEN, "application/json; charset=utf-8", &other.to_string()),
        200
    );
    let data = service.cli(&["stats", "--group-by", "provider+model"]);
    let group = &data["groups"][0];
    assert_eq!(
        group["key"],
        json!({"model":"claude-haiku-5-5", "provider":"anthropic"})
    );
    let metric = &group["metrics"]["ttft_ms"];
    assert_eq!(
        metric,
        &json!({"count":2,"mean":619.0,"median":619.0,"min":594.0,"max":644.0,"p10":599.0,"p90":639.0,"p95":641.5})
    );
    // Two values interpolate between the exact extremes; larger sets are within 1% relative.
    assert_eq!(data["percentile_method"], "log_buckets_1pct");
    assert!(data["window_start_unix_ns"].is_string());
    assert!(group["metrics"]["speed_tokens_per_second"]["median"].is_null());
    assert_eq!(group["metrics"]["speed_estimated"], false);

    let series = service.cli(&[
        "series",
        "--model",
        "claude-haiku-5-5",
        "--bucket",
        "day",
        "--window",
        "7d",
    ]);
    let buckets = series["buckets"].as_array().expect("series");
    assert_eq!(
        buckets
            .iter()
            .filter(|bucket| bucket["metrics"]["count"] == 2)
            .count(),
        1
    );
    assert!(
        buckets
            .iter()
            .any(|bucket| bucket["metrics"]["ttft_ms"]["median"].is_null())
    );
    let status = service.cli(&["status"]);
    assert_eq!(status["counters"]["inserted_records"], 2);
    assert_eq!(status["counters"]["duplicate_records"], 1);
    assert_eq!(status["counters"]["ignored_records"], 2);
    // One hour row and one day row per committed batch with new samples.
    assert_eq!(status["counters"]["rollup_upserts"], 4);
    assert_eq!(status["counters"]["rollup_backfill_days"], 0);
    assert!(status["last_sample_time_unix_ns"].is_string());

    let path = service.home.path().join("db/stats.sqlite3");
    let conn =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("inspect store");
    let retained: (i64, i64, i64) = conn.query_row(
        "SELECT length(request_digest), input_tokens, cache_read_tokens FROM samples ORDER BY rowid LIMIT 1",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).expect("stored allowed fields");
    assert_eq!(retained, (32, 2, 31_762));
    let db = fs::read(path).expect("read database");
    for canary in [
        "fixture-session",
        "fixture-user",
        "fixture-resource",
        "fixture-private-prompt",
        "fixture-ignored-event",
        "fixture-request",
        TOKEN,
        KEY,
    ] {
        assert!(
            !db.windows(canary.len())
                .any(|part| part == canary.as_bytes())
        );
    }
}

/// Rebase the capture into the rolling window without changing event intervals.
fn codex_fixture() -> Value {
    let mut export: Value =
        serde_json::from_str(include_str!("codex_events.json")).expect("Codex capture");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock");
    let reference = millis("2026-11-26T22:51:35.392Z") * 1_000_000;
    let offset = i64::try_from(now.as_nanos()).expect("wall nanos") - 10_000_000_000 - reference;
    for record in export["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
        .as_array_mut()
        .expect("capture records")
    {
        for attr in record["attributes"].as_array_mut().expect("attributes") {
            if attr["key"] == "event.timestamp" {
                let time = millis(attr["value"]["stringValue"].as_str().expect("time")) * 1_000_000;
                attr["value"]["stringValue"] = json!(utc((time + offset).div_euclid(1_000_000)));
            }
        }
    }
    export
}

/// Verify exact fields, one-request pairs, ambiguity, replay and CLI provenance.
#[test]
fn codex_capture_ingestion() {
    let service = Service::start_with_limits(65_536, 32);
    let export = codex_fixture();
    for _ in 0..2 {
        assert_eq!(
            service.post(TOKEN, "application/json", &export.to_string()),
            200
        );
    }
    let status = service.cli(&["status"]);
    assert_eq!(status["counters"]["inserted_records"], 3);
    assert_eq!(status["counters"]["duplicate_records"], 3);
    assert_eq!(status["counters"]["ignored_records"], 16);
    let conn =
        rusqlite::Connection::open(service.home.path().join("db/stats.sqlite3")).expect("database");
    let durations: Vec<(Option<f64>, Option<String>)> = conn
        .prepare("SELECT duration_ms, duration_source FROM samples ORDER BY time_ns")
        .expect("durations")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows");
    assert_eq!(
        durations,
        vec![
            (Some(256.0), Some("estimated".into())),
            (Some(173.0), Some("estimated".into())),
            (None, None)
        ]
    );
    let exact: (String, String, String, String, i64, i64, i64, i64, i64, f64, i64) = conn.query_row(
        "SELECT harness, provider, model, effort, input_tokens, output_tokens, cache_read_tokens,
                cache_creation_tokens, reasoning_tokens, ttft_ms, length(request_digest)
         FROM samples ORDER BY time_ns DESC LIMIT 1",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?,
                      row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?))
    ).expect("completion fields");
    assert_eq!(
        exact,
        (
            "codex".into(),
            "openai".into(),
            "gpt-6-luna".into(),
            "low".into(),
            29290,
            30,
            11648,
            0,
            0,
            451.0,
            32
        )
    );
    let db = fs::read(service.home.path().join("db/stats.sqlite3")).expect("database bytes");
    assert!(
        !db.windows(b"fixture-conversation".len())
            .any(|part| part == b"fixture-conversation")
    );
    let data = service.cli(&["stats", "--group-by", "harness+model"]);
    let group = &data["groups"][1];
    assert_eq!(
        group["key"],
        json!({"harness":"codex","model":"gpt-6-luna"})
    );
    assert_eq!(group["metrics"]["count"], 2);
    assert_eq!(group["metrics"]["ttft_ms"]["mean"], 451.0);
    assert_eq!(group["metrics"]["speed_tokens_per_second"]["count"], 0);
    assert_eq!(group["metrics"]["speed_estimated"], false);
}

/// Pair request-only batches and expose the estimate in stats and its UTC series bucket.
#[test]
fn codex_pairing_across_batches() {
    let service = Service::start();
    let mut export = codex_fixture();
    let path = "/resourceLogs/0/scopeLogs/0/logRecords";
    let records = export
        .pointer(path)
        .and_then(Value::as_array)
        .expect("capture records");
    let request = records[12].clone();
    let mut completion = records[14].clone();
    // The capture's 30-token answer is below the speed floor; use a 300-token completion.
    for attribute in completion["attributes"].as_array_mut().expect("attributes") {
        if attribute["key"] == "output_token_count" {
            attribute["value"] = json!({"stringValue": "300"});
        }
    }
    for record in [request, completion.clone(), completion] {
        *export.pointer_mut(path).expect("record array") = json!([record]);
        assert_eq!(
            service.post(TOKEN, "application/json", &export.to_string()),
            200
        );
    }
    let stats = service.cli(&["stats"]);
    let group = &stats["groups"][0];
    assert_eq!(group["key"], json!({"model":"gpt-6-luna"}));
    let metrics = &group["metrics"];
    assert_eq!(metrics["count"], 1);
    assert_eq!(metrics["speed_estimated"], true);
    assert_eq!(metrics["speed_tokens_per_second"]["count"], 1);
    assert!(
        (metrics["speed_tokens_per_second"]["mean"]
            .as_f64()
            .expect("speed")
            - 300_000.0 / 524.0)
            .abs()
            < 1e-9
    );
    let series = service.cli(&["series", "--model", "gpt-6-luna", "--bucket", "hour"]);
    let buckets = series["buckets"].as_array().expect("series");
    assert_eq!(
        buckets
            .iter()
            .filter(|bucket| bucket["metrics"] == *metrics)
            .count(),
        1
    );
    assert!(
        buckets
            .iter()
            .filter(|bucket| bucket["metrics"]["count"] == 0)
            .all(|bucket| bucket["metrics"]["speed_estimated"] == false)
    );
}

/// Check that malformed, unauthorized, unsupported and oversized requests fail independently.
#[test]
fn admission_and_metric_validation() {
    let service = Service::start();
    assert_eq!(service.post("wrong", "application/json", "{"), 401);
    assert_eq!(service.post(TOKEN, "application/x-protobuf", "bits"), 415);
    assert_eq!(service.post(TOKEN, "application/json", "{"), 400);
    assert_eq!(
        service.post(TOKEN, "application/json", &"x".repeat(4097)),
        413
    );
    let mut chunked = TcpStream::connect(("127.0.0.1", service.port)).expect("chunked HTTP");
    chunked
        .set_read_timeout(Some(Duration::from_secs(4)))
        .expect("HTTP timeout");
    write!(chunked, "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nx-stats-token: {TOKEN}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n1001\r\n{}\r\n0\r\n\r\n", "x".repeat(4097)).expect("write chunk");
    assert_eq!(http_status(&mut chunked), 413);

    let mut batch = fixture();
    let records = batch["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
        .as_array_mut()
        .expect("fixture records");
    let mut invalid = records[0].clone();
    invalid["timeUnixNano"] = json!("bad");
    records.push(invalid);
    assert_eq!(
        service.post(TOKEN, "application/json", &batch.to_string()),
        413
    );
    let records = batch["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
        .as_array_mut()
        .expect("fixture records");
    records.remove(1);
    let attrs = records[0]["attributes"]
        .as_array_mut()
        .expect("fixture attributes");
    attrs.retain(|attr| attr["key"] != "output_tokens" && attr["key"] != "effort");
    assert_eq!(
        service.post(TOKEN, "application/json", &batch.to_string()),
        200
    );
    let data = service.cli(&["stats", "--group-by", "model+effort"]);
    let group = &data["groups"][0];
    assert!(group["key"]["effort"].is_null());
    assert!(group["metrics"]["speed_tokens_per_second"]["median"].is_null());
    assert_eq!(group["metrics"]["ttft_ms"]["median"], 644.0);
    let status = service.cli(&["status"]);
    assert_eq!(status["counters"]["invalid_records"], 1);
    assert_eq!(status["counters"]["unauthorized_requests"], 1);
    assert_eq!(status["counters"]["oversize_requests"], 3);
}

/// Reject unsupported socket protocol versions without emitting arbitrary request content.
#[test]
fn versioned_socket_error() {
    let service = Service::start();
    let mut stream = UnixStream::connect(&service.socket).expect("socket");
    stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .expect("socket timeout");
    stream
        .write_all(b"{\"version\":2,\"op\":\"status\"}\n")
        .expect("write socket");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read socket");
    assert_eq!(
        serde_json::from_str::<Value>(&response).expect("socket JSON"),
        json!({"version":1,"ok":false,"error":"unsupported_version"})
    );
}

/// Hold one admitted body open and require the next request to reject before reading.
#[test]
fn active_request_limit_returns_429() {
    let service = Service::start();
    let mut first = TcpStream::connect(("127.0.0.1", service.port)).expect("open HTTP");
    first
        .set_read_timeout(Some(Duration::from_secs(4)))
        .expect("HTTP timeout");
    write!(first, "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nx-stats-token: {TOKEN}\r\nContent-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: 100\r\n\r\n").expect("send headers");
    assert_eq!(http_status(&mut first), 100);
    assert_eq!(service.post(TOKEN, "application/json", "{}"), 429);
    drop(first);
    assert_eq!(
        service.cli(&["status"])["counters"]["overloaded_requests"],
        1
    );
}

/// Parse the capture's `YYYY-MM-DDTHH:MM:SS.mmmZ` timestamps into Unix milliseconds.
fn millis(text: &str) -> i64 {
    let n = |range: std::ops::Range<usize>| text[range].parse::<i64>().expect("timestamp field");
    let (year, month, day) = (n(0..4) - i64::from(n(5..7) <= 2), n(5..7), n(8..10));
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    ((days * 24 + n(11..13)) * 60 + n(14..16)) * 60_000 + n(17..19) * 1000 + n(20..23)
}

/// Format Unix milliseconds in the capture's UTC timestamp form.
fn utc(millis: i64) -> String {
    let (days, rest) = (millis.div_euclid(86_400_000), millis.rem_euclid(86_400_000));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest / 60_000 % 60,
        rest / 1000 % 60,
        rest % 1000
    )
}

/// Verify MCP filtering and structured output against an isolated real service.
#[tokio::test]
async fn model_stats_reads_service() {
    use rmcp::{ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess};

    let service = Service::start();
    assert_eq!(
        service.post(TOKEN, "application/json", &fixture().to_string()),
        200
    );
    assert_eq!(
        service.cli(&["status"])["service_version"],
        env!("CARGO_PKG_VERSION")
    );
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_agent-stats"));
    command
        .args(["mcp", "--socket"])
        .arg(&service.socket)
        .kill_on_drop(true);
    tokio::time::timeout(Duration::from_secs(20), async {
        let client =
            ().serve(TokioChildProcess::new(command).expect("MCP transport"))
                .await
                .expect("initialize MCP");
        for model in ["claude-haiku-5-5", "unknown-model"] {
            let args = json!({"model": model, "group_by": "provider+model"});
            let request = CallToolRequestParams::new("model_stats")
                .with_arguments(args.as_object().expect("arguments").clone());
            let reply = client.call_tool(request).await.expect("model_stats");
            assert_eq!(reply.is_error, Some(false));
            let text = &reply.content[0].as_text().expect("text response").text;
            let body = reply.structured_content.expect("structured response");
            assert_eq!(body["version"], 1);
            assert_eq!(body["ok"], true);
            let data = &body["data"];
            assert_eq!(data["window"], "24h");
            assert_eq!(data["group_by"], "provider+model");
            let groups = data["groups"].as_array().expect("groups");
            if model == "unknown-model" {
                assert!(groups.is_empty());
                assert_eq!(text, "No matching model calls.\n");
            } else {
                assert_eq!(groups.len(), 1);
                assert_eq!(
                    groups[0]["key"],
                    json!({"model":model,"provider":"anthropic"})
                );
                assert_eq!(groups[0]["metrics"]["count"], 1);
                assert_eq!(
                    text,
                    "claude-haiku-5-5 (anthropic): too few samples, 1 call\n"
                );
            }
        }
        client.cancel().await.expect("stop MCP");
    })
    .await
    .expect("MCP deadline");
}

/// Write, replace and read ratings through the CLI; validation and counters go through the socket.
#[test]
fn ratings_write_replace_and_aggregate() {
    let service = Service::start();
    let first = service.cli(&[
        "rate",
        "--agent-id",
        "run-1",
        "--model",
        "claude-sonnet-5-5",
        "--provider",
        "anthropic",
        "--effort",
        "high",
        "--tier",
        "C",
        "--verdict",
        "rejected",
        "--rounds",
        "2",
        "--reason",
        "wrong_solution",
    ]);
    assert_eq!(first["replaced"], false);
    assert_eq!(first["verdict"], "rejected");
    assert_eq!(first["rounds"], 2);
    service.cli(&[
        "rate",
        "--agent-id",
        "run-2",
        "--model",
        "claude-sonnet-5-5",
        "--provider",
        "anthropic",
        "--effort",
        "high",
        "--verdict",
        "accepted",
    ]);
    let replaced = service.cli(&[
        "rate",
        "--agent-id",
        "run-1",
        "--model",
        "claude-sonnet-5-5",
        "--provider",
        "anthropic",
        "--effort",
        "high",
        "--tier",
        "C",
        "--verdict",
        "accepted_after_fixes",
        "--rounds",
        "3",
        "--checks-passed",
        "5",
        "--checks-failed",
        "1",
        "--note",
        "tests fixed",
    ]);
    assert_eq!(replaced["replaced"], true);
    assert_eq!(replaced["rounds"], 3);

    let page = service.cli(&["ratings"]);
    let rows = page["ratings"].as_array().expect("ratings");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0]["agent_id"], "run-1",
        "the replaced rating is the newest change"
    );
    assert_eq!(rows[0]["verdict"], "accepted_after_fixes");
    assert_eq!(rows[0]["reason"], Value::Null);
    assert_eq!(
        rows[0]["checks"],
        json!({"passed": 5, "failed": 1, "not_run": 0})
    );
    assert_eq!(rows[0]["note"], "tests fixed");
    assert_eq!(rows[1]["agent_id"], "run-2");
    let limited = service.cli(&["ratings", "--limit", "1"]);
    assert_eq!(limited["ratings"].as_array().expect("ratings").len(), 1);
    assert!(limited["next_cursor"].is_string());

    let stats = service.cli(&["stats", "--group-by", "model+effort"]);
    let group = &stats["groups"][0];
    assert_eq!(
        group["key"],
        json!({"model": "claude-sonnet-5-5", "effort": "high"})
    );
    assert_eq!(group["metrics"]["count"], 0);
    assert_eq!(group["ratings"]["rated"], 2);
    assert_eq!(group["ratings"]["accepted"], 2);
    assert_eq!(group["ratings"]["accepted_first_time"], 1);
    assert_eq!(group["ratings"]["mean_rounds"], 1.5);

    let bad = service.raw(
        &json!({"version": 1, "op": "rate_result", "agent_id": "run-3",
        "model": "m", "verdict": "accepted", "rounds": 1}),
    );
    assert_eq!(
        bad,
        json!({"version": 1, "ok": false, "error": "invalid_rounds"})
    );
    let unknown = service.raw(
        &json!({"version": 1, "op": "rate_result", "agent_id": "run-3",
        "model": "m", "verdict": "accepted", "surprise": true}),
    );
    assert_eq!(unknown["error"], "invalid_request");
    assert_eq!(service.cli(&["status"])["counters"]["ratings_recorded"], 3);
    assert_eq!(
        service.cli(&["ratings"])["ratings"]
            .as_array()
            .expect("ratings")
            .len(),
        2
    );
}

/// An explicit `rating_uids` list excludes even the service user; reads remain allowed.
#[test]
fn rating_refused_for_unlisted_uid() {
    let other = rustix::process::geteuid().as_raw() ^ 1;
    let service = Service::start_with(4096, 2, &format!("rating_uids = [{other}]"));
    let denied = service.raw(
        &json!({"version": 1, "op": "rate_result", "agent_id": "run-1",
        "model": "m", "verdict": "accepted"}),
    );
    assert_eq!(
        denied,
        json!({"version": 1, "ok": false, "error": "not_permitted"})
    );
    let output = Command::new(env!("CARGO_BIN_EXE_agent-stats"))
        .args([
            "rate",
            "--agent-id",
            "run-1",
            "--model",
            "m",
            "--verdict",
            "accepted",
            "--socket",
        ])
        .arg(&service.socket)
        .output()
        .expect("rate CLI");
    assert!(!output.status.success());
    let status = service.cli(&["status"]);
    assert_eq!(status["counters"]["denied_ratings"], 2);
    assert_eq!(status["counters"]["ratings_recorded"], 0);
    assert!(
        service.cli(&["ratings"])["ratings"]
            .as_array()
            .expect("ratings")
            .is_empty()
    );
}

/// MCP tools write, list and aggregate ratings with the documented texts.
#[tokio::test]
async fn rating_tools_through_mcp() {
    use rmcp::{ServiceExt, model::CallToolRequestParams, transport::TokioChildProcess};

    let service = Service::start();
    assert_eq!(
        service.post(TOKEN, "application/json", &fixture().to_string()),
        200
    );
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_agent-stats"));
    command
        .args(["mcp", "--socket"])
        .arg(&service.socket)
        .kill_on_drop(true);
    tokio::time::timeout(Duration::from_secs(20), async {
        let client =
            ().serve(TokioChildProcess::new(command).expect("MCP transport"))
                .await
                .expect("initialize MCP");
        let call = |name: &'static str, args: Value| {
            let client = &client;
            async move {
                let request = CallToolRequestParams::new(name)
                    .with_arguments(args.as_object().expect("arguments").clone());
                let reply = client.call_tool(request).await.expect(name);
                let text = reply.content[0].as_text().expect("text response").text.clone();
                (reply.is_error, text, reply.structured_content)
            }
        };
        let model = "claude-haiku-5-5";
        let (error, text, structured) = call(
            "rate_result",
            json!({"agent_id": "run-1", "model": model, "provider": "anthropic", "tier": "D",
                "verdict": "rejected", "rounds": 1, "reason": "incomplete"}),
        )
        .await;
        assert_eq!(error, Some(false));
        assert_eq!(
            text,
            "OK rate_result: run-1 rejected (claude-haiku-5-5, tier D, rounds 1, reason incomplete). Recorded.\n"
        );
        assert_eq!(structured.expect("structured")["data"]["replaced"], false);
        let (error, text, _) = call(
            "rate_result",
            json!({"agent_id": "run-1", "model": model, "provider": "anthropic", "tier": "D",
                "verdict": "accepted_after_fixes", "rounds": 2, "reason": "incomplete"}),
        )
        .await;
        assert_eq!(error, Some(false));
        assert_eq!(
            text,
            "OK rate_result: run-1 accepted_after_fixes (claude-haiku-5-5, tier D, rounds 2, reason incomplete). Replaced the earlier rating.\n"
        );
        let (error, _, _) = call(
            "rate_result",
            json!({"agent_id": "run-2", "model": model, "provider": "anthropic", "verdict": "accepted"}),
        )
        .await;
        assert_eq!(error, Some(false));
        let (error, text, _) =
            call("rate_result", json!({"agent_id": "run-3", "model": model, "verdict": "accepted", "rounds": 4})).await;
        assert_eq!(error, Some(true));
        assert!(text.starts_with("ERROR invalid_rounds"), "{text}");

        let (error, text, structured) = call("ratings", json!({"model": model, "limit": 1})).await;
        assert_eq!(error, Some(false));
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert!(lines[0].starts_with("run-2: accepted · claude-haiku-5-5 (anthropic) · rounds 0 · 20"), "{text}");
        assert!(lines[1].starts_with("More: call ratings again with cursor \""), "{text}");
        let cursor = structured.expect("structured")["data"]["next_cursor"]
            .as_str()
            .expect("cursor")
            .to_owned();
        let (_, text, _) = call("ratings", json!({"model": model, "cursor": cursor})).await;
        assert!(
            text.starts_with("run-1: accepted_after_fixes · claude-haiku-5-5 (anthropic) · tier D · rounds 2 · incomplete · 20"),
            "{text}"
        );
        assert_eq!(text.lines().count(), 1, "{text}");

        let (error, text, _) =
            call("model_stats", json!({"model": model, "group_by": "provider+model"})).await;
        assert_eq!(error, Some(false));
        assert_eq!(
            text,
            "claude-haiku-5-5 (anthropic): too few samples, 1 call · accepted 2/2 (first try 1)\n"
        );
        // Task tools answer with their empty texts and safe argument errors.
        let (error, text, structured) = call("task_stats", json!({"group_by": "model+tier"})).await;
        assert_eq!(error, Some(false));
        assert_eq!(text, "Tasks over 30d (exact percentiles):\nNo matching task records.\n");
        assert_eq!(structured.expect("structured")["data"]["outcome_rules"], 1);
        let (error, text, _) = call("task_stats", json!({"tier": "X"})).await;
        assert_eq!(error, Some(true));
        assert!(text.starts_with("ERROR invalid_tier"), "{text}");
        let (error, text, _) = call("task_list", json!({"limit": 5})).await;
        assert_eq!(error, Some(false));
        assert_eq!(text, "No task records.\n");
        let (error, text, _) = call("task_list", json!({"limit": 50})).await;
        assert_eq!(error, Some(true));
        assert!(text.starts_with("ERROR invalid_limit"), "{text}");
        client.cancel().await.expect("stop MCP");
    })
    .await
    .expect("MCP deadline");
}

/// The task record fixture, finished an hour ago with a verdict at its finish time.
fn task_record(agent: &str, sequence: u64) -> Value {
    let mut record: Value =
        serde_json::from_str(include_str!("fixtures/task-record.json")).expect("fixture");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_nanos() as i64;
    let finished = now - 3_600_000_000_000;
    record["agent_id"] = json!(agent);
    record["sequence"] = json!(sequence);
    record["finished_unix_ns"] = json!(finished.to_string());
    record["started_unix_ns"] = json!((finished - 1_800_000_000_000).to_string());
    record["verdict_unix_ns"] = json!(finished.to_string());
    record
}

/// `record_task` from a listed writer: every result, validation codes, a frame above 4096 bytes,
/// derived ratings, prices, status, and the task reads through the CLI.
#[test]
fn task_records_through_socket() {
    let uid = rustix::process::geteuid().as_raw();
    let prices = tempfile::NamedTempFile::new().expect("prices file");
    fs::write(
        prices.path(),
        "version = 1\n[[model]]\nmodel = \"glm-5.4\"\nprovider = \"zai\"\ninput = 1.0\noutput = 2.0\ncache_read = 0.1\ncache_write = 1.0\n",
    )
    .expect("write prices");
    let service = Service::start_with(
        4096,
        2,
        &format!(
            "task_writer_uids = [{uid}]\nprices_file = {:?}",
            prices.path()
        ),
    );
    let write =
        |record: &Value| service.raw(&json!({"version": 1, "op": "record_task", "record": record}));
    let record = task_record("ag-it", 2);
    let inserted = write(&record);
    assert_eq!(
        inserted,
        json!({"version": 1, "ok": true, "data": {"agent_id": "ag-it", "sequence": 2,
            "revision": 3, "result": "inserted", "stored_revision": 3}})
    );
    // A frame of 10 KiB, allowed only for task writers, replays the same record.
    let padded = format!(
        "{{\"version\":1,\"op\":\"record_task\",{}\"record\":{record}}}",
        " ".repeat(10 * 1024)
    );
    assert_eq!(service.raw_text(&padded)["data"]["result"], "unchanged");
    let mut stale = record.clone();
    stale["revision"] = json!(2);
    assert_eq!(write(&stale)["data"]["result"], "stale");
    let mut conflict = record.clone();
    conflict["attempts"] = json!(5);
    assert_eq!(write(&conflict)["error"], "revision_conflict");
    let mut old = task_record("ag-old", 1);
    old["resume_reason"] = Value::Null;
    old["finished_unix_ns"] = json!("1000000000000000000");
    old["started_unix_ns"] = json!("999999000000000000");
    old["verdict_unix_ns"] = json!("1000000000000000000");
    assert_eq!(
        write(&old)["data"],
        json!({"agent_id": "ag-old", "sequence": 1, "revision": 3, "result": "expired",
            "stored_revision": null})
    );
    let mut errors = Vec::new();
    for edit in [
        (|r: &mut Value| r["record_version"] = json!(2)) as fn(&mut Value),
        |r| r["unknown"] = json!(1),
        |r| r["finished_unix_ns"] = json!("9000000000000000000"),
        |r| r["resume_reason"] = Value::Null,
    ] {
        let mut bad = record.clone();
        edit(&mut bad);
        errors.push(write(&bad)["error"].clone());
    }
    assert_eq!(
        errors,
        [
            "unsupported_record_version",
            "invalid_record",
            "invalid_time",
            "invalid_consistency"
        ]
    );
    assert_eq!(
        service.raw(&json!({"version": 1, "op": "record_task"}))["error"],
        "invalid_request"
    );
    let status = service.cli(&["status"]);
    assert_eq!(status["task_record_versions"], json!([1]));
    assert_eq!(status["prices_loaded"], true);
    assert_eq!(status["prices_entries"], 1);
    let counters = &status["counters"];
    assert_eq!(counters["tasks_inserted"], 1);
    assert_eq!(counters["tasks_unchanged"], 1);
    assert_eq!(counters["tasks_stale"], 1);
    assert_eq!(counters["tasks_expired"], 1);
    assert_eq!(counters["tasks_invalid"], 4);
    // The rework accepted by Run has no stored start record yet, so no derived rating exists.
    assert!(
        service.cli(&["ratings"])["ratings"]
            .as_array()
            .expect("ratings")
            .is_empty()
    );
    let mut start = task_record("ag-it", 1);
    start["resume_reason"] = Value::Null;
    start["verdict"] = Value::Null;
    start["verdict_reason"] = Value::Null;
    start["verdict_unix_ns"] = Value::Null;
    start["next_resume_reason"] = json!("rework");
    start["next_resume_unix_ns"] = start["finished_unix_ns"].clone();
    assert_eq!(write(&start)["data"]["result"], "inserted");
    let ratings = service.cli(&["ratings"]);
    assert_eq!(ratings["ratings"][0]["verdict"], "accepted_after_fixes");
    assert_eq!(ratings["ratings"][0]["rounds"], 1);
    assert_eq!(ratings["ratings"][0]["source"], "run");

    let stats = service.cli(&["task-stats", "--window", "7d", "--group-by", "model+tier"]);
    let group = &stats["groups"][0];
    assert_eq!(group["key"], json!({"model": "glm-5.4", "tier": "C"}));
    assert_eq!(group["count"], 2);
    assert_eq!(group["outcome"]["accepted_after_rework"], 1);
    assert_eq!(group["priced"], 2);
    // 41,000 × 1 + 38,000 × 2 + 2,900,000 × 0.1 + 160,000 × 1 per million tokens.
    assert_eq!(group["dist"]["cost_usd"]["p50"], 0.567);
    let list = service.cli(&["task-list", "--limit", "1"]);
    assert_eq!(list["tasks"][0]["unit"]["outcome"], "accepted_after_rework");
    assert!(list["next_cursor"].is_string());
    assert_eq!(
        service.cli(&["quota-calibration"]),
        json!({"keys": [], "plans": []})
    );
}

/// Without a listing, even the service user may not write task records; other peers keep the
/// 4096-byte frame.
#[test]
fn task_writes_need_listing() {
    let service = Service::start();
    let record = task_record("ag-it", 2);
    assert_eq!(
        service.raw(&json!({"version": 1, "op": "record_task", "record": record})),
        json!({"version": 1, "ok": false, "error": "not_permitted"})
    );
    let padded = format!(
        "{{\"version\":1,\"op\":\"record_task\",{}\"record\":{record}}}",
        " ".repeat(5000)
    );
    assert_eq!(service.raw_text(&padded)["error"], "invalid_request");
    assert_eq!(
        service.cli(&["status"])["counters"]["denied_task_writes"],
        1
    );
}
