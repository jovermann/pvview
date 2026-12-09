//! Integration tests for the compiled TSDB server command line.

use std::process::Command;

/// Checks that the binary exits successfully for help and reports the dashboard port.
#[test]
fn help_reports_default_port() {
    let output = Command::new(env!("CARGO_BIN_EXE_tsdb_server"))
        .args(["--data-dir", "example_data", "--help"])
        .output()
        .expect("start the compiled TSDB server");

    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).expect("help should be UTF-8");
    assert!(help.contains("port 8080"), "{help}");
}

/// Checks that the binary rejects an out-of-range port before starting the listener.
#[test]
fn rejects_out_of_range_port() {
    let output = Command::new(env!("CARGO_BIN_EXE_tsdb_server"))
        .args(["--data-dir", "example_data", "--port", "65536"])
        .output()
        .expect("start the compiled TSDB server");

    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).expect("error should be UTF-8");
    assert!(error.contains("--port must be a valid port"), "{error}");
}
