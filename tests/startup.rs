//! The browser's hub connection is the library's `Config::from_env`, so it reads the shared
//! core variables and refuses their old names (the library's rules, on the aligned release).

use std::process::Command;

const BINARY: &str = env!("CARGO_BIN_EXE_snodra-event-browser");

fn browser_with(vars: &[(&str, &str)]) -> std::process::Output {
    let mut command = Command::new(BINARY);
    command.env_clear().env("RUST_LOG", "info");
    for (name, value) in vars {
        command.env(name, value);
    }
    command.output().expect("the browser binary runs")
}

fn text_of(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn the_old_hub_variable_names_are_refused_naming_the_shared_ones() {
    for (old, new, value) in [
        ("SNODRA_SERVER_TLS", "SNODRA_SERVER_TLS_ENABLED", "true"),
        (
            "SNODRA_SERVER_TLS_CA",
            "SNODRA_SERVER_TLS_CA_FILE",
            "/tmp/ca.pem",
        ),
        (
            "SNODRA_MAX_CONCURRENT_HANDLERS",
            "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
            "8",
        ),
        (
            "SNODRA_RECONNECT_BACKOFF_MIN_MS",
            "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
            "100",
        ),
        ("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT", "false"),
        (
            "SNODRA_CONSUMER_ENABLED",
            "SNODRA_EVENTS_CONSUMER_ENABLED",
            "false",
        ),
    ] {
        let result = browser_with(&[
            ("SNODRA_SERVICE_NAME", "snodra-event-browser"),
            (old, value),
        ]);
        assert!(
            !result.status.success(),
            "{old} set: the browser exits at startup"
        );
        let text = text_of(&result);
        assert!(
            text.contains(&format!("{old} is no longer read, use {new}")),
            "{old}: {text}"
        );
    }
}
