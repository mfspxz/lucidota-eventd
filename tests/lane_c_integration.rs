//! Lane C integration tests (NIM 296 row 76 eventd; C1 reverify + C2 adversarial).
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

fn tempdir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("lane-c-eventd-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn c1_r076_stdio_status_emit_stop_and_outbox() {
    let dir = tempdir("stdio");
    let cfg = dir.join("eventd.toml");
    std::fs::write(&cfg, format!(
        "state_dir = {:?}\noutbox = {:?}\nheartbeat_secs = 3600\n",
        dir.join("state").to_string_lossy(),
        dir.join("events.jsonl").to_string_lossy(),
    )).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_eventd"))
        .arg("--daemon").arg("--config").arg(&cfg)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn().unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(stdin, "{{\"cmd\":\"status\"}}").unwrap();
        writeln!(stdin, "{{\"cmd\":\"emit\",\"kind\":\"lane.c.test\",\"detail\":\"hello\"}}").unwrap();
        writeln!(stdin, "{{\"cmd\":\"stop\"}}").unwrap();
    }
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(stdout.contains("\"ok\":true"), "status/emit acks: {stdout}");
    let outbox = std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap_or_default();
    assert!(outbox.contains("lane.c.test"), "emit landed in outbox: {outbox}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn c2_r076_disk_probe_exit_codes_and_restart_wiring() {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/check-disk-free.sh");
    let ok = Command::new("bash").arg(script)
        .env("DISK_FREE_FLOOR_KB", "1").output().unwrap();
    assert_eq!(ok.status.code(), Some(0), "above floor exits 0");
    let low = Command::new("bash").arg(script)
        .env("DISK_FREE_FLOOR_KB", "999999999999").output().unwrap();
    assert_eq!(low.status.code(), Some(2), "below floor exits 2 (disk.low)");
    // DISPROVEN shard claim pinned: restart.sh does NOT gate on the disk
    // probe; it is an interval-watch probe. Wiring it into restart is a
    // policy choice, recorded here so the claim cannot silently flip.
    let restart = std::fs::read_to_string(
        concat!(env!("CARGO_MANIFEST_DIR"), "/restart.sh")).unwrap();
    assert!(!restart.contains("check-disk-free"),
            "restart.sh gained a disk gate: update row76 adjudication");
}
