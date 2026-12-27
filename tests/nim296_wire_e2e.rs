//! nim296 row 76 wire/production-E2E (night lane M): the eventd
//! daemon binary as composition root — stdio JSON protocol
//! (status/emit/reload/stop), file-watch emit, malformed/unknown
//! denial, dedup, SIGKILL restart with outbox preserved and growing.
//! Temp config/state only; the live daemon/config are never touched.
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("eventd-wire-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

struct Daemon {
    child: Child,
    reader: BufReader<std::process::ChildStdout>,
}
impl Daemon {
    fn start(cfg: &PathBuf) -> Daemon {
        let mut child = Command::new(env!("CARGO_BIN_EXE_eventd"))
            .arg("--daemon")
            .arg("--config")
            .arg(cfg)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let reader = BufReader::new(child.stdout.take().unwrap());
        Daemon { child, reader }
    }
    fn ask(&mut self, line: &str) -> serde_json::Value {
        let stdin = self.child.stdin.as_mut().unwrap();
        writeln!(stdin, "{line}").unwrap();
        stdin.flush().unwrap();
        // Skip any non-JSON log lines until the protocol reply.
        loop {
            let mut out = String::new();
            let n = self.reader.read_line(&mut out).unwrap();
            assert!(n > 0, "daemon closed stdout awaiting reply to {line}");
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(out.trim()) {
                if v.get("ok").is_some() {
                    return v;
                }
            }
        }
    }
}

#[test]
fn row76_stdio_emit_watch_denial_sigkill_restart() {
    let dir = tmpdir("row76");
    let watched = dir.join("watched.txt");
    std::fs::write(&watched, "v1").unwrap();
    let cfg = dir.join("eventd.toml");
    std::fs::write(
        &cfg,
        format!(
            "state_dir = {:?}\noutbox = {:?}\nheartbeat_secs = 3600\n\
             dedup_window_secs = 300\n\n\
             [[watch]]\nid = \"lane-m-file\"\nkind = \"file\"\npaths = [{:?}]\ndebounce_secs = 1\nemit_kind = \"lane-m-file.changed\"\n",
            dir.join("state").to_string_lossy(),
            dir.join("events.jsonl").to_string_lossy(),
            watched.to_string_lossy(),
        ),
    )
    .unwrap();

    let mut daemon = Daemon::start(&cfg);
    let status = daemon.ask(r#"{"cmd":"status"}"#);
    assert_eq!(status["ok"], serde_json::json!(true), "{status}");

    let emit = daemon.ask(r#"{"cmd":"emit","kind":"lane.m.test","detail":"hello"}"#);
    assert_eq!(emit["ok"], serde_json::json!(true), "{emit}");

    // Denials: unknown cmd and malformed JSON are answered, not fatal.
    let unknown = daemon.ask(r#"{"cmd":"no-such-cmd"}"#);
    assert_eq!(unknown["ok"], serde_json::json!(false), "{unknown}");
    let malformed = daemon.ask("this is not json");
    assert_eq!(malformed["ok"], serde_json::json!(false), "{malformed}");

    // File watch fires into the outbox on change. Reload respawns
    // watches asynchronously, so keep touching until it fires
    // (debounce floor is 2s + 1s tick in the daemon).
    let outbox_path = dir.join("events.jsonl");
    let mut outbox = String::new();
    for i in 0..75 {
        // Sparse touches: hammering the file starves the daemon's
        // debounce branch (msg branch always ready in select!).
        if i % 25 == 0 {
            std::fs::write(&watched, format!("v2-changed-{i}")).unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
        outbox = std::fs::read_to_string(&outbox_path).unwrap_or_default();
        if outbox.contains("lane-m-file") {
            break;
        }
    }
    assert!(outbox.contains("lane.m.test"), "manual emit in outbox: {outbox}");
    assert!(outbox.contains("lane-m-file"), "watch emit in outbox: {outbox}");
    let lines_before = outbox.lines().count();

    let reload = daemon.ask(r#"{"cmd":"reload"}"#);
    assert_eq!(reload["ok"], serde_json::json!(true), "{reload}");

    // SIGKILL restart: outbox preserved, daemon serves again, grows.
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    let mut daemon2 = Daemon::start(&cfg);
    let status2 = daemon2.ask(r#"{"cmd":"status"}"#);
    assert_eq!(status2["ok"], serde_json::json!(true), "{status2}");
    let emit2 = daemon2.ask(r#"{"cmd":"emit","kind":"lane.m.after-restart","detail":"back"}"#);
    assert_eq!(emit2["ok"], serde_json::json!(true), "{emit2}");
    let stop = daemon2.ask(r#"{"cmd":"stop"}"#);
    assert_eq!(stop["ok"], serde_json::json!(true), "{stop}");
    let status = daemon2.child.wait().unwrap();
    assert!(status.success(), "graceful stop exit: {status:?}");

    let outbox2 = std::fs::read_to_string(&outbox_path).unwrap();
    assert!(outbox2.contains("lane.m.test"), "pre-kill events preserved");
    assert!(outbox2.contains("lane.m.after-restart"), "post-restart emit landed");
    assert!(outbox2.lines().count() > lines_before, "outbox grew after restart");

    let _ = std::fs::remove_dir_all(&dir);
}
