//! nim296 row 77 wire/production-E2E (night lane O): oom_resource_
//! governor. The registry row pointed at a backup snapshot; the live
//! governor is ~/workspace/bin/resource-governor.sh, wired as an
//! eventd interval watch (eventd.toml resource-governor). This test
//! drives the live script directly (DRY=1, grief line unreachable,
//! temp lock dir — nothing is demoted or signalled) through its
//! ok/warn/critical bands by threshold mutation, proves invalid env
//! fails closed (exit 64), then traces the same command through its
//! production consumer: a temp eventd daemon whose interval watch
//! runs the governor in the warn band and emits resource.alert to
//! the outbox. SIGKILL restart preserves the outbox. Note: the
//! governor's storage-actuator rung runs as designed (as it does
//! every 60s live); DRY=1 covers demote/kill paths only.
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("eventd-row77-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn mem_available_kb() -> u64 {
    let text = std::fs::read_to_string("/proc/meminfo").unwrap();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemAvailable:") {
            return rest.split_whitespace().next().unwrap().parse().unwrap();
        }
    }
    panic!("no MemAvailable");
}

fn governor() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap()).join("workspace/bin/resource-governor.sh")
}

fn run_governor(dir: &PathBuf, warn: u64, crit: u64, floor: u64) -> (i32, String) {
    let out = Command::new("bash")
        .arg(governor())
        .env("DRY", "1")
        .env("GOV_LOCK_DIR", dir.join("lock"))
        .env("GOV_WARN", warn.to_string())
        .env("GOV_CRIT", crit.to_string())
        .env("GOV_FLOOR", floor.to_string())
        .env("GOV_GRIEF_LINE", "1000000000")
        .output()
        .unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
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
fn row77_governor_bands_denial_eventd_consumer_sigkill_restart() {
    let dir = tmpdir("bands");
    let avail = mem_available_kb();
    assert!(avail > 10_000, "MemAvailable {avail}kB too low to band safely");

    // Ok band: avail >= WARN.
    let (code, out) = run_governor(&dir, 1000, 500, 2000);
    assert_eq!(code, 0, "{out}");
    assert!(out.contains(" ok "), "{out}");

    // Comparator mutation: raising WARN above avail moves ok -> warn.
    let (code, out) = run_governor(&dir, avail + 500_000, 1000, 2000);
    assert_eq!(code, 1, "{out}");
    assert!(out.contains(" warn "), "{out}");

    // Critical band, DRY + unreachable grief line: election rigged,
    // nobody demoted/killed, exit 3.
    let (code, out) = run_governor(&dir, avail + 1_000_000, avail + 500_000, avail + 2_000_000);
    assert_eq!(code, 3, "{out}");
    assert!(out.contains("critical"), "{out}");
    assert!(out.contains("demoted=0 killed=0"), "{out}");

    // Denial: invalid env fails closed before any signal path.
    let out = Command::new("bash")
        .arg(governor())
        .env("DRY", "1")
        .env("GOV_LOCK_DIR", dir.join("lock"))
        .env("GOV_WARN", "abc")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(64));
    assert!(String::from_utf8_lossy(&out.stdout).contains("nothing signalled"));

    // Production consumer: temp eventd interval watch running the
    // governor in the warn band (fire_on_exit=[1] -> resource.alert,
    // same shape as the live eventd.toml watch). Interval floor is
    // 30s + jitter, so allow up to ~60s for the first fire.
    let cfg = dir.join("eventd.toml");
    let run = format!(
        "DRY=1 GOV_LOCK_DIR={} GOV_WARN={} GOV_CRIT=1000 GOV_FLOOR=2000 GOV_GRIEF_LINE=1000000000 bash {}",
        dir.join("lock2").display(),
        avail + 500_000,
        governor().display()
    );
    std::fs::write(
        &cfg,
        format!(
            "state_dir = {:?}\noutbox = {:?}\nheartbeat_secs = 3600\n\
             dedup_window_secs = 0\n\n\
             [[watch]]\nid = \"resource-governor\"\nkind = \"interval\"\n\
             every_secs = 30\nrun = {:?}\nfire_on_exit = [1]\n\
             emit_kind = \"resource.alert\"\naction_timeout_secs = 60\n",
            dir.join("state").to_string_lossy(),
            dir.join("events.jsonl").to_string_lossy(),
            run,
        ),
    )
    .unwrap();
    let mut daemon = Daemon::start(&cfg);
    let status = daemon.ask(r#"{"cmd":"status"}"#);
    assert_eq!(status["ok"], serde_json::json!(true), "{status}");

    let outbox_path = dir.join("events.jsonl");
    let mut outbox = String::new();
    for _ in 0..300 {
        std::thread::sleep(std::time::Duration::from_millis(200));
        outbox = std::fs::read_to_string(&outbox_path).unwrap_or_default();
        if outbox.contains("resource.alert") {
            break;
        }
    }
    assert!(outbox.contains("resource.alert"), "governor warn emitted via eventd: {outbox}");
    assert!(outbox.contains("warn"), "governor band output in event: {outbox}");

    // SIGKILL restart: outbox preserved, daemon serves again.
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    let mut daemon2 = Daemon::start(&cfg);
    let status2 = daemon2.ask(r#"{"cmd":"status"}"#);
    assert_eq!(status2["ok"], serde_json::json!(true), "{status2}");
    let stop = daemon2.ask(r#"{"cmd":"stop"}"#);
    assert_eq!(stop["ok"], serde_json::json!(true), "{stop}");
    assert!(daemon2.child.wait().unwrap().success());
    let outbox2 = std::fs::read_to_string(&outbox_path).unwrap();
    assert!(outbox2.contains("resource.alert"), "pre-kill alert preserved");

    let _ = std::fs::remove_dir_all(&dir);
}
