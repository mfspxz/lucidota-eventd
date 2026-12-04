//! eventd-supervise — rootless foreground supervisor for eventd (Wave 1A,
//! 2026-12-04). Replaces the stale-PID-file model:
//!
//! * Single instance: holds an exclusive flock on
//!   `<state_dir>/supervise.lock` for its whole life. A second supervisor
//!   exits immediately instead of double-spawning the daemon.
//! * The daemon's pid is written to `<state_dir>/eventd.pid` on every
//!   (re)spawn so the existing restart.sh/status tooling keeps working,
//!   but the supervisor itself never trusts a pidfile — it tracks its own
//!   child by waitpid.
//! * Crash revival: a dead child is respawned after 1s (kill -9 revival
//!   lands well inside the 5s acceptance bound).
//! * Circuit breaker: 3 child deaths inside 60s is a crash loop, not a
//!   daemon — the supervisor appends a `lucidota-receipt/1` incident to
//!   ~/ledger via ledger.py and exits instead of hot-looping forever.
//! * SIGTERM/SIGINT to the supervisor are forwarded to the child, then
//!   the supervisor exits without respawning (an intentional stop is not
//!   a crash and must not trip the breaker).
//!
//! Usage: eventd-supervise [--bin PATH] [--config PATH] [--state-dir PATH]
//! Defaults resolve under $HOME/workspace/eventd, matching restart.sh.

use std::collections::VecDeque;
use std::io::Write as _;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant};

static STOP: AtomicBool = AtomicBool::new(false);
static CHILD_PID: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_signal(sig: i32) {
    STOP.store(true, Ordering::SeqCst);
    let pid = CHILD_PID.load(Ordering::SeqCst);
    if pid > 0 {
        unsafe {
            libc::kill(pid, sig);
        }
    }
}

fn install_signal_handlers() {
    for sig in [libc::SIGTERM, libc::SIGINT] {
        let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
        sa.sa_sigaction = on_signal as *const () as usize;
        sa.sa_flags = 0;
        unsafe {
            libc::sigemptyset(&mut sa.sa_mask);
            libc::sigaction(sig, &sa, std::ptr::null_mut());
        }
    }
}

fn now_iso() -> String {
    jiff::Timestamp::now().to_string()
}

struct SupLog {
    file: std::fs::File,
}

impl SupLog {
    fn line(&mut self, msg: &str) {
        let _ = writeln!(self.file, "{} {}", now_iso(), msg);
        let _ = self.file.flush();
        eprintln!("eventd-supervise: {}", msg);
    }
}

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
}

fn ledger_incident(state_dir: &PathBuf, deaths: usize, last_status: &str) {
    let entry = serde_json::json!({
        "schema": "lucidota-receipt/1",
        "kind": "eventd.supervisor_circuit_break",
        "ts": now_iso(),
        "actor": "eventd-supervise",
        "chat": "wave1a-eventd-p0",
        "deaths_in_window": deaths,
        "window_secs": 60,
        "last_child_status": last_status,
        "state_dir": state_dir.display().to_string(),
        "verdict": "PROVEN",
        "note": "supervisor stopped respawning after 3 deaths in 60s; manual intervention required",
    });
    let ledger_py = PathBuf::from(std::env::var("HOME").unwrap_or_default()).join("ledger/ledger.py");
    let _ = Command::new("python3")
        .arg(&ledger_py)
        .arg("append")
        .arg(entry.to_string())
        .stdin(Stdio::null())
        .output();
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let home = PathBuf::from(std::env::var("HOME").expect("HOME set"));
    let root = home.join("workspace/eventd");
    let bin = arg_value(&args, "--bin")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target/release/eventd"));
    let config = arg_value(&args, "--config")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("eventd.toml"));
    let state_dir = arg_value(&args, "--state-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("state"));
    let _ = std::fs::create_dir_all(&state_dir);

    // --- single instance via flock (no pidfile trust)
    let lock_path = state_dir.join("supervise.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(&lock_path)
        .expect("open supervise.lock");
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        eprintln!(
            "eventd-supervise: another supervisor holds {} — exiting",
            lock_path.display()
        );
        std::process::exit(2);
    }
    // lock_file must stay open for the supervisor's whole life.
    let _lock_lease = lock_file;

    install_signal_handlers();

    let mut log = SupLog {
        file: std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(state_dir.join("supervise.log"))
            .expect("open supervise.log"),
    };
    log.line(&format!(
        "supervisor start bin={} config={}",
        bin.display(),
        config.display()
    ));

    let pidfile = state_dir.join("eventd.pid");
    let daemon_log_path = state_dir.join("eventd.log");
    let mut deaths: VecDeque<Instant> = VecDeque::new();

    loop {
        if STOP.load(Ordering::SeqCst) {
            log.line("stop requested before spawn; supervisor exiting");
            return;
        }
        let daemon_log = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&daemon_log_path)
        {
            Ok(f) => f,
            Err(e) => {
                log.line(&format!("cannot open daemon log: {}", e));
                std::process::exit(1);
            }
        };
        let daemon_log_err = match daemon_log.try_clone() {
            Ok(f) => f,
            Err(_) => {
                log.line("cannot clone daemon log fd");
                std::process::exit(1);
            }
        };
        let mut child: Child = match Command::new(&bin)
            .arg("--daemon")
            .arg("--config")
            .arg(&config)
            .stdin(Stdio::null())
            .stdout(Stdio::from(daemon_log))
            .stderr(Stdio::from(daemon_log_err))
            .spawn()
        {
            Ok(c) => c,
            Err(e) => {
                log.line(&format!("spawn failed: {}", e));
                std::process::exit(1);
            }
        };
        let pid = child.id() as i32;
        CHILD_PID.store(pid, Ordering::SeqCst);
        let _ = std::fs::write(&pidfile, format!("{}\n", pid));
        log.line(&format!("spawned eventd pid={}", pid));

        // wait, polling so supervisor signals are noticed promptly
        let status = loop {
            match child.try_wait() {
                Ok(Some(s)) => break s,
                Ok(None) => {
                    if STOP.load(Ordering::SeqCst) {
                        // handler already forwarded the signal; reap
                        match child.wait() {
                            Ok(s) => break s,
                            Err(_) => std::process::exit(0),
                        }
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                Err(e) => {
                    log.line(&format!("wait failed: {}", e));
                    std::process::exit(1);
                }
            }
        };
        CHILD_PID.store(0, Ordering::SeqCst);

        if STOP.load(Ordering::SeqCst) {
            log.line(&format!(
                "child pid={} exited after supervisor stop signal (status {}); not respawning",
                pid, status
            ));
            return;
        }

        let status_str = match status.code() {
            Some(c) => format!("exit {}", c),
            None => format!("signal {}", status.signal().unwrap_or(-1)),
        };
        log.line(&format!("child pid={} died: {}", pid, status_str));

        // --- circuit breaker: 3 deaths inside 60s
        let now = Instant::now();
        deaths.push_back(now);
        while let Some(&front) = deaths.front() {
            if now.duration_since(front) > Duration::from_secs(60) {
                deaths.pop_front();
            } else {
                break;
            }
        }
        if deaths.len() >= 3 {
            log.line(
                "circuit breaker: 3 deaths in 60s — appending ledger incident and exiting",
            );
            ledger_incident(&state_dir, deaths.len(), &status_str);
            std::process::exit(1);
        }

        log.line("respawning in 1s");
        std::thread::sleep(Duration::from_secs(1));
    }
}
