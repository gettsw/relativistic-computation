//! Three real daemon processes over loopback UDP: concurrent writes, a partition, sub-second
//! healing, and state that survives both a graceful shutdown and a hard kill.
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

struct Daemon {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Daemon {
    fn spawn(id: usize, peers: &str, data: &Path, extra: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rfsa-daemon"))
            .args(["--id", &id.to_string(), "--peers", peers, "--data", data.to_str().unwrap()])
            .args(["--accounts", "a=100,b=100", "--hb", "50", "--rtx", "200", "--fetch-after", "10"])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn rfsa-daemon");
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Daemon { child, stdin, stdout }
    }

    fn cmd(&mut self, c: Value) -> Value {
        writeln!(self.stdin, "{c}").unwrap();
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("bad reply to {c}: {line:?}"))
    }

    fn write(&mut self, op: &str, acct: &str, amt: i64) {
        let r = self.cmd(json!({"cmd": "write", "payload": {"op": op, "acct": acct, "amt": amt}}));
        assert!(r["id"].is_string(), "{r}");
    }

    fn state(&mut self) -> Value {
        self.cmd(json!({"cmd": "state"}))
    }

    fn shutdown(&mut self) {
        writeln!(self.stdin, "{}", json!({"cmd": "shutdown"})).unwrap();
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill(); // only matters when a test fails mid-way
    }
}

/// Polls until every daemon has delivered `writes` events with identical tips and balances.
fn converge(ds: &mut [Daemon], writes: usize, within: Duration) -> Duration {
    let t0 = Instant::now();
    loop {
        let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if s.iter().all(|x| x["delivered"] == writes && x["balances"] == s[0]["balances"] && x["tips"] == s[0]["tips"]) {
            return t0.elapsed();
        }
        assert!(t0.elapsed() < within, "no convergence within {within:?}: {s:#?}");
        sleep(Duration::from_millis(10));
    }
}

#[test]
fn three_daemons_partition_and_heal() {
    let (peers, dirs) = setup("cluster", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();

    // concurrent conflicting writes: only one withdraw_if of 60 fits, every node agrees which
    ds[0].write("withdraw_if", "a", 60);
    ds[1].write("withdraw_if", "a", 60);
    ds[2].write("deposit", "b", 10);
    converge(&mut ds, 3, Duration::from_secs(2));
    assert_eq!(ds[0].state()["balances"], json!({"a": 40, "b": 110}));

    // partition {0, 1} | {2}; both sides keep writing
    ds[0].cmd(json!({"cmd": "block", "peers": [2]}));
    ds[1].cmd(json!({"cmd": "block", "peers": [2]}));
    ds[2].cmd(json!({"cmd": "block", "peers": [0, 1]}));
    ds[0].write("deposit", "a", 5);
    ds[2].write("withdraw", "b", 20);
    sleep(Duration::from_millis(300));
    let (s0, s2) = (ds[0].state(), ds[2].state());
    assert_eq!((&s0["delivered"], &s2["delivered"]), (&json!(4), &json!(4)), "partition leaked");
    assert_ne!(s0["balances"], s2["balances"]);

    // heal: frontier adverts expose the gap, sync closes it
    for d in &mut ds {
        d.cmd(json!({"cmd": "block", "peers": []}));
    }
    let took = converge(&mut ds, 5, Duration::from_secs(1));
    eprintln!("partition healed in {took:?}");
    assert_eq!(ds[0].state()["balances"], json!({"a": 45, "b": 90}));

    // graceful shutdown flushes state; a restarted replica comes back with it
    for d in &mut ds {
        d.shutdown();
    }
    let mut r = Daemon::spawn(0, &peers, &dirs[0], &[]);
    let s = r.state();
    assert_eq!((&s["balances"], &s["delivered"]), (&json!({"a": 45, "b": 90}), &json!(5)));
    r.shutdown();
    for d in &dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[test]
fn checkpoint_survives_a_crash() {
    let (peers, dirs) = setup("crash", 1);
    let mut d = Daemon::spawn(0, &peers, &dirs[0], &["--checkpoint", "100"]);
    d.write("deposit", "a", 7);
    sleep(Duration::from_millis(400)); // a few checkpoint periods
    d.child.kill().unwrap(); // no shutdown command, no flush
    d.child.wait().unwrap();
    #[cfg(unix)]
    let state = dirs[0].join("state.json");
    #[cfg(unix)]
    {
        // state holds balances: owner-only, and still so after an old world-readable state.json
        // and a world-readable tmp left by a crash
        assert_eq!(mode(&state), 0o600);
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o644)).unwrap();
        let tmp = state.with_extension("json.tmp");
        std::fs::write(&tmp, "{}").unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    let mut r = Daemon::spawn(0, &peers, &dirs[0], &[]);
    assert_eq!(r.state()["balances"], json!({"a": 107, "b": 100}));
    r.shutdown();
    #[cfg(unix)]
    assert_eq!(mode(&state), 0o600);
    let _ = std::fs::remove_dir_all(&dirs[0]);
}

#[cfg(unix)]
fn mode(p: &Path) -> u32 {
    std::fs::metadata(p).unwrap().permissions().mode() & 0o777
}

/// `n` free loopback UDP addresses as a --peers list, and an empty data dir per node.
fn setup(name: &str, n: usize) -> (String, Vec<PathBuf>) {
    let socks: Vec<_> = (0..n).map(|_| std::net::UdpSocket::bind("127.0.0.1:0").unwrap()).collect();
    let peers = socks.iter().map(|s| s.local_addr().unwrap().to_string()).collect::<Vec<_>>().join(",");
    drop(socks); // free the ports for the daemons
    let dirs: Vec<PathBuf> = (0..n)
        .map(|i| std::env::temp_dir().join(format!("rfsa-{name}-{}-{i}", std::process::id())))
        .collect();
    for d in &dirs {
        let _ = std::fs::remove_dir_all(d);
    }
    (peers, dirs)
}
